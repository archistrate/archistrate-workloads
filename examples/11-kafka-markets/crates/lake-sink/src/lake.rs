//! The lake as a sink's destination (DESIGN §7.1): a batch is one Parquet object
//! per simulated hour, named after its offsets, and its poison records go to the
//! topic's DLQ. A replay overwrites the same objects.

use std::time::Duration;

use anyhow::{Context, Result};
use aws_sdk_s3::error::DisplayErrorContext;
use aws_sdk_s3::primitives::ByteStream;
use ex11_common::control::LakeSinkKnobs;
use ex11_common::kafka::{Acks, KafkaEnv, ProducerSettings};
use ex11_common::lake::{ObjectName, RAW_PREFIX};
use ex11_common::sink::{BatchId, Destination, Names, Poison, Written};
use ex11_common::topics;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde_json::json;
use tracing::{info, warn};

use crate::rows::{self, Hours};

pub struct Lake {
    s3: aws_sdk_s3::Client,
    bucket: String,
    dlq: FutureProducer,
    /// `raw/`, or a replay's prefix below it.
    prefix: String,
}

impl Lake {
    pub async fn connect(env: KafkaEnv, prefix: String) -> Result<Self> {
        let s3 = ex11_common::s3::client().await?;
        let bucket = ex11_common::s3::bucket();
        match s3
            .list_objects_v2()
            .bucket(&bucket)
            .prefix(RAW_PREFIX)
            .max_keys(1)
            .send()
            .await
        {
            Ok(_) => info!(bucket, "S3 reachable"),
            Err(e) => {
                warn!(bucket, error = %DisplayErrorContext(&e), "S3 not reachable yet: uploads retry")
            }
        }
        let dlq = env
            .producer(&ProducerSettings {
                acks: Acks::All,
                idempotence: true,
                linger_ms: 20,
                transactional_id: None,
            })?
            .create()
            .context("creating the DLQ producer")?;
        Ok(Self {
            s3,
            bucket,
            dlq,
            prefix,
        })
    }

    async fn dead_letter(&self, id: &BatchId, p: &Poison) -> Result<()> {
        let dlq = topics::dlq(&id.topic);
        let source = format!("{}/{}/{}", id.topic, id.partition, p.offset);
        let mut headers = OwnedHeaders::new_with_capacity(p.headers.len() + 3);
        for (k, v) in &p.headers {
            headers = headers.insert(Header {
                key: k,
                value: Some(v),
            });
        }
        for (k, v) in [
            ("ex11_error", p.error.as_str()),
            ("ex11_source", source.as_str()),
            ("ex11_failed_by", Self::COMPONENT),
        ] {
            headers = headers.insert(Header {
                key: k,
                value: Some(v),
            });
        }
        let mut rec = FutureRecord::<Vec<u8>, Vec<u8>>::to(&dlq).headers(headers);
        if let Some(k) = &p.key {
            rec = rec.key(k);
        }
        if let Some(v) = &p.payload {
            rec = rec.payload(v);
        }
        self.dlq
            .send(rec, Duration::from_secs(30))
            .await
            .map_err(|(e, _)| anyhow::anyhow!("writing to {dlq}: {e}"))?;
        Ok(())
    }
}

impl Destination for Lake {
    const COMPONENT: &'static str = "lake-sink";
    const NAMES: Names = Names {
        written: "uploaded",
        failed: "upload-failed",
        errors: "upload_errors",
        queue: "upload_queue",
    };
    const COUNTS: &'static [&'static str] = &["objects"];
    type Knobs = LakeSinkKnobs;
    type Rows = Hours;
    /// (key, Parquet bytes)
    type Encoded = Vec<(String, Vec<u8>)>;

    fn encode(&self, id: &BatchId, hours: Hours) -> Result<Self::Encoded> {
        let source = [
            ("ex11.writer", Self::COMPONENT.to_owned()),
            ("ex11.topic", id.topic.clone()),
            ("ex11.partition", id.partition.to_string()),
            ("ex11.first_offset", id.first.to_string()),
            ("ex11.last_offset", id.last.to_string()),
        ];
        hours
            .0
            .into_iter()
            .map(|((sim_date, hour), group)| {
                let name = ObjectName {
                    topic: id.topic.clone(),
                    sim_date,
                    hour,
                    partition: id.partition,
                    first: id.first,
                    last: id.last,
                };
                let bytes = rows::encode(&group.finish()?, &source)?;
                Ok((name.key_under(&self.prefix), bytes))
            })
            .collect()
    }

    async fn write(
        &self,
        id: &BatchId,
        objects: &Self::Encoded,
        poison: &[Poison],
    ) -> Result<Written> {
        let mut bytes = 0u64;
        for (key, body) in objects {
            self.s3
                .put_object()
                .bucket(&self.bucket)
                .key(key)
                .content_type("application/vnd.apache.parquet")
                .body(ByteStream::from(body.clone()))
                .send()
                .await
                .map_err(|e| anyhow::anyhow!("PUT {key}: {}", DisplayErrorContext(&e)))?;
            bytes += body.len() as u64;
        }
        // A replay leaves the DLQ alone: the original wrote its poison records there.
        if self.prefix == RAW_PREFIX {
            for p in poison {
                self.dead_letter(id, p).await?;
            }
        }
        let details = json!({
            "objects": objects.iter().map(|(k, _)| k).collect::<Vec<_>>(),
            "dlq": poison.len(),
        });
        Ok(Written {
            bytes,
            counts: vec![("objects", objects.len() as u64)],
            details: details.as_object().cloned().unwrap_or_default(),
        })
    }
}
