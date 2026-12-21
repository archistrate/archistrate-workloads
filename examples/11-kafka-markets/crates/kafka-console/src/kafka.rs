//! What the BFF reads from Kafka with its own identity
//! (`ex-11-kafka-markets-console-bff`, DESIGN §4.1): metadata, configs and
//! watermarks here; consumer groups in `groups.rs`, records in `browse.rs`. The broker's ACLs scope every answer to `ex11.*`; the BFF also
//! filters on the prefix, so it never shows another application's topics.
//!
//! librdkafka has no DescribeMetadataQuorum or DescribeLogDirs, and rust-rdkafka
//! doesn't wrap DescribeCluster: the quorum, replica sizes and rates come from
//! Prometheus instead (`prom.rs`, platform P8).

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use ex11_common::kafka::KafkaEnv;
use ex11_common::topics::PREFIX;
use rdkafka::admin::{AdminClient, AdminOptions, ConfigSource, ResourceSpecifier};
use rdkafka::client::DefaultClientContext;
use serde::Serialize;

const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct Kafka {
    pub(crate) admin: Arc<AdminClient<DefaultClientContext>>,
    /// The BFF's identity, for the short-lived consumers of the message browser and tails.
    pub(crate) env: Arc<KafkaEnv>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Broker {
    pub id: i32,
    pub host: String,
    pub port: i32,
}

#[derive(Debug, Clone, Serialize)]
pub struct PartitionMeta {
    pub id: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TopicMeta {
    pub name: String,
    pub partitions: Vec<PartitionMeta>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ClusterMeta {
    pub cluster_id: Option<String>,
    pub controller_id: Option<i32>,
    pub brokers: Vec<Broker>,
    pub topics: Vec<TopicMeta>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConfigValue {
    pub name: String,
    pub value: Option<String>,
    pub source: &'static str,
    pub is_default: bool,
    pub is_read_only: bool,
    pub is_sensitive: bool,
}

impl Kafka {
    pub fn new(env: &KafkaEnv) -> Result<Self> {
        let admin: AdminClient<DefaultClientContext> = env
            .base()?
            .create()
            .context("creating the Kafka admin client")?;
        Ok(Self {
            admin: Arc::new(admin),
            env: Arc::new(env.clone()),
        })
    }

    /// Brokers, controller and the `ex11.*` topics this identity may describe.
    /// Always the all-topics form: a metadata request for one named topic can
    /// auto-create it on brokers that allow that.
    pub async fn cluster(&self) -> Result<ClusterMeta> {
        let admin = self.admin.clone();
        tokio::task::spawn_blocking(move || {
            let client = admin.inner();
            let md = client
                .fetch_metadata(None, TIMEOUT)
                .context("fetching cluster metadata")?;
            let controller = unsafe {
                rdkafka::bindings::rd_kafka_controllerid(
                    client.native_ptr(),
                    TIMEOUT.as_millis() as i32,
                )
            };
            let mut topics: Vec<TopicMeta> = md
                .topics()
                .iter()
                .filter(|t| t.name().starts_with(PREFIX))
                .map(|t| TopicMeta {
                    name: t.name().to_owned(),
                    error: t.error().map(|e| format!("{e:?}")),
                    partitions: t
                        .partitions()
                        .iter()
                        .map(|p| PartitionMeta {
                            id: p.id(),
                            leader: p.leader(),
                            replicas: p.replicas().to_vec(),
                            isr: p.isr().to_vec(),
                            error: p.error().map(|e| format!("{e:?}")),
                        })
                        .collect(),
                })
                .collect();
            topics.sort_by(|a, b| a.name.cmp(&b.name));
            for t in &mut topics {
                t.partitions.sort_by_key(|p| p.id);
            }
            let mut brokers: Vec<Broker> = md
                .brokers()
                .iter()
                .map(|b| Broker {
                    id: b.id(),
                    host: b.host().to_owned(),
                    port: b.port(),
                })
                .collect();
            brokers.sort_by_key(|b| b.id);
            Ok(ClusterMeta {
                cluster_id: client.fetch_cluster_id(TIMEOUT),
                controller_id: (controller >= 0).then_some(controller),
                brokers,
                topics,
            })
        })
        .await?
    }

    pub async fn topic(&self, name: &str) -> Result<Option<TopicMeta>> {
        Ok(self
            .cluster()
            .await?
            .topics
            .into_iter()
            .find(|t| t.name == name))
    }

    /// Low and high watermark of each partition (ListOffsets earliest/latest).
    pub async fn watermarks(
        &self,
        topic: &str,
        partitions: Vec<i32>,
    ) -> Result<Vec<(i32, i64, i64)>> {
        let admin = self.admin.clone();
        let topic = topic.to_owned();
        tokio::task::spawn_blocking(move || {
            partitions
                .into_iter()
                .map(|p| {
                    let (lo, hi) = admin
                        .inner()
                        .fetch_watermarks(&topic, p, TIMEOUT)
                        .with_context(|| format!("watermarks of {topic}/{p}"))?;
                    Ok((p, lo, hi))
                })
                .collect()
        })
        .await?
    }

    pub async fn topic_configs(
        &self,
        topics: &[String],
    ) -> Result<Vec<(String, Vec<ConfigValue>)>> {
        let specs: Vec<ResourceSpecifier> =
            topics.iter().map(|t| ResourceSpecifier::Topic(t)).collect();
        self.configs(&specs).await
    }

    pub async fn broker_configs(&self, broker: i32) -> Result<Vec<ConfigValue>> {
        Ok(self
            .configs(&[ResourceSpecifier::Broker(broker)])
            .await?
            .into_iter()
            .next()
            .map(|(_, c)| c)
            .unwrap_or_default())
    }

    async fn configs(
        &self,
        specs: &[ResourceSpecifier<'_>],
    ) -> Result<Vec<(String, Vec<ConfigValue>)>> {
        if specs.is_empty() {
            return Ok(vec![]);
        }
        let opts = AdminOptions::new().request_timeout(Some(TIMEOUT));
        let results = self
            .admin
            .describe_configs(specs, &opts)
            .await
            .context("DescribeConfigs")?;
        let mut out = Vec::new();
        for r in results {
            let r = r.map_err(|e| anyhow::anyhow!("DescribeConfigs: {e:?}"))?;
            let name = match r.specifier {
                rdkafka::admin::OwnedResourceSpecifier::Topic(t) => t,
                rdkafka::admin::OwnedResourceSpecifier::Broker(b) => b.to_string(),
                rdkafka::admin::OwnedResourceSpecifier::Group(g) => g,
            };
            let mut entries: Vec<ConfigValue> = r
                .entries
                .into_iter()
                .map(|e| ConfigValue {
                    source: source_name(&e.source),
                    value: if e.is_sensitive { None } else { e.value },
                    name: e.name,
                    is_default: e.is_default,
                    is_read_only: e.is_read_only,
                    is_sensitive: e.is_sensitive,
                })
                .collect();
            entries.sort_by(|a, b| a.name.cmp(&b.name));
            out.push((name, entries));
        }
        Ok(out)
    }
}

fn source_name(s: &ConfigSource) -> &'static str {
    match s {
        ConfigSource::Unknown => "unknown",
        ConfigSource::DynamicTopic => "dynamic-topic",
        ConfigSource::DynamicBroker => "dynamic-broker",
        ConfigSource::DynamicDefaultBroker => "dynamic-default-broker",
        ConfigSource::StaticBroker => "static-broker",
        ConfigSource::Default => "default",
    }
}

/// The value of one config entry, if set.
pub fn config<'a>(entries: &'a [ConfigValue], name: &str) -> Option<&'a str> {
    entries
        .iter()
        .find(|e| e.name == name)
        .and_then(|e| e.value.as_deref())
}
