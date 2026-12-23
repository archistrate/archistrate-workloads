//! The lake (K.4a, DESIGN §5 "Lake: objects, Parquet preview"): what lake-sink
//! wrote to S3, read with the console's own read-only web identity (RustFS policy
//! `kafka-console *:ro`).
//! * `GET /api/lake?prefix=&token=`: one level of the bucket (`/` delimiter);
//! * `GET /api/lake/coverage?topic=`: per partition, the batches the objects
//!   cover, their gaps and overlaps, next to lake-sink's committed offsets and the
//!   log's watermarks. Committed beyond the lake would be loss;
//! * `GET /api/lake/object?key=`: a Parquet file's schema, metadata and first rows;
//! * `GET /api/auditor/report`: market-auditor's `/report`, for the Lab panel.

use std::collections::BTreeMap;

use aws_sdk_s3::error::DisplayErrorContext;
use axum::Json;
use axum::extract::{Query, State};
use ex11_common::lake::{self, PartitionCoverage};
use ex11_common::topics;
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::api::{ApiError, Shared, Viewer};

/// Objects listed for a coverage view, at most.
const MAX_OBJECTS: usize = 20_000;
/// The largest object the preview downloads.
const MAX_PREVIEW_BYTES: i64 = 16 << 20;
const PREVIEW_ROWS: usize = 20;

pub struct Lake {
    pub s3: aws_sdk_s3::Client,
    pub bucket: String,
    /// lake-sink's consumer group (its committed offsets).
    pub group: String,
    /// market-auditor's HTTP base URL.
    pub auditor_url: String,
    pub http: reqwest::Client,
}

fn s3_error<E: std::error::Error + 'static>(what: &str, e: E) -> ApiError {
    ApiError::Upstream(anyhow::anyhow!("{what}: {}", DisplayErrorContext(&e)))
}

#[derive(Debug, Deserialize)]
pub struct ListQuery {
    #[serde(default)]
    pub prefix: String,
    #[serde(default)]
    pub token: Option<String>,
}

/// `GET /api/lake`: one level of the bucket under `prefix`.
pub async fn list(
    _: Viewer,
    State(s): State<Shared>,
    Query(q): Query<ListQuery>,
) -> Result<Json<Value>, ApiError> {
    let l = &s.lake;
    let out =
        l.s3.list_objects_v2()
            .bucket(&l.bucket)
            .prefix(&q.prefix)
            .delimiter("/")
            .max_keys(1000)
            .set_continuation_token(q.token.clone())
            .send()
            .await
            .map_err(|e| s3_error(&format!("listing s3://{}/{}", l.bucket, q.prefix), e))?;
    let prefixes: Vec<&str> = out
        .common_prefixes()
        .iter()
        .filter_map(|p| p.prefix())
        .collect();
    let objects: Vec<Value> = out
        .contents()
        .iter()
        .map(|o| {
            let key = o.key().unwrap_or_default();
            let name = lake::ObjectName::parse(key);
            json!({
                "key": key,
                "size": o.size(),
                "etag": o.e_tag().map(|t| t.trim_matches('"')),
                "last_modified": o.last_modified().map(|t| t.to_string()),
                "partition": name.as_ref().map(|n| n.partition),
                "first": name.as_ref().map(|n| n.first),
                "last": name.as_ref().map(|n| n.last),
            })
        })
        .collect();
    Ok(Json(json!({
        "bucket": l.bucket,
        "prefix": q.prefix,
        "prefixes": prefixes,
        "objects": objects,
        "next_token": out.next_continuation_token(),
    })))
}

#[derive(Debug, Deserialize)]
pub struct CoverageQuery {
    #[serde(default)]
    pub topic: Option<String>,
}

/// One level of the bucket, complete: the prefixes and the keys right under `prefix`.
pub async fn level(l: &Lake, prefix: &str) -> Result<(Vec<String>, Vec<String>), ApiError> {
    let (mut prefixes, mut keys) = (vec![], vec![]);
    let mut token = None;
    loop {
        let page =
            l.s3.list_objects_v2()
                .bucket(&l.bucket)
                .prefix(prefix)
                .delimiter("/")
                .set_continuation_token(token)
                .send()
                .await
                .map_err(|e| s3_error(&format!("listing s3://{}/{prefix}", l.bucket), e))?;
        prefixes.extend(
            page.common_prefixes()
                .iter()
                .filter_map(|p| p.prefix().map(str::to_owned)),
        );
        keys.extend(
            page.contents()
                .iter()
                .filter_map(|o| o.key().map(str::to_owned)),
        );
        token = page.next_continuation_token().map(str::to_owned);
        if token.is_none() {
            return Ok((prefixes, keys));
        }
    }
}

/// A small JSON object of the bucket.
pub async fn json_object(l: &Lake, key: &str) -> Result<Value, ApiError> {
    let what = format!("reading s3://{}/{key}", l.bucket);
    let out =
        l.s3.get_object()
            .bucket(&l.bucket)
            .key(key)
            .send()
            .await
            .map_err(|e| s3_error(&what, e))?;
    let body = out.body.collect().await.map_err(|e| s3_error(&what, e))?;
    serde_json::from_slice(&body.into_bytes())
        .map_err(|e| ApiError::Upstream(anyhow::anyhow!("{what}: {e}")))
}

/// Every lake object of `topic`: (key, size).
async fn objects_of(s: &Shared, topic: &str) -> Result<(Vec<(String, u64)>, bool), ApiError> {
    let l = &s.lake;
    let prefix = format!("{}{topic}/", lake::RAW_PREFIX);
    let mut out = Vec::new();
    let mut token = None;
    loop {
        let page =
            l.s3.list_objects_v2()
                .bucket(&l.bucket)
                .prefix(&prefix)
                .set_continuation_token(token)
                .send()
                .await
                .map_err(|e| s3_error(&format!("listing s3://{}/{prefix}", l.bucket), e))?;
        out.extend(page.contents().iter().map(|o| {
            (
                o.key().unwrap_or_default().to_owned(),
                o.size().unwrap_or(0).max(0) as u64,
            )
        }));
        token = page.next_continuation_token().map(str::to_owned);
        if token.is_none() {
            return Ok((out, false));
        }
        if out.len() >= MAX_OBJECTS {
            return Ok((out, true));
        }
    }
}

/// `GET /api/lake/coverage?topic=`: per partition, what the lake covers.
pub async fn coverage(
    _: Viewer,
    State(s): State<Shared>,
    Query(q): Query<CoverageQuery>,
) -> Result<Json<Value>, ApiError> {
    let topic = q.topic.unwrap_or_else(|| topics::TRADES.to_owned());
    if !topic.starts_with("ex11.markets.") {
        return Err(ApiError::BadRequest(format!(
            "{topic} is not a market topic"
        )));
    }
    let (objects, truncated) = objects_of(&s, &topic).await?;
    let mut cov = lake::coverage(objects.iter().map(|(k, n)| (k.as_str(), *n)));
    let by_partition: BTreeMap<i32, PartitionCoverage> = cov.remove(&topic).unwrap_or_default();
    let committed: BTreeMap<i32, i64> = s
        .kafka
        .committed(&s.lake.group)
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|c| c.topic == topic && c.offset >= 0)
        .map(|c| (c.partition, c.offset))
        .collect();
    let count = s
        .kafka
        .topic(&topic)
        .await?
        .map_or(0, |t| t.partitions.len() as i32);
    let marks = s.kafka.watermarks(&topic, (0..count).collect()).await?;
    let mut clean = true;
    let partitions: Vec<Value> = marks
        .into_iter()
        .map(|(p, log_start, log_end)| {
            let c = by_partition.get(&p).cloned().unwrap_or_default();
            let committed = committed.get(&p).copied();
            // Committed offsets the lake doesn't hold: loss, not a pending batch.
            let missing = match (committed, c.last) {
                (Some(o), Some(last)) => (o - (last + 1)).max(0),
                (Some(o), None) => (o - log_start).max(0),
                _ => 0,
            };
            if !c.gaps.is_empty() || !c.overlaps.is_empty() || missing > 0 {
                clean = false;
            }
            json!({
                "partition": p,
                "batches": c.batches,
                "objects": c.objects,
                "bytes": c.bytes,
                "first": c.first,
                "last": c.last,
                "gaps": c.gaps,
                "overlaps": c.overlaps,
                "committed": committed,
                "committed_not_in_lake": missing,
                "log_start": log_start,
                "log_end": log_end,
            })
        })
        .collect();
    Ok(Json(json!({
        "bucket": s.lake.bucket,
        "topic": topic,
        "group": s.lake.group,
        "objects": objects.len(),
        "bytes": objects.iter().map(|(_, n)| n).sum::<u64>(),
        "truncated": truncated,
        "clean": clean,
        "partitions": partitions,
    })))
}

#[derive(Debug, Deserialize)]
pub struct ObjectQuery {
    pub key: String,
}

/// `GET /api/lake/object?key=`: a Parquet file's schema, metadata and first rows.
pub async fn object(
    _: Viewer,
    State(s): State<Shared>,
    Query(q): Query<ObjectQuery>,
) -> Result<Json<Value>, ApiError> {
    if !q.key.ends_with(".parquet") {
        return Err(ApiError::BadRequest(
            "only .parquet objects have a preview".into(),
        ));
    }
    let l = &s.lake;
    let head =
        l.s3.head_object()
            .bucket(&l.bucket)
            .key(&q.key)
            .send()
            .await
            .map_err(|e| match e.as_service_error() {
                Some(se) if se.is_not_found() => ApiError::NotFound(format!("object {}", q.key)),
                _ => s3_error(&format!("HEAD {}", q.key), e),
            })?;
    let size = head.content_length().unwrap_or(0);
    if size > MAX_PREVIEW_BYTES {
        return Err(ApiError::BadRequest(format!(
            "{} is {size} bytes: the preview reads at most {MAX_PREVIEW_BYTES}",
            q.key
        )));
    }
    let body =
        l.s3.get_object()
            .bucket(&l.bucket)
            .key(&q.key)
            .send()
            .await
            .map_err(|e| s3_error(&format!("GET {}", q.key), e))?
            .body
            .collect()
            .await
            .map_err(|e| ApiError::Upstream(anyhow::anyhow!("reading {}: {e}", q.key)))?
            .into_bytes();
    let preview = tokio::task::spawn_blocking(move || preview(body))
        .await
        .map_err(|e| ApiError::Upstream(e.into()))?
        .map_err(|e| ApiError::BadRequest(format!("not a readable Parquet file: {e}")))?;
    let mut v = preview;
    v["key"] = json!(q.key);
    v["size"] = json!(size);
    v["last_modified"] = json!(head.last_modified().map(|t| t.to_string()));
    v["name"] = json!(lake::ObjectName::parse(&q.key).map(|n| json!({
        "topic": n.topic, "sim_date": n.sim_date, "hour": n.hour,
        "partition": n.partition, "first": n.first, "last": n.last})));
    Ok(Json(v))
}

fn preview(bytes: bytes::Bytes) -> Result<Value, parquet::errors::ParquetError> {
    let reader = SerializedFileReader::new(bytes)?;
    let md = reader.metadata();
    let fm = md.file_metadata();
    let columns: Vec<Value> = fm
        .schema_descr()
        .columns()
        .iter()
        .map(|c| {
            json!({
                "name": c.name(),
                "physical": format!("{:?}", c.physical_type()),
                "logical": c.logical_type_ref().map(|t| format!("{t:?}")),
            })
        })
        .collect();
    let metadata: BTreeMap<String, Option<String>> = fm
        .key_value_metadata()
        .map(|kv| {
            kv.iter()
                .map(|k| (k.key.clone(), k.value.clone()))
                .collect()
        })
        .unwrap_or_default();
    let compression = md
        .row_groups()
        .first()
        .and_then(|rg| rg.columns().first())
        .map(|c| format!("{:?}", c.compression()));
    let rows: Vec<Value> = reader
        .get_row_iter(None)?
        .take(PREVIEW_ROWS)
        .map(|r| r.map(|r| r.to_json_value()))
        .collect::<Result<_, _>>()?;
    Ok(json!({
        "rows": fm.num_rows(),
        "row_groups": md.num_row_groups(),
        "created_by": fm.created_by(),
        "compression": compression,
        "columns": columns,
        "metadata": metadata,
        "preview": rows,
    }))
}

/// `GET /api/auditor/report`: market-auditor's view (gaps, duplicates, latency).
pub async fn auditor_report(_: Viewer, State(s): State<Shared>) -> Result<Json<Value>, ApiError> {
    Ok(Json(fetch_report(&s.lake).await?))
}

pub(crate) async fn fetch_report(l: &Lake) -> Result<Value, ApiError> {
    let url = format!("{}/report", l.auditor_url.trim_end_matches('/'));
    let resp = l
        .http
        .get(&url)
        .send()
        .await
        .map_err(|e| ApiError::Unavailable(format!("market-auditor is not reachable: {e}")))?;
    if !resp.status().is_success() {
        return Err(ApiError::Unavailable(format!(
            "market-auditor answered {}",
            resp.status()
        )));
    }
    resp.json()
        .await
        .map_err(|e| ApiError::Upstream(anyhow::anyhow!("market-auditor's report: {e}")))
}
