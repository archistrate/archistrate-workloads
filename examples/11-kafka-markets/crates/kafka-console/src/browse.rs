//! The message browser and the live tail (DESIGN §5, K.2b).
//!
//! Both read with short-lived consumers that `assign()` partitions and never
//! subscribe or commit: they don't join a group, so browsing never moves anyone's
//! offsets. The `group.id` is the BFF's reader group (`ex11.console.reader`),
//! which librdkafka needs for its group handle; it never holds offsets.
//!
//! Everything is bounded: a browse reads at most [`MAX_SCAN`] records within
//! [`DEADLINE`]; a tail buffers at most [`TAIL_BUFFER`] records and drops (and
//! counts) the oldest when the browser falls behind.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use ex11_common::kafka::KafkaEnv;
use ex11_common::murmur2::partition_for_key;
use ex11_common::schemas::{self, SCHEMAS, Validator};
use ex11_common::topics;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{BorrowedMessage, Headers, Message, Timestamp};
use rdkafka::{Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const DEFAULT_LIMIT: usize = 50;
pub const MAX_LIMIT: usize = 500;
/// Records a browse may read: Kafka has no key or content index, so "by key" and
/// the content filter scan a bounded window (DESIGN §5: ★ 10k).
pub const MAX_SCAN: usize = 10_000;
pub const DEADLINE: Duration = Duration::from_secs(10);
/// Records a tail holds for a browser that falls behind (DESIGN §5: ★ 1,000).
pub const TAIL_BUFFER: usize = 1_000;
/// Records a tail may start before the end, per partition.
pub const TAIL_MAX_BACK: i64 = 1_000;
pub const TAIL_MAX_SECONDS: u64 = 900;
/// Larger values are shown truncated, as text.
const MAX_VALUE_BYTES: usize = 64 * 1024;
const TIMEOUT: Duration = Duration::from_secs(10);

// ---------------------------------------------------------------- records

/// A key or value as the UI shows it.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "encoding", content = "data", rename_all = "lowercase")]
pub enum Decoded {
    Json(Value),
    Text(String),
    Base64(String),
}

#[derive(Debug, Clone, Serialize)]
pub struct HeaderView {
    pub key: String,
    pub value: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Record {
    pub partition: i32,
    pub offset: i64,
    /// Milliseconds since the epoch.
    pub timestamp: Option<i64>,
    /// `create` (the producer's CreateTime, here = `ingest_time`) or `log-append`.
    pub timestamp_type: Option<&'static str>,
    pub key: Option<Decoded>,
    pub value: Option<Decoded>,
    pub value_bytes: usize,
    pub truncated: bool,
    pub headers: Vec<HeaderView>,
    /// The schema the record is checked against: its `ce_dataschema` header, else the topic's.
    pub schema: Option<String>,
    /// The violations, when the value doesn't match `schema`.
    pub schema_error: Option<String>,
}

fn validators() -> &'static HashMap<&'static str, Validator> {
    static V: OnceLock<HashMap<&'static str, Validator>> = OnceLock::new();
    V.get_or_init(|| {
        SCHEMAS
            .iter()
            .filter_map(|s| match schemas::validator(s.name) {
                Ok(v) => Some((s.name, v)),
                Err(e) => {
                    tracing::error!(schema = s.name, error = format!("{e:#}"), "schema");
                    None
                }
            })
            .collect()
    })
}

/// The schema named by a `ce_dataschema` URL (`.../trade.v1.json` → `trade.v1`).
fn schema_from_header(url: &str) -> Option<&'static str> {
    let file = url.rsplit('/').next()?.strip_suffix(".json")?;
    SCHEMAS.iter().map(|s| s.name).find(|n| *n == file)
}

fn decode_key(bytes: &[u8]) -> Decoded {
    match std::str::from_utf8(bytes) {
        Ok(s) => Decoded::Text(s.to_owned()),
        Err(_) => Decoded::Base64(BASE64.encode(bytes)),
    }
}

/// Decode one record. `json` is the parsed value, when the caller already parsed it.
fn record(m: &BorrowedMessage<'_>, topic: &str, json: Option<Value>) -> Record {
    let (timestamp, timestamp_type) = match m.timestamp() {
        Timestamp::NotAvailable => (None, None),
        Timestamp::CreateTime(t) => (Some(t), Some("create")),
        Timestamp::LogAppendTime(t) => (Some(t), Some("log-append")),
    };
    let headers: Vec<HeaderView> = m
        .headers()
        .map(|h| {
            h.iter()
                .map(|h| HeaderView {
                    key: h.key.to_owned(),
                    value: h.value.map(|v| String::from_utf8_lossy(v).into_owned()),
                })
                .collect()
        })
        .unwrap_or_default();
    let schema = headers
        .iter()
        .find(|h| h.key == "ce_dataschema")
        .and_then(|h| h.value.as_deref())
        .and_then(schema_from_header)
        .or_else(|| topics::schema_of(topic));
    let payload = m.payload();
    let value_bytes = payload.map_or(0, <[u8]>::len);
    let truncated = value_bytes > MAX_VALUE_BYTES;
    let json = json.or_else(|| {
        payload
            .filter(|_| !truncated)
            .and_then(|p| serde_json::from_slice::<Value>(p).ok())
    });
    let schema_error = match (&json, schema) {
        (Some(v), Some(s)) => validators()
            .get(s)
            .and_then(|val| schemas::check(val, v).err())
            .map(|e| e.chars().take(500).collect()),
        // A value that isn't JSON can't match a JSON Schema (a poison record).
        (None, Some(_)) if payload.is_some() => Some("not JSON".to_owned()),
        _ => None,
    };
    let value = match (json, payload) {
        (Some(v), _) => Some(Decoded::Json(v)),
        (None, None) => None,
        (None, Some(p)) => {
            let p = &p[..p.len().min(MAX_VALUE_BYTES)];
            Some(match std::str::from_utf8(p) {
                Ok(s) => Decoded::Text(s.to_owned()),
                Err(_) if truncated => Decoded::Text(String::from_utf8_lossy(p).into_owned()),
                Err(_) => Decoded::Base64(BASE64.encode(p)),
            })
        }
    };
    Record {
        partition: m.partition(),
        offset: m.offset(),
        timestamp,
        timestamp_type,
        key: m.key().map(decode_key),
        value,
        value_bytes,
        truncated,
        headers,
        schema: schema.map(str::to_owned),
        schema_error,
    }
}

// ---------------------------------------------------------------- filter

/// The bounded content filter: a substring of the key or value, or
/// `/json/pointer=value` (equality on the decoded JSON value).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Filter {
    Substring(String),
    Pointer { pointer: String, value: String },
}

impl Filter {
    pub fn parse(s: Option<&str>) -> Option<Filter> {
        let s = s?.trim();
        if s.is_empty() {
            return None;
        }
        if s.starts_with('/')
            && let Some((pointer, value)) = s.split_once('=')
        {
            return Some(Filter::Pointer {
                pointer: pointer.to_owned(),
                value: value.to_owned(),
            });
        }
        Some(Filter::Substring(s.to_owned()))
    }

    fn needs_json(&self) -> bool {
        matches!(self, Filter::Pointer { .. })
    }

    fn matches(&self, key: Option<&[u8]>, value: Option<&[u8]>, json: Option<&Value>) -> bool {
        match self {
            Filter::Substring(s) => {
                let hit = |b: Option<&[u8]>| {
                    b.is_some_and(|b| b.windows(s.len().max(1)).any(|w| w == s.as_bytes()))
                };
                hit(key) || hit(value)
            }
            Filter::Pointer { pointer, value } => match json.and_then(|j| j.pointer(pointer)) {
                Some(Value::String(v)) => v == value,
                Some(Value::Null) | None => false,
                // Numbers and booleans: compare as JSON (`/price=10.5`).
                Some(other) => serde_json::from_str::<Value>(value).is_ok_and(|v| v == *other),
            },
        }
    }
}

// ---------------------------------------------------------------- consumers

/// An assign-only consumer of the BFF's identity, with small fetch buffers: the
/// pod is small, and a browse reads at most 10k records.
pub fn consumer(env: &KafkaEnv, read_committed: bool) -> Result<BaseConsumer> {
    env.consumer(None, read_committed)?
        .set("enable.partition.eof", "true")
        .set("fetch.wait.max.ms", "100")
        .set("fetch.max.bytes", "2097152")
        .set("max.partition.fetch.bytes", "524288")
        .set("queued.max.messages.kbytes", "4096")
        .create()
        .context("creating a Kafka consumer")
}

/// `committed` (★ for the lab's transactional producers) or `uncommitted`.
pub fn read_committed(isolation: Option<&str>) -> Result<bool, String> {
    match isolation.unwrap_or("committed") {
        "committed" | "read_committed" => Ok(true),
        "uncommitted" | "read_uncommitted" => Ok(false),
        other => Err(format!(
            "isolation must be committed or uncommitted, not {other}"
        )),
    }
}

/// A timestamp as epoch milliseconds: an integer, or RFC 3339.
pub fn parse_timestamp(s: &str) -> Result<i64, String> {
    if let Ok(ms) = s.parse::<i64>() {
        return Ok(ms);
    }
    chrono::DateTime::parse_from_rfc3339(s)
        .map(|t| t.timestamp_millis())
        .map_err(|e| format!("timestamp {s}: {e} (epoch ms or RFC 3339)"))
}

// ---------------------------------------------------------------- browse

#[derive(Debug, Default, Deserialize)]
pub struct BrowseQuery {
    pub partition: Option<i32>,
    /// Read forward from this offset (needs `partition`).
    pub offset: Option<i64>,
    /// Read forward from the first record at or after this time (each partition).
    pub timestamp: Option<String>,
    /// Records with this key: only its partition (murmur2), newest window first.
    pub key: Option<String>,
    pub filter: Option<String>,
    pub limit: Option<usize>,
    /// Records to read at most (≤ 10k).
    pub scan: Option<usize>,
    pub isolation: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct RangeView {
    pub partition: i32,
    pub log_start: i64,
    pub log_end: i64,
    /// Where reading started.
    pub start: i64,
    /// The offset after the last record read (`start` when nothing was read).
    pub next: i64,
    /// True when the end of the partition (as of the request) was reached.
    pub done: bool,
    /// Reading stopped early: `limit` matches found (forward reads).
    #[serde(skip)]
    full: bool,
}

#[derive(Debug, Serialize)]
pub struct Browse {
    pub topic: String,
    /// `newest`, `offset` or `timestamp`.
    pub mode: &'static str,
    pub partitions: i32,
    /// The partition `key` lands on: murmur2(key) mod partitions, as Java producers pick it.
    pub key_partition: Option<i32>,
    pub key: Option<String>,
    pub filter: Option<String>,
    pub read_committed: bool,
    pub limit: usize,
    pub scan_limit: usize,
    pub scanned: usize,
    /// The scan budget or the deadline ended the read before every partition did.
    pub incomplete: bool,
    pub ranges: Vec<RangeView>,
    pub records: Vec<Record>,
}

pub enum BrowseError {
    BadRequest(String),
    Upstream(anyhow::Error),
}

impl From<anyhow::Error> for BrowseError {
    fn from(e: anyhow::Error) -> Self {
        BrowseError::Upstream(e)
    }
}

impl From<rdkafka::error::KafkaError> for BrowseError {
    fn from(e: rdkafka::error::KafkaError) -> Self {
        BrowseError::Upstream(e.into())
    }
}

struct Plan {
    mode: &'static str,
    newest: bool,
    partitions: Vec<i32>,
    key: Option<Vec<u8>>,
    key_partition: Option<i32>,
    filter: Option<Filter>,
    limit: usize,
    scan: usize,
    read_committed: bool,
    timestamp: Option<i64>,
}

fn plan(q: &BrowseQuery, n: i32) -> Result<Plan, BrowseError> {
    let bad = |m: String| BrowseError::BadRequest(m);
    let limit = q.limit.unwrap_or(DEFAULT_LIMIT);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(bad(format!("limit must be 1..={MAX_LIMIT}")));
    }
    let scan = q.scan.unwrap_or(MAX_SCAN);
    if !(1..=MAX_SCAN).contains(&scan) {
        return Err(bad(format!("scan must be 1..={MAX_SCAN}")));
    }
    let read_committed = read_committed(q.isolation.as_deref()).map_err(bad)?;
    let timestamp = q
        .timestamp
        .as_deref()
        .map(parse_timestamp)
        .transpose()
        .map_err(bad)?;
    if q.offset.is_some() && timestamp.is_some() {
        return Err(bad("give offset or timestamp, not both".into()));
    }
    let key = q
        .key
        .as_ref()
        .filter(|k| !k.is_empty())
        .map(|k| k.as_bytes().to_vec());
    let key_partition = key.as_ref().map(|k| partition_for_key(k, n));
    let partitions = match (key_partition, q.partition) {
        (Some(kp), Some(p)) if p != kp => {
            return Err(bad(format!(
                "key {} lands on partition {kp} (murmur2 mod {n}), not {p}",
                q.key.as_deref().unwrap_or_default()
            )));
        }
        (Some(kp), _) => vec![kp],
        (None, Some(p)) if !(0..n).contains(&p) => {
            return Err(bad(format!("partition {p} does not exist (0..{n})")));
        }
        (None, Some(p)) => vec![p],
        (None, None) => (0..n).collect(),
    };
    if q.offset.is_some() && partitions.len() != 1 {
        return Err(bad("offset needs a partition (or a key)".into()));
    }
    let (mode, newest) = match (q.offset, timestamp) {
        (Some(_), _) => ("offset", false),
        (_, Some(_)) => ("timestamp", false),
        _ => ("newest", true),
    };
    Ok(Plan {
        mode,
        newest,
        partitions,
        key,
        key_partition,
        filter: Filter::parse(q.filter.as_deref()),
        limit,
        scan,
        read_committed,
        timestamp,
    })
}

/// Read records of `topic` (which has `n` partitions) as `q` asks.
pub fn browse(env: &KafkaEnv, topic: &str, n: i32, q: &BrowseQuery) -> Result<Browse, BrowseError> {
    let p = plan(q, n)?;
    let c = consumer(env, p.read_committed)?;
    let mut ranges: Vec<RangeView> = Vec::new();
    for &part in &p.partitions {
        let (lo, hi) = c
            .fetch_watermarks(topic, part, TIMEOUT)
            .with_context(|| format!("watermarks of {topic}/{part}"))?;
        ranges.push(RangeView {
            partition: part,
            log_start: lo,
            log_end: hi,
            start: lo,
            next: lo,
            done: false,
            full: false,
        });
    }
    // Where each partition starts.
    let predicate = p.key.is_some() || p.filter.is_some();
    if let Some(offset) = q.offset {
        let r = &mut ranges[0];
        r.start = offset.clamp(r.log_start, r.log_end);
    } else if let Some(ts) = p.timestamp {
        let mut tpl = TopicPartitionList::new();
        for r in &ranges {
            tpl.add_partition_offset(topic, r.partition, Offset::Offset(ts))?;
        }
        let found = c
            .offsets_for_times(tpl, TIMEOUT)
            .context("ListOffsets by timestamp")?;
        for r in &mut ranges {
            r.start = match found.find_partition(topic, r.partition).map(|e| e.offset()) {
                Some(Offset::Offset(o)) => o.clamp(r.log_start, r.log_end),
                // No record at or after the timestamp.
                _ => r.log_end,
            };
        }
    } else {
        let window = if predicate {
            (p.scan / ranges.len().max(1)).max(1)
        } else {
            p.limit
        } as i64;
        for r in &mut ranges {
            r.start = (r.log_end - window).max(r.log_start);
        }
    }
    let mut tpl = TopicPartitionList::new();
    for r in &mut ranges {
        r.next = r.start;
        if r.start >= r.log_end {
            r.done = true;
        } else {
            tpl.add_partition_offset(topic, r.partition, Offset::Offset(r.start))?;
        }
    }

    let mut matches: HashMap<i32, VecDeque<Record>> = HashMap::new();
    let mut scanned = 0usize;
    let deadline = Instant::now() + DEADLINE;
    if tpl.count() > 0 {
        c.assign(&tpl)?;
    }
    while ranges.iter().any(|r| !r.done && !r.full) && scanned < p.scan && Instant::now() < deadline
    {
        let m = match c.poll(Duration::from_millis(200)) {
            None => continue,
            Some(Err(KafkaError::PartitionEOF(part))) => {
                if let Some(r) = ranges.iter_mut().find(|r| r.partition == part) {
                    r.done = true;
                }
                continue;
            }
            Some(Err(e)) => {
                return Err(BrowseError::Upstream(anyhow::anyhow!(
                    "reading {topic}: {e}"
                )));
            }
            Some(Ok(m)) => m,
        };
        let Some(r) = ranges.iter_mut().find(|r| r.partition == m.partition()) else {
            continue;
        };
        if r.done || r.full {
            continue;
        }
        if m.offset() >= r.log_end {
            r.done = true;
            continue;
        }
        scanned += 1;
        r.next = m.offset() + 1;
        if r.next >= r.log_end {
            r.done = true;
        }
        if p.key.as_deref().is_some_and(|k| m.key() != Some(k)) {
            continue;
        }
        let json = match &p.filter {
            Some(f) if f.needs_json() => m
                .payload()
                .and_then(|v| serde_json::from_slice::<Value>(v).ok()),
            _ => None,
        };
        if p.filter
            .as_ref()
            .is_some_and(|f| !f.matches(m.key(), m.payload(), json.as_ref()))
        {
            continue;
        }
        let kept = matches.entry(m.partition()).or_default();
        kept.push_back(record(&m, topic, json));
        if p.newest {
            if kept.len() > p.limit {
                kept.pop_front();
            }
        } else if kept.len() >= p.limit {
            r.full = true;
        }
    }
    let incomplete = ranges.iter().any(|r| !r.done && !r.full);
    let mut records: Vec<Record> = matches.into_values().flatten().collect();
    if p.partitions.len() == 1 {
        records.sort_by_key(|r| r.offset);
    } else {
        records.sort_by_key(|r| (r.timestamp.unwrap_or(i64::MIN), r.partition, r.offset));
    }
    if records.len() > p.limit {
        if p.newest {
            records.drain(..records.len() - p.limit);
        } else {
            records.truncate(p.limit);
        }
    }
    Ok(Browse {
        topic: topic.to_owned(),
        mode: p.mode,
        partitions: n,
        key_partition: p.key_partition,
        key: q.key.clone().filter(|k| !k.is_empty()),
        filter: q.filter.clone().filter(|f| !f.trim().is_empty()),
        read_committed: p.read_committed,
        limit: p.limit,
        scan_limit: p.scan,
        scanned,
        incomplete,
        ranges,
        records,
    })
}

// ---------------------------------------------------------------- tail

#[derive(Debug, Default, Deserialize)]
pub struct TailQuery {
    /// One partition; default all.
    pub partition: Option<i32>,
    /// Start this many records before the end of each partition (default 0: new records only).
    pub back: Option<i64>,
    pub filter: Option<String>,
    /// Close the stream after this many seconds (≤ 900, the default).
    pub seconds: Option<u64>,
    pub isolation: Option<String>,
}

/// The partitions and start offsets of a tail, or why it couldn't start.
pub type TailStart = Result<Vec<(i32, i64)>, String>;

/// What a tail's reader thread and its SSE stream share.
#[derive(Default)]
pub struct TailShared {
    pub buffer: Mutex<VecDeque<Record>>,
    /// Records dropped because the buffer was full (the browser fell behind).
    pub dropped: AtomicU64,
    pub received: AtomicU64,
    pub stop: AtomicBool,
    /// Set once: the partitions and start offsets, or an error.
    pub started: Mutex<Option<TailStart>>,
}

impl TailShared {
    fn push(&self, r: Record) {
        let mut b = self.buffer.lock().unwrap();
        if b.len() >= TAIL_BUFFER {
            b.pop_front();
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
        b.push_back(r);
        self.received.fetch_add(1, Ordering::Relaxed);
    }

    pub fn drain(&self) -> Vec<Record> {
        self.buffer.lock().unwrap().drain(..).collect()
    }
}

/// Start a tail's reader thread: it runs until `shared.stop`.
pub fn spawn_tail(
    env: Arc<KafkaEnv>,
    topic: String,
    partitions: Vec<i32>,
    back: i64,
    filter: Option<Filter>,
    read_committed: bool,
    shared: Arc<TailShared>,
) {
    std::thread::Builder::new()
        .name("tail".into())
        .spawn(move || {
            if let Err(e) = tail(
                &env,
                &topic,
                &partitions,
                back,
                filter,
                read_committed,
                &shared,
            ) {
                let msg = format!("{e:#}");
                tracing::warn!(topic, error = msg, "tail");
                let mut s = shared.started.lock().unwrap();
                if s.is_none() {
                    *s = Some(Err(msg));
                }
            }
        })
        .expect("spawning a tail thread");
}

fn tail(
    env: &KafkaEnv,
    topic: &str,
    partitions: &[i32],
    back: i64,
    filter: Option<Filter>,
    read_committed: bool,
    shared: &TailShared,
) -> Result<()> {
    let c = consumer(env, read_committed)?;
    let mut tpl = TopicPartitionList::new();
    let mut starts = Vec::new();
    for &p in partitions {
        let (lo, hi) = c.fetch_watermarks(topic, p, TIMEOUT)?;
        let start = (hi - back).max(lo);
        tpl.add_partition_offset(topic, p, Offset::Offset(start))?;
        starts.push((p, start));
    }
    c.assign(&tpl)?;
    *shared.started.lock().unwrap() = Some(Ok(starts));
    while !shared.stop.load(Ordering::Relaxed) {
        match c.poll(Duration::from_millis(200)) {
            None | Some(Err(KafkaError::PartitionEOF(_))) => {}
            Some(Err(e)) => tracing::warn!(topic, error = %e, "tail poll"),
            Some(Ok(m)) => {
                let json = match &filter {
                    Some(f) if f.needs_json() => m
                        .payload()
                        .and_then(|v| serde_json::from_slice::<Value>(v).ok()),
                    _ => None,
                };
                if filter
                    .as_ref()
                    .is_none_or(|f| f.matches(m.key(), m.payload(), json.as_ref()))
                {
                    shared.push(record(&m, topic, json));
                }
            }
        }
    }
    Ok(())
}

/// Open tails per user (DESIGN §5: ★ 3), so one browser can't hold many consumers.
pub struct TailLimits {
    max: usize,
    open: Mutex<HashMap<String, usize>>,
}

/// Releases a user's tail slot and stops its reader when the SSE stream is dropped.
pub struct TailGuard {
    limits: Arc<TailLimits>,
    user: String,
    pub shared: Arc<TailShared>,
}

impl Drop for TailGuard {
    fn drop(&mut self) {
        self.shared.stop.store(true, Ordering::Relaxed);
        let mut open = self.limits.open.lock().unwrap();
        if let Some(n) = open.get_mut(&self.user) {
            *n -= 1;
            if *n == 0 {
                open.remove(&self.user);
            }
        }
    }
}

impl TailLimits {
    pub fn new(max: usize) -> Arc<Self> {
        Arc::new(Self {
            max,
            open: Mutex::new(HashMap::new()),
        })
    }

    pub fn max(&self) -> usize {
        self.max
    }

    /// A slot for `user`, or `None` when they already hold `max` tails.
    pub fn acquire(self: &Arc<Self>, user: &str) -> Option<TailGuard> {
        let mut open = self.open.lock().unwrap();
        let n = open.entry(user.to_owned()).or_default();
        if *n >= self.max {
            return None;
        }
        *n += 1;
        Some(TailGuard {
            limits: self.clone(),
            user: user.to_owned(),
            shared: Arc::new(TailShared::default()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_match_substrings_and_json_pointers() {
        let v: Value = serde_json::json!({"security_id": "EX123", "price": 10.5, "side": null});
        let raw = serde_json::to_vec(&v).unwrap();
        let f = |s: &str| Filter::parse(Some(s)).unwrap();
        assert!(f("EX12").matches(None, Some(&raw), None));
        assert!(f("KEY").matches(Some(b"A-KEY"), None, None));
        assert!(!f("EX999").matches(Some(b"k"), Some(&raw), None));
        assert!(f("/security_id=EX123").matches(None, None, Some(&v)));
        assert!(f("/price=10.5").matches(None, None, Some(&v)));
        assert!(!f("/security_id=EX12").matches(None, None, Some(&v)));
        assert!(!f("/side=null").matches(None, None, Some(&v)));
        assert!(!f("/missing=x").matches(None, None, Some(&v)));
        // No '=': a substring, even with a leading slash.
        assert_eq!(f("/path"), Filter::Substring("/path".into()));
        assert_eq!(Filter::parse(Some("  ")), None);
    }

    #[test]
    fn plans_check_their_inputs() {
        let q = |f: fn(&mut BrowseQuery)| {
            let mut q = BrowseQuery::default();
            f(&mut q);
            plan(&q, 6)
        };
        let p = q(|_| {}).ok().unwrap();
        assert_eq!(
            (p.mode, p.partitions.len(), p.limit),
            ("newest", 6, DEFAULT_LIMIT)
        );
        // A key reads only its murmur2 partition, the one a Java producer picks.
        let p = q(|q| q.key = Some("EXGQ2H7Z1K9M4".into())).ok().unwrap();
        assert_eq!(p.partitions, vec![partition_for_key(b"EXGQ2H7Z1K9M4", 6)]);
        let wrong = (partition_for_key(b"EXGQ2H7Z1K9M4", 6) + 1) % 6;
        assert!(
            q(|q| {
                q.key = Some("EXGQ2H7Z1K9M4".into());
                q.partition = Some((partition_for_key(b"EXGQ2H7Z1K9M4", 6) + 1) % 6);
            })
            .is_err(),
            "partition {wrong} contradicts the key"
        );
        assert!(
            q(|q| q.offset = Some(5)).is_err(),
            "offset without a partition"
        );
        assert!(q(|q| q.partition = Some(6)).is_err());
        assert!(q(|q| q.limit = Some(MAX_LIMIT + 1)).is_err());
        assert!(q(|q| q.scan = Some(MAX_SCAN + 1)).is_err());
        assert!(q(|q| q.isolation = Some("dirty".into())).is_err());
        let p = q(|q| q.timestamp = Some("2026-12-20T12:00:00Z".into()))
            .ok()
            .unwrap();
        assert_eq!(
            (p.mode, p.timestamp),
            ("timestamp", Some(1_797_768_000_000))
        );
    }

    #[test]
    fn dataschema_header_names_the_schema() {
        assert_eq!(
            schema_from_header(&format!(
                "{}/quote.v1.json",
                ex11_common::cloudevents::SCHEMA_BASE
            )),
            Some("quote.v1")
        );
        assert_eq!(
            schema_from_header("https://example.com/other.v9.json"),
            None
        );
    }
}
