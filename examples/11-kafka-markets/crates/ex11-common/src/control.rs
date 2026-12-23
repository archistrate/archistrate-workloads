//! The lab's control plane (DESIGN §6, D55): desired state on the compacted
//! `ex11.lab.control.v1` (spec), observed state on the compacted
//! `ex11.lab.state.v1` (status), as in Kubernetes.
//!
//! Control keys: `<component>` (its spec) and `<component>/run/<run-id>` (a
//! bounded run). State keys: `<component>/<instance>` (status),
//! `<component>/<instance>/day` (the day record a restart replays from) and
//! `<component>/run/<run-id>` (run progress).

use rdkafka::message::Headers;
use serde::{Deserialize, Serialize};

use crate::kafka::Acks;

/// A tombstone on a spec key resets the component to its Git defaults. It has no
/// value to carry `generation`, so the writer puts it in this header (decimal),
/// and the reset is reported like any other generation (K.3b).
pub const GENERATION_HEADER: &str = "ex11_generation";

/// The generation in a record's [`GENERATION_HEADER`], if any.
pub fn header_generation<H: Headers>(headers: Option<&H>) -> Option<u64> {
    headers?
        .iter()
        .find(|h| h.key == GENERATION_HEADER)
        .and_then(|h| std::str::from_utf8(h.value?).ok()?.parse().ok())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ControlKind {
    Spec,
    Run,
}

/// The value of a control record. `spec` is the component's spec or a run spec.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ControlRecord {
    pub component: String,
    pub kind: ControlKind,
    /// Increases with every write of the key; status reports `observed_generation`.
    pub generation: u64,
    pub updated_at: String,
    pub updated_by: String,
    pub spec: serde_json::Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Delivery {
    AtMostOnce,
    AtLeastOnce,
    Idempotent,
    Transactional,
}

impl Delivery {
    /// The acks this mode implies (DESIGN §3.1 "Delivery modes and checkpoints").
    pub fn acks(self) -> Acks {
        match self {
            Delivery::AtMostOnce => Acks::Zero,
            _ => Acks::All,
        }
    }

    pub fn idempotent(self) -> bool {
        matches!(self, Delivery::Idempotent | Delivery::Transactional)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Partitioner {
    #[serde(rename = "murmur2_random")]
    Murmur2Random,
    #[serde(rename = "sector")]
    Sector,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum KeyMode {
    /// key = `security_id` (★).
    #[serde(rename = "security_id")]
    SecurityId,
    /// Null keys: the producer's sticky partitioner spreads a security over every partition.
    #[serde(rename = "none")]
    None,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SkewMode {
    None,
    HotKey,
    Sector,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Skew {
    pub mode: SkewMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hot_share: Option<f64>,
}

/// `market-sim`'s spec. Every field is optional: a missing field means the Git
/// default (`crates/market-sim/config/default.toml`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct MarketSimSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub universe: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speed: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<Delivery>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acks: Option<Acks>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linger_ms: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partitioner: Option<Partitioner>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_mode: Option<KeyMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skew: Option<Skew>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late_max_s: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ooo_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poison_pct: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trade_share: Option<f64>,
}

/// A consumer group's protocol: `classic` (★) or KIP-848's `consumer`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GroupProtocol {
    #[default]
    Classic,
    Consumer,
}

impl GroupProtocol {
    pub fn as_str(self) -> &'static str {
        match self {
            GroupProtocol::Classic => "classic",
            GroupProtocol::Consumer => "consumer",
        }
    }
}

/// The client-side assignor of the classic protocol (the consumer protocol assigns on the broker).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Assignor {
    #[default]
    #[serde(rename = "cooperative-sticky")]
    CooperativeSticky,
    #[serde(rename = "range")]
    Range,
    #[serde(rename = "roundrobin")]
    RoundRobin,
}

impl Assignor {
    /// librdkafka's `partition.assignment.strategy` value.
    pub fn as_str(self) -> &'static str {
        match self {
            Assignor::CooperativeSticky => "cooperative-sticky",
            Assignor::Range => "range",
            Assignor::RoundRobin => "roundrobin",
        }
    }
}

/// lake-sink's spec (DESIGN §5.1, §7.1). A missing field means the Git default ([`LakeSinkKnobs::default`]).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LakeSinkSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_records: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotate_s: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upload_delay_ms: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upload_queue: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quotes: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_protocol: Option<GroupProtocol>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignor: Option<Assignor>,
}

/// lake-sink's effective settings: the Git defaults with the spec applied.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LakeSinkKnobs {
    /// `false` pauses every assigned partition; the sink stays in its group.
    pub running: bool,
    /// A batch closes at the first record whose offset reaches `first + max_records`.
    pub max_records: u32,
    /// ... or whose record timestamp crosses a `rotate_s` boundary (record time, never wall clock).
    pub rotate_s: u32,
    /// A sleep before each upload: a slow sink (experiment B4).
    pub upload_delay_ms: u32,
    /// Closed batches waiting for upload; when full, the sink pauses its partitions.
    pub upload_queue: u32,
    /// Also sink quotes (trades always).
    pub quotes: bool,
    pub group_protocol: GroupProtocol,
    pub assignor: Assignor,
}

impl Default for LakeSinkKnobs {
    fn default() -> Self {
        Self {
            running: true,
            max_records: 50_000,
            rotate_s: 300,
            upload_delay_ms: 0,
            upload_queue: 4,
            quotes: false,
            group_protocol: GroupProtocol::Classic,
            assignor: Assignor::CooperativeSticky,
        }
    }
}

fn in_range(name: &str, v: u32, min: u32, max: u32) -> Result<u32, String> {
    if (min..=max).contains(&v) {
        Ok(v)
    } else {
        Err(format!("{name} must be in {min}..={max} (got {v})"))
    }
}

impl LakeSinkKnobs {
    /// The spec applied to these settings; the ranges are `control.v1.json`'s.
    pub fn apply(&self, s: &LakeSinkSpec) -> Result<Self, String> {
        Ok(Self {
            running: s.running.unwrap_or(self.running),
            max_records: in_range(
                "max_records",
                s.max_records.unwrap_or(self.max_records),
                100,
                100_000,
            )?,
            rotate_s: in_range("rotate_s", s.rotate_s.unwrap_or(self.rotate_s), 10, 3600)?,
            upload_delay_ms: in_range(
                "upload_delay_ms",
                s.upload_delay_ms.unwrap_or(self.upload_delay_ms),
                0,
                60_000,
            )?,
            upload_queue: in_range(
                "upload_queue",
                s.upload_queue.unwrap_or(self.upload_queue),
                1,
                16,
            )?,
            quotes: s.quotes.unwrap_or(self.quotes),
            group_protocol: s.group_protocol.unwrap_or(self.group_protocol),
            assignor: s.assignor.unwrap_or(self.assignor),
        })
    }
}

/// ch-sink's spec (DESIGN §5.1, §7.6). A missing field means the Git default ([`ChSinkKnobs::default`]).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ChSinkSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_records: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotate_s: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub insert_delay_ms: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub insert_queue: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_protocol: Option<GroupProtocol>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignor: Option<Assignor>,
}

/// ch-sink's effective settings. The batches close by the same rules as
/// lake-sink's ([`LakeSinkKnobs`]), only sooner: a table should follow the stream
/// within seconds, and ClickHouse merges small parts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChSinkKnobs {
    pub running: bool,
    pub max_records: u32,
    pub rotate_s: u32,
    /// A sleep before each INSERT: a slow database.
    pub insert_delay_ms: u32,
    /// Closed batches waiting for their INSERT; when full, the sink pauses its partitions.
    pub insert_queue: u32,
    pub group_protocol: GroupProtocol,
    pub assignor: Assignor,
}

impl Default for ChSinkKnobs {
    fn default() -> Self {
        Self {
            running: true,
            max_records: 10_000,
            rotate_s: 5,
            insert_delay_ms: 0,
            // Every partition closes a batch at the same boundary: room for two rounds of six.
            insert_queue: 12,
            group_protocol: GroupProtocol::Classic,
            assignor: Assignor::CooperativeSticky,
        }
    }
}

impl ChSinkKnobs {
    /// The spec applied to these settings; the ranges are `control.v1.json`'s.
    pub fn apply(&self, s: &ChSinkSpec) -> Result<Self, String> {
        let or = |v: Option<u32>, current: u32| v.unwrap_or(current);
        Ok(Self {
            running: s.running.unwrap_or(self.running),
            max_records: in_range(
                "max_records",
                or(s.max_records, self.max_records),
                100,
                100_000,
            )?,
            rotate_s: in_range("rotate_s", or(s.rotate_s, self.rotate_s), 1, 3600)?,
            insert_delay_ms: in_range(
                "insert_delay_ms",
                or(s.insert_delay_ms, self.insert_delay_ms),
                0,
                60_000,
            )?,
            insert_queue: in_range("insert_queue", or(s.insert_queue, self.insert_queue), 1, 16)?,
            group_protocol: s.group_protocol.unwrap_or(self.group_protocol),
            assignor: s.assignor.unwrap_or(self.assignor),
        })
    }
}

/// market-auditor's spec (DESIGN §5.1, §7.2).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AuditorSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running: Option<bool>,
    /// A new value (the Lab's button writes the time) rebuilds the view from the
    /// start of the simulated day.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_view: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AuditorKnobs {
    pub running: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_view: Option<String>,
}

impl Default for AuditorKnobs {
    fn default() -> Self {
        Self {
            running: true,
            reset_view: None,
        }
    }
}

impl AuditorKnobs {
    pub fn apply(&self, s: &AuditorSpec) -> Result<Self, String> {
        Ok(Self {
            running: s.running.unwrap_or(self.running),
            reset_view: s.reset_view.clone().or_else(|| self.reset_view.clone()),
        })
    }
}

/// Where a Spark query without a checkpoint starts reading Kafka.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StartingOffsets {
    #[default]
    Earliest,
    Latest,
}

impl StartingOffsets {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Earliest => "earliest",
            Self::Latest => "latest",
        }
    }
}

/// The Spark bars stream's spec (K.5a, DESIGN §5.1, §7.3). The console creates the
/// `SparkApplication` from it, so every field applies at the next start.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SparkBarsSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_offsets_per_trigger: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_s: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watermark_s: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub starting_offsets: Option<StartingOffsets>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub starting_timestamp: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spread: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote_lookback_s: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SparkBarsKnobs {
    pub max_offsets_per_trigger: u32,
    pub trigger_s: u32,
    /// Simulated seconds.
    pub watermark_s: u32,
    pub starting_offsets: StartingOffsets,
    /// Instead of `starting_offsets`: the first record at or after this record timestamp (experiment R1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub starting_timestamp: Option<String>,
    /// The checkpoint directory name under `checkpoints/<query>/`.
    pub checkpoint: String,
    /// Run the spread query (trades as-of quotes) next to the bars.
    pub spread: bool,
    /// The oldest quote a trade is compared with, simulated seconds.
    pub quote_lookback_s: u32,
}

impl Default for SparkBarsKnobs {
    fn default() -> Self {
        Self {
            max_offsets_per_trigger: 20_000,
            trigger_s: 10,
            watermark_s: 120,
            starting_offsets: StartingOffsets::Earliest,
            starting_timestamp: None,
            checkpoint: "main".into(),
            spread: true,
            quote_lookback_s: 120,
        }
    }
}

/// `^[a-z0-9][a-z0-9-]{0,31}$`: a path segment that can't leave `checkpoints/<query>/`.
pub fn checkpoint_name_ok(name: &str) -> bool {
    let b = name.as_bytes();
    (1..=32).contains(&b.len())
        && (b[0].is_ascii_lowercase() || b[0].is_ascii_digit())
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
}

impl SparkBarsKnobs {
    /// The spec applied to these settings; the ranges are `control.v1.json`'s.
    pub fn apply(&self, s: &SparkBarsSpec) -> Result<Self, String> {
        let checkpoint = s
            .checkpoint
            .clone()
            .unwrap_or_else(|| self.checkpoint.clone());
        if !checkpoint_name_ok(&checkpoint) {
            return Err(format!(
                "checkpoint must match ^[a-z0-9][a-z0-9-]{{0,31}}$ (got {checkpoint:?})"
            ));
        }
        let starting_timestamp = s
            .starting_timestamp
            .clone()
            .or_else(|| self.starting_timestamp.clone());
        if let Some(t) = &starting_timestamp
            && chrono::DateTime::parse_from_rfc3339(t).is_err()
        {
            return Err(format!("starting_timestamp must be RFC 3339 (got {t:?})"));
        }
        Ok(Self {
            max_offsets_per_trigger: in_range(
                "max_offsets_per_trigger",
                s.max_offsets_per_trigger
                    .unwrap_or(self.max_offsets_per_trigger),
                100,
                1_000_000,
            )?,
            trigger_s: in_range("trigger_s", s.trigger_s.unwrap_or(self.trigger_s), 1, 300)?,
            watermark_s: in_range(
                "watermark_s",
                s.watermark_s.unwrap_or(self.watermark_s),
                0,
                3600,
            )?,
            starting_offsets: s.starting_offsets.unwrap_or(self.starting_offsets),
            starting_timestamp,
            checkpoint,
            spread: s.spread.unwrap_or(self.spread),
            quote_lookback_s: in_range(
                "quote_lookback_s",
                s.quote_lookback_s.unwrap_or(self.quote_lookback_s),
                10,
                600,
            )?,
        })
    }
}

/// What the Lab asks of one lab consumer (DESIGN §7.5). Pause is not stop.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConsumerState {
    /// Not in any group (★: every instance starts stopped). From running or
    /// paused: commit, then `close()`, so the member leaves and its partitions move at once.
    #[default]
    Stopped,
    Running,
    /// `pause()` every assigned partition and keep polling: the member keeps its
    /// partitions (no rebalance) and its lag grows.
    Paused,
    /// The worker process exits 137 without leaving the group or committing. Back
    /// up, the instance stays out of the group until the spec changes again.
    Crashed,
}

impl ConsumerState {
    pub fn as_str(self) -> &'static str {
        match self {
            ConsumerState::Stopped => "stopped",
            ConsumerState::Running => "running",
            ConsumerState::Paused => "paused",
            ConsumerState::Crashed => "crashed",
        }
    }
}

/// When a lab consumer commits (DESIGN §7.5).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CommitStrategy {
    /// librdkafka's auto-commit every `auto_commit_ms` of the offsets stored after
    /// processing (★): a crash reprocesses up to one interval.
    #[default]
    Auto,
    /// Commit a batch before processing it: at-most-once (a crash loses the rest of the batch).
    Before,
    /// Commit a batch after processing it: at-least-once (a crash reprocesses the batch).
    After,
    /// Consume-transform-produce into `<topic>.out` with the offsets in the
    /// transaction: exactly-once for `read_committed` readers of the output.
    Transactional,
}

/// A lab consumer's spec. Key `lab-consumer` holds the settings shared by every
/// instance, key `lab-consumer/<n>` one instance's overrides; a missing field
/// means the shared value, then the Git default ([`LabConsumerKnobs::default`]).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LabConsumerSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<ConsumerState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub processing_delay_ms: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<CommitStrategy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_commit_ms: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_protocol: Option<GroupProtocol>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignor: Option<Assignor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub static_membership: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_timeout_ms: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_poll_interval_ms: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_poll_records: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crash_after: Option<u64>,
}

impl LabConsumerSpec {
    /// `over` (an instance's overrides) on top of `self` (the shared spec).
    pub fn overlay(&self, over: &Self) -> Self {
        Self {
            state: over.state.or(self.state),
            topic: over.topic.clone().or_else(|| self.topic.clone()),
            group: over.group.clone().or_else(|| self.group.clone()),
            processing_delay_ms: over.processing_delay_ms.or(self.processing_delay_ms),
            commit: over.commit.or(self.commit),
            auto_commit_ms: over.auto_commit_ms.or(self.auto_commit_ms),
            group_protocol: over.group_protocol.or(self.group_protocol),
            assignor: over.assignor.or(self.assignor),
            static_membership: over.static_membership.or(self.static_membership),
            session_timeout_ms: over.session_timeout_ms.or(self.session_timeout_ms),
            max_poll_interval_ms: over.max_poll_interval_ms.or(self.max_poll_interval_ms),
            max_poll_records: over.max_poll_records.or(self.max_poll_records),
            crash_after: over.crash_after.or(self.crash_after),
        }
    }
}

/// The topics a lab consumer may read (its ACLs: prefixes `ex11.markets.`, `ex11.scratch.`).
pub fn lab_consumer_topic_ok(topic: &str) -> bool {
    let rest = topic
        .strip_prefix("ex11.markets.")
        .or_else(|| topic.strip_prefix(crate::topics::SCRATCH_PREFIX));
    rest.is_some_and(|r| {
        r.starts_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
            && r.chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || "._-".contains(c))
    })
}

/// The lab consumers' group prefix (their ACL); `ex11.lab-consumer.reader` is the control reader.
pub const LAB_CONSUMER_GROUP_PREFIX: &str = "ex11.lab-consumer";

/// A lab consumer's effective settings: the Git defaults, the shared spec, the instance's overrides.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LabConsumerKnobs {
    pub state: ConsumerState,
    pub topic: String,
    pub group: String,
    /// A sleep per record: a slow consumer. Past `max_poll_interval_ms` per batch, the member is kicked out.
    pub processing_delay_ms: u32,
    pub commit: CommitStrategy,
    /// `auto.commit.interval.ms` of `commit: auto`.
    pub auto_commit_ms: u32,
    pub group_protocol: GroupProtocol,
    /// The classic protocol's assignor (the consumer protocol assigns on the broker).
    pub assignor: Assignor,
    /// `group.instance.id` = the pod name: a member that returns within the session timeout keeps its partitions.
    pub static_membership: bool,
    /// Classic protocol only; the consumer protocol's is the broker's `group.consumer.session.timeout.ms`.
    pub session_timeout_ms: u32,
    pub max_poll_interval_ms: u32,
    /// Records processed between two polls; `None`: about 1 s of processing (experiment B7).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_poll_records: Option<u32>,
    /// Crash (exit 137) after this many records since the consumer joined: mid-batch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crash_after: Option<u64>,
}

impl Default for LabConsumerKnobs {
    fn default() -> Self {
        Self {
            state: ConsumerState::Stopped,
            topic: crate::topics::TRADES.to_owned(),
            group: format!("{LAB_CONSUMER_GROUP_PREFIX}.demo"),
            processing_delay_ms: 0,
            commit: CommitStrategy::Auto,
            auto_commit_ms: 5000,
            group_protocol: GroupProtocol::Classic,
            assignor: Assignor::CooperativeSticky,
            static_membership: false,
            session_timeout_ms: 45_000,
            max_poll_interval_ms: 300_000,
            max_poll_records: None,
            crash_after: None,
        }
    }
}

impl LabConsumerKnobs {
    /// The spec applied to these settings; the ranges are `control.v1.json`'s.
    pub fn apply(&self, s: &LabConsumerSpec) -> Result<Self, String> {
        let topic = s.topic.clone().unwrap_or_else(|| self.topic.clone());
        if !lab_consumer_topic_ok(&topic) {
            return Err(format!(
                "topic {topic} is not an ex11.markets.* or ex11.scratch.* topic"
            ));
        }
        let group = s.group.clone().unwrap_or_else(|| self.group.clone());
        let suffix_ok = group
            .strip_prefix(LAB_CONSUMER_GROUP_PREFIX)
            .and_then(|r| r.strip_prefix('.'))
            .is_some_and(|r| {
                r != "reader"
                    && r.starts_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
                    && r.chars()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || "._-".contains(c))
            });
        if !suffix_ok {
            return Err(format!(
                "group {group} must be {LAB_CONSUMER_GROUP_PREFIX}.<name> (not .reader)"
            ));
        }
        let k = Self {
            state: s.state.unwrap_or(self.state),
            topic,
            group,
            processing_delay_ms: in_range(
                "processing_delay_ms",
                s.processing_delay_ms.unwrap_or(self.processing_delay_ms),
                0,
                600_000,
            )?,
            commit: s.commit.unwrap_or(self.commit),
            auto_commit_ms: in_range(
                "auto_commit_ms",
                s.auto_commit_ms.unwrap_or(self.auto_commit_ms),
                100,
                60_000,
            )?,
            group_protocol: s.group_protocol.unwrap_or(self.group_protocol),
            assignor: s.assignor.unwrap_or(self.assignor),
            static_membership: s.static_membership.unwrap_or(self.static_membership),
            session_timeout_ms: in_range(
                "session_timeout_ms",
                s.session_timeout_ms.unwrap_or(self.session_timeout_ms),
                6000,
                300_000,
            )?,
            max_poll_interval_ms: in_range(
                "max_poll_interval_ms",
                s.max_poll_interval_ms.unwrap_or(self.max_poll_interval_ms),
                6000,
                3_600_000,
            )?,
            max_poll_records: s
                .max_poll_records
                .or(self.max_poll_records)
                .map(|n| in_range("max_poll_records", n, 1, 500))
                .transpose()?,
            crash_after: s.crash_after.or(self.crash_after),
        };
        if k.crash_after
            .is_some_and(|n| !(1..=10_000_000).contains(&n))
        {
            return Err("crash_after must be in 1..=10000000".into());
        }
        // librdkafka refuses the classic protocol's member when it would be kicked out before it is missed.
        if k.group_protocol == GroupProtocol::Classic
            && k.max_poll_interval_ms < k.session_timeout_ms
        {
            return Err(format!(
                "max_poll_interval_ms ({}) must be >= session_timeout_ms ({}) (librdkafka)",
                k.max_poll_interval_ms, k.session_timeout_ms
            ));
        }
        if k.commit == CommitStrategy::Transactional
            && (!k.topic.starts_with(crate::topics::SCRATCH_PREFIX) || k.topic.ends_with(".out"))
        {
            return Err(format!(
                "commit transactional writes to {}.out: the input must be an ex11.scratch.* topic (not an .out one)",
                k.topic
            ));
        }
        Ok(k)
    }

    /// Settings that need a new consumer (and so a rebalance) when they change.
    pub fn consumer_changes(&self, other: &Self) -> bool {
        (
            &self.topic,
            &self.group,
            self.commit,
            self.auto_commit_ms,
            self.group_protocol,
            self.assignor,
            self.static_membership,
            self.session_timeout_ms,
            self.max_poll_interval_ms,
        ) != (
            &other.topic,
            &other.group,
            other.commit,
            other.auto_commit_ms,
            other.group_protocol,
            other.assignor,
            other.static_membership,
            other.session_timeout_ms,
            other.max_poll_interval_ms,
        )
    }

    /// `<topic>.out`, the output of `commit: transactional`.
    pub fn output_topic(&self) -> String {
        format!("{}.out", self.topic)
    }
}

/// `max` or a wall-clock rate in events per second.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Pace {
    Max(MaxPace),
    Rate(f64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MaxPace {
    Max,
}

/// A bounded run: publish exactly `count` deterministic trades into `target`
/// (DESIGN §3.1 "Bounded runs").
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunSpec {
    pub count: u64,
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub universe: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pace: Option<Pace>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_mode: Option<KeyMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<Delivery>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acks: Option<Acks>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linger_ms: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partitioner: Option<Partitioner>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skew: Option<Skew>,
    /// `queue.buffering.max.kbytes` (default: librdkafka's 1 GiB).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub buffer_kb: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_full: Option<OnFull>,
}

/// What a run does with a record when the producer's buffer is full (experiment B3).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OnFull {
    /// Wait for room: the source slows down, nothing is lost.
    #[default]
    Block,
    /// Count the record and go on: the source keeps its pace.
    Drop,
}

/// The value of a state record.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StateRecord {
    pub component: String,
    pub instance: String,
    pub updated_at: String,
    #[serde(flatten)]
    pub body: StateBody,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum StateBody {
    Status(Status),
    Day(DayState),
    Run(RunState),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Phase {
    Starting,
    Running,
    /// Between sessions (no trades or quotes).
    Night,
    Stopped,
    /// A consumer that `pause()`d its partitions: still in its group, lag grows.
    Paused,
    /// A lab consumer that crashed as asked (exit 137) and stays out of its group (K.4b).
    Crashed,
    Done,
    Failed,
    Cancelled,
    Error,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SimPosition {
    pub sim_date: String,
    pub step: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sim_time: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Rates {
    pub events_per_s: f64,
    pub trades_per_s: f64,
    pub quotes_per_s: f64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Totals {
    pub trades: u64,
    pub quotes: u64,
    pub instruments: u64,
    pub poison: u64,
    pub delivery_errors: u64,
}

/// A component instance's observed state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Status {
    pub observed_generation: u64,
    pub phase: Phase,
    /// The effective spec: Git defaults plus the control record.
    pub effective: serde_json::Value,
    /// Hash of everything that determines the events; two runs are comparable when it matches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_hash: Option<String>,
    /// Where the simulation is now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<SimPosition>,
    /// The last step whose events are safe (delivery modes, DESIGN §3.1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<SimPosition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rates: Option<Rates>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub totals: Option<Totals>,
    /// Spec changes accepted but not applied yet (e.g. `universe` waits for the next day).
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub pending: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Consumers (K.4+): group, partitions, lag and counters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumer: Option<Box<ConsumerStatus>>,
    /// A one-shot action done at this generation (a lab consumer's crash): written
    /// before acting, so a restart never repeats it (DESIGN §6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crashed_generation: Option<u64>,
}

/// What a consumer reports next to its phase (lake-sink, market-auditor; K.4+).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ConsumerStatus {
    /// The consumer group; `None` for `assign`-only readers (the auditor).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    /// `classic/cooperative-sticky`, `consumer`, or `assign`.
    pub protocol: String,
    /// The partitions are paused: by the spec, or by backpressure.
    pub paused: bool,
    /// Paused because the upload queue is full (not by the spec).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub backpressure: bool,
    /// Σ lag over the assigned partitions (high watermark − committed, or − position for readers).
    pub lag: i64,
    pub partitions: Vec<PartitionStatus>,
    /// Component counters, e.g. `records`, `batches`, `objects`, `gaps`.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub totals: std::collections::BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PartitionStatus {
    pub topic: String,
    pub partition: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub high: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lag: Option<i64>,
    /// The open (not yet uploaded) batch: its first offset and record count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_first: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_records: Option<u64>,
}

/// What a restart needs to replay the current simulated day: its opening
/// prices and the generation parameters in force from each step on.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DayState {
    pub sim_date: String,
    pub seed: u64,
    pub universe: u32,
    pub open_px: Vec<f64>,
    pub segments: Vec<Segment>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Segment {
    pub from_step: u32,
    pub params: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunState {
    pub run_id: String,
    pub target: String,
    pub count: u64,
    /// Records handed to the producer.
    pub published: u64,
    /// Records acknowledged (or sent, for acks=0); a restart resumes here.
    pub delivered: u64,
    pub phase: Phase,
    pub started_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Records not sent because the buffer was full (`on_full: drop`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dropped: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer: Option<RunProducer>,
}

/// What a run's producer saw (`state.v1.json`; experiments B2, B3, B6, D1, O4).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RunProducer {
    pub seconds: f64,
    pub queue_full: u64,
    pub blocked_ms: u64,
    pub throttle_ms_max: u64,
    pub queue_ms_avg: f64,
    pub queue_ms_max: f64,
    pub rtt_ms_avg: f64,
    pub sent_bytes: u64,
    pub records_per_batch: f64,
    /// Requests that timed out, and connections lost: a broker failure as the producer saw it.
    #[serde(default)]
    pub request_timeouts: u64,
    #[serde(default)]
    pub disconnects: u64,
}

/// Control and state keys.
pub mod keys {
    pub fn spec(component: &str) -> String {
        component.to_owned()
    }
    /// One instance's overrides on the control topic: `<component>/<ordinal>` (`lab-consumer/3`).
    pub fn instance(component: &str, ordinal: u32) -> String {
        format!("{component}/{ordinal}")
    }
    /// `<component>/<ordinal>` → the ordinal.
    pub fn instance_ordinal(component: &str, key: &str) -> Option<u32> {
        let n = key.strip_prefix(component)?.strip_prefix('/')?;
        (!n.is_empty() && n.len() <= 3 && n.bytes().all(|b| b.is_ascii_digit()))
            .then(|| n.parse().ok())
            .flatten()
    }
    pub fn run(component: &str, run_id: &str) -> String {
        format!("{component}/run/{run_id}")
    }
    pub fn status(component: &str, instance: &str) -> String {
        format!("{component}/{instance}")
    }
    pub fn day(component: &str, instance: &str) -> String {
        format!("{component}/{instance}/day")
    }
    /// `<component>/run/<run-id>` → `run-id`.
    pub fn run_id<'a>(component: &str, key: &'a str) -> Option<&'a str> {
        key.strip_prefix(component)?
            .strip_prefix("/run/")
            .filter(|id| !id.is_empty())
    }
}
