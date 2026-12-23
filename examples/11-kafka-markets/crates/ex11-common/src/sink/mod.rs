//! The consumer framework of the lab's sinks (feature `sink`; DESIGN §7.1, §7.6):
//! deterministic batches, commit after write, pause and resume, backpressure and
//! static membership, driven by the Lab area's spec. A sink is a [`Destination`]:
//! lake-sink writes Parquet objects, ch-sink inserts into ClickHouse. Both are
//! at-least-once, and a replay rebuilds the same batches, so a destination that
//! recognises a batch it already has makes the result effectively exactly-once.

pub mod batch;
mod consumer;
mod service;
mod writer;

use std::future::Future;

use anyhow::Result;
use serde::Serialize;
use serde::de::DeserializeOwned;

pub use batch::{Event, Origin, Poison, Rows};
pub use service::{Options, run};

use crate::control::{
    Assignor, ChSinkKnobs, ChSinkSpec, GroupProtocol, LakeSinkKnobs, LakeSinkSpec,
};
use crate::topics;

/// The settings the framework acts on.
#[derive(Debug, Clone, PartialEq)]
pub struct Flow {
    pub running: bool,
    pub max_records: u32,
    pub rotate_s: u32,
    /// A sleep before each write (a slow destination).
    pub delay_ms: u32,
    /// Closed batches waiting to be written; when full, the partitions are paused.
    pub queue: u32,
    pub topics: Vec<&'static str>,
    pub group_protocol: GroupProtocol,
    pub assignor: Assignor,
}

impl Flow {
    /// Settings that need a new consumer (and so a rebalance) when they change.
    pub fn consumer_changes(&self, other: &Self) -> bool {
        (&self.topics, self.group_protocol, self.assignor)
            != (&other.topics, other.group_protocol, other.assignor)
    }
}

/// A sink's effective settings: the Git defaults ([`Default`]) with its spec applied.
pub trait SinkKnobs: Default + Serialize + Send + Sync + 'static {
    type Spec: std::fmt::Debug + DeserializeOwned + Default + Clone + Send + Sync + 'static;
    fn apply(&self, spec: &Self::Spec) -> Result<Self, String>;
    fn flow(&self) -> Flow;
}

impl SinkKnobs for LakeSinkKnobs {
    type Spec = LakeSinkSpec;

    fn apply(&self, spec: &LakeSinkSpec) -> Result<Self, String> {
        LakeSinkKnobs::apply(self, spec)
    }

    fn flow(&self) -> Flow {
        let mut topics = vec![topics::TRADES];
        if self.quotes {
            topics.push(topics::QUOTES);
        }
        Flow {
            running: self.running,
            max_records: self.max_records,
            rotate_s: self.rotate_s,
            delay_ms: self.upload_delay_ms,
            queue: self.upload_queue,
            topics,
            group_protocol: self.group_protocol,
            assignor: self.assignor,
        }
    }
}

impl SinkKnobs for ChSinkKnobs {
    type Spec = ChSinkSpec;

    fn apply(&self, spec: &ChSinkSpec) -> Result<Self, String> {
        ChSinkKnobs::apply(self, spec)
    }

    fn flow(&self) -> Flow {
        Flow {
            running: self.running,
            max_records: self.max_records,
            rotate_s: self.rotate_s,
            delay_ms: self.insert_delay_ms,
            queue: self.insert_queue,
            topics: vec![topics::TRADES],
            group_protocol: self.group_protocol,
            assignor: self.assignor,
        }
    }
}

/// A closed batch's identity: the same after every replay.
#[derive(Debug, Clone)]
pub struct BatchId {
    pub topic: String,
    pub partition: i32,
    pub first: i64,
    /// The last offset covered, a record or not.
    pub last: i64,
    /// Records in the batch, valid or not.
    pub records: u64,
    pub rows: usize,
}

/// What a write did, for the counters and the timeline.
#[derive(Debug, Default)]
pub struct Written {
    pub bytes: u64,
    /// Increments of [`Destination::COUNTS`].
    pub counts: Vec<(&'static str, u64)>,
    /// Merged into the timeline event.
    pub details: serde_json::Map<String, serde_json::Value>,
}

/// How a destination calls its writes.
pub struct Names {
    /// The timeline's kinds, e.g. `uploaded` and `upload-failed`.
    pub written: &'static str,
    pub failed: &'static str,
    /// The counter of failed attempts, e.g. `upload_errors`.
    pub errors: &'static str,
    /// The gauge of closed batches waiting, e.g. `upload_queue`.
    pub queue: &'static str,
}

pub trait Destination: Send + Sync + 'static {
    /// The component's name: control key, state key and timeline.
    const COMPONENT: &'static str;
    const NAMES: Names;
    /// Counters of its own next to the framework's.
    const COUNTS: &'static [&'static str] = &[];
    type Knobs: SinkKnobs;
    type Rows: Rows;
    type Encoded: Send + Sync;

    /// CPU work, once per batch. An error ends the process: committing later
    /// batches would skip this one's offsets.
    fn encode(&self, id: &BatchId, rows: Self::Rows) -> Result<Self::Encoded>;

    /// Write the batch so that writing it again changes nothing. Called until it succeeds.
    fn write(
        &self,
        id: &BatchId,
        batch: &Self::Encoded,
        poison: &[Poison],
    ) -> impl Future<Output = Result<Written>> + Send;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_membership_settings_rebuild_the_consumer() {
        let d = LakeSinkKnobs::default().flow();
        let with = |s: LakeSinkSpec| LakeSinkKnobs::default().apply(&s).unwrap().flow();
        assert!(!d.consumer_changes(&with(LakeSinkSpec {
            running: Some(false),
            rotate_s: Some(20),
            upload_queue: Some(2),
            ..Default::default()
        })));
        assert!(d.consumer_changes(&with(LakeSinkSpec {
            quotes: Some(true),
            ..Default::default()
        })));
        assert!(d.consumer_changes(&with(LakeSinkSpec {
            group_protocol: Some(GroupProtocol::Consumer),
            ..Default::default()
        })));
    }
}
