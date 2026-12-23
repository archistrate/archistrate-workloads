//! The writer: one closed batch at a time, in order, retried until it is written;
//! then the offset after it is stored and committed (at-least-once).

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use rdkafka::consumer::{CommitMode, Consumer};
use serde_json::json;
use tokio::sync::mpsc;
use tracing::{error, warn};

use super::batch::{Batch, Rows};
use super::consumer::{Shared, lock};
use super::{BatchId, Destination};

pub struct Writer<D> {
    pub destination: D,
    pub shared: Arc<Shared>,
}

impl<D: Destination> Writer<D> {
    pub async fn run(self, mut rx: mpsc::UnboundedReceiver<Batch<D::Rows>>) {
        while let Some(b) = rx.recv().await {
            self.handle(b).await;
            self.shared.queued.fetch_sub(1, Ordering::SeqCst);
        }
    }

    /// Revoked since the batch opened: its partition's new owner replays it.
    fn stale(&self, id: &BatchId, epoch: u64) -> bool {
        if self.shared.epoch(&id.topic, id.partition) == epoch {
            return false;
        }
        self.shared
            .counters
            .dropped_batches
            .fetch_add(1, Ordering::Relaxed);
        self.shared.event(
            "dropped",
            json!({"topic": id.topic, "partition": id.partition, "first": id.first, "last": id.last,
                   "records": id.records, "reason": "revoked before it was written: the new owner replays it"}),
        );
        true
    }

    async fn handle(&self, b: Batch<D::Rows>) {
        let delay = self.shared.settings().flow.delay_ms;
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(u64::from(delay))).await;
        }
        let id = BatchId {
            topic: b.topic,
            partition: b.partition,
            first: b.first,
            last: b.last,
            records: b.records,
            rows: b.rows.len(),
        };
        let (epoch, rows, poison) = (b.epoch, b.rows, b.poison);
        let batch = match tokio::task::block_in_place(|| self.destination.encode(&id, rows)) {
            Ok(e) => e,
            Err(e) => {
                // Committing later batches would skip this one's offsets: crash and replay.
                error!("encoding a batch failed, exiting: {e:#}");
                std::process::exit(2);
            }
        };
        let mut attempt = 0u32;
        let written = loop {
            if self.stale(&id, epoch) {
                return;
            }
            match self.destination.write(&id, &batch, &poison).await {
                Ok(w) => break w,
                Err(e) => {
                    attempt += 1;
                    let msg = format!(
                        "writing {}/{} {}-{} failed (attempt {attempt}): {e:#}",
                        id.topic, id.partition, id.first, id.last
                    );
                    warn!("{msg}");
                    self.shared
                        .counters
                        .write_errors
                        .fetch_add(1, Ordering::Relaxed);
                    if attempt == 1 || attempt.is_multiple_of(10) {
                        self.shared.event(
                            D::NAMES.failed,
                            json!({"topic": id.topic, "partition": id.partition,
                                   "first": id.first, "last": id.last, "attempt": attempt,
                                   "error": format!("{e:#}")}),
                        );
                    }
                    *lock(&self.shared.write_error) = Some(msg);
                    tokio::time::sleep(Duration::from_secs(u64::from(attempt.min(5)).pow(2))).await;
                }
            }
        };
        *lock(&self.shared.write_error) = None;
        // At-least-once: the offset after the batch is stored only now.
        // rd_kafka_offset_store() stores offset + 1: pass the last offset covered.
        let consumer = self.shared.consumer.read().expect("consumer lock").clone();
        let committed =
            consumer.and_then(|c| match c.store_offset(&id.topic, id.partition, id.last) {
                Ok(()) => {
                    match c.commit_consumer_state(CommitMode::Async) {
                        Ok(()) => {
                            self.shared.counters.commits.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) => warn!(error = %e, "commit"),
                    }
                    Some(id.last + 1)
                }
                Err(e) => {
                    warn!(error = %e, topic = id.topic, partition = id.partition, "store_offset");
                    None
                }
            });
        let c = &self.shared.counters;
        c.batches.fetch_add(1, Ordering::Relaxed);
        c.rows.fetch_add(id.rows as u64, Ordering::Relaxed);
        c.bytes.fetch_add(written.bytes, Ordering::Relaxed);
        {
            let mut extra = lock(&c.extra);
            for (name, n) in written.counts {
                *extra.entry(name).or_default() += n;
            }
        }
        let mut details = json!({"topic": id.topic, "partition": id.partition, "first": id.first,
            "last": id.last, "records": id.records, "rows": id.rows, "bytes": written.bytes,
            "committed": committed});
        if let Some(d) = details.as_object_mut() {
            d.extend(written.details);
        }
        self.shared.event(D::NAMES.written, details);
    }
}
