//! Deterministic batches (DESIGN §7.1). A partition's open batch closes at the
//! first record whose offset reaches `first + max_records`, or whose record
//! timestamp falls in another `rotate_s` window than the batch's first record.
//! Never on wall-clock time: a replay from the committed offset (= the end of the
//! last uploaded batch) meets the same records and so rebuilds the same batches,
//! and the same object names. The closing record starts the next batch, and the
//! closed batch covers `first ..= closing offset − 1`, so offsets without a
//! record (transaction markers) never look like gaps.
//!
//! `--rotate-wall-clock` does what the design forbids, as experiment D5's
//! negative control: instead of the record-time window, an age limit closes a
//! batch at its last record. A replay then cuts different batches, and the lake gets overlapping objects.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use anyhow::Result;
use ex11_common::events::{Quote, Trade};

use crate::rows::{Entity, Origin, Rows, place};

/// The limits a batch was opened with: a change applies from the next batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub max_records: u32,
    pub rotate_ms: i64,
    /// D5's negative control: `rotate_ms` is the batch's age, record times don't matter.
    pub wall_clock: bool,
}

/// A record that failed validation, for the topic's DLQ.
#[derive(Debug, Clone)]
pub struct Poison {
    pub offset: i64,
    pub key: Option<Vec<u8>>,
    pub payload: Option<Vec<u8>>,
    pub headers: Vec<(String, Vec<u8>)>,
    pub error: String,
}

pub enum Body {
    Trade(Trade),
    Quote(Quote),
    Poison(Poison),
}

pub struct Record {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub timestamp_ms: i64,
    pub body: Body,
}

pub struct Batch {
    pub topic: String,
    pub partition: i32,
    pub first: i64,
    /// The last offset covered; set when the batch closes.
    pub last: i64,
    /// The offset of the last record in the batch.
    pub last_seen: i64,
    window: i64,
    limits: Limits,
    /// Records in the batch, valid or not.
    pub records: u64,
    /// The partition's assignment epoch when the batch opened: a revoke makes it stale.
    pub epoch: u64,
    /// (sim_date, hour) → rows.
    pub groups: BTreeMap<(String, u8), Rows>,
    pub poison: Vec<Poison>,
    opened: Instant,
}

impl Batch {
    fn open(r: &Record, limits: Limits, epoch: u64, now: Instant) -> Self {
        Self {
            topic: r.topic.clone(),
            partition: r.partition,
            first: r.offset,
            last: r.offset,
            last_seen: r.offset,
            window: r.timestamp_ms.div_euclid(limits.rotate_ms),
            limits,
            records: 0,
            epoch,
            groups: BTreeMap::new(),
            poison: Vec::new(),
            opened: now,
        }
    }

    /// Whether `r` closes this batch.
    fn closed_by(&self, r: &Record) -> bool {
        r.offset >= self.first + i64::from(self.limits.max_records)
            || (!self.limits.wall_clock
                && r.timestamp_ms.div_euclid(self.limits.rotate_ms) != self.window)
    }

    fn add(&mut self, r: Record) {
        let origin = Origin {
            partition: r.partition,
            offset: r.offset,
            timestamp_ms: r.timestamp_ms,
        };
        let pushed: Result<()> = match r.body {
            Body::Trade(t) => place(&t.meta).and_then(|k| {
                self.groups
                    .entry(k)
                    .or_insert_with(|| Rows::new(Entity::Trade))
                    .push_trade(&t, origin)
            }),
            Body::Quote(q) => place(&q.meta).and_then(|k| {
                self.groups
                    .entry(k)
                    .or_insert_with(|| Rows::new(Entity::Quote))
                    .push_quote(&q, origin)
            }),
            Body::Poison(p) => {
                self.poison.push(p);
                Ok(())
            }
        };
        if let Err(e) = pushed {
            // Valid JSON with an unusable time: it goes to the DLQ like any poison record.
            self.poison.push(Poison {
                offset: r.offset,
                key: None,
                payload: None,
                headers: Vec::new(),
                error: format!("{e:#}"),
            });
        }
        self.records += 1;
        self.last_seen = r.offset;
    }

    pub fn rows(&self) -> usize {
        self.groups.values().map(Rows::len).sum()
    }
}

#[derive(Default)]
pub struct Batcher {
    open: BTreeMap<(String, i32), Batch>,
}

impl Batcher {
    /// Add a record; returns the batch it closed, if any.
    pub fn push(&mut self, r: Record, limits: Limits, epoch: u64, now: Instant) -> Option<Batch> {
        let key = (r.topic.clone(), r.partition);
        let mut closed = None;
        if let Some(b) = self.open.get(&key) {
            if r.offset <= b.last_seen || b.epoch != epoch {
                // A rewind or a new assignment: start over at this record.
                self.open.remove(&key);
            } else if b.closed_by(&r) {
                let mut b = self.open.remove(&key).expect("present");
                b.last = r.offset - 1;
                closed = Some(b);
            }
        }
        self.open
            .entry(key)
            .or_insert_with(|| Batch::open(&r, limits, epoch, now))
            .add(r);
        closed
    }

    /// Forget a partition's open batch (revoked: its owner replays it).
    pub fn drop_partition(&mut self, topic: &str, partition: i32) -> Option<u64> {
        self.open
            .remove(&(topic.to_owned(), partition))
            .map(|b| b.records)
    }

    /// Forget every open batch; returns the records dropped.
    pub fn drop_all(&mut self) -> u64 {
        std::mem::take(&mut self.open)
            .into_values()
            .map(|b| b.records)
            .sum()
    }

    /// The negative control: close batches older than their rotation, at their last record.
    pub fn close_aged(&mut self, now: Instant) -> Vec<Batch> {
        let aged: Vec<(String, i32)> = self
            .open
            .iter()
            .filter(|(_, b)| {
                now.duration_since(b.opened) >= Duration::from_millis(b.limits.rotate_ms as u64)
            })
            .map(|(k, _)| k.clone())
            .collect();
        aged.into_iter()
            .filter_map(|k| self.open.remove(&k))
            .map(|mut b| {
                b.last = b.last_seen;
                b
            })
            .collect()
    }

    /// (topic, partition, first offset, records) of each open batch.
    pub fn summary(&self) -> Vec<(String, i32, i64, u64)> {
        self.open
            .values()
            .map(|b| (b.topic.clone(), b.partition, b.first, b.records))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rows::tests::trade;

    const T: &str = "ex11.markets.trades.v1";
    const LIMITS: Limits = Limits {
        max_records: 4,
        rotate_ms: 10_000,
        wall_clock: false,
    };

    fn rec(offset: i64, ts: i64) -> Record {
        Record {
            topic: T.into(),
            partition: 0,
            offset,
            timestamp_ms: ts,
            body: Body::Trade(trade(
                offset as u64 + 1,
                10.0,
                "2026-01-05T15:00:00.000000Z",
            )),
        }
    }

    /// (first, last) of the batches `records` close, fed from `from` on.
    fn cut(records: &[(i64, i64)], from: usize) -> Vec<(i64, i64)> {
        let mut b = Batcher::default();
        let now = Instant::now();
        records[from..]
            .iter()
            .filter_map(|&(o, ts)| b.push(rec(o, ts), LIMITS, 0, now))
            .map(|x| (x.first, x.last))
            .collect()
    }

    #[test]
    fn batches_close_on_offset_count_or_timestamp_window() {
        // Offsets 0..=9 (7 is a transaction marker: no record), the timestamps cross 10 s at offset 5.
        let records = [
            (0, 1_000),
            (1, 1_500),
            (2, 2_000),
            (3, 2_500),
            (4, 3_000),
            (5, 10_200),
            (6, 10_300),
            (8, 10_400),
            (9, 10_500),
            (10, 10_600),
        ];
        // 0-3 (count), 4-4 (window), 5-8 (count; the marker at 7 is covered).
        assert_eq!(cut(&records, 0), [(0, 3), (4, 4), (5, 8)]);
        // A replay from a committed offset (5) cuts the same batches from there.
        assert_eq!(cut(&records, 5), [(5, 8)]);
    }

    #[test]
    fn a_rewind_or_a_new_epoch_restarts_the_open_batch() {
        let mut b = Batcher::default();
        let now = Instant::now();
        assert!(b.push(rec(0, 1), LIMITS, 0, now).is_none());
        assert!(b.push(rec(1, 1), LIMITS, 0, now).is_none());
        // Re-assigned (epoch 1) and fed from the committed offset 0 again: no batch closes.
        assert!(b.push(rec(0, 1), LIMITS, 1, now).is_none());
        assert_eq!(b.summary(), [(T.to_owned(), 0, 0, 1)]);
        assert_eq!(b.drop_partition(T, 0), Some(1));
        assert!(b.summary().is_empty());
    }

    #[test]
    fn rows_group_by_simulated_hour_and_poison_is_kept_aside() {
        let mut b = Batcher::default();
        let now = Instant::now();
        let mut r = rec(0, 1);
        r.body = Body::Trade(trade(1, 10.0, "2026-01-05T14:59:59.000000Z"));
        b.push(r, LIMITS, 0, now);
        b.push(rec(1, 2), LIMITS, 0, now);
        let mut p = rec(2, 3);
        p.body = Body::Poison(Poison {
            offset: 2,
            key: None,
            payload: Some(b"{\"price\":".to_vec()),
            headers: Vec::new(),
            error: "truncated".into(),
        });
        b.push(p, LIMITS, 0, now);
        let closed = b.push(rec(4, 3), LIMITS, 0, now).unwrap();
        assert_eq!((closed.first, closed.last, closed.records), (0, 3, 3));
        assert_eq!(
            closed.groups.keys().cloned().collect::<Vec<_>>(),
            [("2026-01-05".to_owned(), 14), ("2026-01-05".to_owned(), 15)]
        );
        assert_eq!(closed.rows(), 2);
        assert_eq!(closed.poison.len(), 1);
    }

    #[test]
    fn wall_clock_rotation_cuts_at_the_last_record() {
        let mut b = Batcher::default();
        let t0 = Instant::now();
        let limits = Limits {
            wall_clock: true,
            ..LIMITS
        };
        b.push(rec(0, 1), limits, 0, t0);
        // Hours later in record time, the same batch: a fast replay cuts elsewhere than the live run.
        assert!(b.push(rec(1, 9_000_000), limits, 0, t0).is_none());
        assert!(b.close_aged(t0).is_empty());
        let aged = b.close_aged(t0 + Duration::from_secs(11));
        assert_eq!(
            aged.iter().map(|x| (x.first, x.last)).collect::<Vec<_>>(),
            [(0, 1)]
        );
    }
}
