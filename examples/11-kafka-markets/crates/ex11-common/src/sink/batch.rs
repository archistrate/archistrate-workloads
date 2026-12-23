//! Deterministic batches (DESIGN §7.1), generic over what they collect. A partition's open batch closes at the
//! first record whose offset reaches `first + max_records`, or whose record
//! timestamp falls in another `rotate_s` window than the batch's first record.
//! Never on wall-clock time: a replay from the committed offset (= the end of the
//! last written batch) meets the same records and so rebuilds the same batches,
//! with the same names: lake-sink's object names, ch-sink's deduplication tokens. The closing record starts the next batch, and the
//! closed batch covers `first ..= closing offset − 1`, so offsets without a
//! record (transaction markers) never look like gaps.
//!
//! `--rotate-wall-clock` does what the design forbids, as experiment D5's
//! negative control: instead of the record-time window, an age limit closes a
//! batch at its last record. A replay then cuts different batches, and the lake gets overlapping objects.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use anyhow::Result;

use crate::events::{Quote, Trade};

/// The Kafka coordinates of a row.
#[derive(Debug, Clone, Copy)]
pub struct Origin {
    pub partition: i32,
    pub offset: i64,
    pub timestamp_ms: i64,
}

/// What a batch collects its valid records in: the destination's own form.
pub trait Rows: Default + Send + 'static {
    /// An error makes the record poison (valid JSON with an unusable value).
    fn add(&mut self, event: Event, at: Origin) -> Result<()>;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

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

pub enum Event {
    Trade(Trade),
    Quote(Quote),
}

pub enum Body {
    Event(Event),
    Poison(Poison),
}

pub struct Record {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub timestamp_ms: i64,
    pub body: Body,
}

pub struct Batch<R> {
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
    pub rows: R,
    pub poison: Vec<Poison>,
    opened: Instant,
}

impl<R: Rows> Batch<R> {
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
            rows: R::default(),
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
        let added = match r.body {
            Body::Event(e) => self.rows.add(e, origin),
            Body::Poison(p) => {
                self.poison.push(p);
                Ok(())
            }
        };
        if let Err(e) = added {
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
}

pub struct Batcher<R> {
    open: BTreeMap<(String, i32), Batch<R>>,
}

impl<R> Default for Batcher<R> {
    fn default() -> Self {
        Self {
            open: BTreeMap::new(),
        }
    }
}

impl<R: Rows> Batcher<R> {
    /// Add a record; returns the batch it closed, if any.
    pub fn push(
        &mut self,
        r: Record,
        limits: Limits,
        epoch: u64,
        now: Instant,
    ) -> Option<Batch<R>> {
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
    pub fn close_aged(&mut self, now: Instant) -> Vec<Batch<R>> {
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
    use crate::events::{Meta, Side};

    const T: &str = "ex11.markets.trades.v1";
    const LIMITS: Limits = Limits {
        max_records: 4,
        rotate_ms: 10_000,
        wall_clock: false,
    };

    /// The offsets of the valid records; a trade of size 0 has no row.
    #[derive(Default)]
    struct Offsets(Vec<i64>);

    impl Rows for Offsets {
        fn add(&mut self, event: Event, at: Origin) -> Result<()> {
            match event {
                Event::Trade(t) if t.size == 0 => anyhow::bail!("no size"),
                _ => self.0.push(at.offset),
            }
            Ok(())
        }
        fn len(&self) -> usize {
            self.0.len()
        }
    }

    fn trade(seq: u64, size: u64) -> Body {
        let t = "2026-01-05T15:00:00.000000Z".to_owned();
        Body::Event(Event::Trade(Trade {
            meta: Meta {
                producer_id: "market-sim-0".into(),
                seq,
                sim_date: "2026-01-05".into(),
                event_time: t.clone(),
                ingest_time: t,
                event_id: Meta::event_id(
                    "market-sim-0",
                    "trade",
                    "BBG00SIM0001",
                    "2026-01-05",
                    seq,
                ),
            },
            security_id: "BBG00SIM0001".into(),
            ticker: "AAA".into(),
            price: 10.0,
            size,
            side: Side::Buy,
            venue: "XNYS".into(),
        }))
    }

    fn rec(offset: i64, ts: i64) -> Record {
        Record {
            topic: T.into(),
            partition: 0,
            offset,
            timestamp_ms: ts,
            body: trade(offset as u64 + 1, 100),
        }
    }

    /// (first, last) of the batches `records` close, fed from `from` on.
    fn cut(records: &[(i64, i64)], from: usize) -> Vec<(i64, i64)> {
        let mut b = Batcher::<Offsets>::default();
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
        let mut b = Batcher::<Offsets>::default();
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
    fn poison_and_unusable_records_are_covered_but_have_no_row() {
        let mut b = Batcher::<Offsets>::default();
        let now = Instant::now();
        b.push(rec(0, 1), LIMITS, 0, now);
        let mut unusable = rec(1, 2);
        unusable.body = trade(2, 0);
        b.push(unusable, LIMITS, 0, now);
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
        assert_eq!(closed.rows.0, [0]);
        let poison: Vec<_> = closed
            .poison
            .iter()
            .map(|p| (p.offset, p.error.as_str()))
            .collect();
        assert_eq!(poison, [(1, "no size"), (2, "truncated")]);
    }

    #[test]
    fn wall_clock_rotation_cuts_at_the_last_record() {
        let mut b = Batcher::<Offsets>::default();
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
