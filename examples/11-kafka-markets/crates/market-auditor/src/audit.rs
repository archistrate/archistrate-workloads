//! The audit itself (DESIGN §7.2), free of Kafka so it can be tested: `seq` per
//! (topic, producer, key, simulated date) must run 1, 2, 3, … A jump is a gap
//! (its seqs become *missing*); a missing seq that arrives later is *reordered*
//! (not lost); a seq seen before is a *duplicate*. Bars must satisfy
//! `low ≤ open, close ≤ high`, volume and trade count > 0.
//!
//! The view starts at the beginning of a simulated day (DESIGN §7.2: the retained
//! log is the auditor's state). When retention already deleted part of that day
//! on a partition, the first seq of each key there is a *baseline*, not a gap.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use serde::{Deserialize, Serialize};

/// Holes tracked per key before they are only counted.
const MAX_HOLES: usize = 100_000;
/// Anomalies kept for the report.
const RECENT: usize = 50;
/// Latency histogram bounds, seconds.
pub const BUCKETS: [f64; 11] = [0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0];

/// The fields of a trade or quote the audit needs.
#[derive(Debug, Deserialize)]
pub struct Sequenced {
    pub producer_id: String,
    pub seq: u64,
    pub sim_date: String,
    pub security_id: String,
}

#[derive(Debug, Deserialize)]
pub struct BarCheck {
    pub security_id: String,
    pub window_start: String,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: u64,
    pub trade_count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    InOrder,
    /// The first seq of a key where the view can't see the day's start.
    Baseline,
    Gap(u64),
    Reordered,
    Duplicate,
}

#[derive(Debug, Default)]
struct KeyState {
    max: u64,
    holes: BTreeSet<u64>,
    /// Holes beyond `MAX_HOLES`, counted only.
    untracked: u64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Latency {
    pub count: u64,
    pub sum_s: f64,
    /// Cumulative counts per bucket of [`BUCKETS`] (Prometheus `le`), then +Inf = `count`.
    pub buckets: Vec<u64>,
}

impl Latency {
    fn observe(&mut self, s: f64) {
        if self.buckets.is_empty() {
            self.buckets = vec![0; BUCKETS.len()];
        }
        self.count += 1;
        self.sum_s += s;
        for (i, b) in BUCKETS.iter().enumerate() {
            if s <= *b {
                self.buckets[i] += 1;
            }
        }
    }

    /// The upper bound of the bucket holding quantile `q` (None above the last bucket).
    pub fn quantile(&self, q: f64) -> Option<f64> {
        let rank = (q * self.count as f64).ceil() as u64;
        if self.count == 0 {
            return None;
        }
        BUCKETS
            .iter()
            .zip(&self.buckets)
            .find(|(_, c)| **c >= rank)
            .map(|(b, _)| *b)
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct TopicReport {
    pub records: u64,
    pub keys: u64,
    pub gaps: u64,
    /// Gaps not filled by a reordered record: loss, as far as this view can tell.
    pub missing: u64,
    pub duplicates: u64,
    pub reordered: u64,
    pub baseline_keys: u64,
    pub poison: u64,
    pub bar_violations: u64,
    pub latency: Latency,
}

/// What the view read of one partition: an exact count to compare a copy of the
/// topic with (the ClickHouse tables, DESIGN §7.6).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Span {
    pub first: i64,
    pub last: i64,
    /// Records in `first ..= last`, poison included.
    pub records: u64,
    pub poison: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct Anomaly {
    pub kind: String,
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub key: String,
    pub detail: String,
}

/// Where the view started.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ViewStart {
    /// The simulated date the view starts at; `None` when no day has started yet.
    pub sim_date: Option<String>,
    /// Wall-clock start of that day (its first instrument record), ms.
    pub day_start_ms: Option<i64>,
    /// (topic, partition) → it sees the whole day (retention kept its start).
    pub from_day_start: BTreeMap<String, bool>,
}

pub fn tp(topic: &str, partition: i32) -> String {
    format!("{topic}/{partition}")
}

#[derive(Debug, Default)]
pub struct Audit {
    pub start: ViewStart,
    keys: HashMap<(String, String, String, String), KeyState>,
    pub topics: BTreeMap<String, TopicReport>,
    /// `<topic>/<partition>` → what was read of it.
    pub offsets: BTreeMap<String, Span>,
    pub recent: VecDeque<Anomaly>,
    newest_date: Option<String>,
}

impl Audit {
    pub fn new(start: ViewStart) -> Self {
        Self {
            start,
            ..Self::default()
        }
    }

    fn topic(&mut self, topic: &str) -> &mut TopicReport {
        self.topics.entry(topic.to_owned()).or_default()
    }

    fn anomaly(&mut self, a: Anomaly) {
        if self.recent.len() == RECENT {
            self.recent.pop_front();
        }
        self.recent.push_back(a);
    }

    pub fn latency(&mut self, topic: &str, seconds: f64) {
        self.topic(topic).latency.observe(seconds.max(0.0));
    }

    fn read(&mut self, topic: &str, partition: i32, offset: i64) -> &mut Span {
        let s = self
            .offsets
            .entry(tp(topic, partition))
            .or_insert_with(|| Span {
                first: offset,
                ..Span::default()
            });
        s.last = offset;
        s.records += 1;
        s
    }

    pub fn poison(&mut self, topic: &str, partition: i32, offset: i64, detail: String) {
        self.read(topic, partition, offset).poison += 1;
        self.topic(topic).poison += 1;
        self.topic(topic).records += 1;
        self.anomaly(Anomaly {
            kind: "poison".into(),
            topic: topic.into(),
            partition,
            offset,
            key: String::new(),
            detail,
        });
    }

    /// Whether the first seq of a key on this date and partition can be judged.
    fn sees_day_start(&self, topic: &str, partition: i32, date: &str) -> bool {
        match self.start.sim_date.as_deref() {
            None => true,
            Some(d) if date > d => true,
            Some(d) if date == d => self
                .start
                .from_day_start
                .get(&tp(topic, partition))
                .copied()
                .unwrap_or(false),
            Some(_) => false,
        }
    }

    pub fn seq(&mut self, topic: &str, partition: i32, offset: i64, s: &Sequenced) -> Outcome {
        self.read(topic, partition, offset);
        if self
            .newest_date
            .as_deref()
            .is_none_or(|n| s.sim_date.as_str() > n)
        {
            // Keep two simulated days of key state.
            let keep = self.newest_date.replace(s.sim_date.clone());
            self.keys
                .retain(|k, _| Some(&k.3) == keep.as_ref() || k.3 == s.sim_date);
        }
        let judged = self.sees_day_start(topic, partition, &s.sim_date);
        let key = (
            topic.to_owned(),
            s.producer_id.clone(),
            s.security_id.clone(),
            s.sim_date.clone(),
        );
        let fresh = !self.keys.contains_key(&key);
        let st = self.keys.entry(key).or_default();
        let outcome = if fresh {
            st.max = s.seq;
            if s.seq == 1 {
                Outcome::InOrder
            } else if judged {
                let n = s.seq - 1;
                track_holes(st, 1, s.seq);
                Outcome::Gap(n)
            } else {
                Outcome::Baseline
            }
        } else if s.seq == st.max + 1 {
            st.max = s.seq;
            Outcome::InOrder
        } else if s.seq > st.max {
            let n = s.seq - st.max - 1;
            let from = st.max + 1;
            track_holes(st, from, s.seq);
            st.max = s.seq;
            Outcome::Gap(n)
        } else if st.holes.remove(&s.seq) {
            Outcome::Reordered
        } else {
            Outcome::Duplicate
        };
        let t = self.topic(topic);
        t.records += 1;
        if fresh {
            t.keys += 1;
        }
        match outcome {
            Outcome::InOrder => {}
            Outcome::Baseline => t.baseline_keys += 1,
            Outcome::Gap(n) => {
                t.gaps += n;
                t.missing += n;
            }
            Outcome::Reordered => {
                t.reordered += 1;
                t.missing = t.missing.saturating_sub(1);
            }
            Outcome::Duplicate => t.duplicates += 1,
        }
        let detail = match outcome {
            Outcome::Gap(n) => Some(format!(
                "seq {} after {}: {n} missing",
                s.seq,
                s.seq - n - 1
            )),
            Outcome::Reordered => Some(format!("seq {} arrived late", s.seq)),
            Outcome::Duplicate => Some(format!("seq {} seen before", s.seq)),
            _ => None,
        };
        if let Some(detail) = detail {
            let kind = match outcome {
                Outcome::Gap(_) => "gap",
                Outcome::Reordered => "reordered",
                _ => "duplicate",
            };
            self.anomaly(Anomaly {
                kind: kind.into(),
                topic: topic.into(),
                partition,
                offset,
                key: format!("{}:{}:{}", s.producer_id, s.security_id, s.sim_date),
                detail,
            });
        }
        outcome
    }

    pub fn bar(&mut self, topic: &str, partition: i32, offset: i64, b: &BarCheck) -> bool {
        self.read(topic, partition, offset);
        let ok = b.low <= b.open.min(b.close)
            && b.open.max(b.close) <= b.high
            && b.volume > 0
            && b.trade_count > 0;
        let t = self.topic(topic);
        t.records += 1;
        if !ok {
            t.bar_violations += 1;
            self.anomaly(Anomaly {
                kind: "bar".into(),
                topic: topic.into(),
                partition,
                offset,
                key: format!("{}@{}", b.security_id, b.window_start),
                detail: format!(
                    "o={} h={} l={} c={} v={} n={}",
                    b.open, b.high, b.low, b.close, b.volume, b.trade_count
                ),
            });
        }
        ok
    }

    /// No loss, no duplicates, no broken bars.
    pub fn clean(&self) -> bool {
        self.topics
            .values()
            .all(|t| t.missing == 0 && t.duplicates == 0 && t.bar_violations == 0)
    }
}

fn track_holes(st: &mut KeyState, from: u64, to_exclusive: u64) {
    for s in from..to_exclusive {
        if st.holes.len() >= MAX_HOLES {
            st.untracked += to_exclusive - s;
            break;
        }
        st.holes.insert(s);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: &str = "ex11.markets.trades.v1";

    fn s(key: &str, date: &str, seq: u64) -> Sequenced {
        Sequenced {
            producer_id: "market-sim-0".into(),
            seq,
            sim_date: date.into(),
            security_id: key.into(),
        }
    }

    fn whole_day() -> Audit {
        Audit::new(ViewStart {
            sim_date: Some("2026-01-05".into()),
            day_start_ms: Some(0),
            from_day_start: BTreeMap::from([(tp(T, 0), true), (tp(T, 1), false)]),
        })
    }

    #[test]
    fn in_order_gaps_reordering_and_duplicates() {
        let mut a = whole_day();
        let d = "2026-01-05";
        let outcomes: Vec<Outcome> = [1, 2, 5, 3, 3, 6]
            .into_iter()
            .map(|n| a.seq(T, 0, 0, &s("A", d, n)))
            .collect();
        assert_eq!(
            outcomes,
            [
                Outcome::InOrder,
                Outcome::InOrder,
                Outcome::Gap(2),
                Outcome::Reordered,
                Outcome::Duplicate,
                Outcome::InOrder
            ]
        );
        let t = &a.topics[T];
        assert_eq!(
            (
                t.records,
                t.keys,
                t.gaps,
                t.missing,
                t.reordered,
                t.duplicates
            ),
            (6, 1, 2, 1, 1, 1)
        );
        assert!(!a.clean());
        assert_eq!(a.recent.len(), 3);
    }

    #[test]
    fn a_span_counts_what_was_read_between_its_offsets() {
        let mut a = whole_day();
        a.seq(T, 1, 40, &s("A", "2026-01-05", 1));
        a.poison(T, 1, 41, "not JSON".into());
        // 42 is a transaction marker: an offset without a record.
        a.seq(T, 1, 43, &s("A", "2026-01-05", 2));
        assert_eq!(
            a.offsets[&tp(T, 1)],
            Span {
                first: 40,
                last: 43,
                records: 3,
                poison: 1
            }
        );
        assert!(!a.offsets.contains_key(&tp(T, 0)));
    }

    #[test]
    fn the_first_seq_is_judged_only_where_the_view_sees_the_day_start() {
        let mut a = whole_day();
        // Partition 0 sees the whole day: a key that starts at 4 lost 1-3.
        assert_eq!(a.seq(T, 0, 0, &s("A", "2026-01-05", 4)), Outcome::Gap(3));
        // Partition 1's day start was deleted by retention: a baseline.
        assert_eq!(a.seq(T, 1, 0, &s("B", "2026-01-05", 40)), Outcome::Baseline);
        // A day that began during the view is judged everywhere.
        assert_eq!(a.seq(T, 1, 0, &s("B", "2026-01-06", 2)), Outcome::Gap(1));
        assert_eq!(a.topics[T].baseline_keys, 1);
        // A new day restarts each key at 1.
        assert_eq!(a.seq(T, 0, 0, &s("A", "2026-01-06", 1)), Outcome::InOrder);
    }

    #[test]
    fn old_days_are_forgotten() {
        let mut a = Audit::new(ViewStart::default());
        a.seq(T, 0, 0, &s("A", "2026-01-05", 1));
        a.seq(T, 0, 0, &s("A", "2026-01-06", 1));
        a.seq(T, 0, 0, &s("A", "2026-01-07", 1));
        assert_eq!(a.keys.len(), 2);
    }

    #[test]
    fn bars_and_latency() {
        let mut a = Audit::new(ViewStart::default());
        let bar = |low: f64| BarCheck {
            security_id: "A".into(),
            window_start: "2026-01-05T14:30:00.000000Z".into(),
            open: 10.0,
            high: 11.0,
            low,
            close: 10.5,
            volume: 100,
            trade_count: 2,
        };
        assert!(a.bar("bars", 0, 0, &bar(9.5)));
        assert!(!a.bar("bars", 0, 1, &bar(10.2)));
        assert_eq!(a.topics["bars"].bar_violations, 1);
        for v in [0.02, 0.3, 0.3, 4.0] {
            a.latency(T, v);
        }
        let l = &a.topics[T].latency;
        assert_eq!(l.count, 4);
        assert_eq!(l.quantile(0.5), Some(0.5));
        assert_eq!(l.quantile(0.99), Some(5.0));
    }
}
