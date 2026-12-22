//! The raw lake (DESIGN §7.1): where lake-sink writes and how to check what it
//! wrote. One object per batch and simulated hour:
//!
//! ```text
//! raw/<topic>/date=<sim_date>/hour=<HH>/<partition>-<first>-<last>.parquet
//! ```
//!
//! `first`-`last` is the batch's offset range (inclusive), the same in every hour
//! the batch spans. Batches close deterministically (offset count or a
//! record-timestamp boundary), so a replay rebuilds the same ranges and
//! overwrites the same objects. [`coverage`] turns a listing into per-partition
//! ranges, gaps and overlaps: a correct lake has neither.

use std::collections::BTreeMap;

use serde::Serialize;

/// The key prefix of the raw lake.
pub const RAW_PREFIX: &str = "raw/";

/// One object's place in the lake, parsed from (or rendered to) its key.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ObjectName {
    pub topic: String,
    /// `YYYY-MM-DD`, the simulated date of the rows.
    pub sim_date: String,
    /// 0-23, the simulated hour of the rows.
    pub hour: u8,
    pub partition: i32,
    /// The batch's first and last offset, inclusive.
    pub first: i64,
    pub last: i64,
}

impl ObjectName {
    pub fn key(&self) -> String {
        self.key_under(RAW_PREFIX)
    }

    /// The key under another prefix: a replay's copy, to compare with the original (experiment R1).
    pub fn key_under(&self, prefix: &str) -> String {
        format!(
            "{prefix}{}/date={}/hour={:02}/{}-{}-{}.parquet",
            self.topic, self.sim_date, self.hour, self.partition, self.first, self.last
        )
    }

    /// The name of a key written by [`ObjectName::key`]; `None` for anything else.
    pub fn parse(key: &str) -> Option<Self> {
        let rest = key.strip_prefix(RAW_PREFIX)?;
        let mut parts = rest.split('/');
        let (topic, date, hour, file) =
            (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
        if parts.next().is_some() || topic.is_empty() {
            return None;
        }
        let sim_date = date.strip_prefix("date=")?;
        if chrono::NaiveDate::parse_from_str(sim_date, "%Y-%m-%d").is_err() {
            return None;
        }
        let hour: u8 = hour
            .strip_prefix("hour=")?
            .parse()
            .ok()
            .filter(|h| *h < 24)?;
        let mut nums = file.strip_suffix(".parquet")?.split('-');
        let partition: i32 = nums.next()?.parse().ok()?;
        let first: i64 = nums.next()?.parse().ok()?;
        let last: i64 = nums.next()?.parse().ok()?;
        if nums.next().is_some() || partition < 0 || first < 0 || last < first {
            return None;
        }
        Some(Self {
            topic: topic.to_owned(),
            sim_date: sim_date.to_owned(),
            hour,
            partition,
            first,
            last,
        })
    }
}

/// `[first, last]`, inclusive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct Range {
    pub first: i64,
    pub last: i64,
}

/// What the lake holds for one partition.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct PartitionCoverage {
    /// Distinct batch ranges (a batch spanning two hours is one range, two objects).
    pub batches: usize,
    pub objects: usize,
    pub bytes: u64,
    /// The lowest and highest offset covered.
    pub first: Option<i64>,
    pub last: Option<i64>,
    /// Offsets between batches that no object covers (loss, or retention ran first).
    pub gaps: Vec<Range>,
    /// Batches that overlap another one without being the same range: duplicated rows.
    pub overlaps: Vec<(Range, Range)>,
}

/// topic → partition → coverage, from `(key, size)` pairs. Keys that aren't lake
/// objects are ignored.
pub fn coverage<'a>(
    objects: impl IntoIterator<Item = (&'a str, u64)>,
) -> BTreeMap<String, BTreeMap<i32, PartitionCoverage>> {
    let mut ranges: BTreeMap<(String, i32), BTreeMap<Range, ()>> = BTreeMap::new();
    let mut out: BTreeMap<String, BTreeMap<i32, PartitionCoverage>> = BTreeMap::new();
    for (key, size) in objects {
        let Some(n) = ObjectName::parse(key) else {
            continue;
        };
        let c = out
            .entry(n.topic.clone())
            .or_default()
            .entry(n.partition)
            .or_default();
        c.objects += 1;
        c.bytes += size;
        ranges.entry((n.topic, n.partition)).or_default().insert(
            Range {
                first: n.first,
                last: n.last,
            },
            (),
        );
    }
    for ((topic, partition), set) in ranges {
        let c = out
            .get_mut(&topic)
            .and_then(|t| t.get_mut(&partition))
            .expect("every range was counted");
        let sorted: Vec<Range> = set.into_keys().collect();
        c.batches = sorted.len();
        c.first = sorted.first().map(|r| r.first);
        c.last = sorted.iter().map(|r| r.last).max();
        // The furthest-reaching range so far: an overlap is any later range that
        // starts inside it.
        let mut reach: Option<Range> = None;
        for r in sorted {
            if let Some(prev) = reach {
                if r.first <= prev.last {
                    c.overlaps.push((prev, r));
                } else if r.first > prev.last + 1 {
                    c.gaps.push(Range {
                        first: prev.last + 1,
                        last: r.first - 1,
                    });
                }
            }
            if reach.is_none_or(|p| r.last > p.last) {
                reach = Some(r);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(p: i32, first: i64, last: i64, hour: u8) -> ObjectName {
        ObjectName {
            topic: "ex11.markets.trades.v1".into(),
            sim_date: "2026-01-05".into(),
            hour,
            partition: p,
            first,
            last,
        }
    }

    #[test]
    fn keys_round_trip_and_reject_strangers() {
        let n = name(3, 100, 199, 9);
        assert_eq!(
            n.key(),
            "raw/ex11.markets.trades.v1/date=2026-01-05/hour=09/3-100-199.parquet"
        );
        // A replay's copy keeps the name and never counts as an object of the lake.
        let copy = n.key_under("raw/replay/r1/");
        assert_eq!(copy, n.key().replacen("raw/", "raw/replay/r1/", 1));
        assert_eq!(ObjectName::parse(&copy), None);
        assert_eq!(ObjectName::parse(&n.key()), Some(n));
        for bad in [
            "raw/t/date=2026-01-05/hour=09/3-100-199.csv",
            "raw/t/date=2026-13-05/hour=09/3-100-199.parquet",
            "raw/t/date=2026-01-05/hour=24/3-100-199.parquet",
            "raw/t/date=2026-01-05/hour=09/3-199-100.parquet",
            "raw/t/date=2026-01-05/hour=09/3-100.parquet",
            "raw/t/date=2026-01-05/x/hour=09/3-100-199.parquet",
            "checkpoints/t/date=2026-01-05/hour=09/3-100-199.parquet",
        ] {
            assert_eq!(ObjectName::parse(bad), None, "{bad}");
        }
    }

    fn cov(names: &[ObjectName]) -> PartitionCoverage {
        let keys: Vec<String> = names.iter().map(ObjectName::key).collect();
        let mut c = coverage(keys.iter().map(|k| (k.as_str(), 10)));
        c.remove("ex11.markets.trades.v1")
            .and_then(|mut t| t.remove(&0))
            .unwrap()
    }

    #[test]
    fn contiguous_batches_across_hours_are_clean() {
        // 100-199 spans hours 9 and 10: two objects, one batch.
        let c = cov(&[
            name(0, 0, 99, 9),
            name(0, 100, 199, 9),
            name(0, 100, 199, 10),
            name(0, 200, 249, 10),
        ]);
        assert_eq!((c.batches, c.objects, c.bytes), (3, 4, 40));
        assert_eq!((c.first, c.last), (Some(0), Some(249)));
        assert!(c.gaps.is_empty() && c.overlaps.is_empty());
    }

    #[test]
    fn gaps_and_overlaps_are_found() {
        // A wall-clock flush (D5's negative control) leaves 100-199 next to 100-149.
        let c = cov(&[
            name(0, 0, 99, 9),
            name(0, 100, 149, 9),
            name(0, 100, 199, 9),
            name(0, 300, 399, 9),
        ]);
        assert_eq!(
            c.overlaps,
            vec![(
                Range {
                    first: 100,
                    last: 149
                },
                Range {
                    first: 100,
                    last: 199
                }
            )]
        );
        assert_eq!(
            c.gaps,
            vec![Range {
                first: 200,
                last: 299
            }]
        );
    }
}
