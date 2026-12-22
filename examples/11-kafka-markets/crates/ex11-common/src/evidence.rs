//! What the lab consumers' timeline proves about one group on one topic (DESIGN
//! §7.5, §11.1): per partition, the offsets processed more than once
//! (duplicates), the offsets nobody processed (gaps), who owned it when, and how
//! long each move took. The console's Timeline panel and the experiment scripts'
//! results files both show this analysis.
//!
//! Its input is the lab consumers' timeline events:
//! * `processed` `{group, topic, partition, first, last, records, session}`: one
//!   range per partition per second. A range is what one consumer session read in
//!   order, so a jump inside it (a transaction marker, a compacted or deleted
//!   record) is not a gap; gaps are holes between ranges.
//! * `assigned`, `revoked`, `lost` `{group, partitions: [{topic, partition}]}`,
//!   and `stopped`, `crashed` (the partitions the instance held).

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;

use crate::events::LabEvent;

/// The lab consumers' timeline component name.
pub const LAB_CONSUMER: &str = "lab-consumer";

/// How many overlapping or missing spans a partition lists (the counts are always complete).
const MAX_SPANS: usize = 20;

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Span {
    pub first: i64,
    pub last: i64,
    /// For an overlap: the instances that processed it.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub instances: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Ownership {
    pub instance: String,
    pub assigned_at: String,
    /// `revoked`, `lost`, `stopped` or `crashed`; `None` while it still owns it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub released_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub released_by: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Move {
    pub from: String,
    pub to: String,
    /// How the previous owner let go: `revoked`, `lost`, `stopped` or `crashed`.
    pub released_by: String,
    pub released_at: String,
    pub assigned_at: String,
    /// From the release to the new assignment: one rebalance round after a
    /// stop, `session.timeout.ms` after a crash.
    pub seconds: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PartitionEvidence {
    pub partition: i32,
    pub ranges: usize,
    /// Σ records of the ranges (with duplicates).
    pub records: u64,
    /// Distinct offsets processed.
    pub covered: u64,
    pub duplicates: u64,
    pub overlaps: Vec<Span>,
    /// Offsets in the expected interval that no range covers.
    pub gaps: u64,
    pub missing: Vec<Span>,
    /// The expected interval: the log start (if known, else the first range) to
    /// the last processed offset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_from: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_processed: Option<i64>,
    /// The log end at the time of the analysis, if known: `high − last − 1` is unconsumed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub high: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unconsumed: Option<i64>,
    pub owners: Vec<Ownership>,
    pub moves: Vec<Move>,
    /// Instances that processed records of this partition.
    pub processed_by: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Evidence {
    pub group: String,
    pub topic: String,
    pub events: usize,
    pub records: u64,
    pub covered: u64,
    pub duplicates: u64,
    pub gaps: u64,
    /// Partitions that changed owner (to another instance).
    pub moved: Vec<i32>,
    pub partitions: Vec<PartitionEvidence>,
}

fn time(at: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(at)
        .ok()
        .map(|t| t.with_timezone(&Utc))
}

fn seconds(from: &str, to: &str) -> f64 {
    match (time(from), time(to)) {
        (Some(a), Some(b)) => (b - a).num_milliseconds() as f64 / 1000.0,
        _ => f64::NAN,
    }
}

/// The `{topic, partition}` entries of `details.partitions` on `topic`.
fn partitions_of(details: &Value, topic: &str) -> Vec<i32> {
    details
        .get("partitions")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter(|p| p.get("topic").and_then(Value::as_str) == Some(topic))
                .filter_map(|p| p.get("partition")?.as_i64())
                .map(|p| p as i32)
                .collect()
        })
        .unwrap_or_default()
}

struct Range {
    instance: String,
    first: i64,
    last: i64,
    records: u64,
}

/// Overlaps and holes of `ranges` over `[from, to]` (inclusive; `to` = the last processed offset).
fn sweep(ranges: &[Range], from: i64) -> (u64, u64, Vec<Span>, u64, Vec<Span>) {
    // Boundaries: (offset, +1 start | −1 end+1, range index).
    let mut edges: Vec<(i64, i32, usize)> = Vec::with_capacity(ranges.len() * 2);
    for (i, r) in ranges.iter().enumerate() {
        edges.push((r.first, 1, i));
        edges.push((r.last + 1, -1, i));
    }
    // Ends before starts at the same offset: adjacent ranges don't overlap.
    edges.sort_by_key(|(o, d, _)| (*o, *d));
    let (mut covered, mut duplicates, mut gaps) = (0u64, 0u64, 0u64);
    let (mut overlaps, mut missing) = (Vec::new(), Vec::new());
    let mut active: Vec<usize> = Vec::new();
    let mut at = from;
    for (offset, delta, i) in edges {
        if offset > at {
            let len = (offset - at) as u64;
            match active.len() {
                0 => {
                    gaps += len;
                    if missing.len() < MAX_SPANS {
                        missing.push(Span {
                            first: at,
                            last: offset - 1,
                            instances: vec![],
                        });
                    }
                }
                n => {
                    covered += len;
                    if n > 1 {
                        duplicates += len * (n as u64 - 1);
                        if overlaps.len() < MAX_SPANS {
                            let mut who: Vec<String> =
                                active.iter().map(|j| ranges[*j].instance.clone()).collect();
                            who.sort();
                            who.dedup();
                            // Extend the previous span when it continues with the same instances.
                            match overlaps.last_mut() {
                                Some(Span {
                                    last, instances, ..
                                }) if *last == at - 1 && *instances == who => *last = offset - 1,
                                _ => overlaps.push(Span {
                                    first: at,
                                    last: offset - 1,
                                    instances: who,
                                }),
                            }
                        }
                    }
                }
            }
            at = offset;
        }
        if delta > 0 {
            active.push(i);
        } else if let Some(pos) = active.iter().position(|j| *j == i) {
            active.swap_remove(pos);
        }
    }
    (covered, duplicates, overlaps, gaps, missing)
}

/// Analyse the timeline of `group` on `topic`. `marks` are the partitions' (log
/// start, log end) when known, which also adds partitions nobody processed.
pub fn analyse(
    events: &[LabEvent],
    group: &str,
    topic: &str,
    marks: &BTreeMap<i32, (i64, i64)>,
) -> Evidence {
    let mut relevant: Vec<&LabEvent> = events
        .iter()
        .filter(|e| e.component == LAB_CONSUMER)
        .filter(|e| e.details.get("group").and_then(Value::as_str) == Some(group))
        .collect();
    relevant.sort_by(|a, b| a.at.cmp(&b.at));

    let mut ranges: BTreeMap<i32, Vec<Range>> = BTreeMap::new();
    // A crash's evidence file can repeat a range that was written just before the crash.
    let mut seen: std::collections::HashSet<(&str, i64, i64, i64, u64)> = Default::default();
    let mut owners: BTreeMap<i32, Vec<Ownership>> = BTreeMap::new();
    let mut moves: BTreeMap<i32, Vec<Move>> = BTreeMap::new();
    // The last release of each partition, waiting for the next assignment.
    let mut released: BTreeMap<i32, Ownership> = BTreeMap::new();
    for e in &relevant {
        let d = &e.details;
        match e.kind.as_str() {
            "processed" if d.get("topic").and_then(Value::as_str) == Some(topic) => {
                let (Some(p), Some(first), Some(last)) = (
                    d.get("partition").and_then(Value::as_i64),
                    d.get("first").and_then(Value::as_i64),
                    d.get("last").and_then(Value::as_i64),
                ) else {
                    continue;
                };
                let records = d
                    .get("records")
                    .and_then(Value::as_u64)
                    .unwrap_or((last - first + 1).max(0) as u64);
                if last < first || !seen.insert((e.instance.as_str(), p, first, last, records)) {
                    continue;
                }
                ranges.entry(p as i32).or_default().push(Range {
                    instance: e.instance.clone(),
                    first,
                    last,
                    records,
                });
            }
            "assigned" => {
                for p in partitions_of(d, topic) {
                    if let Some(prev) = released.remove(&p) {
                        moves.entry(p).or_default().push(Move {
                            from: prev.instance.clone(),
                            to: e.instance.clone(),
                            released_by: prev.released_by.clone().unwrap_or_default(),
                            released_at: prev.released_at.clone().unwrap_or_default(),
                            assigned_at: e.at.clone(),
                            seconds: seconds(
                                prev.released_at.as_deref().unwrap_or_default(),
                                &e.at,
                            ),
                        });
                    }
                    owners.entry(p).or_default().push(Ownership {
                        instance: e.instance.clone(),
                        assigned_at: e.at.clone(),
                        released_at: None,
                        released_by: None,
                    });
                }
            }
            kind @ ("revoked" | "lost" | "stopped" | "crashed") => {
                for p in partitions_of(d, topic) {
                    let Some(o) = owners.get_mut(&p).and_then(|v| {
                        v.iter_mut()
                            .rev()
                            .find(|o| o.instance == e.instance && o.released_at.is_none())
                    }) else {
                        continue;
                    };
                    o.released_at = Some(e.at.clone());
                    o.released_by = Some(kind.to_owned());
                    released.insert(p, o.clone());
                }
            }
            _ => {}
        }
    }

    let mut parts: Vec<i32> = ranges
        .keys()
        .chain(owners.keys())
        .chain(marks.keys())
        .copied()
        .collect();
    parts.sort_unstable();
    parts.dedup();
    let mut out = Evidence {
        group: group.to_owned(),
        topic: topic.to_owned(),
        events: relevant.len(),
        records: 0,
        covered: 0,
        duplicates: 0,
        gaps: 0,
        moved: vec![],
        partitions: vec![],
    };
    for p in parts {
        let rs = ranges.remove(&p).unwrap_or_default();
        let mark = marks.get(&p).copied();
        let last = rs.iter().map(|r| r.last).max();
        let from = mark
            .map(|(low, _)| low)
            .or_else(|| rs.iter().map(|r| r.first).min());
        let (covered, duplicates, overlaps, gaps, missing) = match from {
            Some(from) => sweep(&rs, from),
            None => (0, 0, vec![], 0, vec![]),
        };
        let mut processed_by = BTreeMap::new();
        for r in &rs {
            *processed_by.entry(r.instance.clone()).or_insert(0) += r.records;
        }
        let records: u64 = rs.iter().map(|r| r.records).sum();
        let moves = moves.remove(&p).unwrap_or_default();
        if moves.iter().any(|m| m.from != m.to) {
            out.moved.push(p);
        }
        let high = mark.map(|(_, high)| high);
        out.records += records;
        out.covered += covered;
        out.duplicates += duplicates;
        out.gaps += gaps;
        out.partitions.push(PartitionEvidence {
            partition: p,
            ranges: rs.len(),
            records,
            covered,
            duplicates,
            overlaps,
            gaps,
            missing,
            expected_from: from,
            last_processed: last,
            unconsumed: high.map(|h| (h - last.map_or(from.unwrap_or(h), |l| l + 1)).max(0)),
            high,
            owners: owners.remove(&p).unwrap_or_default(),
            moves,
            processed_by,
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ev(instance: &str, at: &str, kind: &str, details: Value) -> LabEvent {
        LabEvent {
            component: LAB_CONSUMER.into(),
            instance: instance.into(),
            at: format!("2026-12-21T17:00:{at}.000000Z"),
            kind: kind.into(),
            sim_time: None,
            details,
        }
    }

    fn parts(ps: &[i32]) -> Value {
        json!({"group": "g", "partitions": ps.iter().map(|p| json!({"topic": "t", "partition": p})).collect::<Vec<_>>()})
    }

    fn processed(instance: &str, at: &str, p: i32, first: i64, last: i64) -> LabEvent {
        ev(
            instance,
            at,
            "processed",
            json!({"group": "g", "topic": "t", "partition": p, "first": first, "last": last,
                   "records": last - first + 1, "session": 1}),
        )
    }

    #[test]
    fn a_stop_moves_partitions_without_duplicates_or_gaps() {
        let events = vec![
            ev("c-0", "00", "assigned", parts(&[0])),
            ev("c-1", "00", "assigned", parts(&[1])),
            processed("c-0", "01", 0, 0, 99),
            processed("c-1", "01", 1, 0, 49),
            ev("c-1", "02", "stopped", parts(&[1])),
            ev("c-0", "05", "assigned", parts(&[1])),
            processed("c-0", "06", 1, 50, 120),
            // Another group's events are ignored.
            ev(
                "c-2",
                "06",
                "processed",
                json!({"group": "other", "topic": "t", "partition": 1, "first": 0, "last": 999}),
            ),
        ];
        let marks = BTreeMap::from([(0, (0, 100)), (1, (0, 130))]);
        let e = analyse(&events, "g", "t", &marks);
        assert_eq!((e.duplicates, e.gaps, e.moved.clone()), (0, 0, vec![1]));
        let p1 = &e.partitions[1];
        assert_eq!((p1.covered, p1.unconsumed), (121, Some(9)));
        assert_eq!(p1.moves.len(), 1);
        let m = &p1.moves[0];
        assert_eq!(
            (m.from.as_str(), m.to.as_str(), m.released_by.as_str()),
            ("c-1", "c-0", "stopped")
        );
        assert!((m.seconds - 3.0).abs() < 1e-9);
        assert_eq!(e.partitions[0].unconsumed, Some(0));
    }

    #[test]
    fn a_crash_reprocesses_from_the_committed_offset() {
        // c-1 processed 0..=80 but its last commit was 60: c-0 starts again at 60.
        let events = vec![
            ev("c-1", "00", "assigned", parts(&[3])),
            processed("c-1", "01", 3, 0, 40),
            processed("c-1", "02", 3, 41, 80),
            ev("c-1", "03", "crashed", parts(&[3])),
            // The crash file repeats a range written just before the crash: not a duplicate.
            processed("c-1", "03", 3, 41, 80),
            ev("c-0", "48", "assigned", parts(&[3])),
            processed("c-0", "49", 3, 60, 200),
        ];
        let e = analyse(&events, "g", "t", &BTreeMap::new());
        let p = &e.partitions[0];
        assert_eq!(
            (p.duplicates, p.gaps, p.covered, p.records),
            (21, 0, 201, 222)
        );
        assert_eq!(
            p.overlaps,
            vec![Span {
                first: 60,
                last: 80,
                instances: vec!["c-0".into(), "c-1".into()]
            }]
        );
        assert_eq!(p.moves[0].released_by, "crashed");
        assert!((p.moves[0].seconds - 45.0).abs() < 1e-9);
        assert_eq!(p.processed_by.get("c-1"), Some(&81));
    }

    #[test]
    fn holes_between_ranges_and_before_the_first_are_gaps() {
        // At-most-once: committed 100 before processing; crashed after 70; the next owner starts at 100.
        let events = vec![
            processed("c-1", "01", 0, 10, 70),
            processed("c-0", "09", 0, 100, 150),
        ];
        let marks = BTreeMap::from([(0, (0, 151))]);
        let e = analyse(&events, "g", "t", &marks);
        let p = &e.partitions[0];
        assert_eq!((p.gaps, p.duplicates), (10 + 29, 0));
        assert_eq!(
            p.missing,
            vec![
                Span {
                    first: 0,
                    last: 9,
                    instances: vec![]
                },
                Span {
                    first: 71,
                    last: 99,
                    instances: vec![]
                }
            ]
        );
        // A static member that returns gets its own partitions back: no move to another instance.
        let back = vec![
            ev("c-1", "00", "assigned", parts(&[2])),
            ev("c-1", "10", "crashed", parts(&[2])),
            ev("c-1", "30", "assigned", parts(&[2])),
        ];
        let e = analyse(&back, "g", "t", &BTreeMap::new());
        assert!(e.moved.is_empty());
        assert_eq!(e.partitions[0].moves[0].from, "c-1");
    }
}
