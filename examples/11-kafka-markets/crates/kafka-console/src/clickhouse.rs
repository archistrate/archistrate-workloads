//! The ClickHouse page (K.7a, DESIGN §7.6): the same trades through each ingestion
//! path, one table per path, read with a user that may only `SELECT`.
//! * `GET /api/clickhouse`: per replica the rows and the newest record, per path
//!   how long a record takes, the newest bars, and what the Kafka engine refused;
//! * `GET /api/clickhouse/reconcile`: each table's rows against the auditor's count.
//!
//! **How the counts compare exactly.** The auditor reports what it read of each
//! partition: first and last offset, records, poison. A path has every row up to
//! its group's committed offsets, because every path commits after the insert. So
//! the page keeps the auditor's recent answers and compares each path with the
//! newest one that its group has fully committed past. Kafka Connect (K.7b) has no
//! place to check a record, so its table can hold rows that are no trades: they are
//! counted apart.
//!
//! | Variable | Meaning |
//! |---|---|
//! | `CONSOLE_CLICKHOUSE_URL` | HTTPS URL of the client Service; unset = no ClickHouse tier |
//! | `CONSOLE_CLICKHOUSE_REPLICAS` | comma-separated URLs of the single servers, for the per-replica rows |
//! | `CONSOLE_CLICKHOUSE_CA` | PEM file of its CA |
//! | `CONSOLE_CLICKHOUSE_USER`, `CONSOLE_CLICKHOUSE_PASSWORD` | the read-only SQL user |
//! | `CONSOLE_CLICKHOUSE_DATABASE` | default `ex11_markets` |
//! | `CONSOLE_KAFKA_CONNECT` | name of the `KafkaConnect` resource; unset = no Connect path |

use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use axum::Json;
use axum::extract::State;
use ex11_common::topics;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::api::{ApiError, Shared, Viewer};
use crate::kube::Kube;
use crate::{lake, required, var};

/// An ingestion path: its table and the consumer group that fills it.
struct Path {
    table: &'static str,
    title: &'static str,
    group: &'static str,
    /// The `KafkaConnector` behind it.
    connector: Option<&'static str>,
}

/// The connector that experiment A3 creates for its duration.
const CONTROL: &str = "trades-at-least-once";

const PATHS: [Path; 4] = [
    Path {
        table: "trades_kafka_engine",
        title: "Kafka engine",
        group: topics::CLICKHOUSE_GROUP,
        connector: None,
    },
    Path {
        table: "trades_connect",
        title: "Kafka Connect",
        group: "ex11.connect.trades",
        connector: Some("trades"),
    },
    Path {
        table: "trades_connect_at_least_once",
        title: "Kafka Connect, at least once",
        group: "ex11.connect.trades-at-least-once",
        connector: Some(CONTROL),
    },
    Path {
        table: "trades_consumer",
        title: "ch-sink",
        group: "ex11.ch-sink",
        connector: None,
    },
];

/// A row that ch-sink and the Kafka engine's view would have let in.
const IS_TRADE: &str = "seq > 0 AND price > 0 AND size > 0";

/// The auditor is asked at most this often, and this many different answers are kept.
const SNAPSHOT_EVERY: Duration = Duration::from_secs(5);
const SNAPSHOTS: usize = 60;
/// An answer is used once it is this old. One replica acknowledges an INSERT, and the count may
/// run on the other one: without the wait, its newest rows looked missing now and then (K.7b).
const REPLICATED: Duration = Duration::from_secs(10);

pub struct ClickHouse {
    http: reqwest::Client,
    url: String,
    replicas: Vec<String>,
    user: String,
    password: String,
    database: String,
    /// The `KafkaConnect` resource, if the example runs with one.
    connect: Option<String>,
    snapshots: Mutex<Snapshots>,
}

impl ClickHouse {
    pub fn from_env() -> Result<Option<Self>> {
        let Some(url) = var("CONSOLE_CLICKHOUSE_URL") else {
            return Ok(None);
        };
        let mut http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(20));
        if let Some(path) = var("CONSOLE_CLICKHOUSE_CA") {
            let pem = std::fs::read(&path).with_context(|| format!("reading {path}"))?;
            http = http.tls_built_in_root_certs(false);
            for cert in reqwest::Certificate::from_pem_bundle(&pem)? {
                http = http.add_root_certificate(cert);
            }
        }
        Ok(Some(Self {
            http: http.build()?,
            url,
            replicas: var("CONSOLE_CLICKHOUSE_REPLICAS")
                .unwrap_or_default()
                .split(',')
                .map(str::trim)
                .filter(|u| !u.is_empty())
                .map(str::to_owned)
                .collect(),
            user: required("CONSOLE_CLICKHOUSE_USER")?,
            password: required("CONSOLE_CLICKHOUSE_PASSWORD")?,
            database: var("CONSOLE_CLICKHOUSE_DATABASE").unwrap_or_else(|| "ex11_markets".into()),
            connect: var("CONSOLE_KAFKA_CONNECT"),
            snapshots: Mutex::default(),
        }))
    }

    /// The connectors of the Connect cluster, or why they can't be read. `None` without one.
    async fn connectors(&self, kube: &Kube) -> Option<Result<Vec<Value>>> {
        let (cluster, ns) = (self.connect.as_ref()?, Kube::namespace()?);
        let path = format!("/apis/kafka.strimzi.io/v1/namespaces/{ns}/kafkaconnectors");
        Some(kube.list(&path).await.map(|i| connectors(cluster, &i)))
    }

    async fn query<T: DeserializeOwned>(&self, url: &str, sql: String) -> Result<Vec<T>> {
        #[derive(Deserialize)]
        struct Answer<T> {
            data: Vec<T>,
        }
        let resp = self
            .http
            .post(url)
            .query(&[
                ("database", self.database.as_str()),
                ("default_format", "JSON"),
                ("output_format_json_quote_64bit_integers", "0"),
            ])
            .header("X-ClickHouse-User", &self.user)
            .header("X-ClickHouse-Key", &self.password)
            .body(sql)
            .send()
            .await
            .map_err(|e| anyhow!("ClickHouse is not reachable: {}", e.without_url()))?;
        let status = resp.status();
        let body = resp.bytes().await?;
        if !status.is_success() {
            let text: String = String::from_utf8_lossy(&body).chars().take(300).collect();
            return Err(anyhow!("ClickHouse answered {status}: {}", text.trim()));
        }
        let answer: Answer<T> = serde_json::from_slice(&body).context("ClickHouse's answer")?;
        Ok(answer.data)
    }
}

fn enabled(s: &Shared) -> Result<&ClickHouse, ApiError> {
    s.clickhouse
        .as_ref()
        .ok_or_else(|| ApiError::NotFound("the example runs without ClickHouse".into()))
}

/// What Strimzi reports about the connectors of one Connect cluster: the state of each
/// connector and task, and the first line of a failed one's stack trace.
fn connectors(cluster: &str, items: &[Value]) -> Vec<Value> {
    let failure = |v: &Value| {
        v["trace"]
            .as_str()
            .and_then(|t| t.lines().next())
            .map(|l| l.chars().take(400).collect::<String>())
    };
    items
        .iter()
        .filter(|i| i["metadata"]["labels"]["strimzi.io/cluster"] == cluster)
        .map(|i| {
            let status = &i["status"]["connectorStatus"];
            let tasks: Vec<Value> = status["tasks"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|t| json!({"id": t["id"], "state": t["state"], "error": failure(t)}))
                .collect();
            json!({
                "name": i["metadata"]["name"],
                "state": status["connector"]["state"],
                "error": failure(&status["connector"]),
                "tasks": tasks,
                // Strimzi drops the count once the connector runs again for a while.
                "restarts": i["status"]["autoRestart"]["count"].as_u64().unwrap_or(0),
                "exactly_once": i["spec"]["config"]["exactlyOnce"] == true,
            })
        })
        .collect()
}

/// The paths this deployment has: A3's control only while its connector exists.
fn paths(connectors: &Option<Result<Vec<Value>>>) -> Vec<&'static Path> {
    let control = connectors
        .as_ref()
        .and_then(|r| r.as_ref().ok())
        .is_some_and(|c| c.iter().any(|c| c["name"] == CONTROL));
    PATHS
        .iter()
        .filter(|p| match p.connector {
            None => true,
            Some(CONTROL) => control,
            Some(_) => connectors.is_some(),
        })
        .collect()
}

/// The same `SELECT` for every path.
fn per_path(paths: &[&Path], select: impl Fn(&str) -> String) -> String {
    paths
        .iter()
        .map(|p| select(p.table))
        .collect::<Vec<_>>()
        .join(" UNION ALL ")
}

/// `https://host-0.x.svc:8443` → `host-0`.
fn server_name(url: &str) -> &str {
    let host = url.split_once("://").map_or(url, |(_, rest)| rest);
    host.split(['.', ':', '/']).next().unwrap_or(host)
}

/// `GET /api/clickhouse`.
pub async fn view(_: Viewer, State(s): State<Shared>) -> Result<Json<Value>, ApiError> {
    let ch = enabled(&s)?;
    let connectors = ch.connectors(&s.kube).await;
    let paths = paths(&connectors);
    // `now` is the server's clock, which also stamped the records: the ages need no other clock.
    let tables = per_path(&paths, |t| {
        format!(
            "SELECT '{t}' AS table, (SELECT count() FROM {t}) AS rows, \
             (SELECT if(count() = 0, NULL, dateDiff('millisecond', max(kafka_timestamp), now64(3))) \
              FROM {t} WHERE kafka_timestamp > now() - INTERVAL 1 HOUR) AS newest_age_ms"
        )
    });
    let latency = per_path(&paths, |t| {
        format!(
            "SELECT '{t}' AS table, count() AS records, \
             quantile(0.5)(dateDiff('millisecond', kafka_timestamp, inserted_at)) AS p50_ms, \
             quantile(0.99)(dateDiff('millisecond', kafka_timestamp, inserted_at)) AS p99_ms \
             FROM {t} WHERE kafka_timestamp > now() - INTERVAL 5 MINUTE"
        )
    });
    // `b.` in the WHERE: without it the names are the strings of the SELECT.
    let bars = "WITH (SELECT max((sim_date, window_start)) FROM bars_1m_state) AS newest \
                SELECT security_id, ticker, toString(b.sim_date) AS sim_date, \
                toString(b.window_start) AS window_start, toFloat64(b.open) AS open, toFloat64(b.high) AS high, \
                toFloat64(b.low) AS low, toFloat64(b.close) AS close, volume, vwap, trade_count FROM bars_1m AS b \
                WHERE b.sim_date = newest.1 AND b.window_start = newest.2 ORDER BY volume DESC LIMIT 10"
        .to_owned();
    let errors = "SELECT count() AS records, argMax(error, inserted_at) AS last_error, \
                  argMax(concat(toString(kafka_partition), '/', toString(kafka_offset)), inserted_at) AS last_at \
                  FROM trades_kafka_errors"
        .to_owned();
    let replicas = futures_util::future::join_all(ch.replicas.iter().map(|url| {
        let sql = tables.clone();
        async move {
            // A stopped replica is a finding, not an error of the page.
            match ch.query::<Value>(url, sql).await {
                Ok(t) => json!({"name": server_name(url), "tables": t, "error": null}),
                Err(e) => {
                    json!({"name": server_name(url), "tables": [], "error": format!("{e:#}")})
                }
            }
        }
    }));
    let connect = match connectors {
        None => Value::Null,
        Some(Ok(c)) => json!({"connectors": c, "error": null}),
        Some(Err(e)) => json!({"connectors": [], "error": format!("{e:#}")}),
    };
    let (replicas, latency, bars, errors) = tokio::join!(
        replicas,
        ch.query::<Value>(&ch.url, latency),
        ch.query::<Value>(&ch.url, bars),
        ch.query::<Value>(&ch.url, errors),
    );
    let paths: Vec<Value> = paths
        .iter()
        .map(|p| json!({"table": p.table, "title": p.title, "group": p.group, "connector": p.connector}))
        .collect();
    Ok(Json(json!({
        "database": ch.database,
        "paths": paths,
        "replicas": replicas,
        "connect": connect,
        "latency": latency?,
        "bars": bars?,
        "errors": errors?.first(),
    })))
}

/// What the auditor read of one partition of the trades topic.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Span {
    first: i64,
    last: i64,
    records: u64,
    poison: u64,
}

#[derive(Debug, Clone)]
struct Snapshot {
    at: Instant,
    time: String,
    clean: bool,
    spans: BTreeMap<i32, Span>,
}

#[derive(Default)]
struct Snapshots {
    asked: Option<Instant>,
    /// Oldest first; an answer equal to the last one isn't kept (a simulated night).
    kept: VecDeque<Snapshot>,
}

impl Snapshots {
    fn push(&mut self, s: Snapshot) {
        if s.spans.is_empty() || self.kept.back().is_some_and(|k| k.spans == s.spans) {
            return;
        }
        // Another view (a reset, a restart): the older answers belong to the old one.
        if self.kept.back().is_some_and(|k| !same_view(k, &s)) {
            self.kept.clear();
        }
        self.kept.push_back(s);
        if self.kept.len() > SNAPSHOTS {
            self.kept.pop_front();
        }
    }

    /// The newest answer that is at least `age` old and lies wholly before `committed` (the
    /// next offset per partition).
    fn covered(&self, committed: &BTreeMap<i32, i64>, age: Duration) -> Option<Snapshot> {
        self.kept
            .iter()
            .rev()
            .filter(|s| s.at.elapsed() >= age)
            .find(|s| {
                s.spans
                    .iter()
                    .all(|(p, span)| committed.get(p).is_some_and(|c| *c > span.last))
            })
            .cloned()
    }
}

/// A view starts each partition at a fixed offset and only grows.
fn same_view(old: &Snapshot, new: &Snapshot) -> bool {
    old.spans.iter().all(|(p, o)| {
        new.spans
            .get(p)
            .is_some_and(|n| n.first == o.first && n.records >= o.records)
    })
}

fn spans(report: &Value) -> BTreeMap<i32, Span> {
    let prefix = format!("{}/", topics::TRADES);
    report["offsets"]
        .as_object()
        .into_iter()
        .flatten()
        .filter_map(|(k, v)| {
            let partition = k.strip_prefix(&prefix)?.parse().ok()?;
            Some((partition, serde_json::from_value(v.clone()).ok()?))
        })
        .collect()
}

/// A table's rows in one partition's span.
#[derive(Debug, Clone, Default, Deserialize)]
struct Rows {
    partition: i32,
    rows: u64,
    /// Different offsets among them.
    offsets: u64,
    /// Rows that are no trades, not counted in `rows`.
    #[serde(default)]
    invalid: u64,
}

#[derive(Debug, Deserialize)]
struct Oldest {
    partition: i32,
    first: i64,
}

/// One table against one answer of the auditor.
fn compare(snapshot: &Snapshot, rows: &[Rows], oldest: &[Oldest]) -> Value {
    let (mut duplicates, mut missing, mut invalid) = (0i64, 0i64, 0u64);
    let mut expired = false;
    let partitions: Vec<Value> = snapshot
        .spans
        .iter()
        .map(|(p, span)| {
            let got = rows
                .iter()
                .find(|r| r.partition == *p)
                .cloned()
                .unwrap_or_default();
            let expected = span.records.saturating_sub(span.poison);
            let dup = got.rows.saturating_sub(got.offsets) as i64;
            // Negative: rows for records the auditor calls poison.
            let miss = expected as i64 - got.offsets as i64;
            duplicates += dup;
            missing += miss.abs();
            invalid += got.invalid;
            // The table keeps a day; the auditor's view may be older.
            expired |= miss > 0
                && oldest
                    .iter()
                    .any(|o| o.partition == *p && o.first > span.first);
            json!({"partition": p, "first": span.first, "last": span.last, "poison": span.poison,
                   "expected": expected, "rows": got.rows, "duplicates": dup, "missing": miss})
        })
        .collect();
    let state = match (duplicates, missing) {
        (0, 0) => "equal",
        _ if expired => "expired",
        _ => "different",
    };
    json!({"state": state, "as_of": snapshot.time, "age_s": snapshot.at.elapsed().as_secs(),
           "auditor_clean": snapshot.clean, "duplicates": duplicates, "missing": missing,
           "invalid": invalid, "partitions": partitions})
}

/// `GET /api/clickhouse/reconcile`.
pub async fn reconcile(_: Viewer, State(s): State<Shared>) -> Result<Json<Value>, ApiError> {
    let ch = enabled(&s)?;
    let due = {
        let mut snaps = ch.snapshots.lock().expect("snapshots lock");
        let due = snaps.asked.is_none_or(|t| t.elapsed() >= SNAPSHOT_EVERY);
        if due {
            snaps.asked = Some(Instant::now());
        }
        due
    };
    if due {
        let report = lake::fetch_report(&s.lake).await?;
        ch.snapshots.lock().expect("snapshots lock").push(Snapshot {
            at: Instant::now(),
            time: ex11_common::now(),
            clean: {
                let trades = &report["topics"][topics::TRADES];
                trades["missing"] == 0 && trades["duplicates"] == 0
            },
            spans: spans(&report),
        });
    }
    let paths = paths(&ch.connectors(&s.kube).await);
    let paths = futures_util::future::try_join_all(paths.iter().map(|p| path(&s, ch, p))).await?;
    Ok(Json(json!({"topic": topics::TRADES, "paths": paths})))
}

async fn path(s: &Shared, ch: &ClickHouse, p: &Path) -> Result<Value, ApiError> {
    let committed: BTreeMap<i32, i64> = s
        .kafka
        .committed(p.group)
        .await?
        .into_iter()
        .filter(|c| c.topic == topics::TRADES)
        .map(|c| (c.partition, c.offset))
        .collect();
    let snapshot = ch
        .snapshots
        .lock()
        .expect("snapshots lock")
        .covered(&committed, REPLICATED);
    let mut out = match snapshot {
        // The group hasn't committed past any answer of the auditor yet: seconds, or its lag.
        None => json!({"state": "waiting", "partitions": []}),
        Some(snap) => {
            let (rows, oldest) = tokio::join!(
                ch.query::<Rows>(&ch.url, rows_sql(p.table, &snap.spans)),
                ch.query::<Oldest>(
                    &ch.url,
                    format!(
                        "SELECT kafka_partition AS partition, min(kafka_offset) AS first FROM {} \
                         GROUP BY partition",
                        p.table
                    )
                ),
            );
            compare(&snap, &rows?, &oldest?)
        }
    };
    out["table"] = p.table.into();
    out["title"] = p.title.into();
    out["group"] = p.group.into();
    Ok(out)
}

/// Rows and different offsets per partition. Aggregating in the order of the
/// sorting key keeps the memory flat for millions of offsets.
fn rows_sql(table: &str, spans: &BTreeMap<i32, Span>) -> String {
    let ranges: Vec<String> = spans
        .iter()
        .map(|(p, s)| {
            format!(
                "(kafka_partition = {p} AND kafka_offset BETWEEN {} AND {})",
                s.first, s.last
            )
        })
        .collect();
    format!(
        "SELECT kafka_partition AS partition, sum(n) AS rows, countIf(n > 0) AS offsets, sum(bad) AS invalid FROM \
         (SELECT kafka_partition, kafka_offset, countIf({IS_TRADE}) AS n, count() - n AS bad FROM {table} WHERE {} \
          GROUP BY kafka_partition, kafka_offset) \
         GROUP BY partition SETTINGS optimize_aggregation_in_order = 1",
        ranges.join(" OR ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snap(spans: &[(i32, i64, i64, u64, u64)]) -> Snapshot {
        Snapshot {
            at: Instant::now(),
            time: "2026-12-22T18:00:00.000000Z".into(),
            clean: true,
            spans: spans
                .iter()
                .map(|&(p, first, last, records, poison)| {
                    (
                        p,
                        Span {
                            first,
                            last,
                            records,
                            poison,
                        },
                    )
                })
                .collect(),
        }
    }

    fn rows(r: &[(i32, u64, u64)]) -> Vec<Rows> {
        r.iter()
            .map(|&(partition, rows, offsets)| Rows {
                partition,
                rows,
                offsets,
                invalid: 0,
            })
            .collect()
    }

    #[test]
    fn spans_come_from_the_trades_partitions_only() {
        let report = json!({"offsets": {
            "ex11.markets.trades.v1/3": {"first": 5, "last": 9, "records": 5, "poison": 1},
            "ex11.markets.quotes.v1/3": {"first": 0, "last": 9, "records": 10, "poison": 0}}});
        assert_eq!(spans(&report), snap(&[(3, 5, 9, 5, 1)]).spans);
        // An auditor without the field: nothing to compare with, no panic.
        assert!(spans(&json!({})).is_empty());
    }

    #[test]
    fn the_newest_answer_before_every_committed_offset_is_used() {
        let mut s = Snapshots::default();
        for last in [10, 20, 30] {
            s.push(snap(&[
                (0, 0, last, last as u64 + 1, 0),
                (1, 0, last, last as u64 + 1, 0),
            ]));
        }
        s.push(snap(&[(0, 0, 30, 31, 0), (1, 0, 30, 31, 0)]));
        assert_eq!(s.kept.len(), 3, "an unchanged answer isn't kept");
        let at = |c0, c1| {
            s.covered(&BTreeMap::from([(0, c0), (1, c1)]), Duration::ZERO)
                .map(|x| x.spans[&0].last)
        };
        // Committed is the next offset: 21 covers 20, and 20 doesn't.
        assert_eq!(at(21, 99), Some(20));
        assert_eq!(at(20, 99), Some(10));
        assert_eq!(at(99, 5), None);
        assert!(
            s.covered(&BTreeMap::from([(0, 99)]), Duration::ZERO)
                .is_none()
        );
        // Too fresh: the other replica may not have its rows yet.
        let all = BTreeMap::from([(0, 99), (1, 99)]);
        assert!(s.covered(&all, Duration::from_secs(60)).is_none());
        // A view reset starts at another offset: the old answers would mix two views.
        s.push(snap(&[(0, 25, 40, 16, 0), (1, 25, 40, 16, 0)]));
        assert_eq!(s.kept.len(), 1);
    }

    #[test]
    fn duplicates_and_holes_are_told_apart() {
        // Partition 1 has a poison record, which no table holds.
        let s = snap(&[(0, 0, 99, 100, 0), (1, 0, 99, 100, 1)]);
        let v = compare(&s, &rows(&[(0, 100, 100), (1, 99, 99)]), &[]);
        assert_eq!(v["state"], "equal");
        let v = compare(&s, &rows(&[(0, 150, 100), (1, 98, 98)]), &[]);
        assert_eq!(
            (&v["state"], &v["duplicates"], &v["missing"]),
            (&json!("different"), &json!(50), &json!(1))
        );
        // A partition without any row is all missing.
        let v = compare(&s, &rows(&[(0, 100, 100)]), &[]);
        assert_eq!(v["missing"], json!(99));
        // The table's oldest row is newer than the view's start: the TTL took them.
        let old = [Oldest {
            partition: 0,
            first: 40,
        }];
        let v = compare(&s, &rows(&[(0, 60, 60), (1, 99, 99)]), &old);
        assert_eq!(v["state"], "expired");
    }

    #[test]
    fn a_failed_task_shows_why_and_foreign_connectors_stay_out() {
        let item = |cluster: &str, task: Value| {
            json!({"metadata": {"name": "trades", "labels": {"strimzi.io/cluster": cluster}},
                   "spec": {"config": {"exactlyOnce": true}},
                   "status": {"autoRestart": {"count": 2},
                              "connectorStatus": {"connector": {"state": "RUNNING"}, "tasks": [task]}}})
        };
        let failed =
            json!({"id": 0, "state": "FAILED", "trace": "ConnectException: gave up\n\tat x.y.Z"});
        let got = connectors(
            "ex11",
            &[item("ex11", failed.clone()), item("other", failed)],
        );
        assert_eq!(
            got,
            [
                json!({"name": "trades", "state": "RUNNING", "error": null, "restarts": 2,
                    "tasks": [{"id": 0, "state": "FAILED", "error": "ConnectException: gave up"}],
                    "exactly_once": true})
            ]
        );
        // Right after its creation a connector has no status at all.
        let new = json!({"metadata": {"name": "trades", "labels": {"strimzi.io/cluster": "ex11"}}});
        assert_eq!(connectors("ex11", &[new])[0]["tasks"], json!([]));
    }

    #[test]
    fn the_connect_paths_follow_the_deployment() {
        let tables = |c| paths(&c).iter().map(|p| p.table).collect::<Vec<_>>();
        let two = ["trades_kafka_engine", "trades_consumer"];
        let three = ["trades_kafka_engine", "trades_connect", "trades_consumer"];
        assert_eq!(tables(None), two);
        // The path stays when its connector can't be read, or was deleted by hand.
        assert_eq!(tables(Some(Err(anyhow!("403")))), three);
        assert_eq!(tables(Some(Ok(vec![]))), three);
        let both = vec![json!({"name": "trades"}), json!({"name": CONTROL})];
        assert_eq!(tables(Some(Ok(both))).len(), 4);
    }

    #[test]
    fn a_servers_name_is_its_first_label() {
        assert_eq!(
            server_name("https://clickhouse-clickhouse-0-1-0.x.svc:8443"),
            "clickhouse-clickhouse-0-1-0"
        );
    }
}
