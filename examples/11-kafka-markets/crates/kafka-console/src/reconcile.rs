//! Batch against stream (K.5b, DESIGN §5.1 "Spark: reconcile", §7.4): a run of
//! `reconcile.py` recomputes one simulated date's bars from the raw lake and
//! explains every difference with the trades the stream's watermark dropped.
//!
//! * `POST /api/lab/spark-reconcile` `{"sim_date", "checkpoint"?}`: one run, as a
//!   `SparkApplication` that ends (audited, `kafka-admin`). A run is a request,
//!   not desired state, so it has no control record: its parameters are on the
//!   application and in its report;
//! * `DELETE /api/lab/spark-reconcile/{run_id}`: cancel a run;
//! * `GET /api/lab/spark-reconcile`: the runs the operator still knows, the
//!   latest reports, and the dates and checkpoints there are.
//!
//! The report is an object in the lake bucket (`reports/reconcile/<run-id>.json`),
//! so it outlives the application and this pod.

use std::collections::BTreeMap;
use std::sync::Mutex;

use axum::Json;
use axum::extract::{Path, State};
use chrono::{NaiveDate, Utc};
use ex11_common::control::{SparkBarsKnobs, SparkBarsSpec, checkpoint_name_ok};
use ex11_common::lake::RAW_PREFIX;
use ex11_common::topics;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::admin::{Caller, Done, audited};
use crate::api::{ApiError, AppState, Shared, Viewer};
use crate::audit::Action;
use crate::kube::Write;
use crate::lake;
use crate::spark::{self, Job, STARTED_BY_ANNOTATION, Spark};

const COMPONENT: &str = "spark-reconcile";
const APP_PREFIX: &str = "ex11-reconcile-";
const DATE_ANNOTATION: &str = "ex11.lab/sim-date";
const CHECKPOINT_ANNOTATION: &str = "ex11.lab/checkpoint";
const REPORTS_PREFIX: &str = "reports/reconcile/";
/// Where the stream records its micro-batches, per checkpoint (`bars_stream.py`, Ledger).
const LEDGER_PREFIX: &str = "checkpoints/ledger/bars_1m/";
/// Reports in the view, newest first.
const SHOWN: usize = 20;
/// The operator deletes a finished run's application after an hour; the report stays.
const TTL_MS: u64 = 3_600_000;

/// Reports by key. They never change, so each is read once.
#[derive(Default)]
pub struct Reports(Mutex<BTreeMap<String, Value>>);

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunRequest {
    pub sim_date: String,
    /// The stream's checkpoint to compare; ★ the one in the `spark-bars` spec.
    #[serde(default)]
    pub checkpoint: Option<String>,
}

fn valid_date(d: &str) -> bool {
    // chrono accepts 2026-1-5; the lake's prefixes don't.
    NaiveDate::parse_from_str(d, "%Y-%m-%d").is_ok_and(|p| p.to_string() == d)
}

fn application(cfg: &Spark, run_id: &str, date: &str, checkpoint: &str, user: &str) -> Value {
    spark::spark_application(
        cfg,
        &Job {
            name: &format!("{APP_PREFIX}{run_id}"),
            file: "reconcile.py",
            args: [
                "--run-id",
                run_id,
                "--sim-date",
                date,
                "--checkpoint",
                checkpoint,
            ]
            .map(str::to_owned)
            .to_vec(),
            annotations: json!({STARTED_BY_ANNOTATION: user, DATE_ANNOTATION: date,
                                CHECKPOINT_ANNOTATION: checkpoint}),
            restart: json!({"restartPolicy": "Never"}),
            ttl_ms: Some(TTL_MS),
        },
    )
}

/// `prefix/x/` and `prefix/y/` → `x`, `y`, with `strip` removed from each.
fn names(prefixes: &[String], prefix: &str, strip: &str) -> Vec<String> {
    prefixes
        .iter()
        .filter_map(|p| {
            p.strip_prefix(prefix)?
                .strip_suffix('/')?
                .strip_prefix(strip)
        })
        .map(str::to_owned)
        .collect()
}

async fn dates(s: &AppState) -> Result<Vec<String>, ApiError> {
    let prefix = format!("{RAW_PREFIX}{}/", topics::TRADES);
    let (prefixes, _) = lake::level(&s.lake, &prefix).await?;
    Ok(names(&prefixes, &prefix, "date="))
}

async fn checkpoints(s: &AppState) -> Result<Vec<String>, ApiError> {
    let (prefixes, _) = lake::level(&s.lake, LEDGER_PREFIX).await?;
    Ok(names(&prefixes, LEDGER_PREFIX, ""))
}

/// The checkpoint in the bars stream's spec.
fn stream_checkpoint(s: &AppState) -> Result<String, ApiError> {
    let (_, spec) = s.lab.spec_of(spark::COMPONENT)?;
    let spec: SparkBarsSpec = serde_json::from_value(spec)
        .map_err(|e| ApiError::BadRequest(format!("the spark-bars spec: {e}")))?;
    Ok(SparkBarsKnobs::default()
        .apply(&spec)
        .map_err(ApiError::BadRequest)?
        .checkpoint)
}

/// A run as its application shows it.
fn run_view(app: &Value) -> Option<Value> {
    let run_id = app
        .pointer("/metadata/name")?
        .as_str()?
        .strip_prefix(APP_PREFIX)?;
    let annotation = |k: &str| app.pointer("/metadata/annotations").and_then(|a| a.get(k));
    // The last state is the release of its pods either way; the history has the outcome.
    let reached = |state: &str| {
        app.pointer("/status/stateTransitionHistory")
            .and_then(Value::as_object)
            .is_some_and(|h| h.values().any(|t| t["currentStateSummary"] == state))
    };
    let over = spark::is_over(app);
    Some(json!({
        "run_id": run_id,
        "sim_date": annotation(DATE_ANNOTATION),
        "checkpoint": annotation(CHECKPOINT_ANNOTATION),
        "started_by": annotation(STARTED_BY_ANNOTATION),
        "created": app.pointer("/metadata/creationTimestamp"),
        "state": app.pointer("/status/currentState/currentStateSummary"),
        "message": app.pointer("/status/currentState/message"),
        "over": over,
        "failed": over && !reached("Succeeded"),
    }))
}

async fn reports(s: &AppState) -> Result<Vec<Value>, ApiError> {
    let (_, mut keys) = lake::level(&s.lake, REPORTS_PREFIX).await?;
    // Run ids are UTC times, so the keys sort by age.
    keys.sort_unstable();
    let mut out = vec![];
    for key in keys.into_iter().rev().take(SHOWN) {
        let known = s.reports.0.lock().expect("reports lock").get(&key).cloned();
        let report = match known {
            Some(r) => r,
            None => {
                let r = lake::json_object(&s.lake, &key).await?;
                let mut cache = s.reports.0.lock().expect("reports lock");
                cache.insert(key, r.clone());
                while cache.len() > SHOWN {
                    cache.pop_first();
                }
                r
            }
        };
        out.push(report);
    }
    Ok(out)
}

/// `GET /api/lab/spark-reconcile`.
pub async fn view(_: Viewer, State(s): State<Shared>) -> Result<Json<Value>, ApiError> {
    let apps = spark::applications(&s).await?;
    let mut runs: Vec<Value> = apps.iter().filter_map(run_view).collect();
    runs.sort_by_key(|r| std::cmp::Reverse(r["run_id"].as_str().unwrap_or_default().to_owned()));
    Ok(Json(json!({
        "active": spark::active(&apps),
        "max_concurrent": s.spark.max_concurrent,
        "runs": runs,
        "reports": reports(&s).await?,
        "dates": dates(&s).await?,
        "checkpoints": checkpoints(&s).await?,
        "default_checkpoint": stream_checkpoint(&s)?,
    })))
}

fn action(name: &'static str, parameters: Value) -> Action {
    Action {
        name,
        target: format!("lab/{COMPONENT}"),
        parameters,
    }
}

/// `POST /api/lab/spark-reconcile`: one run for a simulated date.
pub async fn run(
    Caller(user): Caller,
    State(s): State<Shared>,
    Json(req): Json<RunRequest>,
) -> Result<Json<Value>, ApiError> {
    let by = user.username.clone();
    let act = action(
        "lab-spark-reconcile",
        json!({"sim_date": req.sim_date, "checkpoint": req.checkpoint}),
    );
    audited(&s, &user, act, async {
        if !valid_date(&req.sim_date) {
            return Err(ApiError::BadRequest(
                "sim_date is a simulated date, YYYY-MM-DD".into(),
            ));
        }
        let checkpoint = match req.checkpoint {
            Some(c) if checkpoint_name_ok(&c) => c,
            Some(_) => {
                return Err(ApiError::BadRequest(
                    "checkpoint must match ^[a-z0-9][a-z0-9-]{0,31}$".into(),
                ));
            }
            None => {
                s.lab.ensure_loaded()?;
                stream_checkpoint(&s)?
            }
        };
        if !dates(&s).await?.contains(&req.sim_date) {
            return Err(ApiError::NotFound(format!(
                "the lake has no trades of {}",
                req.sim_date
            )));
        }
        if !checkpoints(&s).await?.contains(&checkpoint) {
            return Err(ApiError::NotFound(format!(
                "the bars stream hasn't recorded a micro-batch with checkpoint {checkpoint}"
            )));
        }
        let run_id = Utc::now().format("%Y%m%d-%H%M%S").to_string();
        let app = application(&s.spark, &run_id, &req.sim_date, &checkpoint, &by);
        spark::submit(&s, &app).await?;
        let started = json!({"run_id": run_id, "sim_date": req.sim_date, "checkpoint": checkpoint});
        crate::lab::mark(
            &s,
            &by,
            "lab-spark-reconcile",
            &format!("lab/{COMPONENT}"),
            started.clone(),
        )
        .await;
        Ok(Done {
            before: None,
            after: Some(started.clone()),
            body: started,
        })
    })
    .await
}

/// `DELETE /api/lab/spark-reconcile/{run_id}`: cancel a run (or drop a finished
/// one's application). Its report, if it wrote one, stays.
pub async fn cancel(
    Caller(user): Caller,
    State(s): State<Shared>,
    Path(run_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let act = action("lab-spark-reconcile-cancel", json!({"run_id": run_id}));
    audited(&s, &user, act, async {
        // Part of a Kubernetes path: the ids this module makes, nothing else.
        if run_id.is_empty() || !run_id.bytes().all(|b| b.is_ascii_digit() || b == b'-') {
            return Err(ApiError::BadRequest("not a run id".into()));
        }
        match s
            .kube
            .delete(&format!("{}/{APP_PREFIX}{run_id}", s.spark.path()))
            .await
            .map_err(ApiError::Upstream)?
        {
            Write::NotFound => Err(ApiError::NotFound(format!("reconcile run {run_id}"))),
            _ => Ok(Done {
                before: None,
                after: None,
                body: json!({"run_id": run_id, "cancelled": true}),
            }),
        }
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_ends_and_is_never_restarted() {
        let cfg = spark::tests::cfg();
        let app = application(&cfg, "20261222-031500", "2026-01-05", "s1", "admin");
        assert_eq!(app["metadata"]["name"], "ex11-reconcile-20261222-031500");
        assert_eq!(
            app["spec"]["pyFiles"],
            "local:///opt/ex11/jobs/reconcile.py"
        );
        assert_eq!(
            app["spec"]["driverArgs"],
            json!([
                "--run-id",
                "20261222-031500",
                "--sim-date",
                "2026-01-05",
                "--checkpoint",
                "s1"
            ])
        );
        let t = &app["spec"]["applicationTolerations"];
        assert_eq!(t["restartConfig"], json!({"restartPolicy": "Never"}));
        assert_eq!(t["ttlAfterStopMillis"], TTL_MS);
        // The bars stream's driver is found by its own name: a run's must differ.
        let labels = &app["spec"]["driverSpec"]["podTemplateSpec"]["metadata"]["labels"];
        assert_eq!(
            labels["app.kubernetes.io/name"],
            "ex11-reconcile-20261222-031500"
        );
    }

    #[test]
    fn a_run_failed_unless_its_history_has_a_success() {
        let app = |history: &[&str], state: &str| {
            let h: serde_json::Map<String, Value> = history
                .iter()
                .enumerate()
                .map(|(i, x)| (i.to_string(), json!({"currentStateSummary": x})))
                .collect();
            json!({"metadata": {"name": "ex11-reconcile-20261222-031500"},
                   "status": {"currentState": {"currentStateSummary": state},
                              "stateTransitionHistory": h}})
        };
        let run = |h: &[&str], state: &str| run_view(&app(h, state)).unwrap();
        let r = run(&["Submitted", "RunningHealthy"], "RunningHealthy");
        assert_eq!((&r["over"], &r["failed"]), (&json!(false), &json!(false)));
        let r = run(&["Succeeded", "ResourceReleased"], "ResourceReleased");
        assert_eq!((&r["over"], &r["failed"]), (&json!(true), &json!(false)));
        let r = run(&["Failed", "ResourceReleased"], "ResourceReleased");
        assert_eq!((&r["over"], &r["failed"]), (&json!(true), &json!(true)));
        assert!(run_view(&json!({"metadata": {"name": "ex11-bars-stream"}})).is_none());
    }

    #[test]
    fn dates_and_checkpoints_come_from_the_prefixes() {
        assert!(valid_date("2026-01-05"));
        for bad in ["2026-1-5", "2026-02-30", "2026-01-05/", "", "latest"] {
            assert!(!valid_date(bad), "{bad}");
        }
        let raw = "raw/ex11.markets.trades.v1/";
        let p = |x: &str| format!("{raw}{x}/");
        assert_eq!(
            names(
                &[p("date=2026-01-05"), p("other"), p("date=2026-01-06")],
                raw,
                "date="
            ),
            ["2026-01-05", "2026-01-06"]
        );
    }
}
