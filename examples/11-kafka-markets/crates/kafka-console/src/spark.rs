//! The Spark bars stream (K.5a, DESIGN §5.1, §7.3): the Lab's Start creates the
//! `SparkApplication` from the `spark-bars` spec, Stop deletes it (D55), and the
//! panel shows the operator's state, the driver pod and the driver's own progress.
//! At most `max_concurrent` applications run at once, the reconcile runs of
//! `reconcile.rs` included (memory, DESIGN §8).
//!
//! Spark's Kafka source keeps its offsets in the checkpoint, not in a group, so
//! Kafka shows no lag for it. The job serves its streaming progress on the driver
//! (`bars_stream.py`: `/progress`, `/table`), which the BFF reads by pod IP
//! (NetworkPolicy `spark-driver-progress`).
//!
//! The Lake page's Iceberg view reads the table's metadata from Polaris as the
//! BFF's own principal (`service-account-ex-11-kafka-markets-console-bff`, a reader
//! on `ex11_markets` only; DESIGN §4.3).

use std::sync::Mutex;
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::State;
use ex11_common::control::{SparkBarsKnobs, SparkBarsSpec};
use serde_json::{Map, Value, json};

use crate::admin::{Caller, Done, audited, to_the_end};
use crate::api::{ApiError, AppState, Shared, Viewer};
use crate::audit::Action;
use crate::kube::Write;
use crate::lab::Confirmation;

/// The component's name in the Lab (control key `spark-bars`).
pub const COMPONENT: &str = "spark-bars";
/// The generation of the spec a running application was started from.
pub const GENERATION_ANNOTATION: &str = "ex11.lab/generation";
pub const STARTED_BY_ANNOTATION: &str = "ex11.lab/started-by";
const SPEC_ANNOTATION: &str = "ex11.lab/spec";
const EXAMPLE_LABEL: &str = "examples.platform.archistrate.dev/name";
const EXAMPLE: &str = "11-kafka-markets";
const JOBS_DIR: &str = "/opt/ex11/jobs";

/// Where and how the bars stream runs (environment of the console's Deployment).
pub struct Spark {
    pub namespace: String,
    pub app: String,
    pub image: String,
    pub jobs_configmap: String,
    pub checkpoints: String,
    /// The bucket as Spark addresses it, `s3a://<bucket>` (`raw/`, `reports/`).
    pub lake: String,
    pub kafka_bootstrap: String,
    pub progress_port: u16,
    /// Applications running at once (`spark.max_concurrent`, DESIGN §6).
    pub max_concurrent: usize,
    /// One start at a time: the limit is checked and the application created under it.
    pub starting: tokio::sync::Mutex<()>,
    /// Plain HTTP to the driver, short timeouts.
    pub http: reqwest::Client,
    pub polaris: Polaris,
}

impl Spark {
    pub fn path(&self) -> String {
        format!(
            "/apis/spark.apache.org/v1/namespaces/{}/sparkapplications",
            self.namespace
        )
    }
}

fn str_map(pairs: &[(&str, String)]) -> Value {
    Value::Object(
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), Value::String(v.clone())))
            .collect::<Map<_, _>>(),
    )
}

/// The job's arguments from the resolved spec.
pub fn driver_args(k: &SparkBarsKnobs) -> Vec<String> {
    let mut args: Vec<String> = vec![
        "--max-offsets-per-trigger".into(),
        k.max_offsets_per_trigger.to_string(),
        "--trigger-s".into(),
        k.trigger_s.to_string(),
        "--watermark-s".into(),
        k.watermark_s.to_string(),
        "--starting-offsets".into(),
        k.starting_offsets.as_str().into(),
        "--checkpoint".into(),
        k.checkpoint.clone(),
        "--spread".into(),
        if k.spread { "on" } else { "off" }.into(),
        "--quote-lookback-s".into(),
        k.quote_lookback_s.to_string(),
    ];
    if let Some(t) = &k.starting_timestamp {
        args.extend(["--starting-timestamp".into(), t.clone()]);
    }
    args
}

/// The bars stream's `SparkApplication` for `knobs`, started at `generation` by
/// `user`. `restartPolicy: Always`: a killed driver comes back and resumes from
/// the S3 checkpoints.
pub fn application(
    cfg: &Spark,
    knobs: &SparkBarsKnobs,
    generation: Option<u64>,
    user: &str,
) -> Value {
    let spec_json = serde_json::to_string(knobs).unwrap_or_default();
    let mut annotations = json!({STARTED_BY_ANNOTATION: user, SPEC_ANNOTATION: spec_json});
    if let Some(g) = generation {
        annotations[GENERATION_ANNOTATION] = g.to_string().into();
    }
    spark_application(
        cfg,
        &Job {
            name: &cfg.app,
            file: "bars_stream.py",
            args: driver_args(knobs),
            annotations,
            restart: json!({
                "restartPolicy": "Always",
                "maxRestartAttempts": 20,
                "restartBackoffMillis": 15000,
                "restartCounterResetMillis": 600000,
            }),
            ttl_ms: None,
        },
    )
}

/// What differs between the example's Spark applications.
pub struct Job<'a> {
    pub name: &'a str,
    /// The script in the jobs ConfigMap.
    pub file: &'a str,
    pub args: Vec<String>,
    pub annotations: Value,
    pub restart: Value,
    /// The operator deletes the finished application after this long.
    pub ttl_ms: Option<u64>,
}

/// A `SparkApplication` on the platform image: one driver and one executor of 1g
/// each (≈ 1.4 GiB per pod with PySpark's 0.4 overhead factor; DESIGN §7.3, §8).
/// Secrets come from Secret `kafka-client-spark` by reference, never into the CR.
pub fn spark_application(cfg: &Spark, job: &Job) -> Value {
    let jobs = JOBS_DIR;
    let pod_labels = |role: &str| {
        json!({
            EXAMPLE_LABEL: EXAMPLE,
            "app.kubernetes.io/name": job.name,
            "app.kubernetes.io/part-of": "ex-11-kafka-markets",
            "ex11.lab/spark": "true",
            "ex11.lab/spark-role": role,
        })
    };
    let java_trust = json!({"name": "JAVA_TOOL_OPTIONS",
        "value": "-Djavax.net.ssl.trustStore=/etc/ex11/platform-ca/truststore.jks -Djavax.net.ssl.trustStorePassword=changeit"});
    let secret = |key: &str| json!({"secretKeyRef": {"name": "kafka-client-spark", "key": key}});
    let mounts = json!([
        {"name": "kafka-ca", "mountPath": "/etc/ex11/kafka-ca", "readOnly": true},
        {"name": "platform-ca", "mountPath": "/etc/ex11/platform-ca", "readOnly": true},
        {"name": "jobs", "mountPath": jobs, "readOnly": true},
    ]);
    let volumes = json!([
        {"name": "kafka-ca", "secret": {"secretName": "kafka-cluster-ca"}},
        {"name": "platform-ca", "configMap": {"name": "platform-ca-bundle",
            "items": [{"key": "truststore.jks", "path": "truststore.jks"}]}},
        {"name": "jobs", "configMap": {"name": cfg.jobs_configmap}},
    ]);
    let pod_security = json!({"runAsNonRoot": true, "runAsUser": 185, "runAsGroup": 185,
                              "seccompProfile": {"type": "RuntimeDefault"}});
    let container_security =
        json!({"allowPrivilegeEscalation": false, "capabilities": {"drop": ["ALL"]}});
    let driver_env = json!([
        {"name": "KAFKA_BOOTSTRAP_SERVERS", "value": cfg.kafka_bootstrap},
        {"name": "KAFKA_SASL_USERNAME", "valueFrom": secret("client-id")},
        {"name": "KAFKA_SASL_PASSWORD", "valueFrom": secret("client-secret")},
        {"name": "KAFKA_CA_PEM", "value": "/etc/ex11/kafka-ca/ca.crt"},
        // Iceberg's REST credential is <client id>:<secret>, exchanged at Keycloak.
        {"name": "POLARIS_CREDENTIAL", "value": "$(KAFKA_SASL_USERNAME):$(KAFKA_SASL_PASSWORD)"},
        {"name": "SPARK_SUBMIT_OPTS", "value": "-Dspark.sql.catalog.lakehouse.credential=$(POLARIS_CREDENTIAL)"},
        {"name": "EX11_CHECKPOINTS", "value": cfg.checkpoints},
        {"name": "EX11_LAKE", "value": cfg.lake},
        {"name": "EX11_PROGRESS_PORT", "value": cfg.progress_port.to_string()},
        java_trust,
    ]);
    let conf = str_map(&[
        ("spark.app.name", job.name.to_owned()),
        ("spark.kubernetes.container.image", cfg.image.clone()),
        (
            "spark.kubernetes.container.image.pullPolicy",
            "IfNotPresent".into(),
        ),
        (
            "spark.kubernetes.authenticate.driver.serviceAccountName",
            "spark".into(),
        ),
        (
            "spark.kubernetes.authenticate.executor.serviceAccountName",
            "spark".into(),
        ),
        (
            "spark.kubernetes.driver.podTemplateContainerName",
            "spark-kubernetes-driver".into(),
        ),
        (
            "spark.kubernetes.executor.podTemplateContainerName",
            "spark-kubernetes-executor".into(),
        ),
        ("spark.driver.cores", "1".into()),
        ("spark.kubernetes.driver.request.cores", "200m".into()),
        ("spark.kubernetes.driver.limit.cores", "1".into()),
        ("spark.driver.memory", "1g".into()),
        // Two task slots: three queries share the executor (K.5b).
        ("spark.executor.cores", "2".into()),
        ("spark.kubernetes.executor.request.cores", "250m".into()),
        ("spark.kubernetes.executor.limit.cores", "2".into()),
        ("spark.executor.memory", "1g".into()),
        ("spark.executor.instances", "1".into()),
        ("spark.dynamicAllocation.enabled", "false".into()),
        // bars_stream.py gives each query its own pool.
        ("spark.scheduler.mode", "FAIR".into()),
        // Stateful operators keep this many state stores; it is fixed in the checkpoint.
        ("spark.sql.shuffle.partitions", "6".into()),
        ("spark.sql.session.timeZone", "UTC".into()),
        (
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider".into(),
        ),
        (
            "spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled",
            "true".into(),
        ),
        ("spark.sql.streaming.metricsEnabled", "true".into()),
        (
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions".into(),
        ),
        (
            "spark.sql.catalog.lakehouse",
            "org.apache.polaris.spark.SparkCatalog".into(),
        ),
        (
            "spark.sql.catalog.lakehouse.uri",
            format!("{}/api/catalog", cfg.polaris.url),
        ),
        ("spark.sql.catalog.lakehouse.warehouse", "lakehouse".into()),
        (
            "spark.sql.catalog.lakehouse.oauth2-server-uri",
            cfg.polaris.spark_token_endpoint.clone(),
        ),
        (
            "spark.sql.catalog.lakehouse.scope",
            "microprofile-jwt".into(),
        ),
        (
            "spark.sql.catalog.lakehouse.token-refresh-enabled",
            "true".into(),
        ),
        // A new token with the client's credential, not by token exchange (the default):
        // Keycloak refuses that, and every job died when its first token expired (5 minutes).
        (
            "spark.sql.catalog.lakehouse.token-exchange-enabled",
            "false".into(),
        ),
        (
            "spark.sql.catalog.lakehouse.rest-metrics-reporting-enabled",
            "false".into(),
        ),
        // Iceberg data files: credentials Polaris vends for the table's location.
        (
            "spark.sql.catalog.lakehouse.header.X-Iceberg-Access-Delegation",
            "vended-credentials".into(),
        ),
        (
            "spark.redaction.regex",
            "(?i)secret|password|token|access[.]?key|credential".into(),
        ),
        (
            "spark.sql.redaction.options.regex",
            "(?i)url|jaas|password|secret|token|credential".into(),
        ),
        // The History Server reads lakehouse/spark-events/, which this identity can't write.
        ("spark.eventLog.enabled", "false".into()),
        ("spark.ui.prometheus.enabled", "true".into()),
        // Checkpoints: S3A with the spark ServiceAccount's web identity (bucket ex-11-kafka-markets, checkpoints/).
        (
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider".into(),
        ),
        (
            "spark.hadoop.fs.s3a.endpoint",
            "https://rustfs-svc.rustfs.svc.cluster.local:9000".into(),
        ),
        ("spark.hadoop.fs.s3a.endpoint.region", "us-east-1".into()),
        ("spark.hadoop.fs.s3a.path.style.access", "true".into()),
    ]);
    let mut tolerations = json!({
        "restartConfig": job.restart,
        "applicationTimeoutConfig": {
            "driverStartTimeoutMillis": 600000,
            "executorStartTimeoutMillis": 600000,
        },
        "resourceRetainPolicy": "Never",
    });
    if let Some(ttl) = job.ttl_ms {
        tolerations["ttlAfterStopMillis"] = ttl.into();
    }
    json!({
        "apiVersion": "spark.apache.org/v1",
        "kind": "SparkApplication",
        "metadata": {
            "name": job.name,
            "namespace": cfg.namespace,
            "labels": {
                EXAMPLE_LABEL: EXAMPLE,
                "app.kubernetes.io/name": job.name,
                "app.kubernetes.io/managed-by": "kafka-console",
            },
            "annotations": job.annotations,
        },
        "spec": {
            "pyFiles": format!("local://{jobs}/{}", job.file),
            "driverArgs": job.args,
            "runtimeVersions": {"sparkVersion": "4.0.4", "scalaVersion": "2.13", "jdkVersion": "21"},
            "applicationTolerations": tolerations,
            "sparkConf": conf,
            "driverSpec": {"podTemplateSpec": {
                "metadata": {"labels": pod_labels("driver")},
                "spec": {
                    "securityContext": pod_security,
                    "containers": [{
                        "name": "spark-kubernetes-driver",
                        "env": driver_env,
                        "ports": [{"name": "progress", "containerPort": cfg.progress_port}],
                        "securityContext": container_security,
                        "volumeMounts": mounts,
                    }],
                    "volumes": volumes,
                },
            }},
            "executorSpec": {"podTemplateSpec": {
                "metadata": {"labels": pod_labels("executor")},
                "spec": {
                    "securityContext": pod_security,
                    "containers": [{
                        "name": "spark-kubernetes-executor",
                        "env": [java_trust],
                        "securityContext": container_security,
                        "volumeMounts": mounts,
                    }],
                    "volumes": volumes,
                },
            }},
        },
    })
}

// ---------------------------------------------------------------- the limit

/// The example's applications, any job.
pub async fn applications(s: &AppState) -> Result<Vec<Value>, ApiError> {
    s.kube
        .list(&format!(
            "{}?labelSelector={}%3D{EXAMPLE}",
            s.spark.path(),
            EXAMPLE_LABEL.replace('/', "%2F")
        ))
        .await
        .map_err(ApiError::Upstream)
}

/// The operator has released the application's pods: it holds no memory any more.
pub fn is_over(app: &Value) -> bool {
    matches!(
        app.pointer("/status/currentState/currentStateSummary")
            .and_then(Value::as_str),
        Some("ResourceReleased" | "TerminatedWithoutReleaseResources")
    )
}

/// The names of the applications that still hold (or will get) pods.
pub fn active(apps: &[Value]) -> Vec<String> {
    apps.iter()
        .filter(|a| !is_over(a))
        .filter_map(|a| a.pointer("/metadata/name")?.as_str().map(str::to_owned))
        .collect()
}

/// 409 when `max` applications are active, naming them.
fn admit(active: &[String], max: usize) -> Result<(), ApiError> {
    if active.len() < max {
        return Ok(());
    }
    Err(ApiError::Conflict(format!(
        "{} already running: at most {max} Spark application{} at once (spark.max_concurrent, memory)",
        active.join(", "),
        if max == 1 { "" } else { "s" }
    )))
}

/// Create an application, within the limit.
pub async fn submit(s: &AppState, app: &Value) -> Result<(), ApiError> {
    let _one = s.spark.starting.lock().await;
    admit(&active(&applications(s).await?), s.spark.max_concurrent)?;
    match s
        .kube
        .create(&s.spark.path(), app)
        .await
        .map_err(ApiError::Upstream)?
    {
        Write::Done => Ok(()),
        Write::Conflict(m) => Err(ApiError::Conflict(format!("already running: {m}"))),
        Write::NotFound => Err(ApiError::Unavailable(
            "the SparkApplication API isn't served (is the Spark operator installed?)".into(),
        )),
    }
}

// ---------------------------------------------------------------- status

async fn get_app(s: &AppState) -> Result<Option<Value>, ApiError> {
    match s
        .kube
        .get(&format!("{}/{}", s.spark.path(), s.spark.app))
        .await
    {
        Ok(v) => Ok(v),
        Err(e) if format!("{e:#}").contains("404") => Ok(None),
        Err(e) => Err(ApiError::Upstream(e)),
    }
}

/// The newest running driver pod's IP (a restarted application leaves the old one terminating).
async fn driver(s: &AppState) -> Result<Option<Value>, ApiError> {
    let pods = s
        .kube
        .list(&format!(
            "/api/v1/namespaces/{}/pods?labelSelector=app.kubernetes.io%2Fname%3D{},ex11.lab%2Fspark-role%3Ddriver",
            s.spark.namespace, s.spark.app
        ))
        .await
        .map_err(ApiError::Upstream)?;
    let mut pods: Vec<Value> = pods
        .into_iter()
        .map(|p| {
            let restarts: i64 = p
                .pointer("/status/containerStatuses")
                .and_then(Value::as_array)
                .map_or(0, |c| {
                    c.iter()
                        .filter_map(|c| c.get("restartCount").and_then(Value::as_i64))
                        .sum()
                });
            json!({
                "name": p.pointer("/metadata/name"),
                "phase": p.pointer("/status/phase"),
                "ip": p.pointer("/status/podIP"),
                "created": p.pointer("/metadata/creationTimestamp"),
                "deleting": p.pointer("/metadata/deletionTimestamp").is_some(),
                "restarts": restarts,
            })
        })
        .collect();
    pods.sort_by_key(|p| p["created"].as_str().unwrap_or_default().to_owned());
    Ok(pods
        .into_iter()
        .rev()
        .find(|p| p["phase"] == "Running" && p["deleting"] == false))
}

async fn driver_get(s: &AppState, ip: &str, path: &str) -> Result<Value, ApiError> {
    let url = format!("http://{ip}:{}{path}", s.spark.progress_port);
    let resp =
        s.spark.http.get(&url).send().await.map_err(|e| {
            ApiError::Unavailable(format!("the Spark driver is not answering: {e}"))
        })?;
    let status = resp.status();
    let body: Value = resp
        .json()
        .await
        .map_err(|e| ApiError::Unavailable(format!("the Spark driver's {path}: {e}")))?;
    if !status.is_success() {
        let msg = body["error"].as_str().unwrap_or("error").to_owned();
        return Err(ApiError::Unavailable(format!(
            "the Spark driver's {path}: {status} {msg}"
        )));
    }
    Ok(body)
}

/// A running stream is in sync when it started from the spec's generation, and
/// one started from the Git defaults (no generation) only while there's no record.
fn in_sync(spec_generation: Option<u64>, started: Option<u64>) -> bool {
    spec_generation == started
}

/// The `spark` block of the Lab view: the application, its driver and its progress.
pub async fn status(s: &AppState, spec_generation: Option<u64>) -> Value {
    let app = match get_app(s).await {
        Ok(a) => a,
        Err(e) => return json!({"error": e.message()}),
    };
    let Some(app) = app else {
        return json!({"application": null, "running": false});
    };
    let annotations = app.pointer("/metadata/annotations");
    let generation = annotations
        .and_then(|a| a.get(GENERATION_ANNOTATION))
        .and_then(Value::as_str)
        .and_then(|g| g.parse::<u64>().ok());
    let started_spec: Option<Value> = annotations
        .and_then(|a| a.get(SPEC_ANNOTATION))
        .and_then(Value::as_str)
        .and_then(|j| serde_json::from_str(j).ok());
    let driver = driver(s).await.ok().flatten();
    let progress = match driver.as_ref().and_then(|d| d["ip"].as_str()) {
        Some(ip) => match driver_get(s, ip, "/progress").await {
            Ok(p) => p,
            Err(e) => json!({"error": e.message()}),
        },
        None => Value::Null,
    };
    json!({
        "application": app.pointer("/metadata/name"),
        "running": true,
        "created": app.pointer("/metadata/creationTimestamp"),
        "started_by": annotations.and_then(|a| a.get(STARTED_BY_ANNOTATION)),
        "generation": generation,
        // A spec changed since the start applies at the next start ("restart now").
        "in_sync": in_sync(spec_generation, generation),
        "started_spec": started_spec,
        "state": app.pointer("/status/currentState/currentStateSummary"),
        "state_message": app.pointer("/status/currentState/message"),
        "state_since": app.pointer("/status/currentState/lastTransitionTime"),
        "attempt": app.pointer("/status/currentAttemptSummary/attemptInfo"),
        "driver": driver,
        "progress": progress,
    })
}

/// `GET /api/lab/spark-bars/table`: the driver's check of the Iceberg table.
pub async fn table(_: Viewer, State(s): State<Shared>) -> Result<Json<Value>, ApiError> {
    driver_check(&s, "/table").await
}

/// `GET /api/lab/spark-bars/spreads`: the driver's check of the spreads (K.5b).
pub async fn spreads(_: Viewer, State(s): State<Shared>) -> Result<Json<Value>, ApiError> {
    driver_check(&s, "/spreads").await
}

async fn driver_check(s: &AppState, path: &str) -> Result<Json<Value>, ApiError> {
    let d = driver(s)
        .await?
        .ok_or_else(|| ApiError::Unavailable("the Spark bars stream isn't running".into()))?;
    let ip = d["ip"]
        .as_str()
        .ok_or_else(|| ApiError::Unavailable("the Spark driver has no IP yet".into()))?;
    Ok(Json(driver_get(s, ip, path).await?))
}

// ---------------------------------------------------------------- lifecycle

fn action(name: &'static str, parameters: Value) -> Action {
    Action {
        name,
        target: format!("lab/{COMPONENT}"),
        parameters,
    }
}

async fn create(s: &AppState, user: &str) -> Result<Done, ApiError> {
    let (generation, spec) = s.lab.spec_of(COMPONENT)?;
    let spec: SparkBarsSpec = serde_json::from_value(spec)
        .map_err(|e| ApiError::BadRequest(format!("the spark-bars spec: {e}")))?;
    let knobs = SparkBarsKnobs::default()
        .apply(&spec)
        .map_err(ApiError::BadRequest)?;
    let app = application(&s.spark, &knobs, generation, user);
    submit(s, &app).await?;
    crate::lab::mark(
        s,
        user,
        "lab-spark-start",
        &format!("lab/{COMPONENT}"),
        json!({"generation": generation, "knobs": knobs}),
    )
    .await;
    Ok(Done {
        before: None,
        after: Some(json!({"generation": generation, "knobs": knobs})),
        body: json!({"application": s.spark.app, "generation": generation, "knobs": knobs,
                     "args": driver_args(&knobs)}),
    })
}

/// Delete the application and wait until the API server no longer has it.
async fn remove(s: &AppState, user: &str, wait: bool) -> Result<Value, ApiError> {
    let before = get_app(s).await?;
    let gone = matches!(
        s.kube
            .delete(&format!("{}/{}", s.spark.path(), s.spark.app))
            .await
            .map_err(ApiError::Upstream)?,
        Write::NotFound
    );
    if gone {
        return Err(ApiError::NotFound("the bars stream isn't running".into()));
    }
    if wait {
        let deadline = Instant::now() + Duration::from_secs(120);
        while get_app(s).await?.is_some() {
            if Instant::now() > deadline {
                return Err(ApiError::Unavailable(
                    "the SparkApplication is still being deleted after 120 s".into(),
                ));
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
    let generation = before
        .as_ref()
        .and_then(|a| {
            a.pointer(&format!(
                "/metadata/annotations/{}",
                GENERATION_ANNOTATION.replace('/', "~1")
            ))
        })
        .cloned();
    crate::lab::mark(
        s,
        user,
        "lab-spark-stop",
        &format!("lab/{COMPONENT}"),
        json!({"generation": generation}),
    )
    .await;
    Ok(
        json!({"generation": generation, "state": before.as_ref().and_then(|a| a.pointer("/status/currentState/currentStateSummary"))}),
    )
}

fn confirmed(req: &Confirmation) -> Result<(), ApiError> {
    if req.confirm.as_deref() == Some(COMPONENT) {
        Ok(())
    } else {
        Err(ApiError::BadRequest(format!(
            "stopping the Spark stream disrupts the data (DESIGN §5.1): type {COMPONENT:?} in `confirm` to confirm"
        )))
    }
}

/// `POST /api/lab/spark-bars/start`: create the application from the current spec.
pub async fn start(Caller(user): Caller, State(s): State<Shared>) -> Result<Json<Value>, ApiError> {
    let by = user.username.clone();
    audited(&s, &user, action("lab-spark-start", json!({})), async {
        s.lab.ensure_loaded()?;
        create(&s, &by).await
    })
    .await
}

/// `POST /api/lab/spark-bars/stop`: delete the application (typed confirmation).
pub async fn stop(
    Caller(user): Caller,
    State(s): State<Shared>,
    Json(req): Json<Confirmation>,
) -> Result<Json<Value>, ApiError> {
    let by = user.username.clone();
    let act = action(
        "lab-spark-stop",
        json!({"confirmed": req.confirm.is_some()}),
    );
    audited(&s, &user, act, async {
        confirmed(&req)?;
        let before = remove(&s, &by, false).await?;
        Ok(Done {
            before: Some(before),
            after: None,
            body: json!({"application": s.spark.app, "stopped": true}),
        })
    })
    .await
}

/// `POST /api/lab/spark-bars/restart`: stop, wait until it's gone (up to 120 s; the
/// HTTPRoute and oauth2-proxy allow this route 150 s), start from the current spec.
pub async fn restart(
    Caller(user): Caller,
    State(s): State<Shared>,
    Json(req): Json<Confirmation>,
) -> Result<Json<Value>, ApiError> {
    let by = user.username.clone();
    let act = action(
        "lab-spark-restart",
        json!({"confirmed": req.confirm.is_some()}),
    );
    to_the_end(async move {
        audited(&s, &user, act, async {
            confirmed(&req)?;
            s.lab.ensure_loaded()?;
            let before = remove(&s, &by, true).await?;
            let mut done = create(&s, &by).await?;
            done.before = Some(before);
            Ok(done)
        })
        .await
    })
    .await
}

// ---------------------------------------------------------------- Iceberg (Polaris)

/// Read-only Iceberg metadata from Polaris, as the BFF's own service account.
pub struct Polaris {
    /// `http://polaris.polaris.svc.cluster.local:8181`.
    pub url: String,
    pub catalog: String,
    pub namespace: String,
    /// The BFF's Keycloak client (the same one it uses for Kafka).
    pub token_endpoint: String,
    pub client_id: String,
    pub client_secret: String,
    /// The token endpoint Spark uses (in-cluster HTTP).
    pub spark_token_endpoint: String,
    pub http: reqwest::Client,
    token: Mutex<Option<(String, Instant)>>,
}

impl Polaris {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        url: String,
        catalog: String,
        namespace: String,
        token_endpoint: String,
        client_id: String,
        client_secret: String,
        spark_token_endpoint: String,
        http: reqwest::Client,
    ) -> Self {
        Self {
            url: url.trim_end_matches('/').to_owned(),
            catalog,
            namespace,
            token_endpoint,
            client_id,
            client_secret,
            spark_token_endpoint,
            http,
            token: Mutex::new(None),
        }
    }

    /// A client-credentials token with the `microprofile-jwt` scope: its `groups`
    /// claim carries `polaris-ex-11-kafka-markets-reader`, which Polaris maps to the principal role.
    async fn token(&self) -> Result<String, ApiError> {
        if let Some((t, exp)) = self.token.lock().expect("token lock").clone()
            && Instant::now() < exp
        {
            return Ok(t);
        }
        let resp = self
            .http
            .post(&self.token_endpoint)
            .form(&[
                ("grant_type", "client_credentials"),
                ("client_id", &self.client_id),
                ("client_secret", &self.client_secret),
                ("scope", "microprofile-jwt"),
            ])
            .send()
            .await
            .map_err(|e| ApiError::Unavailable(format!("Keycloak: {e}")))?;
        if !resp.status().is_success() {
            return Err(ApiError::Unavailable(format!(
                "Keycloak refused the BFF's token: {}",
                resp.status()
            )));
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| ApiError::Upstream(e.into()))?;
        let token = v["access_token"].as_str().unwrap_or_default().to_owned();
        let ttl = v["expires_in"].as_u64().unwrap_or(60).saturating_sub(30);
        *self.token.lock().expect("token lock") =
            Some((token.clone(), Instant::now() + Duration::from_secs(ttl)));
        Ok(token)
    }

    async fn get(&self, path: &str) -> Result<Option<Value>, ApiError> {
        let token = self.token().await?;
        let resp = self
            .http
            .get(format!(
                "{}/api/catalog/v1/{}{path}",
                self.url, self.catalog
            ))
            .bearer_auth(token)
            .send()
            .await
            .map_err(|e| ApiError::Unavailable(format!("Polaris: {e}")))?;
        match resp.status().as_u16() {
            200 => Ok(Some(
                resp.json()
                    .await
                    .map_err(|e| ApiError::Upstream(e.into()))?,
            )),
            404 => Ok(None),
            code => {
                let body = resp.text().await.unwrap_or_default();
                Err(ApiError::Unavailable(format!(
                    "Polaris answered {code}: {}",
                    body.chars().take(300).collect::<String>()
                )))
            }
        }
    }
}

/// The interesting part of a table's metadata: schema, partitioning and recent snapshots.
pub fn table_summary(name: &str, m: &Value) -> Value {
    let meta = &m["metadata"];
    let schema_id = meta["current-schema-id"].clone();
    let schema = meta["schemas"]
        .as_array()
        .and_then(|a| a.iter().find(|x| x["schema-id"] == schema_id))
        .map(|x| {
            x["fields"]
                .as_array()
                .map(|f| {
                    f.iter()
                        .map(|f| json!({"name": f["name"], "type": f["type"], "required": f["required"]}))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default()
        });
    let spec_id = meta["default-spec-id"].clone();
    let partitioning = meta["partition-specs"]
        .as_array()
        .and_then(|a| a.iter().find(|x| x["spec-id"] == spec_id))
        .map(|x| x["fields"].clone());
    let keep = [
        "operation",
        "added-records",
        "total-records",
        "added-data-files",
        "total-data-files",
        "spark.app.id",
        "spark.sql.streaming.queryId",
        "spark.sql.streaming.epochId",
    ];
    let mut snapshots: Vec<Value> = meta["snapshots"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|sn| {
            let summary: Map<String, Value> = sn["summary"]
                .as_object()
                .map(|o| {
                    o.iter()
                        .filter(|(k, _)| keep.contains(&k.as_str()))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect()
                })
                .unwrap_or_default();
            json!({"snapshot_id": sn["snapshot-id"], "timestamp_ms": sn["timestamp-ms"], "summary": summary})
        })
        .collect();
    snapshots.sort_by_key(|sn| std::cmp::Reverse(sn["timestamp_ms"].as_i64().unwrap_or(0)));
    let snapshot_count = snapshots.len();
    snapshots.truncate(20);
    json!({
        "name": name,
        "location": meta["location"],
        "format_version": meta["format-version"],
        "current_snapshot_id": meta["current-snapshot-id"],
        "schema": schema,
        "partitioning": partitioning,
        "snapshot_count": snapshot_count,
        "snapshots": snapshots,
    })
}

/// `GET /api/lake/iceberg`: the example's Iceberg tables in Polaris (metadata only).
pub async fn iceberg(_: Viewer, State(s): State<Shared>) -> Result<Json<Value>, ApiError> {
    let p = &s.spark.polaris;
    let ns = format!("/namespaces/{}", p.namespace);
    let Some(list) = p.get(&format!("{ns}/tables")).await? else {
        return Ok(Json(json!({"catalog": p.catalog, "namespace": p.namespace,
                              "exists": false, "tables": []})));
    };
    let mut tables = vec![];
    for ident in list["identifiers"].as_array().cloned().unwrap_or_default() {
        let name = ident["name"].as_str().unwrap_or_default().to_owned();
        if let Some(m) = p.get(&format!("{ns}/tables/{name}")).await? {
            tables.push(table_summary(&name, &m));
        }
    }
    Ok(Json(
        json!({"catalog": p.catalog, "namespace": p.namespace, "exists": true,
                   "principal": format!("service-account-{}", p.client_id), "tables": tables}),
    ))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use ex11_common::control::StartingOffsets;

    pub(crate) fn cfg() -> Spark {
        let http = reqwest::Client::new();
        Spark {
            namespace: "ex-11-kafka-markets".into(),
            app: "ex11-bars-stream".into(),
            image: "ghcr.io/archistrate/images/spark:4.0.4-1".into(),
            jobs_configmap: "ex11-spark-jobs".into(),
            checkpoints: "s3a://ex-11-kafka-markets/checkpoints".into(),
            lake: "s3a://ex-11-kafka-markets".into(),
            max_concurrent: 1,
            starting: tokio::sync::Mutex::new(()),
            kafka_bootstrap: "kafka-kafka-bootstrap.kafka.svc.cluster.local:9096".into(),
            progress_port: 8090,
            http: http.clone(),
            polaris: Polaris::new(
                "http://polaris.polaris.svc.cluster.local:8181/".into(),
                "lakehouse".into(),
                "ex11_markets".into(),
                "https://iam/token".into(),
                "ex-11-kafka-markets-console-bff".into(),
                "s".into(),
                "http://keycloak/token".into(),
                http,
            ),
        }
    }

    #[test]
    fn a_first_control_record_puts_a_stream_started_from_the_defaults_out_of_sync() {
        let defaults = application(
            &cfg(),
            &SparkBarsKnobs::default(),
            None,
            "ex-11-kafka-markets-admin",
        );
        assert!(
            defaults["metadata"]["annotations"]
                .get(GENERATION_ANNOTATION)
                .is_none()
        );
        assert!(in_sync(None, None), "no record, started from the defaults");
        assert!(
            !in_sync(Some(0), None),
            "the first record is generation 0, the defaults have none"
        );
        assert!(in_sync(Some(0), Some(0)));
    }

    #[test]
    fn the_application_carries_the_spec_and_no_secret() {
        let knobs = SparkBarsKnobs::default()
            .apply(&SparkBarsSpec {
                max_offsets_per_trigger: Some(500),
                starting_offsets: Some(StartingOffsets::Latest),
                checkpoint: Some("r2".into()),
                spread: Some(false),
                ..Default::default()
            })
            .unwrap();
        let app = application(&cfg(), &knobs, Some(7), "ex-11-kafka-markets-admin");
        let args: Vec<&str> = app["spec"]["driverArgs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a.as_str().unwrap())
            .collect();
        assert_eq!(
            args,
            [
                "--max-offsets-per-trigger",
                "500",
                "--trigger-s",
                "10",
                "--watermark-s",
                "120",
                "--starting-offsets",
                "latest",
                "--checkpoint",
                "r2",
                "--spread",
                "off",
                "--quote-lookback-s",
                "120"
            ]
        );
        assert_eq!(app["metadata"]["annotations"][GENERATION_ANNOTATION], "7");
        assert_eq!(
            app["metadata"]["labels"][EXAMPLE_LABEL], "11-kafka-markets",
            "teardown deletes by the example label"
        );
        assert_eq!(
            app["spec"]["sparkConf"]["spark.sql.catalog.lakehouse.uri"],
            "http://polaris.polaris.svc.cluster.local:8181/api/catalog"
        );
        let text = app.to_string();
        assert!(
            !text.contains("\"s\""),
            "the client secret is referenced, never copied"
        );
        assert!(text.contains("kafka-client-spark"));
    }

    #[test]
    fn a_starting_timestamp_reaches_the_driver() {
        let spec = |t: &str| SparkBarsSpec {
            starting_timestamp: Some(t.into()),
            ..Default::default()
        };
        let at = "2026-12-22T09:15:00.000000Z";
        let args = driver_args(&SparkBarsKnobs::default().apply(&spec(at)).unwrap());
        assert_eq!(args[args.len() - 2..], ["--starting-timestamp", at]);
        assert!(SparkBarsKnobs::default().apply(&spec("yesterday")).is_err());
    }

    #[test]
    fn a_start_beyond_the_limit_names_what_runs() {
        let app = |name: &str, state: Option<&str>| {
            json!({"metadata": {"name": name},
                   "status": {"currentState": {"currentStateSummary": state}}})
        };
        // A finished run keeps its CR for an hour, but no pods.
        let done = [
            app("ex11-reconcile-1", Some("ResourceReleased")),
            app(
                "ex11-reconcile-2",
                Some("TerminatedWithoutReleaseResources"),
            ),
        ];
        assert!(admit(&active(&done), 1).is_ok());
        // Not yet seen by the operator, restarting, or succeeded with its pods still there.
        for state in [None, Some("ScheduledToRestart"), Some("Succeeded")] {
            let apps = [done[0].clone(), app("ex11-bars-stream", state)];
            let Err(ApiError::Conflict(m)) = admit(&active(&apps), 1) else {
                panic!("{state:?} must count");
            };
            assert!(m.starts_with("ex11-bars-stream already running"), "{m}");
            assert!(admit(&active(&apps), 2).is_ok());
        }
    }

    #[test]
    fn a_table_summary_keeps_the_streaming_epoch() {
        let m = json!({"metadata": {
        "location": "s3://lakehouse/warehouse/ex11_markets/bars_1m", "format-version": 2,
        "current-schema-id": 0, "default-spec-id": 0, "current-snapshot-id": 2,
        "schemas": [{"schema-id": 0, "fields": [{"id": 1, "name": "security_id", "type": "string", "required": false}]}],
        "partition-specs": [{"spec-id": 0, "fields": [{"name": "sim_date", "transform": "identity"}]}],
        "snapshots": [
            {"snapshot-id": 1, "timestamp-ms": 1, "summary": {"operation": "append", "added-records": "5", "spark.sql.streaming.epochId": "0", "noise": "x"}},
            {"snapshot-id": 2, "timestamp-ms": 2, "summary": {"operation": "append", "spark.sql.streaming.epochId": "1"}}
        ]}});
        let t = table_summary("bars_1m", &m);
        assert_eq!(t["snapshots"][0]["snapshot_id"], 2);
        assert_eq!(
            t["snapshots"][1]["summary"]["spark.sql.streaming.epochId"],
            "0"
        );
        assert!(t["snapshots"][1]["summary"].get("noise").is_none());
        assert_eq!(t["partitioning"][0]["transform"], "identity");
        assert_eq!(t["schema"][0]["name"], "security_id");
    }
}
