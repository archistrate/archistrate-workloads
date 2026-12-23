//! kafka-console: the backend-for-frontend of the 11-kafka-markets Kafka console
//! (DESIGN §4.2, §5). It serves the built SPA and a JSON API, behind oauth2-proxy,
//! and re-validates the user's access token on every API call.
//!
//! | Variable | Meaning |
//! |---|---|
//! | `CONSOLE_HTTP_ADDR` | listen address (default `0.0.0.0:8080`) |
//! | `CONSOLE_OIDC_ISSUER` | the realm's issuer URL (`iss` of user tokens) |
//! | `CONSOLE_OIDC_JWKS_URL` | default `<issuer>/protocol/openid-connect/certs` |
//! | `CONSOLE_OIDC_CLIENT_ID` | the console's login client (`azp` of user tokens) |
//! | `CONSOLE_PROMETHEUS_URL` | Prometheus base URL; unset = no metrics |
//! | `CONSOLE_KAFKA_NAMESPACE` / `CONSOLE_KAFKA_CLUSTER` | the Strimzi `Kafka` CR (default `kafka`/`kafka`) |
//! | `CONSOLE_UI_DIR` | the built SPA (default `/usr/share/kafka-console/ui`) |
//! | `CONSOLE_TAILS_PER_USER` | live tails a user may hold open (default 3) |
//! | `CONSOLE_SCRATCH_BUDGET_MIB` | Σ partitions × retention.bytes of all scratch topics (default 64, at most 256) |
//! | `CONSOLE_LAKE_GROUP` | lake-sink's consumer group (default `ex11.lake-sink`) |
//! | `CONSOLE_AUDITOR_URL` | market-auditor's base URL (default `http://market-auditor:8080`) |
//! | `CONSOLE_CLICKHOUSE_*` | ClickHouse (`clickhouse.rs`); without its URL there is no ClickHouse page and no ch-sink panel |
//! | `AWS_*`, `EX11_S3_*` | the lake's S3 (`ex11_common::s3`; web identity on kind) |
//! | `EX11_HTTPS_EXTRA_CA` | `:`-separated PEM files also trusted for HTTPS (kind: the gateway CA) |
//! | `EX11_KAFKA_*`, `EX11_OIDC_*` | the BFF's Kafka identity (`ex11_common::kafka`) |

mod admin;
mod api;
mod audit;
mod auth;
mod browse;
mod clickhouse;
mod groups;
mod kafka;
mod kube;
mod lab;
mod lake;
mod prom;
mod reconcile;
mod spark;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context, Result};
use axum::Router;
use axum::http::StatusCode;
use axum::routing::{delete, get, patch, post};
use tower_http::services::{ServeDir, ServeFile};

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn required(name: &str) -> Result<String> {
    var(name).with_context(|| format!("environment variable {name} is required"))
}

/// An HTTPS client that trusts the system store plus `EX11_HTTPS_EXTRA_CA`.
fn http_client() -> Result<reqwest::Client> {
    let mut b = reqwest::Client::builder().timeout(std::time::Duration::from_secs(10));
    for path in var("EX11_HTTPS_EXTRA_CA")
        .unwrap_or_default()
        .split(':')
        .filter(|p| !p.is_empty())
    {
        match std::fs::read(path) {
            Ok(pem) => {
                for cert in reqwest::Certificate::from_pem_bundle(&pem)? {
                    b = b.add_root_certificate(cert);
                }
            }
            // kind without a local CA (Let's Encrypt): the optional ConfigMap is empty.
            Err(e) => tracing::info!(path, error = %e, "extra CA not loaded"),
        }
    }
    Ok(b.build()?)
}

#[tokio::main]
async fn main() -> Result<()> {
    ex11_common::init_logging();
    let issuer = required("CONSOLE_OIDC_ISSUER")?
        .trim_end_matches('/')
        .to_owned();
    let jwks_url = var("CONSOLE_OIDC_JWKS_URL")
        .unwrap_or_else(|| format!("{issuer}/protocol/openid-connect/certs"));
    let client_id = required("CONSOLE_OIDC_CLIENT_ID")?;
    let addr = var("CONSOLE_HTTP_ADDR").unwrap_or_else(|| "0.0.0.0:8080".into());
    let ui_dir = var("CONSOLE_UI_DIR").unwrap_or_else(|| "/usr/share/kafka-console/ui".into());
    let http = http_client()?;

    let kafka_env = ex11_common::kafka::KafkaEnv::from_env("console")?;
    let tails_per_user = match var("CONSOLE_TAILS_PER_USER") {
        Some(v) => v.parse().context("CONSOLE_TAILS_PER_USER")?,
        None => 3,
    };
    let scratch_budget_mib = match var("CONSOLE_SCRATCH_BUDGET_MIB") {
        Some(v) => v.parse().context("CONSOLE_SCRATCH_BUDGET_MIB")?,
        None => admin::BUDGET_DEFAULT_MIB,
    };
    anyhow::ensure!(
        (1..=admin::BUDGET_MAX_MIB).contains(&scratch_budget_mib),
        "CONSOLE_SCRATCH_BUDGET_MIB must be 1..={}",
        admin::BUDGET_MAX_MIB
    );
    let lake = lake::Lake {
        s3: ex11_common::s3::client().await?,
        bucket: ex11_common::s3::bucket(),
        group: var("CONSOLE_LAKE_GROUP").unwrap_or_else(|| "ex11.lake-sink".into()),
        auditor_url: var("CONSOLE_AUDITOR_URL")
            .unwrap_or_else(|| "http://market-auditor:8080".into()),
        http: http.clone(),
    };
    let max_concurrent = match var("CONSOLE_SPARK_MAX_CONCURRENT") {
        Some(v) => v.parse().context("CONSOLE_SPARK_MAX_CONCURRENT")?,
        None => 1,
    };
    anyhow::ensure!(
        max_concurrent >= 1,
        "CONSOLE_SPARK_MAX_CONCURRENT must be at least 1"
    );
    let spark = spark::Spark {
        namespace: var("CONSOLE_NAMESPACE")
            .or_else(kube::Kube::namespace)
            .unwrap_or_else(|| "ex-11-kafka-markets".into()),
        app: var("CONSOLE_SPARK_APP").unwrap_or_else(|| "ex11-bars-stream".into()),
        image: var("CONSOLE_SPARK_IMAGE")
            .unwrap_or_else(|| "ghcr.io/archistrate/images/spark:4.0.4-1".into()),
        jobs_configmap: var("CONSOLE_SPARK_JOBS").unwrap_or_else(|| "ex11-spark-jobs".into()),
        checkpoints: var("CONSOLE_SPARK_CHECKPOINTS")
            .unwrap_or_else(|| format!("s3a://{}/checkpoints", lake.bucket)),
        lake: format!("s3a://{}", lake.bucket),
        max_concurrent,
        starting: tokio::sync::Mutex::new(()),
        kafka_bootstrap: var("CONSOLE_SPARK_KAFKA_BOOTSTRAP")
            .unwrap_or_else(|| "kafka-kafka-bootstrap.kafka.svc.cluster.local:9096".into()),
        progress_port: 8090,
        http: reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(20))
            .connect_timeout(std::time::Duration::from_secs(3))
            .build()?,
        polaris: spark::Polaris::new(
            var("CONSOLE_POLARIS_URL")
                .unwrap_or_else(|| "http://polaris.polaris.svc.cluster.local:8181".into()),
            var("CONSOLE_POLARIS_CATALOG").unwrap_or_else(|| "lakehouse".into()),
            var("CONSOLE_POLARIS_NAMESPACE").unwrap_or_else(|| "ex11_markets".into()),
            required("EX11_OIDC_TOKEN_ENDPOINT")?,
            required("EX11_OIDC_CLIENT_ID")?,
            required("EX11_OIDC_CLIENT_SECRET")?,
            var("CONSOLE_SPARK_TOKEN_ENDPOINT").unwrap_or_else(|| {
                "http://keycloak-service.keycloak.svc.cluster.local:8080/realms/platform/protocol/openid-connect/token".into()
            }),
            http.clone(),
        ),
    };
    let clickhouse = clickhouse::ClickHouse::from_env()?;
    let shutting_down = Arc::new(AtomicBool::new(false));
    let state = Arc::new(api::AppState {
        verifier: auth::TokenVerifier::new(
            issuer.clone(),
            jwks_url,
            client_id.clone(),
            http.clone(),
        ),
        kafka: kafka::Kafka::new(&kafka_env)?,
        prom: prom::Prometheus::new(var("CONSOLE_PROMETHEUS_URL"), http),
        kube: kube::Kube::in_cluster()?,
        kafka_namespace: var("CONSOLE_KAFKA_NAMESPACE").unwrap_or_else(|| "kafka".into()),
        kafka_cluster: var("CONSOLE_KAFKA_CLUSTER").unwrap_or_else(|| "kafka".into()),
        tails: browse::TailLimits::new(tails_per_user),
        shutting_down: shutting_down.clone(),
        auditor: audit::Auditor::new(audit::producer(&kafka_env)?),
        scratch_budget: scratch_budget_mib << 20,
        lab: Arc::new(lab::Lab::new(clickhouse.is_some())?),
        lake,
        spark,
        reports: reconcile::Reports::default(),
        clickhouse,
    });
    lab::spawn_reader(state.lab.clone(), kafka_env.clone());
    tracing::info!(
        principal = kafka_env.principal(),
        issuer,
        client_id,
        prometheus = state.prom.enabled(),
        "kafka-console starting"
    );

    // Ready once the JWKS loaded: without it every API call would be a 401.
    let ready = Arc::new(AtomicBool::new(false));
    {
        let (state, ready) = (state.clone(), ready.clone());
        tokio::spawn(async move {
            loop {
                match state.verifier.warm_up().await {
                    Ok(n) => {
                        tracing::info!(keys = n, "JWKS loaded");
                        ready.store(true, Ordering::Relaxed);
                        return;
                    }
                    Err(e) => tracing::warn!(error = format!("{e:#}"), "JWKS not loaded yet"),
                }
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            }
        });
    }

    let api = Router::new()
        .route("/me", get(api::me))
        .route("/cluster", get(api::cluster))
        .route("/brokers/{id}", get(api::broker))
        .route("/topics", get(api::topics).post(admin::create_topic))
        .route(
            "/topics/{name}",
            get(api::topic).delete(admin::delete_topic),
        )
        .route("/topics/{name}/configs", patch(admin::alter_configs))
        .route("/topics/{name}/partitions", post(admin::add_partitions))
        .route("/topics/{name}/partitions/{id}", get(api::partition))
        .route("/topics/{name}/delete-records", post(admin::delete_records))
        .route("/topics/{name}/produce", post(admin::produce))
        .route("/topics/{name}/messages", get(api::messages))
        // Its own prefix: the HTTPRoute gives it a longer timeout (manifests/httproute.yaml).
        .route("/tail/{name}", get(api::tail))
        .route("/groups", get(api::groups))
        .route("/groups/{id}", get(api::group))
        .route(
            "/groups/{id}/reset-offsets",
            get(admin::reset_preview).post(admin::reset_offsets),
        )
        .route("/scratch", get(admin::scratch))
        .route("/schemas/{name}", get(api::schema))
        .route("/acls", get(api::acls))
        .route("/lab", get(lab::overview))
        .route("/lab/runs", post(lab::run_start))
        .route("/lab/runs/{id}", delete(lab::run_cancel))
        .route("/lab/timeline", get(lab::timeline))
        .route("/lab/evidence", get(lab::evidence))
        .route("/lab/brokers", get(lab::brokers))
        .route("/lab/markers", post(lab::marker))
        .route("/lab/spark-bars/start", post(spark::start))
        .route("/lab/spark-bars/stop", post(spark::stop))
        .route("/lab/spark-bars/restart", post(spark::restart))
        .route("/lab/spark-bars/table", get(spark::table))
        .route("/lab/spark-bars/spreads", get(spark::spreads))
        .route(
            "/lab/spark-reconcile",
            get(reconcile::view).post(reconcile::run),
        )
        .route("/lab/spark-reconcile/{run_id}", delete(reconcile::cancel))
        .route("/lab/{component}", patch(lab::update).delete(lab::reset))
        .route("/lab/{component}/presets/{preset}", post(lab::preset))
        .route(
            "/lab/{component}/instances/{n}",
            patch(lab::instance_update).delete(lab::instance_reset),
        )
        .route("/lake", get(lake::list))
        .route("/lake/coverage", get(lake::coverage))
        .route("/lake/object", get(lake::object))
        .route("/lake/iceberg", get(spark::iceberg))
        .route("/clickhouse", get(clickhouse::view))
        .route("/clickhouse/reconcile", get(clickhouse::reconcile))
        .route("/auditor/report", get(lake::auditor_report))
        .fallback(|| async {
            (
                StatusCode::NOT_FOUND,
                axum::Json(serde_json::json!({"error": "no such API"})),
            )
        })
        .with_state(state);
    let spa = ServeDir::new(&ui_dir).fallback(ServeFile::new(format!("{ui_dir}/index.html")));
    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route(
            "/readyz",
            get(move || {
                let ready = ready.clone();
                async move {
                    if ready.load(Ordering::Relaxed) {
                        (StatusCode::OK, "ready")
                    } else {
                        (StatusCode::SERVICE_UNAVAILABLE, "loading JWKS")
                    }
                }
            }),
        )
        .nest("/api", api)
        .fallback_service(spa);

    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .with_context(|| format!("binding {addr}"))?;
    tracing::info!(addr, "listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown().await;
            // Open tails end at their next flush instead of holding the shutdown.
            shutting_down.store(true, Ordering::Relaxed);
        })
        .await?;
    Ok(())
}

/// SIGTERM (Kubernetes) or Ctrl-C.
async fn shutdown() {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("installing the SIGTERM handler");
    tokio::select! {
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
}
