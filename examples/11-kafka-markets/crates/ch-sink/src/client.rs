//! The ClickHouse client: HTTPS that trusts only the platform CA.
//!
//! | Variable | Meaning |
//! |---|---|
//! | `EX11_CH_URL` | e.g. `https://clickhouse.clickhouse.svc.cluster.local:8443` |
//! | `EX11_CH_CA` | PEM file of the CA; unset = the system store |
//! | `EX11_CH_DATABASE` | default `ex11_markets` |
//! | `EX11_CH_USER`, `EX11_CH_PASSWORD` | the SQL user |

use std::time::Duration;

use anyhow::{Context, Result};
use clickhouse::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;

pub fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

pub fn required(name: &str) -> Result<String> {
    var(name).with_context(|| format!("environment variable {name} is required"))
}

pub fn from_env() -> Result<Client> {
    let mut http = HttpConnector::new();
    http.enforce_http(false);
    http.set_connect_timeout(Some(Duration::from_secs(5)));
    http.set_keepalive(Some(Duration::from_secs(60)));
    let mut tls = native_tls::TlsConnector::builder();
    if let Some(path) = var("EX11_CH_CA") {
        let pem = std::fs::read(&path).with_context(|| format!("reading {path}"))?;
        tls.disable_built_in_roots(true);
        for cert in native_tls::Certificate::stack_from_pem(&pem)
            .with_context(|| format!("no certificates in {path}"))?
        {
            tls.add_root_certificate(cert);
        }
    }
    let https = hyper_tls::HttpsConnector::from((http, tls.build()?.into()));
    let hyper = hyper_util::client::legacy::Client::builder(TokioExecutor::new())
        // Below the server's keep-alive, so a request never meets a closing connection.
        .pool_idle_timeout(Duration::from_secs(2))
        .build(https);
    Ok(Client::with_http_client(hyper)
        .with_url(required("EX11_CH_URL")?)
        .with_database(var("EX11_CH_DATABASE").unwrap_or_else(|| "ex11_markets".into()))
        .with_user(required("EX11_CH_USER")?)
        .with_password(required("EX11_CH_PASSWORD")?))
}
