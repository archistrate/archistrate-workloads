//! approval-gate, the image of example 08-approval-gate.
//!
//! | Command | Runs as | Does |
//! |---|---|---|
//! | `serve` | the Deployment `approval-mcp` | the MCP server with its one tool |
//! | `notify` | the workflow's first step | tells the approvers that a request waits |
//! | `publish` | the workflow's last step | publishes the notice, if a person approved |
//!
//! | Variable | Command | Meaning |
//! |---|---|---|
//! | `GATE_NAMESPACE` | all | where the workflows run |
//! | `GATE_HTTP_ADDR` | serve | listen address (default `0.0.0.0:8080`) |
//! | `GATE_ALLOWED_HOSTS` | serve | comma-separated `Host` values to accept (default: loopback) |
//! | `GATE_WORKFLOW` | notify, publish | the workflow's name |
//! | `GATE_ARGO_UI` | notify | the Argo Workflows UI, for the link |
//! | `GATE_ANSWER_WITHIN` | notify | how long the approvers have, as text |
//! | `GATE_NTFY_TOPIC_URL`, `GATE_NTFY_USER`, `GATE_NTFY_PASSWORD` | notify | where to send it |
//! | `RUST_LOG` | all | log filter (default `info,rmcp=warn`) |

use anyhow::{Context, Result, bail};
use approval_gate::cluster::Cluster;
use approval_gate::server::{GateServer, app};
use approval_gate::{notify, publish};
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::EnvFilter;

fn var(name: &str) -> Result<String> {
    std::env::var(name).with_context(|| format!("{name} is not set"))
}

fn cluster() -> Result<Cluster> {
    Cluster::of_this_pod(&var("GATE_NAMESPACE")?)
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .json()
        .flatten_event(true)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info,rmcp=warn")),
        )
        .init();

    match std::env::args().nth(1).as_deref() {
        Some("serve") => serve().await,
        Some("notify") => {
            let message = notify::message(
                &var("GATE_ARGO_UI")?,
                &var("GATE_NAMESPACE")?,
                &var("GATE_WORKFLOW")?,
                &var("GATE_ANSWER_WITHIN")?,
            );
            let ntfy = notify::Ntfy {
                topic_url: var("GATE_NTFY_TOPIC_URL")?,
                user: var("GATE_NTFY_USER")?,
                password: var("GATE_NTFY_PASSWORD")?,
            };
            notify::send(&ntfy, &message).await?;
            tracing::info!(link = message.link, "notified");
            Ok(())
        }
        Some("publish") => {
            publish::publish(&cluster()?, &var("GATE_WORKFLOW")?).await?;
            Ok(())
        }
        _ => bail!("usage: approval-gate serve|notify|publish"),
    }
}

async fn serve() -> Result<()> {
    let addr = std::env::var("GATE_HTTP_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".into());
    let hosts = std::env::var("GATE_ALLOWED_HOSTS")
        .unwrap_or_else(|_| "localhost,127.0.0.1".into())
        .split(',')
        .map(|h| h.trim().to_owned())
        .collect();
    let server = GateServer::new(cluster()?);
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .with_context(|| format!("listen on {addr}"))?;
    let mut sigterm = signal(SignalKind::terminate())?;
    tracing::info!(addr, "listening");
    axum::serve(listener, app(server, hosts))
        .with_graceful_shutdown(async move {
            sigterm.recv().await;
        })
        .await?;
    Ok(())
}
