//! edge-mcp, the MCP server of example 05-edge-exposure.
//!
//! | Variable | Meaning |
//! |---|---|
//! | `EDGE_HTTP_ADDR` | listen address (default `0.0.0.0:8080`) |
//! | `EDGE_ALLOWED_HOSTS` | comma-separated `Host` values to accept (default: loopback) |
//! | `EDGE_NOTICE` | the text of the notice |
//! | `RUST_LOG` | log filter (default `info,rmcp=warn`: rmcp logs every stateless request) |

use anyhow::{Context, Result};
use edge_mcp::{EdgeServer, app};
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::EnvFilter;

fn var(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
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

    let addr = var("EDGE_HTTP_ADDR", "0.0.0.0:8080");
    let hosts = var("EDGE_ALLOWED_HOSTS", "localhost,127.0.0.1")
        .split(',')
        .map(|h| h.trim().to_owned())
        .collect();
    let server = EdgeServer::new(&var("EDGE_NOTICE", "There is no notice."));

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
