//! notes-mcp, the MCP server of example 02-mcp-actor-jwt.
//!
//! | Variable | Meaning |
//! |---|---|
//! | `NOTES_HTTP_ADDR` | listen address (default `0.0.0.0:8080`) |
//! | `NOTES_ALLOWED_HOSTS` | comma-separated `Host` values to accept (default: loopback) |
//! | `NOTES_FIRST_NOTE` | the note the notebook starts with |
//! | `RUST_LOG` | log filter (default `info,rmcp=warn`: rmcp logs every stateless request) |

use anyhow::{Context, Result};
use notes_mcp::{NotesServer, app};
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

    let addr = var("NOTES_HTTP_ADDR", "0.0.0.0:8080");
    let hosts = var("NOTES_ALLOWED_HOSTS", "localhost,127.0.0.1")
        .split(',')
        .map(|h| h.trim().to_owned())
        .collect();
    let server = NotesServer::new(var("NOTES_FIRST_NOTE", "This notebook is new."));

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
