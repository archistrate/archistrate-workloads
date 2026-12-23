//! A notebook kept in memory, served over MCP (stateless Streamable HTTP):
//! `list_notes` reads it and `add_note` writes to it.
//!
//! The server neither authenticates nor authorizes. agentgateway does both and
//! passes on only the verified caller, in [`CALLER_HEADER`]; the NetworkPolicy
//! makes the gateway the only client, so the header can be trusted.

use std::sync::{Arc, RwLock};

use axum::Router;
use axum::http::{header::AUTHORIZATION, request::Parts};
use axum::routing::get;
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::tool::Extension;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{Implementation, ServerCapabilities, ServerConfig};
use rmcp::transport::streamable_http_server::session::never::NeverSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData, ServerHandler, schemars, tool, tool_handler, tool_router};

/// The verified `sub` of the caller's token, set by agentgateway.
pub const CALLER_HEADER: &str = "x-caller-sub";
/// Everything is in memory, so both dimensions are bounded.
pub const MAX_NOTES: usize = 100;
pub const MAX_NOTE_CHARS: usize = 1000;

#[derive(Clone)]
pub struct NotesServer {
    notes: Arc<RwLock<Vec<String>>>,
    tool_router: ToolRouter<Self>,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
pub struct AddNote {
    #[schemars(description = "The text of the note (at most 1000 characters)")]
    pub text: String,
}

/// Log who called which tool, and whether the caller's token reached the server
/// (it must not: the gateway keeps it).
fn log_call(tool: &str, parts: &Parts) {
    let caller = parts
        .headers
        .get(CALLER_HEADER)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown");
    let token_received = parts.headers.contains_key(AUTHORIZATION);
    tracing::info!(tool, caller, token_received, "tool call");
}

#[tool_router]
impl NotesServer {
    pub fn new(first_note: String) -> Self {
        Self {
            notes: Arc::new(RwLock::new(vec![first_note])),
            tool_router: Self::tool_router(),
        }
    }

    #[tool(
        description = "List every note in the notebook, oldest first.",
        annotations(read_only_hint = true)
    )]
    fn list_notes(&self, Extension(parts): Extension<Parts>) -> String {
        log_call("list_notes", &parts);
        let notes = self.notes.read().expect("no writer panics");
        notes
            .iter()
            .enumerate()
            .map(|(i, note)| format!("{}. {note}\n", i + 1))
            .collect()
    }

    #[tool(
        description = "Add a note to the notebook.",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    fn add_note(
        &self,
        Extension(parts): Extension<Parts>,
        Parameters(AddNote { text }): Parameters<AddNote>,
    ) -> Result<String, ErrorData> {
        log_call("add_note", &parts);
        if text.trim().is_empty() || text.chars().count() > MAX_NOTE_CHARS {
            return Err(ErrorData::invalid_params(
                format!("a note has 1 to {MAX_NOTE_CHARS} characters"),
                None,
            ));
        }
        let mut notes = self.notes.write().expect("no writer panics");
        if notes.len() >= MAX_NOTES {
            return Err(ErrorData::invalid_params("the notebook is full", None));
        }
        notes.push(text);
        Ok(format!("Added note {}.", notes.len()))
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for NotesServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new(
                env!("CARGO_PKG_NAME"),
                env!("CARGO_PKG_VERSION"),
            ))
            .with_instructions(
                "A small shared notebook: list_notes reads it, add_note writes to it.",
            )
    }
}

/// `/mcp` and `/healthz`. `allowed_hosts` are the `Host` values clients may send
/// (rmcp's DNS-rebinding protection; its default is loopback only).
pub fn app(server: NotesServer, allowed_hosts: Vec<String>) -> Router {
    let mcp = StreamableHttpService::new(
        move || Ok(server.clone()),
        Arc::new(NeverSessionManager::default()),
        StreamableHttpServerConfig::default()
            .with_legacy_session_mode(false)
            .with_json_response(true)
            .with_allowed_hosts(allowed_hosts),
    );
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .nest_service("/mcp", mcp)
}
