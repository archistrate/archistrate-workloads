//! A team notebook kept in memory, served over MCP (stateless Streamable HTTP).
//! Every note carries its author: `whoami` and `list_notes` read, `add_note` writes.
//!
//! The server neither authenticates nor decides who may use which tool.
//! agentgateway does both and passes on only the verified user, in
//! [`CALLER_SUB`] and [`CALLER_NAME`]; the NetworkPolicy makes the gateway the
//! only client, so the headers can be trusted. A call without them is refused.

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

/// The verified `sub` of the user's token, set by agentgateway.
pub const CALLER_SUB: &str = "x-caller-sub";
/// The verified `preferred_username` of the same token.
pub const CALLER_NAME: &str = "x-caller-name";
/// Everything is in memory, so both dimensions are bounded.
pub const MAX_NOTES: usize = 100;
pub const MAX_NOTE_CHARS: usize = 1000;

struct Note {
    author: String,
    text: String,
}

#[derive(Clone)]
pub struct TeamNotes {
    notes: Arc<RwLock<Vec<Note>>>,
    tool_router: ToolRouter<Self>,
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
pub struct AddNote {
    #[schemars(description = "The text of the note (at most 1000 characters)")]
    pub text: String,
}

struct Caller<'a> {
    sub: &'a str,
    name: &'a str,
}

/// The user the gateway verified. Logs who called which tool, and whether the
/// user's token reached the server (it must not: the gateway keeps it).
fn caller<'a>(tool: &str, parts: &'a Parts) -> Result<Caller<'a>, ErrorData> {
    let header = |name| {
        let value = parts.headers.get(name).and_then(|v| v.to_str().ok());
        value.filter(|v| !v.is_empty())
    };
    let token_received = parts.headers.contains_key(AUTHORIZATION);
    let (Some(sub), Some(name)) = (header(CALLER_SUB), header(CALLER_NAME)) else {
        tracing::warn!(tool, token_received, "call without a verified user refused");
        return Err(ErrorData::invalid_request("no verified user", None));
    };
    tracing::info!(tool, caller = sub, name, token_received, "tool call");
    Ok(Caller { sub, name })
}

#[tool_router]
impl TeamNotes {
    pub fn new(first_note: String) -> Self {
        let first = Note {
            author: env!("CARGO_PKG_NAME").into(),
            text: first_note,
        };
        Self {
            notes: Arc::new(RwLock::new(vec![first])),
            tool_router: Self::tool_router(),
        }
    }

    #[tool(
        description = "Tell which user this server sees as the caller.",
        annotations(read_only_hint = true)
    )]
    fn whoami(&self, Extension(parts): Extension<Parts>) -> Result<String, ErrorData> {
        let user = caller("whoami", &parts)?;
        Ok(format!("You are {} (subject {}).", user.name, user.sub))
    }

    #[tool(
        description = "List every note of the team notebook with its author, oldest first.",
        annotations(read_only_hint = true)
    )]
    fn list_notes(&self, Extension(parts): Extension<Parts>) -> Result<String, ErrorData> {
        caller("list_notes", &parts)?;
        let notes = self.notes.read().expect("no writer panics");
        Ok(notes
            .iter()
            .enumerate()
            .map(|(i, note)| format!("{}. [{}] {}\n", i + 1, note.author, note.text))
            .collect())
    }

    #[tool(
        description = "Add a note to the team notebook, signed with the calling user's name.",
        annotations(read_only_hint = false, destructive_hint = false)
    )]
    fn add_note(
        &self,
        Extension(parts): Extension<Parts>,
        Parameters(AddNote { text }): Parameters<AddNote>,
    ) -> Result<String, ErrorData> {
        let user = caller("add_note", &parts)?;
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
        let author = user.name.to_owned();
        let answer = format!("Added note {} by {author}.", notes.len() + 1);
        notes.push(Note { author, text });
        Ok(answer)
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for TeamNotes {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new(
                env!("CARGO_PKG_NAME"),
                env!("CARGO_PKG_VERSION"),
            ))
            .with_instructions(
                "A small team notebook. Which tools you see depends on the user you act for.",
            )
    }
}

/// `/mcp` and `/healthz`. `allowed_hosts` are the `Host` values clients may send
/// (rmcp's DNS-rebinding protection; its default is loopback only).
pub fn app(server: TeamNotes, allowed_hosts: Vec<String>) -> Router {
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
