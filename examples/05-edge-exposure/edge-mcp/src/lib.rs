//! A read-only MCP server for clients outside the cluster (stateless Streamable
//! HTTP): `whoami` and `read_notice`.
//!
//! The server neither authenticates nor authorizes. kgateway does both and passes
//! on only the verified user, in [`CALLER_SUB`] and [`CALLER_NAME`]; the
//! NetworkPolicy makes the gateway the only client, so the headers can be trusted.
//! A call without them is refused.
//!
//! kgateway admits a user to the whole route and can't tell one tool from another.
//! So every tool here must be fit for every user it admits: there is no write tool.

use std::sync::Arc;

use axum::Router;
use axum::http::{header::AUTHORIZATION, request::Parts};
use axum::routing::get;
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::tool::Extension;
use rmcp::model::{Implementation, ServerCapabilities, ServerConfig};
use rmcp::transport::streamable_http_server::session::never::NeverSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData, ServerHandler, tool, tool_handler, tool_router};

/// The verified `sub` of the user's token, set by kgateway.
pub const CALLER_SUB: &str = "x-caller-sub";
/// The verified `preferred_username` of the same token.
pub const CALLER_NAME: &str = "x-caller-name";

#[derive(Clone)]
pub struct EdgeServer {
    notice: Arc<str>,
    tool_router: ToolRouter<Self>,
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
impl EdgeServer {
    pub fn new(notice: &str) -> Self {
        Self {
            notice: notice.into(),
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
        description = "Read the notice this server shows to its users.",
        annotations(read_only_hint = true)
    )]
    fn read_notice(&self, Extension(parts): Extension<Parts>) -> Result<String, ErrorData> {
        caller("read_notice", &parts)?;
        Ok(self.notice.to_string())
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for EdgeServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new(
                env!("CARGO_PKG_NAME"),
                env!("CARGO_PKG_VERSION"),
            ))
            .with_instructions("A small read-only server, reached from outside the cluster.")
    }
}

/// `/mcp` and `/healthz`. `allowed_hosts` are the `Host` values clients may send:
/// the public hostname, because kgateway keeps it. No browser is a client, so any
/// `Origin` is refused.
pub fn app(server: EdgeServer, allowed_hosts: Vec<String>) -> Router {
    let mcp = StreamableHttpService::new(
        move || Ok(server.clone()),
        Arc::new(NeverSessionManager::default()),
        StreamableHttpServerConfig::default()
            .with_legacy_session_mode(false)
            .with_json_response(true)
            .with_allowed_hosts(allowed_hosts)
            .enforce_origin_validation(),
    );
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .nest_service("/mcp", mcp)
}
