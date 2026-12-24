//! The MCP server: one tool, which submits one workflow that a person has to approve.
//!
//! agentgateway authenticates and authorizes the caller and passes on only its verified
//! identity, in [`CALLER_HEADER`]. The NetworkPolicy makes the gateway the only client.

use std::sync::Arc;

use axum::Router;
use axum::http::request::Parts;
use axum::routing::get;
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::tool::Extension;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{Implementation, ServerCapabilities, ServerConfig};
use rmcp::transport::streamable_http_server::session::never::NeverSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData, ServerHandler, schemars, tool, tool_handler, tool_router};

use crate::cluster::{Cluster, Created};
use crate::request::Notice;
use crate::workflow::{self, State};

/// The verified `sub` of the caller's token, set by agentgateway.
pub const CALLER_HEADER: &str = "x-caller-sub";

#[derive(Clone)]
pub struct GateServer {
    cluster: Cluster,
    tool_router: ToolRouter<Self>,
}

/// Unknown fields are an error, not ignored: a caller must not believe that it chose
/// a template, an approver or a timeout.
#[derive(serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RequestNotice {
    #[schemars(description = "The title: one line, at most 80 characters")]
    pub title: String,
    #[schemars(description = "The text: one line, at most 500 characters")]
    pub text: String,
}

#[tool_router]
impl GateServer {
    pub fn new(cluster: Cluster) -> Self {
        Self {
            cluster,
            tool_router: Self::tool_router(),
        }
    }

    #[tool(
        description = "Ask for a notice to be published. A person decides; nothing is published before that. Asking again with the same title and text starts nothing new and tells you where the request stands.",
        annotations(
            read_only_hint = false,
            destructive_hint = false,
            idempotent_hint = true
        )
    )]
    async fn request_notice(
        &self,
        Extension(parts): Extension<Parts>,
        Parameters(RequestNotice { title, text }): Parameters<RequestNotice>,
    ) -> Result<String, ErrorData> {
        let notice = Notice::new(&title, &text).map_err(|e| ErrorData::invalid_params(e, None))?;
        let caller = parts
            .headers
            .get(CALLER_HEADER)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("unknown");
        let id = notice.id();

        let submission = workflow::submission(&notice, caller);
        let (state, new) = match self.cluster.create_workflow(&submission).await {
            Ok(Created::New) => (State::Waiting, true),
            Ok(Created::Exists(existing)) => {
                // Someone created a workflow under this request's name by hand.
                if workflow::requested_notice(&existing).as_ref() != Ok(&notice) {
                    tracing::error!(id, caller, "the name belongs to another request");
                    return Err(ErrorData::internal_error("the request was refused", None));
                }
                (workflow::state(&existing), false)
            }
            Err(error) => {
                tracing::error!(id, caller, error = format!("{error:#}"), "submit failed");
                return Err(ErrorData::internal_error(
                    "the request could not be submitted; nothing was started",
                    None,
                ));
            }
        };
        tracing::info!(id, caller, new, ?state, "tool call");
        Ok(answer(&id, state, new))
    }
}

fn answer(id: &str, state: State, new: bool) -> String {
    let state = match state {
        State::Waiting => "is waiting for a person's decision. Nothing is published yet",
        State::Rejected => "was rejected. Nothing was published",
        State::NoAnswer => {
            "was not approved in time, which counts as rejected. Nothing was published"
        }
        State::Publishing => "was approved and is being published",
        State::Published => "was approved and published",
        State::Failed => "failed. It was not published",
    };
    let intro = if new {
        "Submitted. Request"
    } else {
        "You already asked for this. Request"
    };
    format!("{intro} {id} {state}.")
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for GateServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new(
                env!("CARGO_PKG_NAME"),
                env!("CARGO_PKG_VERSION"),
            ))
            .with_instructions("Asks a person to approve a notice. It cannot approve one.")
    }
}

/// `/mcp` and `/healthz`. `allowed_hosts` are the `Host` values clients may send
/// (rmcp's DNS-rebinding protection; its default is loopback only).
pub fn app(server: GateServer, allowed_hosts: Vec<String>) -> Router {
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
