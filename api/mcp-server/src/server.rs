//! The HTTP side of the MCP server: Streamable HTTP at `/mcp`, with optional
//! Bearer authentication in front of it.

use crate::config::{AllowedHosts, McpConfig};
use crate::handler::ConductorMcpHandler;
use anyhow::{Context, Result};
use app::app::plugin_install::PluginInstallApp;
use app::app::server_operation::ServerOperationApp;
use app::app::target_readiness::TargetReadinessApp;
use axum::{
    extract::State,
    http::{header::AUTHORIZATION, HeaderMap, Request, StatusCode},
    middleware::{self, Next},
    response::Response,
    routing::get,
    Router,
};
use rmcp::transport::streamable_http_server::{
    session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// How long open connections get to finish after a shutdown request. A client
/// may hold a response stream open indefinitely, so waiting for all of them
/// would keep the process from stopping.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// The token of a Bearer authorization; the scheme name is case-insensitive.
fn bearer_token(value: &str) -> Option<&str> {
    let (scheme, token) = value.split_once(' ')?;
    scheme
        .eq_ignore_ascii_case("Bearer")
        .then(|| token.trim_start())
}

fn is_authorized(tokens: &[String], headers: &HeaderMap) -> bool {
    headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(bearer_token)
        .is_some_and(|token| {
            tokens
                .iter()
                .any(|valid| shared::secret::constant_time_eq(valid.as_bytes(), token.as_bytes()))
        })
}

async fn require_token(
    State(tokens): State<Arc<Option<Vec<String>>>>,
    headers: HeaderMap,
    request: Request<axum::body::Body>,
    next: Next,
) -> Result<Response, StatusCode> {
    match tokens.as_ref() {
        Some(tokens) if !is_authorized(tokens, &headers) => Err(StatusCode::UNAUTHORIZED),
        _ => Ok(next.run(request).await),
    }
}

/// An MCP server bound to its address and ready to serve.
#[derive(Debug)]
pub struct McpServer {
    listener: tokio::net::TcpListener,
    router: Router,
}

impl McpServer {
    /// Binds the address now, so a bad or busy one fails the start-up instead
    /// of a background task.
    pub async fn bind(
        config: McpConfig,
        app: Arc<dyn ServerOperationApp>,
        readiness: Arc<dyn TargetReadinessApp>,
        plugins: Arc<dyn PluginInstallApp>,
    ) -> Result<Self> {
        // The default session mode closes the response channel right after
        // each response, which breaks clients that keep the stream open.
        let mut http = StreamableHttpServerConfig::default();
        http.legacy_session_mode = false;
        http = match config.allowed_hosts {
            AllowedHosts::Loopback => http,
            AllowedHosts::Any => {
                tracing::warn!("MCP_ALLOWED_HOSTS=* turns the Host header check off");
                http.disable_allowed_hosts()
            }
            AllowedHosts::List(hosts) => http.with_allowed_hosts(hosts),
        };
        let handler = ConductorMcpHandler::new(app, readiness, plugins);
        let service: StreamableHttpService<ConductorMcpHandler, LocalSessionManager> =
            StreamableHttpService::new(
                move || Ok(handler.clone()),
                LocalSessionManager::default().into(),
                http,
            );
        if config.auth_tokens.is_none() {
            tracing::warn!("the MCP server accepts connections without a token");
        }
        let router = Router::new()
            .nest_service("/mcp", service)
            .layer(middleware::from_fn_with_state(
                Arc::new(config.auth_tokens),
                require_token,
            ))
            .route("/api/health", get(|| async { "OK" }));
        let listener = tokio::net::TcpListener::bind(config.addr)
            .await
            .with_context(|| format!("cannot bind the MCP server to {}", config.addr))?;
        Ok(Self { listener, router })
    }

    /// Serves until `shutdown` resolves, then lets open connections finish
    /// for a short while before closing them.
    pub async fn serve(self, shutdown: impl Future<Output = ()> + Send + 'static) -> Result<()> {
        tracing::info!("MCP server listening on {}", self.listener.local_addr()?);
        let (stopping, stopped) = tokio::sync::oneshot::channel::<()>();
        let serving = axum::serve(self.listener, self.router).with_graceful_shutdown(async move {
            shutdown.await;
            let _ = stopping.send(());
        });
        let mut server = tokio::spawn(async move { serving.await });
        tokio::select! {
            result = &mut server => return Ok(result??),
            _ = stopped => {}
        }
        match tokio::time::timeout(SHUTDOWN_GRACE, &mut server).await {
            Ok(result) => result??,
            Err(_) => {
                tracing::warn!("MCP server still had open connections; closing them");
                server.abort();
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(authorization: Option<&str>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        if let Some(value) = authorization {
            headers.insert(AUTHORIZATION, value.parse().unwrap());
        }
        headers
    }

    #[test]
    fn only_a_listed_bearer_token_is_authorized() {
        let tokens = vec!["first".to_string(), "second".to_string()];
        assert!(is_authorized(&tokens, &headers(Some("Bearer second"))));
        assert!(!is_authorized(&tokens, &headers(None)));
        assert!(!is_authorized(&tokens, &headers(Some("Bearer third"))));
        assert!(!is_authorized(&tokens, &headers(Some("Bearer firs"))));
        assert!(!is_authorized(&tokens, &headers(Some("Bearer first2"))));
        assert!(!is_authorized(&tokens, &headers(Some("first"))));
        assert!(!is_authorized(&tokens, &headers(Some("Basic first"))));
        assert!(!is_authorized(&[], &headers(Some("Bearer "))));
    }

    #[test]
    fn the_scheme_name_is_case_insensitive() {
        let tokens = vec!["first".to_string()];
        for value in ["bearer first", "BEARER first", "Bearer  first"] {
            assert!(is_authorized(&tokens, &headers(Some(value))), "{value}");
        }
        assert!(!is_authorized(&tokens, &headers(Some("Bearerfirst"))));
    }
}
