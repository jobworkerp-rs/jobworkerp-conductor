//! Maps MCP tool calls onto the server-operation, target-readiness and plugin install apps.

use crate::tools::{self, ExecuteArgs, ExecutionArgs, FunctionArgs, ServerArgs, WorkerArgs};
use app::app::plugin_install::{
    NamedCatalogRequest, NamedInstallRequest, NamedOperationRequest, NamedPluginCheckRequest,
    NamedUninstallRequest, PluginInstallApp,
};
use app::app::server_operation::{
    error_message, ExecutionState, ServerOperationApp, UpsertWorkerRequest,
};
use app::app::target_readiness::{NamedCheckRequest, NamedSyncRequest, TargetReadinessApp};
use rmcp::{
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, JsonObject, ListToolsResult,
        PaginatedRequestParams, ProtocolVersion, ServerCapabilities, ServerConfig,
    },
    service::RequestContext,
    ErrorData as McpError, RoleServer, ServerHandler,
};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;

#[derive(Clone)]
pub struct ConductorMcpHandler {
    app: Arc<dyn ServerOperationApp>,
    readiness: Arc<dyn TargetReadinessApp>,
    plugins: Arc<dyn PluginInstallApp>,
}

impl std::fmt::Debug for ConductorMcpHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConductorMcpHandler")
            .finish_non_exhaustive()
    }
}

/// Why a tool call did not produce a result.
enum ToolError {
    /// No such tool; reported as a protocol error.
    UnknownTool(String),
    /// The arguments did not fit, or the operation failed. Reported as an
    /// error result, which the model can read and correct itself from.
    Failed(String),
}

impl From<anyhow::Error> for ToolError {
    fn from(error: anyhow::Error) -> Self {
        Self::Failed(error_message(&error))
    }
}

fn parse<T: DeserializeOwned>(arguments: Option<JsonObject>) -> Result<T, ToolError> {
    serde_json::from_value(Value::Object(arguments.unwrap_or_default()))
        .map_err(|e| ToolError::Failed(format!("invalid arguments: {e}")))
}

fn execution_id(arguments: Option<JsonObject>) -> Result<i64, ToolError> {
    parse::<ExecutionArgs>(arguments)?
        .id()
        .map_err(ToolError::Failed)
}

fn to_value(value: impl Serialize) -> Result<Value, ToolError> {
    serde_json::to_value(value).map_err(|e| ToolError::Failed(format!("cannot encode result: {e}")))
}

/// A result of an operation that was carried out. One that reports a failure
/// is still returned in full, marked as an error for the model.
fn result(value: Value, failed: bool) -> CallToolResult {
    if failed {
        CallToolResult::structured_error(value)
    } else {
        CallToolResult::structured(value)
    }
}

impl ConductorMcpHandler {
    pub fn new(
        app: Arc<dyn ServerOperationApp>,
        readiness: Arc<dyn TargetReadinessApp>,
        plugins: Arc<dyn PluginInstallApp>,
    ) -> Self {
        Self {
            app,
            readiness,
            plugins,
        }
    }

    async fn dispatch(
        &self,
        name: &str,
        arguments: Option<JsonObject>,
    ) -> Result<CallToolResult, ToolError> {
        let app = &self.app;
        Ok(match name {
            tools::LIST_SERVERS => {
                let servers = app.list_servers().await?;
                result(json!({"servers": to_value(servers)?}), false)
            }
            tools::GET_SERVER => {
                let args: ServerArgs = parse(arguments)?;
                result(to_value(app.get_server(&args.server).await?)?, false)
            }
            tools::LIST_FUNCTIONS => {
                let args: ServerArgs = parse(arguments)?;
                let functions = app.list_functions(&args.server).await?;
                result(json!({"functions": to_value(functions)?}), false)
            }
            tools::GET_FUNCTION => {
                let args: FunctionArgs = parse(arguments)?;
                let function = app
                    .get_function(&args.server, args.kind, &args.name)
                    .await?;
                result(to_value(function)?, false)
            }
            tools::EXECUTE_FUNCTION => {
                let request = parse::<ExecuteArgs>(arguments)?.into_request()?;
                let report = app.execute(request).await?;
                let failed = matches!(
                    report.state,
                    ExecutionState::Failed | ExecutionState::EnqueueFailed
                );
                result(to_value(report)?, failed)
            }
            tools::UPSERT_WORKER => {
                let request: UpsertWorkerRequest = parse(arguments)?;
                let results = app.upsert_worker(request).await?;
                let failed = results.iter().any(|result| !result.success);
                result(json!({"results": to_value(results)?}), failed)
            }
            tools::DELETE_WORKER => {
                let args: WorkerArgs = parse(arguments)?;
                let deleted = app.delete_worker(&args.server, &args.name).await?;
                result(json!({"deleted": deleted}), false)
            }
            tools::GET_EXECUTION => {
                let report = app.get_execution(execution_id(arguments)?).await?;
                result(to_value(report)?, false)
            }
            tools::CANCEL_EXECUTION => {
                let cancelled = app.cancel_execution(execution_id(arguments)?).await?;
                result(json!({"cancelled": cancelled}), false)
            }
            tools::CHECK_READINESS => {
                let request: NamedCheckRequest = parse(arguments)?;
                let report = self.readiness.check_readiness_by_name(request).await?;
                result(to_value(report)?, false)
            }
            tools::SYNC_WORKER => {
                let request: NamedSyncRequest = parse(arguments)?;
                let results = self.readiness.sync_worker_by_name(request).await?;
                let failed = results.iter().any(|result| !result.succeeded());
                result(json!({"results": to_value(results)?}), failed)
            }
            tools::LIST_PLUGINS => {
                let request: NamedCatalogRequest = parse(arguments)?;
                result(
                    to_value(self.plugins.list_catalog_named(request).await?)?,
                    false,
                )
            }
            tools::CHECK_PLUGIN => {
                let request: NamedPluginCheckRequest = parse(arguments)?;
                result(to_value(self.plugins.check_by_name(request).await?)?, false)
            }
            tools::INSTALL_PLUGIN => {
                let request: NamedInstallRequest = parse(arguments)?;
                let report = self.plugins.install_by_name(request).await?;
                // Refused by the judgment: an error the model reads the reasons of.
                let failed = !report.started;
                result(to_value(report)?, failed)
            }
            tools::UNINSTALL_PLUGIN => {
                let request: NamedUninstallRequest = parse(arguments)?;
                result(
                    to_value(self.plugins.uninstall_by_name(request).await?)?,
                    false,
                )
            }
            tools::GET_PLUGIN_OPERATION => {
                let request: NamedOperationRequest = parse(arguments)?;
                result(
                    to_value(self.plugins.operations_by_name(request).await?)?,
                    false,
                )
            }
            other => return Err(ToolError::UnknownTool(format!("unknown tool '{other}'"))),
        })
    }
}

impl ServerHandler for ConductorMcpHandler {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_protocol_version(ProtocolVersion::LATEST)
            .with_instructions(tools::INSTRUCTIONS)
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        Ok(ListToolsResult::with_all_items(tools::definitions()))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        let result = match self.dispatch(&request.name, request.arguments).await {
            Ok(result) => result,
            Err(ToolError::Failed(message)) => {
                CallToolResult::structured_error(json!({"error": message}))
            }
            Err(ToolError::UnknownTool(message)) => {
                return Err(McpError::invalid_params(message, None))
            }
        };
        Ok(result.into())
    }
}
