//! Operations on one registered jobworkerp server, addressed by its name:
//! inspecting it, listing and running its functions, and managing its workers.
//! Every interface that lets a caller pick a server (MCP today) goes through
//! this app, so the checks and the execution record are the same for all.

mod error;
mod model;
mod remote;

pub use error::error_message;
pub(crate) use error::{
    failed_precondition, invalid_argument, not_found, not_registered, runtime_error,
};
pub(crate) use model::decimal_string;
pub use model::{
    ChannelInfo, ExecuteRequest, ExecuteTarget, ExecutionReport, ExecutionState, FunctionDetail,
    FunctionKind, FunctionSummary, HostInfo, HostStatus, HostsSummary, InstanceChannel,
    MethodDetail, NodeSummary, ServerDetail, ServerSummary, ServerWorkerResult, StaleInstances,
    UpsertWorkerRequest, WorkerInstanceInfo, DEFAULT_WAIT_TIMEOUT_SEC,
};
pub(crate) use remote::{
    display_channel, is_default_channel, json_or_text, locate, Connection, Located, OperableServer,
    DEFAULT_CHANNEL_LABEL,
};

use crate::app::execution_status::{ExecutionStatusApp, ExecutionStatusAppImpl};
use crate::app::node_registration::NodeRegistrationApp;
use anyhow::{Context, Result};
use async_trait::async_trait;
use command_utils::util::datetime::now_millis;
use futures::future::join_all;
use infra::infra::jobworkerp_server::rdb::{
    JobworkerpServerRepository, JobworkerpServerRepositoryImpl, UseJobworkerpServerRepository,
};
use proto::jobworkerp_conductor::data::{
    ExecutionRef, ExecutionRefId, ExecutionSourceType, JobworkerpServer, JobworkerpServerId,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

#[async_trait]
pub trait ServerOperationApp: Send + Sync + 'static {
    /// All registered servers, each probed for reachability.
    async fn list_servers(&self) -> Result<Vec<ServerSummary>>;
    async fn get_server(&self, server: &str) -> Result<ServerDetail>;
    async fn list_functions(&self, server: &str) -> Result<Vec<FunctionSummary>>;
    async fn get_function(
        &self,
        server: &str,
        kind: FunctionKind,
        name: &str,
    ) -> Result<FunctionDetail>;
    /// The single entry point of every execution. Requests that cannot be
    /// attempted (unknown or disabled server, an unsupported combination) are
    /// errors; everything attempted is recorded and reported, failures included.
    async fn execute(&self, request: ExecuteRequest) -> Result<ExecutionReport>;
    /// Registers the same worker on each server and reports per server.
    async fn upsert_worker(&self, request: UpsertWorkerRequest) -> Result<Vec<ServerWorkerResult>>;
    /// False when the server has no worker of that name.
    async fn delete_worker(&self, server: &str, name: &str) -> Result<bool>;
    async fn get_execution(&self, execution_id: i64) -> Result<ExecutionReport>;
    /// True when the job was cancelled. Only a queued-and-returned execution
    /// can be cancelled: a waited one has no job id until it has finished.
    async fn cancel_execution(&self, execution_id: i64) -> Result<bool>;
}

pub struct ServerOperationAppImpl {
    jobworkerp_server_repository: JobworkerpServerRepositoryImpl,
    execution_status_app: Arc<ExecutionStatusAppImpl>,
    node_registration_app: Arc<dyn NodeRegistrationApp>,
    /// The worker instances each server last reported, with when, shown
    /// while the server does not answer (by server id).
    last_seen: std::sync::Mutex<HashMap<JobworkerpServerId, (Vec<WorkerInstanceInfo>, i64)>>,
}

impl UseJobworkerpServerRepository for ServerOperationAppImpl {
    fn jobworkerp_server_repository(&self) -> &JobworkerpServerRepositoryImpl {
        &self.jobworkerp_server_repository
    }
}

/// What is kept with an execution record about the request that caused it.
/// The method is read back to decode the stored result; the rest is for
/// whoever reviews what an agent ran. Runner settings are left out: they are
/// where credentials such as API keys go, and anyone who can read the
/// conductor DB or its admin API would see them.
#[derive(Debug, Serialize, Deserialize)]
struct ExecutionContext {
    kind: FunctionKind,
    method: Option<String>,
    channel: Option<String>,
    arguments: Value,
    wait: bool,
}

impl ExecutionContext {
    fn of(request: &ExecuteRequest) -> Self {
        let channel = match &request.target {
            ExecuteTarget::Runner { channel, .. } => channel.clone(),
            ExecuteTarget::Worker { .. } => None,
        };
        Self {
            kind: request.target.kind(),
            method: request.method.clone(),
            channel,
            arguments: request.arguments.clone(),
            wait: request.wait,
        }
    }

    fn recorded_method(execution_ref: &ExecutionRef) -> Option<String> {
        let context = execution_ref.trigger_context_json.as_deref()?;
        serde_json::from_str::<Self>(context).ok()?.method
    }
}

/// How an attempted execution went.
enum Attempt {
    Finished(remote::CallOutcome),
    Queued(i64),
}

/// Recording the outcome is best-effort: the job has run (or failed to)
/// either way, and the caller must still learn the outcome.
fn warn_unrecorded(what: &str, id: &ExecutionRefId, recorded: Result<()>) {
    if let Err(e) = recorded {
        tracing::warn!(
            "failed to record the {what} of execution {}: {e:#}",
            id.value
        );
    }
}

/// The state to report for a resolved one.
/// - A queued job always leaves a stored result, but for a moment after it
///   ends the server has dropped its processing status and not yet stored
///   the result. The status resolution then has nothing to go on and assumes
///   success; until the result is there or an outcome was recorded here, the
///   job is reported as still running instead.
/// - An outcome recorded here is final, so it is reported when the server
///   cannot be reached to confirm it.
fn settled_state(
    resolved: ExecutionState,
    has_result: bool,
    recorded: Option<ExecutionState>,
) -> ExecutionState {
    match recorded {
        Some(recorded) if resolved == ExecutionState::Unavailable => recorded,
        None if resolved.is_finished() && !has_result => ExecutionState::Running,
        _ => resolved,
    }
}

impl ServerOperationAppImpl {
    pub fn new(
        jobworkerp_server_repository: JobworkerpServerRepositoryImpl,
        execution_status_app: Arc<ExecutionStatusAppImpl>,
        node_registration_app: Arc<dyn NodeRegistrationApp>,
    ) -> Self {
        Self {
            jobworkerp_server_repository,
            execution_status_app,
            node_registration_app,
            last_seen: Default::default(),
        }
    }

    /// Node status by server id. A failure only loses this detail, so the
    /// server list and detail are still returned.
    async fn node_summaries(&self) -> HashMap<JobworkerpServerId, NodeSummary> {
        match self.node_registration_app.node_statuses().await {
            Ok(statuses) => statuses
                .iter()
                .map(|(id, status)| (*id, NodeSummary::from(status)))
                .collect(),
            Err(e) => {
                tracing::warn!("cannot read the self-registered nodes: {e:#}");
                HashMap::new()
            }
        }
    }

    async fn node_summary(&self, server_id: &JobworkerpServerId) -> Option<NodeSummary> {
        match self.node_registration_app.node_status(server_id).await {
            Ok(status) => status.as_ref().map(NodeSummary::from),
            Err(e) => {
                tracing::warn!("cannot read the node of server {}: {e:#}", server_id.value);
                None
            }
        }
    }

    fn remember(&self, server_id: &JobworkerpServerId, instances: &[WorkerInstanceInfo]) {
        if let Ok(mut last_seen) = self.last_seen.lock() {
            last_seen.insert(*server_id, (instances.to_vec(), now_millis()));
        }
    }

    fn recall(&self, server_id: &JobworkerpServerId) -> Option<(Vec<WorkerInstanceInfo>, i64)> {
        self.last_seen.lock().ok()?.get(server_id).cloned()
    }

    /// The one place a server name becomes a server that may be operated on.
    async fn resolve(&self, server: &str) -> Result<OperableServer> {
        let JobworkerpServer { id, data } = self
            .jobworkerp_server_repository()
            .find_by_name(server)
            .await?
            .ok_or_else(|| not_registered(server))?;
        let id = id.context("jobworkerp server id is missing")?;
        let data = data.context("jobworkerp server data is missing")?;
        if !data.enabled {
            return Err(failed_precondition(format!(
                "server '{server}' is disabled"
            )));
        }
        Ok(OperableServer { id, data })
    }

    /// An execution this app recorded. Those of other event sources (cron,
    /// Slack, job results) are not for an agent to read or cancel, so they
    /// are reported as missing.
    async fn agent_execution(&self, execution_id: i64) -> Result<ExecutionRef> {
        self.execution_status_app
            .find_execution_ref(&ExecutionRefId {
                value: execution_id,
            })
            .await?
            .filter(|execution_ref| {
                execution_ref.source_type == ExecutionSourceType::AgentOperation as i32
            })
            .ok_or_else(|| not_found(format!("execution {execution_id} does not exist")))
    }

    async fn attempt(server: &OperableServer, request: &ExecuteRequest) -> Result<Attempt> {
        let connection = server.connect().await?;
        if request.wait {
            Ok(Attempt::Finished(connection.call_and_wait(request).await?))
        } else {
            Ok(Attempt::Queued(connection.enqueue(request).await?))
        }
    }

    /// Runs an already validated request against the server and records the
    /// outcome on the pending execution `id`.
    async fn run_recorded(
        status_app: &ExecutionStatusAppImpl,
        id: &ExecutionRefId,
        server: &OperableServer,
        request: &ExecuteRequest,
    ) -> ExecutionReport {
        let mut report = ExecutionReport {
            execution_id: id.value,
            server: request.server.clone(),
            function: request.target.name().to_string(),
            job_id: None,
            state: ExecutionState::EnqueueFailed,
            output: None,
            error: None,
        };
        match Self::attempt(server, request).await {
            Ok(Attempt::Finished(outcome)) => {
                let recorded = status_app
                    .update_execution_ref_result(id, outcome.job_id, outcome.status as i32)
                    .await;
                warn_unrecorded("result", id, recorded);
                report.job_id = outcome.job_id;
                report.state = ExecutionState::from_result_status(outcome.status);
                report.output = outcome.output;
                report.error = outcome.error;
            }
            Ok(Attempt::Queued(job_id)) => {
                let recorded = status_app.update_execution_ref_job_id(id, job_id).await;
                warn_unrecorded("job id", id, recorded);
                report.job_id = Some(job_id);
                report.state = ExecutionState::Pending;
            }
            Err(e) => {
                let message = error_message(&e);
                let recorded = status_app
                    .update_execution_ref_enqueue_error(id, &message)
                    .await;
                warn_unrecorded("error", id, recorded);
                report.error = Some(message);
            }
        }
        report
    }

    async fn upsert_worker_on(
        &self,
        server: String,
        request: &UpsertWorkerRequest,
    ) -> ServerWorkerResult {
        let registered = async {
            let target = self.resolve(&server).await?;
            target.connect().await?.upsert_worker(request).await
        };
        match registered.await {
            Ok(worker_id) => {
                tracing::info!(
                    "registered worker '{}' ({}) on server '{server}'",
                    request.name,
                    request.runner_name
                );
                ServerWorkerResult {
                    server,
                    success: true,
                    worker_id,
                    error: None,
                }
            }
            Err(e) => ServerWorkerResult {
                server,
                success: false,
                worker_id: None,
                error: Some(error_message(&e)),
            },
        }
    }
}

#[async_trait]
impl ServerOperationApp for ServerOperationAppImpl {
    async fn list_servers(&self) -> Result<Vec<ServerSummary>> {
        let servers = self
            .jobworkerp_server_repository()
            .find_list(None, None)
            .await?;
        let probes = join_all(servers.into_iter().filter_map(|server| {
            let (id, data) = (server.id?, server.data?);
            Some(async move { (id, remote::probe(data).await) })
        }));
        let (mut nodes, probed) = tokio::join!(self.node_summaries(), probes);
        Ok(probed
            .into_iter()
            .map(|(id, mut summary)| {
                summary.node = nodes.remove(&id);
                summary
            })
            .collect())
    }

    async fn get_server(&self, server: &str) -> Result<ServerDetail> {
        let target = self.resolve(server).await?;
        let read = async {
            let connection = target.connect().await?;
            tokio::try_join!(connection.channels(), connection.worker_instances())
        };
        let (channels, worker_instances, stale) = match read.await {
            Ok((channels, instances)) => {
                self.remember(&target.id, &instances);
                (channels, instances, None)
            }
            // Without anything seen before, the error is all there is to say.
            Err(e) => match self.recall(&target.id) {
                Some((instances, fetched_at)) => (
                    Vec::new(),
                    instances,
                    Some(StaleInstances {
                        fetched_at,
                        error: format!("{e:#}"),
                    }),
                ),
                None => return Err(e),
            },
        };
        Ok(ServerDetail {
            name: target.data.name.clone(),
            description: target.data.description.clone(),
            host: target.data.host.clone(),
            port: target.data.port.clone(),
            channels,
            worker_instances,
            node: self.node_summary(&target.id).await,
            stale,
        })
    }

    async fn list_functions(&self, server: &str) -> Result<Vec<FunctionSummary>> {
        let target = self.resolve(server).await?;
        target.connect().await?.functions().await
    }

    async fn get_function(
        &self,
        server: &str,
        kind: FunctionKind,
        name: &str,
    ) -> Result<FunctionDetail> {
        let target = self.resolve(server).await?;
        target.connect().await?.function(kind, name).await
    }

    async fn execute(&self, request: ExecuteRequest) -> Result<ExecutionReport> {
        let server = self.resolve(&request.server).await?;
        if !request.wait && request.target.kind() == FunctionKind::Runner {
            return Err(failed_precondition(
                "only a worker can be queued without waiting: register the runner with its \
                 settings as a worker first, then execute that worker"
                    .to_string(),
            ));
        }
        // Recorded before anything is sent, so an attempt that fails halfway
        // still leaves a trace.
        let id = self
            .execution_status_app
            .create_execution_ref(&ExecutionRef {
                source_type: ExecutionSourceType::AgentOperation as i32,
                source_id: server.id.value,
                source_name: request.target.name().to_string(),
                jobworkerp_server_id: Some(server.id),
                trigger_context_json: Some(serde_json::to_string(&ExecutionContext::of(&request))?),
                ..Default::default()
            })
            .await?;
        // Detached, so the outcome is still recorded when the caller stops
        // waiting (a cancelled MCP request, a dropped connection); the job
        // runs on regardless.
        let status_app = Arc::clone(&self.execution_status_app);
        tokio::spawn(async move { Self::run_recorded(&status_app, &id, &server, &request).await })
            .await
            .context("the execution task stopped")
    }

    async fn upsert_worker(&self, request: UpsertWorkerRequest) -> Result<Vec<ServerWorkerResult>> {
        if request.servers.is_empty() {
            return Err(failed_precondition(
                "at least one server is required".to_string(),
            ));
        }
        let servers: BTreeSet<String> = request.servers.iter().cloned().collect();
        let registrations = servers
            .into_iter()
            .map(|server| self.upsert_worker_on(server, &request));
        Ok(join_all(registrations).await)
    }

    async fn delete_worker(&self, server: &str, name: &str) -> Result<bool> {
        let target = self.resolve(server).await?;
        let deleted = target.connect().await?.delete_worker(name).await?;
        if deleted {
            tracing::info!("deleted worker '{name}' on server '{server}'");
        }
        Ok(deleted)
    }

    async fn get_execution(&self, execution_id: i64) -> Result<ExecutionReport> {
        let execution_ref = self.agent_execution(execution_id).await?;
        let (status, stored) = self
            .execution_status_app
            .resolve_with_result(execution_ref)
            .await;
        let execution_ref = status
            .execution_ref
            .context("execution_ref is missing from its runtime status")?;
        let server = match execution_ref.jobworkerp_server_id.as_ref() {
            Some(server_id) => self.jobworkerp_server_repository().find(server_id).await?,
            None => None,
        }
        .and_then(|server| server.data)
        .map(|data| data.name)
        .unwrap_or_default();
        let resolved = ExecutionState::from_resolved(status.resolved_status);
        let state = settled_state(
            resolved,
            stored.is_some(),
            execution_ref
                .result_status
                .map(ExecutionState::from_recorded),
        );
        let mut error = execution_ref.enqueue_error.clone();
        let mut output = None;
        if let Some(stored) = stored {
            let method = ExecutionContext::recorded_method(&execution_ref);
            match remote::decode_stored_output(&stored, method.as_deref()).await {
                Ok(value) => output = Some(value),
                Err(e) => error = Some(format!("the result could not be read: {e:#}")),
            }
        }
        if resolved == ExecutionState::Unavailable && error.is_none() {
            // With a recorded outcome, only the output is missing.
            error = status.detail.map(|detail| match state {
                ExecutionState::Unavailable => detail,
                _ => format!("the output cannot be fetched: {detail}"),
            });
        }
        Ok(ExecutionReport {
            execution_id,
            server,
            function: execution_ref.source_name,
            job_id: execution_ref.job_id,
            state,
            output,
            error,
        })
    }

    async fn cancel_execution(&self, execution_id: i64) -> Result<bool> {
        let execution_ref = self.agent_execution(execution_id).await?;
        // A recorded outcome means the job is over: cancelling it would only
        // overwrite that outcome.
        let already_finished =
            || failed_precondition(format!("execution {execution_id} has already finished"));
        if execution_ref.result_status.is_some() {
            return Err(already_finished());
        }
        if execution_ref.job_id.is_none() {
            return Err(failed_precondition(format!(
                "execution {execution_id} has no job to cancel: it was never queued, \
                 or it is a call still being waited for"
            )));
        }
        let cancelled = self
            .execution_status_app
            .cancel_execution(&ExecutionRefId {
                value: execution_id,
            })
            .await?;
        // A queued job records no outcome here when it ends, so the server
        // refusing is the first sign that it is over. Nothing was recorded
        // by the refusal, so the ref read above is still current.
        if !cancelled {
            let (status, stored) = self
                .execution_status_app
                .resolve_with_result(execution_ref)
                .await;
            let state = settled_state(
                ExecutionState::from_resolved(status.resolved_status),
                stored.is_some(),
                None,
            );
            if state.is_finished() {
                return Err(already_finished());
            }
        }
        Ok(cancelled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn request(target: ExecuteTarget) -> ExecuteRequest {
        ExecuteRequest {
            server: "a".to_string(),
            target,
            method: Some("chat".to_string()),
            arguments: json!({"prompt": "hi"}),
            wait: true,
            timeout_sec: None,
        }
    }

    #[test]
    fn the_method_recorded_with_an_execution_is_read_back() {
        let context = ExecutionContext::of(&request(ExecuteTarget::Runner {
            name: "LLM".to_string(),
            settings: Some(json!({"model": "m"})),
            channel: Some("heavy".to_string()),
        }));
        let recorded = ExecutionRef {
            trigger_context_json: Some(serde_json::to_string(&context).unwrap()),
            ..Default::default()
        };
        assert_eq!(
            ExecutionContext::recorded_method(&recorded),
            Some("chat".to_string())
        );

        let value: Value =
            serde_json::from_str(recorded.trigger_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(value["kind"], "runner");
        assert_eq!(value["channel"], "heavy");
        assert_eq!(value["arguments"]["prompt"], "hi");
    }

    #[test]
    fn runner_settings_are_not_recorded() {
        let context = ExecutionContext::of(&request(ExecuteTarget::Runner {
            name: "LLM".to_string(),
            settings: Some(json!({"api_key": "secret"})),
            channel: None,
        }));
        let recorded = serde_json::to_string(&context).unwrap();
        assert!(!recorded.contains("settings"), "{recorded}");
        assert!(!recorded.contains("secret"), "{recorded}");
    }

    #[test]
    fn a_worker_execution_records_no_channel() {
        let context = ExecutionContext::of(&request(ExecuteTarget::Worker {
            name: "w".to_string(),
        }));
        assert_eq!(context.kind, FunctionKind::Worker);
        assert_eq!(context.channel, None);
    }

    #[test]
    fn a_job_that_ended_without_a_visible_result_is_still_running() {
        use ExecutionState::{Cancelled, Failed, Pending, Running, Succeeded};
        // Assumed finished, but neither a result nor a recorded outcome backs it.
        assert_eq!(settled_state(Succeeded, false, None), Running);
        // Backed by the stored result.
        assert_eq!(settled_state(Succeeded, true, None), Succeeded);
        assert_eq!(settled_state(Failed, true, None), Failed);
        // Backed by the outcome recorded here: a waited call, a cancellation.
        assert_eq!(settled_state(Succeeded, false, Some(Succeeded)), Succeeded);
        assert_eq!(settled_state(Cancelled, false, Some(Cancelled)), Cancelled);
        // States that are not final are passed through.
        assert_eq!(settled_state(Pending, false, None), Pending);
        assert_eq!(
            settled_state(ExecutionState::EnqueueFailed, false, None),
            ExecutionState::EnqueueFailed
        );
    }

    #[test]
    fn a_recorded_outcome_stands_in_for_an_unreachable_server() {
        use ExecutionState::{Failed, Running, Unavailable};
        assert_eq!(settled_state(Unavailable, false, Some(Failed)), Failed);
        // Nothing recorded yet: the server is the only source.
        assert_eq!(settled_state(Unavailable, false, None), Unavailable);
        // A reachable server still has the last word.
        assert_eq!(settled_state(Running, false, Some(Failed)), Running);
    }

    #[test]
    fn a_record_without_a_readable_context_has_no_method() {
        assert_eq!(
            ExecutionContext::recorded_method(&ExecutionRef::default()),
            None
        );
        let other = ExecutionRef {
            trigger_context_json: Some(r#"{"listen_job_id": 1}"#.to_string()),
            ..Default::default()
        };
        assert_eq!(ExecutionContext::recorded_method(&other), None);
    }
}
