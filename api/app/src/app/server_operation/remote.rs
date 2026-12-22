//! The calls to one jobworkerp server and the conversions between its
//! protobuf messages and the types of the server operations.

use super::error::{
    error_message, no_such_function, not_found, remote_error, runtime_error, status_cause,
};
use super::model::{
    ChannelInfo, ExecuteRequest, ExecuteTarget, FunctionDetail, FunctionKind, FunctionSummary,
    HostsSummary, InstanceChannel, MethodDetail, ServerSummary, UpsertWorkerRequest,
    WorkerInstanceInfo, DEFAULT_WAIT_TIMEOUT_SEC,
};
use crate::app::execution_status::{connect_server, StoredResult};
use crate::app::jobworkerp_server::{JobworkerpServerApp, JobworkerpServerAppImpl};
use anyhow::{anyhow, Context, Result};
use infra::error::UiEventHandlerError;
use jobworkerp_client::client::helper::UseJobworkerpClientHelper;
use jobworkerp_client::client::wrapper::JobworkerpClientWrapper;
use jobworkerp_client::jobworkerp::data::{
    Empty, JobExecutionOverrides, ResponseType, ResultStatus, RetryPolicy, RetryType, RunnerData,
    RunnerId, WorkerData, WorkerId,
};
use jobworkerp_client::jobworkerp::function::data::{
    FunctionCallOptions, FunctionResult, FunctionSpecs, WorkerOptions,
};
use jobworkerp_client::jobworkerp::function::service::{
    create_worker_request, find_function_by_name_request, function_call_request,
    CreateWorkerRequest, FindFunctionByNameRequest, FunctionCallRequest, RunnerParameters,
};
use jobworkerp_client::jobworkerp::service::{job_request, FindInstanceListRequest, JobRequest};
use jobworkerp_client::proto::JobworkerpProto;
use proto::jobworkerp_conductor::data::{JobworkerpServerData, JobworkerpServerId};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

mod plugin;

/// How long a server may take to answer the reachability probe of the server
/// list. Kept short so one dead host does not stall the whole list.
const PROBE_TIMEOUT: Duration = Duration::from_secs(3);
/// How long past the job timeout a call waits for the server to report it,
/// before taking the server as gone.
const REPLY_GRACE: Duration = Duration::from_secs(10);
/// jobworkerp joins a function name and one of its methods with this.
const METHOD_DELIMITER: &str = "___";
/// The name jobworkerp's channel list shows for the channel used when none is
/// given. Shown to callers for that channel everywhere.
pub(crate) const DEFAULT_CHANNEL_LABEL: &str = "[default]";
/// The name a worker instance reports for that same channel.
const DEFAULT_CHANNEL_INTERNAL: &str = "__default_job_channel__";

pub(crate) fn is_default_channel(name: &str) -> bool {
    name.is_empty() || name == DEFAULT_CHANNEL_LABEL || name == DEFAULT_CHANNEL_INTERNAL
}

/// jobworkerp names the default channel differently from one API to another;
/// callers see one label for it.
pub(crate) fn display_channel(name: String) -> String {
    if is_default_channel(&name) {
        DEFAULT_CHANNEL_LABEL.to_string()
    } else {
        name
    }
}

/// The channel to send to the server: the default channel is selected by
/// naming none, not by its label.
fn requested_channel(channel: Option<&str>) -> Option<String> {
    channel
        .filter(|name| !is_default_channel(name))
        .map(str::to_string)
}

/// Options of a worker whose jobs `FunctionService.Call` can wait for. Given
/// options replace the server defaults as a whole, so the two that waiting
/// depends on are set explicitly.
fn awaitable_worker_options(channel: Option<String>) -> WorkerOptions {
    WorkerOptions {
        channel,
        broadcast_results: true,
        response_type: Some(ResponseType::Direct as i32),
        ..Default::default()
    }
}

/// Options of the temporary worker that runs a runner once. jobworkerp retries
/// such a run by default, also when options are given without a policy, and
/// reports only the last attempt. The caller asked for one run and decides
/// itself whether a failure may be repeated, so retrying is turned off.
fn one_off_worker_options(channel: Option<String>) -> WorkerOptions {
    WorkerOptions {
        retry_policy: Some(RetryPolicy {
            r#type: RetryType::None as i32,
            // Unused without retries, but values below 1 are rejected.
            basis: 1.0,
            ..Default::default()
        }),
        // The server default for a runner call, which given options replace.
        store_failure: true,
        ..awaitable_worker_options(channel)
    }
}

/// jobworkerp passes JSON as text and falls back to plain text (function
/// outputs without a result schema, workflow inputs that are not JSON).
pub(crate) fn json_or_text(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_string()))
}

/// Schemas travel as JSON text; an empty one means "none".
fn parse_schema(schema: &str) -> Option<Value> {
    (!schema.trim().is_empty()).then(|| json_or_text(schema))
}

fn function_kind(specs: &FunctionSpecs) -> FunctionKind {
    if specs.worker_id.is_some() {
        FunctionKind::Worker
    } else {
        FunctionKind::Runner
    }
}

fn function_summary(specs: FunctionSpecs) -> FunctionSummary {
    let mut methods: Vec<String> = specs
        .methods
        .as_ref()
        .map(|m| m.schemas.keys().cloned().collect())
        .unwrap_or_default();
    methods.sort();
    FunctionSummary {
        kind: function_kind(&specs),
        name: specs.name,
        description: specs.description,
        methods,
    }
}

fn function_detail(specs: FunctionSpecs) -> FunctionDetail {
    let kind = function_kind(&specs);
    let mut methods: Vec<MethodDetail> = specs
        .methods
        .map(|m| m.schemas)
        .unwrap_or_default()
        .into_iter()
        .map(|(name, schema)| MethodDetail {
            name,
            description: schema.description,
            arguments_schema: parse_schema(&schema.arguments_schema).unwrap_or(Value::Null),
            result_schema: schema.result_schema.as_deref().and_then(parse_schema),
        })
        .collect();
    methods.sort_by(|a, b| a.name.cmp(&b.name));
    FunctionDetail {
        name: specs.name,
        kind,
        description: specs.description,
        settings_schema: match kind {
            FunctionKind::Runner => parse_schema(&specs.settings_schema),
            FunctionKind::Worker => None,
        },
        methods,
    }
}

/// The name `FunctionService.Call` expects for a function and one of its methods.
fn call_name(request: &ExecuteRequest) -> String {
    let name = request.target.name();
    match &request.method {
        Some(method) => format!("{name}{METHOD_DELIMITER}{method}"),
        None => name.to_string(),
    }
}

/// Whether an error ending a call stream means the server refused it before
/// running anything: a refusal code, before any output came. Any other error
/// ends a call the server may already have run.
fn refused_before_running(code: tonic::Code, output_received: bool) -> bool {
    !output_received
        && matches!(
            code,
            tonic::Code::NotFound
                | tonic::Code::InvalidArgument
                | tonic::Code::FailedPrecondition
                | tonic::Code::AlreadyExists
                | tonic::Code::Unauthenticated
                | tonic::Code::PermissionDenied
        )
}

/// What a finished `Call` stream amounts to.
pub(super) struct CallOutcome {
    pub(super) job_id: Option<i64>,
    pub(super) status: ResultStatus,
    pub(super) output: Option<Value>,
    pub(super) error: Option<String>,
}

impl CallOutcome {
    /// A call that ended without a result after the server took it. The job
    /// may have run, so it is a failure rather than a call never queued.
    fn interrupted(error: String) -> Self {
        Self {
            job_id: None,
            status: ResultStatus::OtherError,
            output: None,
            error: Some(error),
        }
    }

    fn from_results(results: &[FunctionResult]) -> Self {
        let Some(last) = results.last() else {
            return Self::interrupted("the server closed the call without a result".to_string());
        };
        let error = last.error_message.clone().filter(|m| !m.is_empty());
        let status = match (last.status, &error) {
            (Some(status), _) => ResultStatus::try_from(status).unwrap_or(ResultStatus::OtherError),
            (None, Some(_)) => ResultStatus::OtherError,
            (None, None) => ResultStatus::Success,
        };
        Self {
            job_id: last
                .last_info
                .as_ref()
                .and_then(|info| info.job_id.parse().ok()),
            status,
            // A streamed call delivers the output in pieces; a plain one in one item.
            output: Some(if results.len() == 1 {
                json_or_text(&last.output)
            } else {
                Value::String(results.iter().map(|r| r.output.as_str()).collect())
            }),
            error,
        }
    }
}

/// A registered, enabled server and the client to reach it.
#[derive(Clone)]
pub(crate) struct OperableServer {
    pub(crate) id: JobworkerpServerId,
    pub(crate) data: JobworkerpServerData,
}

impl OperableServer {
    fn name(&self) -> &str {
        &self.data.name
    }

    pub(crate) async fn connect(&self) -> Result<Connection> {
        let client = connect_server(&self.data).await.map_err(|e| {
            runtime_error(format!("cannot connect to server '{}': {e:#}", self.name()))
        })?;
        Ok(Connection {
            server: self.name().to_string(),
            client,
        })
    }
}

/// The reachability of a server for the server list. A disabled server is not
/// asked at all.
pub(super) async fn probe(data: JobworkerpServerData) -> ServerSummary {
    let mut summary = ServerSummary {
        name: data.name.clone(),
        description: data.description.clone(),
        enabled: data.enabled,
        reachable: false,
        worker_instance_count: None,
        error: None,
        hosts: None,
        node: None,
    };
    if !data.enabled {
        return summary;
    }
    // The instances themselves rather than their count: the summary of what
    // they run on is what a caller chooses a server by.
    let active = async {
        let connection = Connection {
            server: data.name.clone(),
            client: connect_server(&data).await?,
        };
        connection
            .instances(FindInstanceListRequest {
                active_only: Some(true),
                ..Default::default()
            })
            .await
    };
    match tokio::time::timeout(PROBE_TIMEOUT, active).await {
        Ok(Ok(instances)) => {
            summary.reachable = true;
            summary.worker_instance_count = Some(instances.len() as i64);
            summary.hosts = Some(HostsSummary::of(&instances));
        }
        Ok(Err(e)) => summary.error = Some(format!("{e:#}")),
        Err(_) => {
            summary.error = Some(format!(
                "no answer within {} seconds",
                PROBE_TIMEOUT.as_secs()
            ));
        }
    }
    summary
}

/// Where a server named by its id stands.
pub(crate) enum Located {
    Deleted,
    /// Disabled in conductor: never reached.
    Disabled,
    Server(OperableServer),
}

pub(crate) async fn locate(
    servers: &JobworkerpServerAppImpl,
    id: JobworkerpServerId,
) -> Result<Located> {
    let data = servers
        .find_jobworkerp_server(&id, None)
        .await?
        .and_then(|server| server.data);
    Ok(match data {
        Some(data) if data.enabled => Located::Server(OperableServer { id, data }),
        Some(_) => Located::Disabled,
        None => Located::Deleted,
    })
}

/// An open connection to one server. Its methods name the server in their
/// errors, since a caller may be working on several at once.
pub(crate) struct Connection {
    server: String,
    client: JobworkerpClientWrapper,
}

impl Connection {
    fn failed(&self, action: &str, status: &tonic::Status) -> anyhow::Error {
        remote_error(&self.server, action, status_cause(status))
    }

    pub(super) async fn channels(&self) -> Result<Vec<ChannelInfo>> {
        Ok(self
            .client
            .jobworkerp_client
            .worker_instance_client()
            .await
            .find_channel_list(Empty {})
            .await
            .map_err(|s| self.failed("listing channels", &s))?
            .into_inner()
            .channels
            .into_iter()
            .map(|c| ChannelInfo {
                name: display_channel(c.name),
                total_concurrency: c.total_concurrency,
                active_instances: c.active_instances,
                worker_count: c.worker_count,
            })
            .collect())
    }

    pub(super) async fn worker_instances(&self) -> Result<Vec<WorkerInstanceInfo>> {
        self.instances(FindInstanceListRequest::default()).await
    }

    /// The worker instances that answer, and all that are registered
    /// (including those that stopped answering and are not cleaned up yet).
    pub(crate) async fn active_and_all_instances(
        &self,
    ) -> Result<(Vec<WorkerInstanceInfo>, Vec<WorkerInstanceInfo>)> {
        let list = |active_only| FindInstanceListRequest {
            active_only: Some(active_only),
            ..Default::default()
        };
        tokio::try_join!(self.instances(list(true)), self.instances(list(false)))
    }

    async fn instances(&self, request: FindInstanceListRequest) -> Result<Vec<WorkerInstanceInfo>> {
        let action = "listing worker instances";
        let mut stream = self
            .client
            .jobworkerp_client
            .worker_instance_client()
            .await
            .find_list(request)
            .await
            .map_err(|s| self.failed(action, &s))?
            .into_inner();
        let mut instances = Vec::new();
        while let Some(instance) = stream
            .message()
            .await
            .map_err(|s| self.failed(action, &s))?
        {
            let (Some(id), Some(data)) = (instance.id, instance.data) else {
                continue;
            };
            instances.push(WorkerInstanceInfo {
                id: id.value,
                ip_address: data.ip_address,
                hostname: data.hostname,
                channels: data
                    .channels
                    .into_iter()
                    .map(|c| InstanceChannel {
                        name: display_channel(c.name),
                        concurrency: c.concurrency,
                    })
                    .collect(),
                registered_at: data.registered_at,
                last_heartbeat: data.last_heartbeat,
                host_info: data.host_info,
                host_status: data.host_status,
            });
        }
        Ok(instances)
    }

    /// The channel to send for a requested one, after checking that the
    /// server serves it. A server that reports no channels at all (jobworkerp
    /// before the standalone registry fix) cannot be checked, so the request
    /// is let through.
    async fn checked_channel(&self, channel: Option<&str>) -> Result<Option<String>> {
        let Some(channel) = requested_channel(channel) else {
            return Ok(None);
        };
        let channels = self.channels().await?;
        if channels.is_empty() || channels.iter().any(|c| c.name == channel) {
            return Ok(Some(channel));
        }
        let known: Vec<&str> = channels.iter().map(|c| c.name.as_str()).collect();
        Err(not_found(format!(
            "server '{}' has no channel '{channel}' (available: {}; omit the channel for \
             {DEFAULT_CHANNEL_LABEL})",
            self.server,
            known.join(", ")
        )))
    }

    pub(super) async fn functions(&self) -> Result<Vec<FunctionSummary>> {
        Ok(self
            .client
            .find_function_list(None, Arc::new(HashMap::new()), false, false)
            .await
            .map_err(|e| remote_error(&self.server, "listing functions", format!("{e:#}")))?
            .into_iter()
            .map(function_summary)
            .collect())
    }

    pub(super) async fn function(&self, kind: FunctionKind, name: &str) -> Result<FunctionDetail> {
        let request = FindFunctionByNameRequest {
            name: Some(match kind {
                FunctionKind::Runner => {
                    find_function_by_name_request::Name::RunnerName(name.to_string())
                }
                FunctionKind::Worker => {
                    find_function_by_name_request::Name::WorkerName(name.to_string())
                }
            }),
        };
        let found = self
            .client
            .jobworkerp_client
            .function_client()
            .await
            .find_by_name(request)
            .await;
        let specs = match found {
            Ok(response) => response.into_inner().data,
            Err(status) if status.code() == tonic::Code::NotFound => None,
            Err(status) => return Err(self.failed("looking up the function", &status)),
        };
        specs
            .map(function_detail)
            .ok_or_else(|| no_such_function(&self.server, kind, name))
    }

    /// A failed call. "Not found" from the server names nothing, so the
    /// function that was asked for is added.
    fn call_failed(&self, request: &ExecuteRequest, status: &tonic::Status) -> anyhow::Error {
        if status.code() == tonic::Code::NotFound {
            return no_such_function(&self.server, request.target.kind(), &call_name(request));
        }
        self.failed("the call", status)
    }

    pub(super) async fn call_and_wait(&self, request: &ExecuteRequest) -> Result<CallOutcome> {
        let (name, runner_parameters) = match &request.target {
            ExecuteTarget::Runner {
                settings, channel, ..
            } => {
                let channel = self.checked_channel(channel.as_deref()).await?;
                let parameters = RunnerParameters {
                    settings_json: settings
                        .as_ref()
                        .map_or_else(|| "{}".to_string(), Value::to_string),
                    worker_options: Some(one_off_worker_options(channel)),
                };
                (
                    function_call_request::Name::RunnerName(call_name(request)),
                    Some(parameters),
                )
            }
            ExecuteTarget::Worker { .. } => (
                function_call_request::Name::WorkerName(call_name(request)),
                None,
            ),
        };
        let timeout_sec = request.timeout_sec.unwrap_or(DEFAULT_WAIT_TIMEOUT_SEC);
        let call = FunctionCallRequest {
            name: Some(name),
            runner_parameters,
            args_json: request.arguments.to_string(),
            uniq_key: None,
            options: Some(FunctionCallOptions {
                timeout_ms: Some(i64::from(timeout_sec) * 1000),
                ..Default::default()
            }),
        };
        // The server ends the call at the job timeout, so only a server that
        // has stopped answering reaches this.
        let deadline = Duration::from_secs(u64::from(timeout_sec)) + REPLY_GRACE;
        match tokio::time::timeout(deadline, self.call_stream(request, call)).await {
            Ok(outcome) => outcome,
            Err(_) => Ok(CallOutcome::interrupted(format!(
                "no reply from server '{}' within {} seconds",
                self.server,
                deadline.as_secs()
            ))),
        }
    }

    async fn call_stream(
        &self,
        request: &ExecuteRequest,
        call: FunctionCallRequest,
    ) -> Result<CallOutcome> {
        let mut stream = self
            .client
            .jobworkerp_client
            .function_client()
            .await
            .call(call)
            .await
            .map_err(|s| self.call_failed(request, &s))?
            .into_inner();
        // jobworkerp resolves the function inside the stream, so a refusal
        // arrives here too and is told apart by its code and by coming first.
        let mut results = Vec::new();
        loop {
            match stream.message().await {
                Ok(Some(result)) => results.push(result),
                Ok(None) => return Ok(CallOutcome::from_results(&results)),
                Err(status) if refused_before_running(status.code(), !results.is_empty()) => {
                    return Err(self.call_failed(request, &status))
                }
                Err(status) => {
                    let error = self.failed("the call", &status);
                    return Ok(CallOutcome::interrupted(error_message(&error)));
                }
            }
        }
    }

    /// Queues a job for the worker of `request` and returns its id without
    /// waiting. The overrides make the server keep the result either way, so
    /// it can be read later whatever the worker's own settings are.
    pub(super) async fn enqueue(&self, request: &ExecuteRequest) -> Result<i64> {
        let worker_name = request.target.name();
        let worker = job_request::Worker::WorkerName(worker_name.to_string());
        let (_, args_descriptor, _) = JobworkerpProto::find_runner_descriptors_by_worker(
            &self.client.jobworkerp_client,
            worker.clone(),
            request.method.as_deref(),
        )
        .await
        .map_err(|e| {
            not_found(format!(
                "cannot resolve worker '{worker_name}' on server '{}': {e:#}",
                self.server
            ))
        })?;
        let args = match args_descriptor {
            Some(descriptor) => {
                JobworkerpProto::json_value_to_message(descriptor, &request.arguments, true, false)
                    .map_err(|e| {
                        anyhow!(UiEventHandlerError::ParseError(format!(
                            "arguments do not match the schema of '{worker_name}': {e:#}"
                        )))
                    })?
            }
            None => serde_json::to_vec(&request.arguments)?,
        };
        let job = JobRequest {
            worker: Some(worker),
            args,
            timeout: request.timeout_sec.map(|sec| u64::from(sec) * 1000),
            using: request.method.clone(),
            overrides: Some(JobExecutionOverrides {
                response_type: Some(ResponseType::NoResult as i32),
                store_success: Some(true),
                store_failure: Some(true),
                ..Default::default()
            }),
            ..Default::default()
        };
        self.client
            .jobworkerp_client
            .job_client()
            .await
            .enqueue(job)
            .await
            .map_err(|s| self.failed("queueing the job", &s))?
            .into_inner()
            .id
            .map(|id| id.value)
            .context("the server queued the job without returning its id")
    }

    /// Creates or updates the worker of `request` and returns its id.
    pub(super) async fn upsert_worker(&self, request: &UpsertWorkerRequest) -> Result<Option<i64>> {
        let channel = self.checked_channel(request.channel.as_deref()).await?;
        let worker = CreateWorkerRequest {
            runner: Some(create_worker_request::Runner::RunnerName(
                request.runner_name.clone(),
            )),
            name: request.name.clone(),
            description: request.description.clone(),
            settings_json: request.settings.as_ref().map(Value::to_string),
            worker_options: Some(awaitable_worker_options(channel)),
        };
        let created = self
            .client
            .jobworkerp_client
            .function_client()
            .await
            .upsert_worker(worker)
            .await
            .map_err(|s| self.failed("registering the worker", &s))?
            .into_inner();
        Ok(created.worker_id.map(|id| id.value))
    }

    /// False when the server has no worker of that name.
    pub(super) async fn delete_worker(&self, name: &str) -> Result<bool> {
        let action = "deleting the worker";
        let Some((worker_id, _)) = self.find_worker(name).await? else {
            return Ok(false);
        };
        Ok(self
            .client
            .jobworkerp_client
            .worker_client()
            .await
            .delete(worker_id)
            .await
            .map_err(|s| self.failed(action, &s))?
            .into_inner()
            .is_success)
    }

    /// The worker of that name with its id, when the server has one.
    pub(crate) async fn find_worker(&self, name: &str) -> Result<Option<(WorkerId, WorkerData)>> {
        self.client
            .find_worker_by_name(None, Arc::new(HashMap::new()), name)
            .await
            .map_err(|e| remote_error(&self.server, "looking up the worker", format!("{e:#}")))
    }

    /// The runner a worker of this server names: runner ids are this server's own.
    pub(crate) async fn find_runner(&self, id: RunnerId) -> Result<Option<RunnerData>> {
        Ok(self
            .client
            .jobworkerp_client
            .runner_client()
            .await
            .find(id)
            .await
            .map_err(|s| self.failed("looking up the runner", &s))?
            .into_inner()
            .data
            .and_then(|runner| runner.data))
    }

    /// The runner of that name with this server's id for it.
    pub(crate) async fn find_runner_by_name(
        &self,
        name: &str,
    ) -> Result<Option<(RunnerId, RunnerData)>> {
        Ok(self
            .client
            .find_runner_by_name(None, Arc::new(HashMap::new()), name)
            .await
            .map_err(|e| remote_error(&self.server, "looking up the runner", format!("{e:#}")))?
            .and_then(|runner| Some((runner.id?, runner.data?))))
    }

    /// Creates or updates the worker of `data`'s name with `data` as it is.
    pub(crate) async fn upsert_worker_data(&self, data: &WorkerData) -> Result<()> {
        self.client
            .upsert_worker(None, Arc::new(HashMap::new()), data)
            .await
            .map(|_| ())
            .map_err(|e| remote_error(&self.server, "writing the worker", format!("{e:#}")))
    }
}

/// The stored result of a finished job, decoded to JSON with the schema of
/// the method that produced it.
pub(super) async fn decode_stored_output(
    stored: &StoredResult,
    method: Option<&str>,
) -> Result<Value> {
    JobworkerpProto::resolve_result_output_to_json(
        &stored.client.jobworkerp_client,
        &stored.data.worker_name,
        &stored.data,
        method,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use jobworkerp_client::jobworkerp::function::data::FunctionExecutionInfo;
    use serde_json::json;

    fn result(output: &str, status: Option<ResultStatus>, job_id: Option<&str>) -> FunctionResult {
        FunctionResult {
            output: output.to_string(),
            status: status.map(|s| s as i32),
            error_message: None,
            error_code: None,
            last_info: job_id.map(|job_id| FunctionExecutionInfo {
                job_id: job_id.to_string(),
                ..Default::default()
            }),
        }
    }

    fn request(method: Option<&str>) -> ExecuteRequest {
        ExecuteRequest {
            server: "a".to_string(),
            target: ExecuteTarget::Worker {
                name: "LLM".to_string(),
            },
            method: method.map(str::to_string),
            arguments: json!({}),
            wait: true,
            timeout_sec: None,
        }
    }

    #[test]
    fn the_call_name_appends_the_method_only_when_given() {
        assert_eq!(call_name(&request(None)), "LLM");
        assert_eq!(call_name(&request(Some("chat"))), "LLM___chat");
    }

    #[test]
    fn the_default_channel_is_requested_by_naming_none() {
        assert_eq!(requested_channel(None), None);
        assert_eq!(requested_channel(Some("")), None);
        assert_eq!(requested_channel(Some("[default]")), None);
        assert_eq!(requested_channel(Some("__default_job_channel__")), None);
        assert_eq!(requested_channel(Some("heavy")), Some("heavy".to_string()));
    }

    #[test]
    fn the_default_channel_is_shown_under_one_label() {
        for name in ["", "[default]", "__default_job_channel__"] {
            assert_eq!(display_channel(name.to_string()), "[default]");
        }
        assert_eq!(display_channel("heavy".to_string()), "heavy");
    }

    #[test]
    fn awaitable_options_keep_the_result_reachable_for_the_call() {
        let options = awaitable_worker_options(Some("heavy".to_string()));
        assert_eq!(options.channel.as_deref(), Some("heavy"));
        assert!(options.broadcast_results);
        assert_eq!(options.response_type, Some(ResponseType::Direct as i32));
    }

    #[test]
    fn one_off_options_turn_retries_off_with_and_without_a_channel() {
        for channel in [None, Some("heavy".to_string())] {
            let options = one_off_worker_options(channel.clone());
            let policy = options.retry_policy.expect("an explicit policy");
            assert_eq!(policy.r#type, RetryType::None as i32);
            assert_eq!(policy.max_retry, 0);
            assert!(policy.basis >= 1.0, "jobworkerp rejects a smaller basis");
            assert_eq!(options.channel, channel);
            assert!(options.store_failure);
            assert!(options.broadcast_results);
            assert_eq!(options.response_type, Some(ResponseType::Direct as i32));
        }
    }

    #[test]
    fn parse_schema_treats_blank_as_absent_and_keeps_unparsable_text() {
        assert_eq!(parse_schema("  "), None);
        assert_eq!(
            parse_schema(r#"{"type":"object"}"#),
            Some(json!({"type": "object"}))
        );
        assert_eq!(
            parse_schema("not json"),
            Some(Value::String("not json".to_string()))
        );
    }

    #[test]
    fn a_single_result_is_parsed_as_json_with_its_job_id() {
        let outcome = CallOutcome::from_results(&[result(
            r#"{"exitCode":0}"#,
            Some(ResultStatus::Success),
            Some("42"),
        )]);
        assert_eq!(outcome.job_id, Some(42));
        assert_eq!(outcome.status, ResultStatus::Success);
        assert_eq!(outcome.output, Some(json!({"exitCode": 0})));
    }

    #[test]
    fn streamed_results_are_joined_and_the_last_item_decides() {
        let outcome = CallOutcome::from_results(&[
            result("ab", None, None),
            result("cd", Some(ResultStatus::FatalError), Some("7")),
        ]);
        assert_eq!(outcome.job_id, Some(7));
        assert_eq!(outcome.status, ResultStatus::FatalError);
        assert_eq!(outcome.output, Some(Value::String("abcd".to_string())));
    }

    #[test]
    fn an_empty_call_stream_is_a_failure_without_a_job() {
        let outcome = CallOutcome::from_results(&[]);
        assert_eq!(outcome.job_id, None);
        assert_eq!(outcome.status, ResultStatus::OtherError);
        assert_eq!(outcome.output, None);
        assert!(outcome.error.unwrap().contains("without a result"));
    }

    #[test]
    fn a_result_without_status_but_with_an_error_is_a_failure() {
        let mut item = result("", None, Some("3"));
        item.error_message = Some("boom".to_string());
        let outcome = CallOutcome::from_results(&[item]);
        assert_eq!(outcome.status, ResultStatus::OtherError);
        assert_eq!(outcome.error.as_deref(), Some("boom"));

        let plain = CallOutcome::from_results(&[result("ok", None, None)]);
        assert_eq!(plain.status, ResultStatus::Success);
    }

    #[test]
    fn only_a_refusal_means_the_call_never_ran() {
        for code in [
            tonic::Code::NotFound,
            tonic::Code::InvalidArgument,
            tonic::Code::FailedPrecondition,
            tonic::Code::AlreadyExists,
            tonic::Code::Unauthenticated,
            tonic::Code::PermissionDenied,
        ] {
            assert!(refused_before_running(code, false), "{code:?}");
            // Output already came, so the job ran whatever the code says.
            assert!(!refused_before_running(code, true), "{code:?}");
        }
        for code in [
            tonic::Code::DeadlineExceeded,
            tonic::Code::Internal,
            tonic::Code::Unavailable,
            tonic::Code::Unknown,
            tonic::Code::Cancelled,
        ] {
            assert!(!refused_before_running(code, false), "{code:?}");
        }
    }

    #[test]
    fn plain_text_output_is_kept_as_a_string() {
        assert_eq!(json_or_text("hello"), Value::String("hello".to_string()));
    }

    /// A queued job's arguments are encoded here, so the arguments message has to be the
    /// worker's own even when its proto imports `google.protobuf.Struct`, as the MCP runner's
    /// does for a tool input with an object without properties.
    #[test]
    fn queued_arguments_with_a_struct_field_are_encoded_as_the_workers_message() {
        use command_utils::protobuf::ProtobufDescriptor;
        use jobworkerp_client::jobworkerp::data::{MethodProtoMap, MethodSchema, RunnerData};

        let runner = RunnerData {
            method_proto_map: Some(MethodProtoMap {
                schemas: [(
                    "run".to_string(),
                    MethodSchema {
                        args_proto: r#"
                            syntax = "proto3";
                            import "google/protobuf/struct.proto";
                            message RunArgs {
                                string server = 1;
                                google.protobuf.Struct arguments = 2;
                            }
                        "#
                        .to_string(),
                        ..Default::default()
                    },
                )]
                .into(),
            }),
            ..Default::default()
        };
        let descriptor = JobworkerpProto::parse_job_args_schema_descriptor(&runner, None)
            .unwrap()
            .expect("an arguments message");
        assert_eq!(descriptor.full_name(), "RunArgs");

        let arguments = json!({"server": "web-1", "arguments": {"path": "/tmp", "depth": 2.0}});
        let bytes =
            JobworkerpProto::json_value_to_message(descriptor.clone(), &arguments, true, false)
                .unwrap();
        let decoded = ProtobufDescriptor::get_message_from_bytes(descriptor, &bytes).unwrap();
        assert_eq!(
            ProtobufDescriptor::message_to_json_value(&decoded).unwrap(),
            arguments
        );
    }
}
