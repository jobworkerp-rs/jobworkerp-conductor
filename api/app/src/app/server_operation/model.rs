//! What the server operations take and return. The types serialize to the
//! JSON shown to callers; ids are numbers here and decimal strings in JSON,
//! because they exceed the integer range JSON clients keep exact.

use super::error::failed_precondition;
use crate::app::execution_status::map_result_status;
use crate::app::node_registration::NodeStatus;
use anyhow::Result;
use jobworkerp_client::jobworkerp::data::ResultStatus;
pub use jobworkerp_client::jobworkerp::data::{HostInfo, HostStatus};
use jobworkerp_client::jobworkerp_outbound::registry::v1::NodeKind;
use proto::jobworkerp_conductor::data::ResolvedExecutionStatus;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::Value;
use std::collections::BTreeSet;

pub(crate) fn decimal_string<S: Serializer>(id: &i64, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_str(id)
}

fn optional_decimal_string<S: Serializer>(
    id: &Option<i64>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match id {
        Some(id) => serializer.collect_str(id),
        None => serializer.serialize_none(),
    }
}

/// One line of the server list: enough to choose a server.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ServerSummary {
    pub name: String,
    pub description: Option<String>,
    pub enabled: bool,
    /// False for a disabled server (not probed) and for one that did not answer.
    pub reachable: bool,
    /// Active worker instances; absent when the server was not reachable.
    pub worker_instance_count: Option<i64>,
    pub error: Option<String>,
    /// What the active worker instances run on, to choose a server by;
    /// absent when the server was not reachable.
    pub hosts: Option<HostsSummary>,
    /// Present for a server that registered itself.
    pub node: Option<NodeSummary>,
}

/// The hosts of a server added up. Instances of jobworkerp before 0.26.0
/// report no host info and add nothing.
#[derive(Debug, Clone, Serialize, PartialEq, Default)]
pub struct HostsSummary {
    pub cpu_cores: u32,
    pub memory_total_bytes: u64,
    /// One entry per GPU.
    pub gpus: Vec<String>,
    /// Distinct `key=value` labels of any instance.
    pub labels: Vec<String>,
}

impl HostsSummary {
    pub fn of(instances: &[WorkerInstanceInfo]) -> Self {
        let mut labels = BTreeSet::new();
        let mut summary = Self::default();
        for info in instances.iter().filter_map(|i| i.host_info.as_ref()) {
            summary.cpu_cores = summary.cpu_cores.saturating_add(info.cpu_cores);
            summary.memory_total_bytes = summary
                .memory_total_bytes
                .saturating_add(info.memory_total_bytes);
            summary
                .gpus
                .extend(info.gpus.iter().map(|gpu| gpu.name.clone()));
            labels.extend(info.labels.iter().map(|(k, v)| format!("{k}={v}")));
        }
        summary.labels = labels.into_iter().collect();
        summary
    }
}

/// How a self-registered server is kept registered.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NodeSummary {
    /// "standalone" or "scalable"; "unspecified" when the node did not say.
    pub kind: String,
    /// jobworkerp version the node reported.
    pub version: String,
    /// False when no process keeps the node registered: it stopped or lost
    /// the network. The server is kept, as schedules may refer to it.
    pub alive: bool,
    pub live_registrars: u32,
    /// Unix time in milliseconds.
    pub last_heartbeat_at: Option<i64>,
}

impl From<&NodeStatus> for NodeSummary {
    fn from(status: &NodeStatus) -> Self {
        let kind = match status.kind {
            NodeKind::Standalone => "standalone",
            NodeKind::Scalable => "scalable",
            NodeKind::Unspecified => "unspecified",
        };
        Self {
            kind: kind.to_string(),
            version: status.version.clone(),
            alive: status.live_registrars > 0,
            live_registrars: status.live_registrars,
            last_heartbeat_at: status.last_heartbeat_at,
        }
    }
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ChannelInfo {
    pub name: String,
    pub total_concurrency: u32,
    pub active_instances: i32,
    pub worker_count: i64,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct InstanceChannel {
    pub name: String,
    pub concurrency: u32,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct WorkerInstanceInfo {
    #[serde(serialize_with = "decimal_string")]
    pub id: i64,
    pub ip_address: String,
    pub hostname: Option<String>,
    pub channels: Vec<InstanceChannel>,
    /// Unix time in milliseconds.
    pub registered_at: i64,
    /// Unix time in milliseconds.
    pub last_heartbeat: i64,
    /// What the host is; absent from jobworkerp before 0.26.0.
    pub host_info: Option<HostInfo>,
    /// How busy the host is, as of its `updated_at`; absent until the first
    /// heartbeat, and from jobworkerp before 0.26.0.
    pub host_status: Option<HostStatus>,
}

/// A server with its channels and worker instances. Always lists, even for a
/// single-host server, so the shape holds when a server has several instances.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ServerDetail {
    pub name: String,
    pub description: Option<String>,
    pub host: String,
    pub port: String,
    pub channels: Vec<ChannelInfo>,
    pub worker_instances: Vec<WorkerInstanceInfo>,
    /// Present for a server that registered itself.
    pub node: Option<NodeSummary>,
    /// Set when the server did not answer and `worker_instances` are the last
    /// ones it reported (channels are then empty).
    pub stale: Option<StaleInstances>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct StaleInstances {
    /// When the instances were read (Unix time in milliseconds).
    pub fetched_at: i64,
    /// Why the server could not be read now.
    pub error: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum FunctionKind {
    Runner,
    Worker,
}

impl FunctionKind {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Runner => "runner",
            Self::Worker => "worker",
        }
    }
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct FunctionSummary {
    pub name: String,
    pub kind: FunctionKind,
    pub description: String,
    pub methods: Vec<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct MethodDetail {
    pub name: String,
    pub description: Option<String>,
    pub arguments_schema: Value,
    pub result_schema: Option<Value>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct FunctionDetail {
    pub name: String,
    pub kind: FunctionKind,
    pub description: String,
    /// Schema of the runner settings; absent for a worker, whose settings are fixed.
    pub settings_schema: Option<Value>,
    pub methods: Vec<MethodDetail>,
}

/// What to run on a server.
#[derive(Debug, Clone, PartialEq)]
pub enum ExecuteTarget {
    /// A runner run once with the given settings, optionally on a channel.
    Runner {
        name: String,
        settings: Option<Value>,
        channel: Option<String>,
    },
    /// A worker registered on the server; its settings and channel are fixed.
    Worker { name: String },
}

impl ExecuteTarget {
    /// Settings and a channel belong to a runner call; on a worker they would
    /// be dropped silently, so they are refused instead.
    pub fn new(
        kind: FunctionKind,
        name: String,
        settings: Option<Value>,
        channel: Option<String>,
    ) -> Result<Self> {
        match kind {
            FunctionKind::Runner => Ok(Self::Runner {
                name,
                settings,
                channel,
            }),
            FunctionKind::Worker if settings.is_some() || channel.is_some() => {
                Err(failed_precondition(
                    "settings and channel apply to a runner; a worker has its own \
                     (change them by registering the worker again)"
                        .to_string(),
                ))
            }
            FunctionKind::Worker => Ok(Self::Worker { name }),
        }
    }

    pub fn name(&self) -> &str {
        match self {
            Self::Runner { name, .. } | Self::Worker { name } => name,
        }
    }

    pub fn kind(&self) -> FunctionKind {
        match self {
            Self::Runner { .. } => FunctionKind::Runner,
            Self::Worker { .. } => FunctionKind::Worker,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExecuteRequest {
    pub server: String,
    pub target: ExecuteTarget,
    /// Required when the function has more than one method.
    pub method: Option<String>,
    pub arguments: Value,
    /// True waits for the result; false returns once the job is queued.
    pub wait: bool,
    /// Job timeout. A waited call without one gets [`DEFAULT_WAIT_TIMEOUT_SEC`].
    pub timeout_sec: Option<u32>,
}

/// The job timeout of a waited call that names none. Without one, a call to a
/// host that stops answering would never end, and neither would its record.
pub const DEFAULT_WAIT_TIMEOUT_SEC: u32 = 1200;

/// State of an execution as shown to callers.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionState {
    Pending,
    Running,
    /// A cancellation was asked for and the job has not stopped yet.
    Cancelling,
    Succeeded,
    Failed,
    Cancelled,
    /// The job was never accepted by the server.
    EnqueueFailed,
    /// The server could not be asked.
    Unavailable,
    Unknown,
}

impl ExecutionState {
    pub(super) fn from_result_status(status: ResultStatus) -> Self {
        Self::from_resolved(map_result_status(status))
    }

    /// The outcome recorded with an execution (a waited call, a cancellation).
    pub(super) fn from_recorded(status: i32) -> Self {
        Self::from_result_status(ResultStatus::try_from(status).unwrap_or(ResultStatus::OtherError))
    }

    pub(super) fn from_resolved(status: i32) -> Self {
        match ResolvedExecutionStatus::try_from(status)
            .unwrap_or(ResolvedExecutionStatus::Unspecified)
        {
            ResolvedExecutionStatus::Pending => Self::Pending,
            ResolvedExecutionStatus::Running | ResolvedExecutionStatus::WaitResult => Self::Running,
            ResolvedExecutionStatus::Cancelling => Self::Cancelling,
            ResolvedExecutionStatus::Succeeded => Self::Succeeded,
            ResolvedExecutionStatus::Failed => Self::Failed,
            ResolvedExecutionStatus::Cancelled => Self::Cancelled,
            ResolvedExecutionStatus::EnqueueFailed => Self::EnqueueFailed,
            ResolvedExecutionStatus::Unavailable => Self::Unavailable,
            _ => Self::Unknown,
        }
    }

    /// True once the job has run to an end and may have left a result.
    pub fn is_finished(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}

/// An execution and what is known about it.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ExecutionReport {
    #[serde(serialize_with = "decimal_string")]
    pub execution_id: i64,
    pub server: String,
    pub function: String,
    /// The jobworkerp job id, once the server assigned one.
    #[serde(serialize_with = "optional_decimal_string")]
    pub job_id: Option<i64>,
    pub state: ExecutionState,
    pub output: Option<Value>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct UpsertWorkerRequest {
    pub servers: Vec<String>,
    pub runner_name: String,
    pub name: String,
    pub description: Option<String>,
    pub settings: Option<Value>,
    pub channel: Option<String>,
}

/// Outcome of registering a worker on one server.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ServerWorkerResult {
    pub server: String,
    pub success: bool,
    #[serde(serialize_with = "optional_decimal_string")]
    pub worker_id: Option<i64>,
    pub error: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::server_operation::error_message;
    use jobworkerp_client::jobworkerp::data::GpuInfo;
    use serde_json::json;

    fn instance(info: Option<HostInfo>) -> WorkerInstanceInfo {
        WorkerInstanceInfo {
            id: 1,
            ip_address: "192.168.1.10".to_string(),
            hostname: None,
            channels: vec![],
            registered_at: 0,
            last_heartbeat: 0,
            host_info: info,
            host_status: None,
        }
    }

    fn host(cores: u32, memory: u64, gpus: &[&str], labels: &[(&str, &str)]) -> HostInfo {
        HostInfo {
            cpu_cores: cores,
            memory_total_bytes: memory,
            gpus: gpus
                .iter()
                .map(|name| GpuInfo {
                    name: name.to_string(),
                    ..Default::default()
                })
                .collect(),
            labels: labels
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn the_hosts_of_a_server_add_up() {
        let summary = HostsSummary::of(&[
            instance(Some(host(8, 16, &["RTX 4090"], &[("role", "gpu")]))),
            instance(Some(host(4, 8, &[], &[("role", "gpu"), ("zone", "home")]))),
            instance(None),
        ]);
        assert_eq!(summary.cpu_cores, 12);
        assert_eq!(summary.memory_total_bytes, 24);
        assert_eq!(summary.gpus, ["RTX 4090"]);
        assert_eq!(summary.labels, ["role=gpu", "zone=home"]);
    }

    #[test]
    fn a_node_is_alive_while_a_registrar_keeps_it() {
        let status = NodeStatus {
            kind: NodeKind::Scalable,
            version: "0.26.0".to_string(),
            live_registrars: 2,
            last_heartbeat_at: Some(5),
        };
        let summary = NodeSummary::from(&status);
        assert_eq!(summary.kind, "scalable");
        assert!(summary.alive);
        let gone = NodeSummary::from(&NodeStatus {
            live_registrars: 0,
            ..status
        });
        assert!(!gone.alive);
    }

    #[test]
    fn ids_are_decimal_strings_in_json() {
        let report = ExecutionReport {
            execution_id: 7_532_036_482_370_945_019,
            server: "a".to_string(),
            function: "COMMAND".to_string(),
            job_id: Some(9_007_199_254_740_993),
            state: ExecutionState::EnqueueFailed,
            output: None,
            error: None,
        };
        let value = serde_json::to_value(&report).unwrap();
        assert_eq!(value["execution_id"], "7532036482370945019");
        assert_eq!(value["job_id"], "9007199254740993");
        assert_eq!(value["state"], "enqueue_failed");

        let none = serde_json::to_value(ExecutionReport {
            job_id: None,
            ..report
        })
        .unwrap();
        assert_eq!(none["job_id"], Value::Null);
    }

    #[test]
    fn a_runner_target_carries_settings_and_channel() {
        let target = ExecuteTarget::new(
            FunctionKind::Runner,
            "COMMAND".to_string(),
            Some(json!({})),
            Some("heavy".to_string()),
        )
        .unwrap();
        assert_eq!(target.kind(), FunctionKind::Runner);
        assert_eq!(target.name(), "COMMAND");
    }

    #[test]
    fn a_worker_target_refuses_settings_and_channel() {
        let name = || "w".to_string();
        for (settings, channel) in [(Some(json!({})), None), (None, Some("heavy".to_string()))] {
            let error =
                ExecuteTarget::new(FunctionKind::Worker, name(), settings, channel).unwrap_err();
            assert!(
                error_message(&error).contains("apply to a runner"),
                "{error:#}"
            );
        }
        assert_eq!(
            ExecuteTarget::new(FunctionKind::Worker, name(), None, None).unwrap(),
            ExecuteTarget::Worker { name: name() }
        );
    }

    #[test]
    fn result_and_resolved_statuses_map_to_states() {
        assert_eq!(
            ExecutionState::from_result_status(ResultStatus::Success),
            ExecutionState::Succeeded
        );
        assert_eq!(
            ExecutionState::from_result_status(ResultStatus::Cancelled),
            ExecutionState::Cancelled
        );
        assert_eq!(
            ExecutionState::from_result_status(ResultStatus::ErrorAndRetry),
            ExecutionState::Failed
        );
        assert_eq!(
            ExecutionState::from_recorded(ResultStatus::Cancelled as i32),
            ExecutionState::Cancelled
        );
        // A value this build does not know is still a final outcome.
        assert_eq!(ExecutionState::from_recorded(9999), ExecutionState::Failed);
        assert_eq!(
            ExecutionState::from_resolved(ResolvedExecutionStatus::WaitResult as i32),
            ExecutionState::Running
        );
        assert_eq!(
            ExecutionState::from_resolved(ResolvedExecutionStatus::Cancelling as i32),
            ExecutionState::Cancelling
        );
        assert_eq!(ExecutionState::from_resolved(9999), ExecutionState::Unknown);
    }

    #[test]
    fn only_a_job_that_ran_to_an_end_is_finished() {
        for state in [
            ExecutionState::Succeeded,
            ExecutionState::Failed,
            ExecutionState::Cancelled,
        ] {
            assert!(state.is_finished());
        }
        for state in [
            ExecutionState::Pending,
            ExecutionState::Running,
            ExecutionState::Cancelling,
            ExecutionState::EnqueueFailed,
            ExecutionState::Unavailable,
            ExecutionState::Unknown,
        ] {
            assert!(!state.is_finished());
        }
    }
}
