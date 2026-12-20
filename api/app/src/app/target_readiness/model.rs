//! The request and the report of a readiness check, independent of the gRPC types (the service
//! protos are generated only in grpc-admin). The parts without server ids also serialize to the
//! JSON of the report by name (see `named`).

use proto::jobworkerp_conductor::data::JobworkerpServerId;
use serde::Serialize;

/// What a setting runs, as it would be saved.
#[derive(Debug, Clone, PartialEq)]
pub enum CheckTarget {
    Worker {
        name: String,
        /// The method the job calls; None is the runner's default (`run` for WORKFLOW).
        using: Option<String>,
    },
    WorkflowUrl {
        url: String,
        channel: Option<String>,
    },
    /// A definition the conductor UI stores in a worker of its own.
    InlineWorkflow {
        definition: String,
        channel: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct CheckRequest {
    pub target: CheckTarget,
    pub server_ids: Vec<JobworkerpServerId>,
    pub reference_server_id: Option<JobworkerpServerId>,
    pub args: Option<String>,
    pub source_candidate_server_ids: Vec<JobworkerpServerId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadinessState {
    Ready,
    HasWarnings,
    NotReady,
    Unreachable,
    Disabled,
    Deleted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IssueCode {
    WorkerMissing,
    RunnerMissing,
    ChannelMissing,
    ChannelInactive,
    WorkerDiffers,
    RunnerSettingsSchemaDiffers,
    ChannelsUnreported,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    Error,
    Warning,
    Info,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IssueOrigin {
    /// The worker or runner the setting runs.
    Target,
    /// The setting's channel, or the managed worker's.
    TargetChannel,
    /// The channel of the target worker.
    WorkerChannel,
    /// Used by a task of the workflow definition.
    WorkflowTask,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerField {
    RunnerName,
    RunnerSettings,
    Channel,
    RetryPolicy,
    QueueType,
    ResponseType,
    StoreSuccess,
    StoreFailure,
    UseStatic,
    BroadcastResults,
    PeriodicInterval,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReadinessIssue {
    pub code: IssueCode,
    pub severity: Severity,
    pub subject: String,
    pub origin: IssueOrigin,
    pub task_path: Option<String>,
    pub available_on: Vec<JobworkerpServerId>,
    pub differing_fields: Vec<WorkerField>,
    pub detail: Option<String>,
}

impl ReadinessIssue {
    pub(crate) fn new(code: IssueCode, subject: impl Into<String>, origin: IssueOrigin) -> Self {
        Self {
            code,
            severity: code.severity(),
            subject: subject.into(),
            origin,
            task_path: None,
            available_on: Vec::new(),
            differing_fields: Vec::new(),
            detail: None,
        }
    }
}

impl IssueCode {
    pub fn severity(self) -> Severity {
        match self {
            Self::WorkerMissing | Self::RunnerMissing | Self::ChannelMissing => Severity::Error,
            Self::ChannelInactive | Self::WorkerDiffers | Self::RunnerSettingsSchemaDiffers => {
                Severity::Warning
            }
            Self::ChannelsUnreported => Severity::Info,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ChannelStat {
    /// Empty for the default channel (`[default]` in the report by name).
    pub name: String,
    pub is_default: bool,
    pub concurrency: u32,
    /// 0 when only instances that stopped answering serve the channel.
    pub active_instances: i32,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RetryPolicySummary {
    pub kind: String,
    pub interval: u32,
    pub max_interval: u32,
    pub max_retry: u32,
    pub basis: f32,
}

/// A worker without its runner settings, which may hold secrets.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct WorkerSummary {
    pub runner_name: String,
    pub channel: Option<String>,
    pub retry_policy: Option<RetryPolicySummary>,
    pub queue_type: String,
    pub response_type: String,
    pub store_success: bool,
    pub store_failure: bool,
    pub use_static: bool,
    pub broadcast_results: bool,
    pub periodic_interval: u32,
    pub settings_digest: String,
    pub settings_schema_digest: String,
    pub managed: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ServerReadiness {
    pub server_id: JobworkerpServerId,
    pub requested: bool,
    pub state: ReadinessState,
    pub issues: Vec<ReadinessIssue>,
    pub channels: Vec<ChannelStat>,
    pub active_instance_count: i32,
    pub worker: Option<WorkerSummary>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DependencyKind {
    Worker,
    Runner,
    Channel,
    Workflow,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct UnresolvedDependency {
    pub kind: DependencyKind,
    pub task_path: String,
    pub expression: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NoticeCode {
    LocalWorkflowPath,
    DefinitionUnavailable,
    /// The arguments replace a workflow that the worker's settings fix without allowing it,
    /// so jobworkerp fails the job.
    WorkflowSourceRejected,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct TargetNotice {
    pub code: NoticeCode,
    pub detail: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReadinessReport {
    pub servers: Vec<ServerReadiness>,
    pub unresolved: Vec<UnresolvedDependency>,
    pub notices: Vec<TargetNotice>,
    pub reference_server_id: Option<JobworkerpServerId>,
}

/// Registers a worker on servers, or aligns theirs, with one server's definition.
#[derive(Debug, Clone, PartialEq)]
pub struct SyncRequest {
    pub worker_name: String,
    pub source_server_id: JobworkerpServerId,
    pub target_server_ids: Vec<JobworkerpServerId>,
    pub accept_settings_schema_difference: bool,
    pub allow_runner_change: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncOutcome {
    Created,
    Updated,
    Unchanged,
    /// Not written for a reason the caller may address and send again.
    Refused,
    Failed,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SyncResult {
    pub server_id: JobworkerpServerId,
    pub outcome: SyncOutcome,
    pub issues: Vec<ReadinessIssue>,
    pub message: Option<String>,
}
