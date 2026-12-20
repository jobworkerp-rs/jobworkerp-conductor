use crate::proto::jobworkerp_conductor::service::target_readiness_service_server::TargetReadinessService;
use crate::proto::jobworkerp_conductor::service::{
    check_readiness_request, ChannelStat, CheckReadinessRequest, CheckReadinessResponse,
    DependencyKind, IssueCode, IssueOrigin, IssueSeverity, NoticeCode, ReadinessIssue,
    ReadinessState, ServerReadiness, SyncOutcome, SyncWorkerRequest, SyncWorkerResponse,
    SyncWorkerResult, TargetNotice, UnresolvedDependency, WorkerField, WorkerRetryPolicy,
    WorkerSummary,
};
use crate::service::error_handle::handle_error;
use crate::service::no_unset_ids;
use app::app::target_readiness::{
    self as model, CheckRequest, CheckTarget, SyncRequest, TargetReadinessApp,
    TargetReadinessAppImpl,
};
use command_utils::trace::Tracing;
use debug_stub_derive::DebugStub;
use std::fmt::Debug;
use std::sync::Arc;
use tonic::Response;

pub trait TargetReadinessGrpc {
    fn app(&self) -> &TargetReadinessAppImpl;
}

#[tonic::async_trait]
impl<T: TargetReadinessGrpc + Tracing + Send + Debug + Sync + 'static> TargetReadinessService
    for T
{
    #[tracing::instrument]
    async fn check_readiness(
        &self,
        request: tonic::Request<CheckReadinessRequest>,
    ) -> Result<Response<CheckReadinessResponse>, tonic::Status> {
        let _s = Self::trace_request("target_readiness", "check_readiness", &request);
        let request =
            to_check_request(request.into_inner()).map_err(tonic::Status::invalid_argument)?;
        match self.app().check_readiness(request).await {
            Ok(report) => Ok(Response::new(to_response(report))),
            Err(e) => Err(handle_error(&e)),
        }
    }

    #[tracing::instrument]
    async fn sync_worker(
        &self,
        request: tonic::Request<SyncWorkerRequest>,
    ) -> Result<Response<SyncWorkerResponse>, tonic::Status> {
        let _s = Self::trace_request("target_readiness", "sync_worker", &request);
        let request =
            to_sync_request(request.into_inner()).map_err(tonic::Status::invalid_argument)?;
        match self.app().sync_worker(request).await {
            Ok(results) => Ok(Response::new(SyncWorkerResponse {
                results: results.into_iter().map(to_sync_result).collect(),
            })),
            Err(e) => Err(handle_error(&e)),
        }
    }
}

/// The shape of the request is checked by the app, for every interface alike; only the
/// protobuf defaults that mean "not set" are left to check here.
fn to_sync_request(request: SyncWorkerRequest) -> Result<SyncRequest, String> {
    let source = request
        .source_server_id
        .filter(|id| id.value != 0)
        .ok_or("source_server_id is required")?;
    no_unset_ids(&request.target_server_ids, "target_server_ids")?;
    Ok(SyncRequest {
        worker_name: request.worker_name,
        source_server_id: source,
        target_server_ids: request.target_server_ids,
        accept_settings_schema_difference: request.accept_settings_schema_difference,
        allow_runner_change: request.allow_runner_change,
    })
}

fn to_sync_result(result: model::SyncResult) -> SyncWorkerResult {
    SyncWorkerResult {
        server_id: Some(result.server_id),
        outcome: match result.outcome {
            model::SyncOutcome::Created => SyncOutcome::Created,
            model::SyncOutcome::Updated => SyncOutcome::Updated,
            model::SyncOutcome::Unchanged => SyncOutcome::Unchanged,
            model::SyncOutcome::Refused => SyncOutcome::Refused,
            model::SyncOutcome::Failed => SyncOutcome::Failed,
        } as i32,
        issues: result.issues.into_iter().map(to_issue).collect(),
        message: result.message,
    }
}

fn to_check_request(request: CheckReadinessRequest) -> Result<CheckRequest, String> {
    let target = match request.target.ok_or("target is required")? {
        check_readiness_request::Target::Worker(worker) => CheckTarget::Worker {
            name: worker.worker_name,
            using: worker.r#using,
        },
        check_readiness_request::Target::Workflow(workflow) => CheckTarget::WorkflowUrl {
            url: workflow.workflow_url,
            channel: workflow.channel,
        },
        check_readiness_request::Target::InlineWorkflow(inline) => CheckTarget::InlineWorkflow {
            definition: inline.definition,
            channel: inline.channel,
        },
    };
    no_unset_ids(&request.server_ids, "server_ids")?;
    no_unset_ids(
        &request.source_candidate_server_ids,
        "source_candidate_server_ids",
    )?;
    no_unset_ids(&request.reference_server_id, "reference_server_id")?;
    Ok(CheckRequest {
        target,
        server_ids: request.server_ids,
        reference_server_id: request.reference_server_id,
        args: request.args,
        source_candidate_server_ids: request.source_candidate_server_ids,
    })
}

fn to_response(report: model::ReadinessReport) -> CheckReadinessResponse {
    CheckReadinessResponse {
        servers: report.servers.into_iter().map(to_server).collect(),
        unresolved: report
            .unresolved
            .into_iter()
            .map(|u| UnresolvedDependency {
                kind: match u.kind {
                    model::DependencyKind::Worker => DependencyKind::Worker,
                    model::DependencyKind::Runner => DependencyKind::Runner,
                    model::DependencyKind::Channel => DependencyKind::Channel,
                    model::DependencyKind::Workflow => DependencyKind::Workflow,
                } as i32,
                task_path: u.task_path,
                expression: u.expression,
            })
            .collect(),
        notices: report
            .notices
            .into_iter()
            .map(|n| TargetNotice {
                code: match n.code {
                    model::NoticeCode::LocalWorkflowPath => NoticeCode::LocalWorkflowPath,
                    model::NoticeCode::DefinitionUnavailable => NoticeCode::DefinitionUnavailable,
                    model::NoticeCode::WorkflowSourceRejected => NoticeCode::WorkflowSourceRejected,
                } as i32,
                detail: n.detail,
            })
            .collect(),
        reference_server_id: report.reference_server_id,
    }
}

fn to_server(server: model::ServerReadiness) -> ServerReadiness {
    ServerReadiness {
        server_id: Some(server.server_id),
        requested: server.requested,
        state: match server.state {
            model::ReadinessState::Ready => ReadinessState::Ready,
            model::ReadinessState::HasWarnings => ReadinessState::HasWarnings,
            model::ReadinessState::NotReady => ReadinessState::NotReady,
            model::ReadinessState::Unreachable => ReadinessState::Unreachable,
            model::ReadinessState::Disabled => ReadinessState::Disabled,
            model::ReadinessState::Deleted => ReadinessState::Deleted,
        } as i32,
        issues: server.issues.into_iter().map(to_issue).collect(),
        channels: server
            .channels
            .into_iter()
            .map(|c| ChannelStat {
                name: c.name,
                is_default: c.is_default,
                concurrency: c.concurrency,
                active_instances: c.active_instances,
            })
            .collect(),
        active_instance_count: server.active_instance_count,
        worker: server.worker.map(to_worker),
        error: server.error,
    }
}

fn to_issue(issue: model::ReadinessIssue) -> ReadinessIssue {
    ReadinessIssue {
        code: match issue.code {
            model::IssueCode::WorkerMissing => IssueCode::WorkerMissing,
            model::IssueCode::RunnerMissing => IssueCode::RunnerMissing,
            model::IssueCode::ChannelMissing => IssueCode::ChannelMissing,
            model::IssueCode::ChannelInactive => IssueCode::ChannelInactive,
            model::IssueCode::WorkerDiffers => IssueCode::WorkerDiffers,
            model::IssueCode::RunnerSettingsSchemaDiffers => IssueCode::RunnerSettingsSchemaDiffers,
            model::IssueCode::ChannelsUnreported => IssueCode::ChannelsUnreported,
        } as i32,
        severity: match issue.severity {
            model::Severity::Error => IssueSeverity::Error,
            model::Severity::Warning => IssueSeverity::Warning,
            model::Severity::Info => IssueSeverity::Info,
        } as i32,
        subject: issue.subject,
        origin: match issue.origin {
            model::IssueOrigin::Target => IssueOrigin::Target,
            model::IssueOrigin::TargetChannel => IssueOrigin::TargetChannel,
            model::IssueOrigin::WorkerChannel => IssueOrigin::WorkerChannel,
            model::IssueOrigin::WorkflowTask => IssueOrigin::WorkflowTask,
        } as i32,
        task_path: issue.task_path,
        available_on: issue.available_on,
        differing_fields: issue
            .differing_fields
            .into_iter()
            .map(|f| to_field(f) as i32)
            .collect(),
        detail: issue.detail,
    }
}

fn to_field(field: model::WorkerField) -> WorkerField {
    match field {
        model::WorkerField::RunnerName => WorkerField::RunnerName,
        model::WorkerField::RunnerSettings => WorkerField::RunnerSettings,
        model::WorkerField::Channel => WorkerField::Channel,
        model::WorkerField::RetryPolicy => WorkerField::RetryPolicy,
        model::WorkerField::QueueType => WorkerField::QueueType,
        model::WorkerField::ResponseType => WorkerField::ResponseType,
        model::WorkerField::StoreSuccess => WorkerField::StoreSuccess,
        model::WorkerField::StoreFailure => WorkerField::StoreFailure,
        model::WorkerField::UseStatic => WorkerField::UseStatic,
        model::WorkerField::BroadcastResults => WorkerField::BroadcastResults,
        model::WorkerField::PeriodicInterval => WorkerField::PeriodicInterval,
    }
}

fn to_worker(worker: model::WorkerSummary) -> WorkerSummary {
    WorkerSummary {
        runner_name: worker.runner_name,
        channel: worker.channel,
        retry_policy: worker.retry_policy.map(|p| WorkerRetryPolicy {
            r#type: p.kind,
            interval: p.interval,
            max_interval: p.max_interval,
            max_retry: p.max_retry,
            basis: p.basis,
        }),
        queue_type: worker.queue_type,
        response_type: worker.response_type,
        store_success: worker.store_success,
        store_failure: worker.store_failure,
        use_static: worker.use_static,
        broadcast_results: worker.broadcast_results,
        periodic_interval: worker.periodic_interval,
        settings_digest: worker.settings_digest,
        settings_schema_digest: worker.settings_schema_digest,
        managed: worker.managed,
    }
}

#[derive(DebugStub)]
pub(crate) struct TargetReadinessGrpcImpl {
    #[debug_stub = "TargetReadinessAppImpl"]
    target_readiness_app: Arc<TargetReadinessAppImpl>,
}

impl TargetReadinessGrpcImpl {
    pub fn new(target_readiness_app: Arc<TargetReadinessAppImpl>) -> Self {
        Self {
            target_readiness_app,
        }
    }
}

impl TargetReadinessGrpc for TargetReadinessGrpcImpl {
    fn app(&self) -> &TargetReadinessAppImpl {
        &self.target_readiness_app
    }
}

impl Tracing for TargetReadinessGrpcImpl {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::jobworkerp_conductor::service::InlineWorkflow;
    use proto::jobworkerp_conductor::data::{
        JobworkerpServerId, WorkerExecution, WorkflowExecution,
    };

    fn ids(values: &[i64]) -> Vec<JobworkerpServerId> {
        values
            .iter()
            .map(|value| JobworkerpServerId { value: *value })
            .collect()
    }

    fn worker_request(name: &str, servers: &[i64]) -> CheckReadinessRequest {
        CheckReadinessRequest {
            target: Some(check_readiness_request::Target::Worker(WorkerExecution {
                worker_name: name.to_string(),
                r#using: None,
            })),
            server_ids: ids(servers),
            ..Default::default()
        }
    }

    #[test]
    fn a_valid_request_becomes_the_app_request() {
        let mut request = worker_request("w", &[1, 2]);
        request.reference_server_id = Some(JobworkerpServerId { value: 2 });
        request.args = Some("{}".to_string());
        request.source_candidate_server_ids = ids(&[3]);
        let check = to_check_request(request).unwrap();
        assert_eq!(check.args.as_deref(), Some("{}"));
        assert_eq!(
            check.target,
            CheckTarget::Worker {
                name: "w".to_string(),
                using: None,
            }
        );
        assert_eq!(check.server_ids, ids(&[1, 2]));
        assert_eq!(
            check.reference_server_id,
            Some(JobworkerpServerId { value: 2 })
        );
        assert_eq!(check.source_candidate_server_ids, ids(&[3]));
    }

    #[test]
    fn the_method_of_a_worker_target_is_kept() {
        let mut request = worker_request("w", &[1]);
        if let Some(check_readiness_request::Target::Worker(worker)) = request.target.as_mut() {
            worker.r#using = Some("create".to_string());
        }
        assert_eq!(
            to_check_request(request).unwrap().target,
            CheckTarget::Worker {
                name: "w".to_string(),
                using: Some("create".to_string()),
            }
        );
    }

    #[test]
    fn unset_server_ids_are_refused() {
        assert!(to_check_request(worker_request("w", &[1, 0])).is_err());
        let mut request = worker_request("w", &[1]);
        request.source_candidate_server_ids = ids(&[0]);
        assert!(to_check_request(request).is_err());
        let mut request = worker_request("w", &[1]);
        request.reference_server_id = Some(JobworkerpServerId { value: 0 });
        assert!(to_check_request(request).is_err());
        assert!(to_sync_request(sync_request(1, &[2, 0])).is_err());
    }

    #[test]
    fn a_missing_target_is_refused() {
        let mut request = worker_request("w", &[1]);
        request.target = None;
        assert!(to_check_request(request).is_err());
    }

    #[test]
    fn workflow_targets_keep_their_channel() {
        let mut request = worker_request("w", &[1]);
        request.target = Some(check_readiness_request::Target::Workflow(
            WorkflowExecution {
                workflow_url: "https://x/w.yaml".to_string(),
                channel: Some("llm".to_string()),
            },
        ));
        assert_eq!(
            to_check_request(request.clone()).unwrap().target,
            CheckTarget::WorkflowUrl {
                url: "https://x/w.yaml".to_string(),
                channel: Some("llm".to_string()),
            }
        );
        request.target = Some(check_readiness_request::Target::InlineWorkflow(
            InlineWorkflow {
                definition: "do: []".to_string(),
                channel: None,
            },
        ));
        assert_eq!(
            to_check_request(request).unwrap().target,
            CheckTarget::InlineWorkflow {
                definition: "do: []".to_string(),
                channel: None,
            }
        );
    }

    fn sync_request(source: i64, targets: &[i64]) -> SyncWorkerRequest {
        SyncWorkerRequest {
            worker_name: "w".to_string(),
            source_server_id: Some(JobworkerpServerId { value: source }),
            target_server_ids: ids(targets),
            accept_settings_schema_difference: true,
            allow_runner_change: false,
        }
    }

    #[test]
    fn a_sync_request_needs_set_ids() {
        let request = to_sync_request(sync_request(1, &[2, 3])).unwrap();
        assert_eq!(request.source_server_id, JobworkerpServerId { value: 1 });
        assert_eq!(request.target_server_ids, ids(&[2, 3]));
        assert!(request.accept_settings_schema_difference);
        assert!(!request.allow_runner_change);
        assert!(to_sync_request(sync_request(0, &[2])).is_err());
        assert!(to_sync_request(sync_request(1, &[2, 0])).is_err());
    }

    #[test]
    fn the_report_keeps_every_field() {
        let report = model::ReadinessReport {
            servers: vec![model::ServerReadiness {
                server_id: JobworkerpServerId { value: 1 },
                requested: true,
                state: model::ReadinessState::NotReady,
                issues: vec![model::ReadinessIssue {
                    code: model::IssueCode::WorkerMissing,
                    severity: model::Severity::Error,
                    subject: "w".to_string(),
                    origin: model::IssueOrigin::WorkflowTask,
                    task_path: Some("do[0].a".to_string()),
                    available_on: ids(&[2]),
                    differing_fields: vec![model::WorkerField::Channel],
                    detail: None,
                }],
                channels: vec![model::ChannelStat {
                    name: String::new(),
                    is_default: true,
                    concurrency: 4,
                    active_instances: 1,
                }],
                active_instance_count: 1,
                worker: Some(model::WorkerSummary {
                    runner_name: "COMMAND".to_string(),
                    channel: Some("llm".to_string()),
                    retry_policy: Some(model::RetryPolicySummary {
                        kind: "EXPONENTIAL".to_string(),
                        interval: 1,
                        max_interval: 2,
                        max_retry: 3,
                        basis: 2.0,
                    }),
                    queue_type: "NORMAL".to_string(),
                    response_type: "DIRECT".to_string(),
                    store_success: true,
                    store_failure: true,
                    use_static: true,
                    broadcast_results: true,
                    periodic_interval: 0,
                    settings_digest: "d".to_string(),
                    settings_schema_digest: "s".to_string(),
                    managed: true,
                }),
                error: Some("e".to_string()),
            }],
            unresolved: vec![model::UnresolvedDependency {
                kind: model::DependencyKind::Channel,
                task_path: "do[1].b".to_string(),
                expression: "${ $x }".to_string(),
            }],
            notices: vec![
                model::TargetNotice {
                    code: model::NoticeCode::LocalWorkflowPath,
                    detail: Some("/a.yaml".to_string()),
                },
                model::TargetNotice {
                    code: model::NoticeCode::WorkflowSourceRejected,
                    detail: Some("worker 'w': rejected".to_string()),
                },
            ],
            reference_server_id: Some(JobworkerpServerId { value: 1 }),
        };
        let response = to_response(report);
        assert_eq!(
            response.reference_server_id,
            Some(JobworkerpServerId { value: 1 })
        );
        let worker = response.servers[0].worker.as_ref().unwrap();
        assert_eq!(worker.runner_name, "COMMAND");
        assert_eq!(worker.channel.as_deref(), Some("llm"));
        let retry = worker.retry_policy.as_ref().unwrap();
        assert_eq!(
            (retry.r#type.as_str(), retry.max_retry, retry.basis),
            ("EXPONENTIAL", 3, 2.0)
        );
        assert_eq!(
            (worker.queue_type.as_str(), worker.response_type.as_str()),
            ("NORMAL", "DIRECT")
        );
        assert!(worker.store_success && worker.store_failure && worker.use_static);
        assert!(worker.broadcast_results && worker.managed);
        assert_eq!(worker.settings_digest, "d");
        assert_eq!(response.servers[0].error.as_deref(), Some("e"));
        assert_eq!(response.servers[0].active_instance_count, 1);
        let server = &response.servers[0];
        assert_eq!(server.state, ReadinessState::NotReady as i32);
        let issue = &server.issues[0];
        assert_eq!(issue.code, IssueCode::WorkerMissing as i32);
        assert_eq!(issue.severity, IssueSeverity::Error as i32);
        assert_eq!(issue.origin, IssueOrigin::WorkflowTask as i32);
        assert_eq!(issue.available_on, ids(&[2]));
        assert_eq!(issue.differing_fields, vec![WorkerField::Channel as i32]);
        assert!(server.channels[0].is_default);
        assert_eq!(response.unresolved[0].kind, DependencyKind::Channel as i32);
        assert_eq!(
            response.notices[0].code,
            NoticeCode::LocalWorkflowPath as i32
        );
        assert_eq!(
            response.notices[1].code,
            NoticeCode::WorkflowSourceRejected as i32
        );
        assert_eq!(
            response.notices[1].detail.as_deref(),
            Some("worker 'w': rejected")
        );
    }

    #[test]
    fn every_sync_outcome_and_its_issues_are_kept() {
        for (outcome, expected) in [
            (model::SyncOutcome::Created, SyncOutcome::Created),
            (model::SyncOutcome::Updated, SyncOutcome::Updated),
            (model::SyncOutcome::Unchanged, SyncOutcome::Unchanged),
            (model::SyncOutcome::Refused, SyncOutcome::Refused),
            (model::SyncOutcome::Failed, SyncOutcome::Failed),
        ] {
            let result = to_sync_result(model::SyncResult {
                server_id: JobworkerpServerId { value: 2 },
                outcome,
                issues: vec![model::ReadinessIssue {
                    code: model::IssueCode::ChannelMissing,
                    severity: model::Severity::Error,
                    subject: "llm".to_string(),
                    origin: model::IssueOrigin::WorkerChannel,
                    task_path: None,
                    available_on: Vec::new(),
                    differing_fields: Vec::new(),
                    detail: None,
                }],
                message: Some("m".to_string()),
            });
            assert_eq!(result.outcome, expected as i32);
            assert_eq!(result.server_id, Some(JobworkerpServerId { value: 2 }));
            assert_eq!(result.issues[0].code, IssueCode::ChannelMissing as i32);
            assert_eq!(result.issues[0].origin, IssueOrigin::WorkerChannel as i32);
            assert_eq!(result.message.as_deref(), Some("m"));
        }
    }
}
