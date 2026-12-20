//! The readiness check and the worker sync for callers that choose servers by name (the MCP
//! tools). Servers are named in the request and in the report; ids are decimal strings in JSON,
//! because they exceed the integer range JSON clients keep exact. The default channel is shown
//! as `[default]`, as everywhere a caller sees channels by name.

use super::model::{
    ChannelStat, CheckRequest, CheckTarget, IssueCode, IssueOrigin, ReadinessIssue,
    ReadinessReport, ReadinessState, Severity, SyncOutcome, SyncRequest, SyncResult, TargetNotice,
    UnresolvedDependency, WorkerField, WorkerSummary,
};
use crate::app::server_names::{distinct, ServerNames};
use crate::app::server_operation::{decimal_string, display_channel, invalid_argument};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct NamedCheckRequest {
    pub servers: Vec<String>,
    pub worker: Option<String>,
    pub workflow_url: Option<String>,
    /// The channel a workflow runs on; a worker names its own.
    pub channel: Option<String>,
    /// The arguments as they would be sent: an object, or a string sent as is.
    pub arguments: Option<Value>,
    pub reference_server: Option<String>,
    #[serde(default)]
    pub source_candidates: Vec<String>,
}

impl NamedCheckRequest {
    pub(super) fn target(&self) -> Result<CheckTarget> {
        match (&self.worker, &self.workflow_url) {
            (Some(_), None) if self.channel.is_some() => Err(invalid_argument(
                "channel applies to a workflow_url; a worker runs on its own channel".to_string(),
            )),
            (Some(name), None) => Ok(CheckTarget::Worker {
                name: name.clone(),
                // The MCP tool runs functions by name; it does not choose a method.
                using: None,
            }),
            (None, Some(url)) => Ok(CheckTarget::WorkflowUrl {
                url: url.clone(),
                channel: self.channel.clone(),
            }),
            _ => Err(invalid_argument(
                "give exactly one of worker and workflow_url".to_string(),
            )),
        }
    }

    /// Every server the request names, each list checked first so a long one is not looked up.
    pub(super) fn names(&self) -> Result<Vec<&str>> {
        distinct(&self.servers, "servers")?;
        distinct(&self.source_candidates, "source_candidates")?;
        Ok(self
            .servers
            .iter()
            .chain(self.reference_server.iter())
            .chain(self.source_candidates.iter())
            .map(String::as_str)
            .collect())
    }

    pub(super) fn into_request(
        self,
        target: CheckTarget,
        names: &ServerNames,
    ) -> Result<CheckRequest> {
        Ok(CheckRequest {
            target,
            server_ids: names.ids(&self.servers)?,
            reference_server_id: self
                .reference_server
                .as_deref()
                .map(|name| names.id(name))
                .transpose()?,
            args: self.arguments.map(|arguments| match arguments {
                Value::String(text) => text,
                other => other.to_string(),
            }),
            source_candidate_server_ids: names.ids(&self.source_candidates)?,
        })
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct NamedSyncRequest {
    pub worker: String,
    pub source: String,
    pub servers: Vec<String>,
    #[serde(default)]
    pub accept_settings_schema_difference: bool,
    #[serde(default)]
    pub allow_runner_change: bool,
}

impl NamedSyncRequest {
    pub(super) fn names(&self) -> Result<Vec<&str>> {
        distinct(&self.servers, "servers")?;
        Ok(std::iter::once(&self.source)
            .chain(self.servers.iter())
            .map(String::as_str)
            .collect())
    }

    pub(super) fn into_request(self, names: &ServerNames) -> Result<SyncRequest> {
        Ok(SyncRequest {
            worker_name: self.worker,
            source_server_id: names.id(&self.source)?,
            target_server_ids: names.ids(&self.servers)?,
            accept_settings_schema_difference: self.accept_settings_schema_difference,
            allow_runner_change: self.allow_runner_change,
        })
    }
}

impl ServerNames {
    pub(super) fn report(&self, report: ReadinessReport) -> NamedReadinessReport {
        NamedReadinessReport {
            servers: report
                .servers
                .into_iter()
                .map(|server| NamedServerReadiness {
                    server: self.name(server.server_id),
                    server_id: server.server_id.value,
                    requested: server.requested,
                    state: server.state,
                    issues: self.issues(server.issues),
                    channels: server
                        .channels
                        .into_iter()
                        .map(|channel| ChannelStat {
                            name: display_channel(channel.name),
                            ..channel
                        })
                        .collect(),
                    active_instance_count: server.active_instance_count,
                    worker: server.worker.map(|worker| WorkerSummary {
                        channel: Some(display_channel(worker.channel.unwrap_or_default())),
                        ..worker
                    }),
                    error: server.error,
                })
                .collect(),
            unresolved: report.unresolved,
            notices: report.notices,
            reference_server: report.reference_server_id.map(|id| self.name(id)),
        }
    }

    pub(super) fn sync_results(&self, results: Vec<SyncResult>) -> Vec<NamedSyncResult> {
        results
            .into_iter()
            .map(|result| NamedSyncResult {
                server: self.name(result.server_id),
                server_id: result.server_id.value,
                outcome: result.outcome,
                issues: self.issues(result.issues),
                message: result.message,
            })
            .collect()
    }

    fn issues(&self, issues: Vec<ReadinessIssue>) -> Vec<NamedIssue> {
        issues
            .into_iter()
            .map(|issue| NamedIssue {
                code: issue.code,
                severity: issue.severity,
                subject: issue.subject,
                origin: issue.origin,
                task_path: issue.task_path,
                available_on: issue
                    .available_on
                    .into_iter()
                    .map(|id| self.name(id))
                    .collect(),
                differing_fields: issue.differing_fields,
                detail: issue.detail,
            })
            .collect()
    }
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedReadinessReport {
    pub servers: Vec<NamedServerReadiness>,
    pub unresolved: Vec<UnresolvedDependency>,
    pub notices: Vec<TargetNotice>,
    /// The server the others' worker definitions were compared with.
    pub reference_server: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedServerReadiness {
    pub server: String,
    #[serde(serialize_with = "decimal_string")]
    pub server_id: i64,
    pub requested: bool,
    pub state: ReadinessState,
    pub issues: Vec<NamedIssue>,
    pub channels: Vec<ChannelStat>,
    pub active_instance_count: i32,
    pub worker: Option<WorkerSummary>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedIssue {
    pub code: IssueCode,
    pub severity: Severity,
    pub subject: String,
    pub origin: IssueOrigin,
    pub task_path: Option<String>,
    /// Servers that have the missing worker, to sync it from.
    pub available_on: Vec<String>,
    pub differing_fields: Vec<WorkerField>,
    pub detail: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedSyncResult {
    pub server: String,
    #[serde(serialize_with = "decimal_string")]
    pub server_id: i64,
    pub outcome: SyncOutcome,
    pub issues: Vec<NamedIssue>,
    pub message: Option<String>,
}

impl NamedSyncResult {
    /// The server has the worker as the source defines it; otherwise it was refused for a
    /// reason the caller may address, or failed.
    pub fn succeeded(&self) -> bool {
        !matches!(self.outcome, SyncOutcome::Refused | SyncOutcome::Failed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::target_readiness::model::{
        DependencyKind, NoticeCode, RetryPolicySummary, ServerReadiness,
    };
    use proto::jobworkerp_conductor::data::JobworkerpServerId;
    use serde_json::json;

    fn id(value: i64) -> JobworkerpServerId {
        JobworkerpServerId { value }
    }

    fn check(value: Value) -> NamedCheckRequest {
        serde_json::from_value(value).unwrap()
    }

    fn names(pairs: &[(&str, i64)]) -> ServerNames {
        let mut names = ServerNames::default();
        for (name, value) in pairs {
            names.insert(name, id(*value));
        }
        names
    }

    fn message(error: anyhow::Error) -> String {
        crate::app::server_operation::error_message(&error)
    }

    #[test]
    fn a_check_names_exactly_one_target() {
        let worker = check(json!({"servers": ["a"], "worker": "w"}));
        assert_eq!(
            worker.target().unwrap(),
            CheckTarget::Worker {
                name: "w".to_string(),
                using: None,
            }
        );
        let url =
            check(json!({"servers": ["a"], "workflow_url": "https://x/w.yaml", "channel": "llm"}));
        assert_eq!(
            url.target().unwrap(),
            CheckTarget::WorkflowUrl {
                url: "https://x/w.yaml".to_string(),
                channel: Some("llm".to_string()),
            }
        );
        for value in [
            json!({"servers": ["a"]}),
            json!({"servers": ["a"], "worker": "w", "workflow_url": "https://x/w.yaml"}),
        ] {
            let error = check(value).target().unwrap_err();
            assert!(message(error).contains("exactly one"));
        }
        let error = check(json!({"servers": ["a"], "worker": "w", "channel": "llm"}))
            .target()
            .unwrap_err();
        assert!(message(error).contains("channel applies to a workflow_url"));
    }

    #[test]
    fn unknown_and_missing_fields_are_refused() {
        let parse = |value| serde_json::from_value::<NamedCheckRequest>(value);
        assert!(parse(json!({"servers": ["a"], "worker": "w", "extra": 1})).is_err());
        assert!(parse(json!({"worker": "w"})).is_err());
        let sync = |value| serde_json::from_value::<NamedSyncRequest>(value);
        assert!(sync(json!({"worker": "w", "source": "a"})).is_err());
        let defaults = sync(json!({"worker": "w", "source": "a", "servers": ["b"]})).unwrap();
        assert!(!defaults.accept_settings_schema_difference && !defaults.allow_runner_change);
    }

    #[test]
    fn the_request_is_made_of_the_resolved_ids() {
        let request = check(json!({
            "servers": ["a", "b"], "worker": "w", "reference_server": "c",
            "source_candidates": ["c", "d"], "arguments": {"x": 1},
        }));
        let target = request.target().unwrap();
        assert_eq!(request.names().unwrap(), ["a", "b", "c", "c", "d"]);
        let resolved = names(&[("a", 1), ("b", 2), ("c", 3), ("d", 4)]);
        let request = request.into_request(target, &resolved).unwrap();
        assert_eq!(request.server_ids, [id(1), id(2)]);
        assert_eq!(request.reference_server_id, Some(id(3)));
        assert_eq!(request.source_candidate_server_ids, [id(3), id(4)]);
        assert_eq!(request.args.as_deref(), Some(r#"{"x":1}"#));

        let text = check(json!({"servers": ["a"], "worker": "w", "arguments": "plain"}));
        let target = text.target().unwrap();
        let request = text.into_request(target, &resolved).unwrap();
        assert_eq!(request.args.as_deref(), Some("plain"));

        let sync: NamedSyncRequest = serde_json::from_value(
            json!({"worker": "w", "source": "a", "servers": ["b", "c"], "allow_runner_change": true}),
        )
        .unwrap();
        assert_eq!(sync.names().unwrap(), ["a", "b", "c"]);
        let sync = sync.into_request(&resolved).unwrap();
        assert_eq!(sync.source_server_id, id(1));
        assert_eq!(sync.target_server_ids, [id(2), id(3)]);
        assert!(sync.allow_runner_change);
    }

    #[test]
    fn a_server_named_twice_or_too_many_is_refused_by_name() {
        let twice = check(json!({"servers": ["a", "b", "a"], "worker": "w"}));
        assert_eq!(
            message(twice.names().unwrap_err()),
            "server 'a' is given more than once in servers"
        );
        let candidates =
            check(json!({"servers": ["a"], "worker": "w", "source_candidates": ["b", "b"]}));
        assert!(message(candidates.names().unwrap_err()).contains("in source_candidates"));
        let sync: NamedSyncRequest =
            serde_json::from_value(json!({"worker": "w", "source": "a", "servers": ["b", "b"]}))
                .unwrap();
        assert!(sync.names().is_err());

        let most: Vec<String> = (0..32).map(|i| format!("s{i}")).collect();
        assert!(check(json!({"servers": most, "worker": "w"}))
            .names()
            .is_ok());
        let many: Vec<String> = (0..33).map(|i| format!("s{i}")).collect();
        let error = check(json!({"servers": many, "worker": "w"}))
            .names()
            .unwrap_err();
        assert!(message(error).contains("at most 32 servers"));
    }

    #[test]
    fn a_name_that_was_not_resolved_is_not_registered() {
        let request = check(json!({"servers": ["a", "gone"], "worker": "w"}));
        let target = request.target().unwrap();
        let error = request
            .into_request(target, &names(&[("a", 1)]))
            .unwrap_err();
        assert_eq!(message(error), "server 'gone' is not registered");
    }

    fn issue(available_on: Vec<JobworkerpServerId>) -> ReadinessIssue {
        ReadinessIssue {
            available_on,
            differing_fields: vec![WorkerField::RunnerSettings],
            ..ReadinessIssue::new(IssueCode::WorkerMissing, "w", IssueOrigin::Target)
        }
    }

    #[test]
    fn the_report_names_the_servers_and_spells_its_codes() {
        let names = names(&[("a", 7_532_036_482_370_945_019), ("b", 2)]);
        let report = ReadinessReport {
            servers: vec![ServerReadiness {
                server_id: id(7_532_036_482_370_945_019),
                requested: true,
                state: ReadinessState::HasWarnings,
                issues: vec![issue(vec![id(2)])],
                channels: vec![
                    ChannelStat {
                        name: String::new(),
                        is_default: true,
                        concurrency: 2,
                        active_instances: 1,
                    },
                    ChannelStat {
                        name: "gpu".to_string(),
                        is_default: false,
                        concurrency: 1,
                        active_instances: 0,
                    },
                ],
                active_instance_count: 1,
                worker: Some(WorkerSummary {
                    runner_name: "COMMAND".to_string(),
                    channel: None,
                    retry_policy: Some(RetryPolicySummary {
                        kind: "EXPONENTIAL".to_string(),
                        interval: 1,
                        max_interval: 2,
                        max_retry: 3,
                        basis: 2.0,
                    }),
                    queue_type: "NORMAL".to_string(),
                    response_type: "DIRECT".to_string(),
                    store_success: false,
                    store_failure: true,
                    use_static: false,
                    broadcast_results: false,
                    periodic_interval: 0,
                    settings_digest: "d".to_string(),
                    settings_schema_digest: "s".to_string(),
                    managed: false,
                }),
                error: None,
            }],
            unresolved: vec![UnresolvedDependency {
                kind: DependencyKind::Channel,
                task_path: "do[0].a".to_string(),
                expression: "${ $x }".to_string(),
            }],
            notices: vec![TargetNotice {
                code: NoticeCode::DefinitionUnavailable,
                detail: Some("timed out".to_string()),
            }],
            reference_server_id: Some(id(2)),
        };
        let json = serde_json::to_value(names.report(report)).unwrap();
        assert_eq!(
            json,
            json!({
                "servers": [{
                    "server": "a",
                    "server_id": "7532036482370945019",
                    "requested": true,
                    "state": "has_warnings",
                    "issues": [{
                        "code": "worker_missing",
                        "severity": "error",
                        "subject": "w",
                        "origin": "target",
                        "task_path": null,
                        "available_on": ["b"],
                        "differing_fields": ["runner_settings"],
                        "detail": null,
                    }],
                    "channels": [
                        {"name": "[default]", "is_default": true, "concurrency": 2, "active_instances": 1},
                        {"name": "gpu", "is_default": false, "concurrency": 1, "active_instances": 0},
                    ],
                    "active_instance_count": 1,
                    "worker": {
                        "runner_name": "COMMAND",
                        "channel": "[default]",
                        "retry_policy": {
                            "kind": "EXPONENTIAL", "interval": 1, "max_interval": 2,
                            "max_retry": 3, "basis": 2.0,
                        },
                        "queue_type": "NORMAL",
                        "response_type": "DIRECT",
                        "store_success": false,
                        "store_failure": true,
                        "use_static": false,
                        "broadcast_results": false,
                        "periodic_interval": 0,
                        "settings_digest": "d",
                        "settings_schema_digest": "s",
                        "managed": false,
                    },
                    "error": null,
                }],
                "unresolved": [{"kind": "channel", "task_path": "do[0].a", "expression": "${ $x }"}],
                "notices": [{"code": "definition_unavailable", "detail": "timed out"}],
                "reference_server": "b",
            })
        );
    }

    #[test]
    fn a_sync_result_names_its_server_and_says_whether_it_succeeded() {
        let names = names(&[("b", 2)]);
        let results = names.sync_results(vec![
            SyncResult {
                server_id: id(2),
                outcome: SyncOutcome::Refused,
                issues: vec![issue(Vec::new())],
                message: Some("m".to_string()),
            },
            SyncResult {
                server_id: id(2),
                outcome: SyncOutcome::Created,
                issues: Vec::new(),
                message: None,
            },
        ]);
        let json = serde_json::to_value(&results).unwrap();
        assert_eq!(json[0]["server"], "b");
        assert_eq!(json[0]["server_id"], "2");
        assert_eq!(json[0]["outcome"], "refused");
        assert_eq!(json[0]["issues"][0]["code"], "worker_missing");
        assert_eq!(json[1]["outcome"], "created");
        assert!(!results[0].succeeded());
        assert!(results[1].succeeded());
        for (outcome, succeeded) in [
            (SyncOutcome::Updated, true),
            (SyncOutcome::Unchanged, true),
            (SyncOutcome::Failed, false),
        ] {
            let result = NamedSyncResult {
                outcome,
                ..results[1].clone()
            };
            assert_eq!(result.succeeded(), succeeded, "{outcome:?}");
        }
    }
}
