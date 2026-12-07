//! What a target needs from a server and how a server's facts meet it. Pure functions, so that
//! every rule is tested without a server.

use super::model::{IssueCode, IssueOrigin, ReadinessIssue, ReadinessState, Severity, WorkerField};
use crate::app::server_operation::{is_default_channel, DEFAULT_CHANNEL_LABEL};
use jobworkerp_client::jobworkerp::data::WorkerData;
use serde_json::Value;
use std::collections::{HashMap, HashSet};

/// A channel as jobworkerp resolves it: no name, or any of the default channel's names, is the
/// default channel.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum ChannelName {
    Default,
    Named(String),
}

impl ChannelName {
    pub(crate) fn of(name: Option<&str>) -> Self {
        match name {
            Some(name) if !is_default_channel(name) => Self::Named(name.to_string()),
            _ => Self::Default,
        }
    }

    /// The name to give jobworkerp: none for the default channel.
    pub(crate) fn into_name(self) -> Option<String> {
        match self {
            Self::Default => None,
            Self::Named(name) => Some(name),
        }
    }

    pub(crate) fn label(&self) -> String {
        match self {
            Self::Default => DEFAULT_CHANNEL_LABEL.to_string(),
            Self::Named(name) => name.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Need {
    Worker(String),
    Runner(String),
    Channel(ChannelName),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Requirement {
    pub need: Need,
    pub origin: IssueOrigin,
    pub task_path: Option<String>,
}

impl Requirement {
    pub(crate) fn new(need: Need, origin: IssueOrigin, task_path: Option<String>) -> Self {
        Self {
            need,
            origin,
            task_path,
        }
    }
}

/// The channels a server's worker instances serve.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct ChannelFacts {
    /// False when the server registers no worker instances, so channels cannot be judged.
    pub reported: bool,
    pub active: HashSet<ChannelName>,
    /// Served only by instances that stopped answering and are not cleaned up yet.
    pub inactive: HashSet<ChannelName>,
}

/// A worker as one server defines it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct WorkerFacts {
    pub data: WorkerData,
    pub runner_name: String,
    pub settings_schema: String,
    /// The runner settings decoded with this server's schema; None when they cannot be.
    pub settings_json: Option<Value>,
}

impl WorkerFacts {
    pub(crate) fn channel(&self) -> ChannelName {
        ChannelName::of(self.data.channel.as_deref())
    }
}

/// What a server answered. A name absent from `workers` or `runners` was not asked about.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct ServerFacts {
    pub channels: ChannelFacts,
    pub workers: HashMap<String, Option<WorkerFacts>>,
    pub runners: HashMap<String, bool>,
}

/// The issues of one server for the requirements. Only what the server positively lacks is an
/// error; what cannot be judged is at most INFO.
pub(crate) fn evaluate(requirements: &[Requirement], facts: &ServerFacts) -> Vec<ReadinessIssue> {
    let mut issues = Vec::new();
    let mut channel_needed = None;
    let mut check_channel = |channel: &ChannelName,
                             origin: IssueOrigin,
                             task_path: &Option<String>,
                             issues: &mut Vec<ReadinessIssue>| {
        channel_needed.get_or_insert(origin);
        if !facts.channels.reported || facts.channels.active.contains(channel) {
            return;
        }
        let code = if facts.channels.inactive.contains(channel) {
            IssueCode::ChannelInactive
        } else {
            IssueCode::ChannelMissing
        };
        let mut issue = ReadinessIssue::new(code, channel.label(), origin);
        issue.task_path = task_path.clone();
        issues.push(issue);
    };
    for requirement in requirements {
        let task_path = &requirement.task_path;
        match &requirement.need {
            Need::Worker(name) => match facts.workers.get(name) {
                Some(Some(worker)) => {
                    let origin = match requirement.origin {
                        IssueOrigin::Target => IssueOrigin::WorkerChannel,
                        other => other,
                    };
                    check_channel(&worker.channel(), origin, task_path, &mut issues);
                }
                Some(None) => {
                    let mut issue =
                        ReadinessIssue::new(IssueCode::WorkerMissing, name, requirement.origin);
                    issue.task_path = task_path.clone();
                    issues.push(issue);
                }
                None => {}
            },
            Need::Runner(name) => {
                if facts.runners.get(name) == Some(&false) {
                    let mut issue =
                        ReadinessIssue::new(IssueCode::RunnerMissing, name, requirement.origin);
                    issue.task_path = task_path.clone();
                    issues.push(issue);
                }
            }
            Need::Channel(channel) => {
                check_channel(channel, requirement.origin, task_path, &mut issues)
            }
        }
    }
    if let (Some(origin), false) = (channel_needed, facts.channels.reported) {
        issues.push(ReadinessIssue::new(
            IssueCode::ChannelsUnreported,
            "",
            origin,
        ));
    }
    dedup(issues)
}

fn dedup(issues: Vec<ReadinessIssue>) -> Vec<ReadinessIssue> {
    let mut seen = HashSet::new();
    issues
        .into_iter()
        .filter(|issue| {
            seen.insert((
                issue.code,
                issue.subject.clone(),
                issue.origin,
                issue.task_path.clone(),
            ))
        })
        .collect()
}

/// The fields in which `other` defines the worker differently from `reference`. Runner ids are
/// each server's own and the description is not part of the definition, so neither counts.
pub(crate) fn compare_workers(reference: &WorkerFacts, other: &WorkerFacts) -> Vec<WorkerField> {
    let (a, b) = (&reference.data, &other.data);
    let mut fields = Vec::new();
    let mut differ = |field: WorkerField, differs: bool| {
        if differs {
            fields.push(field);
        }
    };
    differ(
        WorkerField::RunnerName,
        reference.runner_name != other.runner_name,
    );
    differ(
        WorkerField::RunnerSettings,
        !same_settings(reference, other),
    );
    differ(WorkerField::Channel, reference.channel() != other.channel());
    differ(WorkerField::RetryPolicy, a.retry_policy != b.retry_policy);
    differ(WorkerField::QueueType, a.queue_type != b.queue_type);
    differ(
        WorkerField::ResponseType,
        a.response_type != b.response_type,
    );
    differ(
        WorkerField::StoreSuccess,
        a.store_success != b.store_success,
    );
    differ(
        WorkerField::StoreFailure,
        a.store_failure != b.store_failure,
    );
    differ(WorkerField::UseStatic, a.use_static != b.use_static);
    differ(
        WorkerField::BroadcastResults,
        a.broadcast_results != b.broadcast_results,
    );
    differ(
        WorkerField::PeriodicInterval,
        a.periodic_interval != b.periodic_interval,
    );
    fields
}

/// Settings decoded with the same schema compare as values, so that two encodings of the same
/// message are equal. Under different schemas a field one side lacks would never match, so the
/// bytes are compared instead.
pub(crate) fn same_settings(a: &WorkerFacts, b: &WorkerFacts) -> bool {
    match (&a.settings_json, &b.settings_json) {
        (Some(x), Some(y)) if a.settings_schema == b.settings_schema => x == y,
        _ => a.data.runner_settings == b.data.runner_settings,
    }
}

/// The warnings of a worker that differs from the reference server's.
pub(crate) fn difference_issues(
    reference: &WorkerFacts,
    other: &WorkerFacts,
) -> Vec<ReadinessIssue> {
    let mut issues = Vec::new();
    let fields = compare_workers(reference, other);
    if !fields.is_empty() {
        let mut issue = ReadinessIssue::new(
            IssueCode::WorkerDiffers,
            other.data.name.clone(),
            IssueOrigin::Target,
        );
        issue.differing_fields = fields;
        issues.push(issue);
    }
    if reference.runner_name == other.runner_name
        && reference.settings_schema != other.settings_schema
    {
        issues.push(ReadinessIssue::new(
            IssueCode::RunnerSettingsSchemaDiffers,
            other.runner_name.clone(),
            IssueOrigin::Target,
        ));
    }
    issues
}

pub(crate) fn state_of(issues: &[ReadinessIssue]) -> ReadinessState {
    if issues.iter().any(|i| i.severity == Severity::Error) {
        ReadinessState::NotReady
    } else if issues.iter().any(|i| i.severity == Severity::Warning) {
        ReadinessState::HasWarnings
    } else {
        ReadinessState::Ready
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jobworkerp_client::jobworkerp::data::{RetryPolicy, RunnerId};
    use serde_json::json;

    fn named(name: &str) -> ChannelName {
        ChannelName::Named(name.to_string())
    }

    fn channels(active: &[ChannelName], inactive: &[ChannelName]) -> ChannelFacts {
        ChannelFacts {
            reported: true,
            active: active.iter().cloned().collect(),
            inactive: inactive.iter().cloned().collect(),
        }
    }

    fn worker(name: &str, channel: Option<&str>) -> WorkerFacts {
        WorkerFacts {
            data: WorkerData {
                name: name.to_string(),
                description: "d".to_string(),
                runner_id: Some(RunnerId { value: 1 }),
                runner_settings: vec![1, 2, 3],
                channel: channel.map(str::to_string),
                store_failure: true,
                ..Default::default()
            },
            runner_name: "COMMAND".to_string(),
            settings_schema: "message S {}".to_string(),
            settings_json: Some(json!({"name": "a"})),
        }
    }

    fn need_channel(channel: ChannelName, origin: IssueOrigin) -> Requirement {
        Requirement::new(Need::Channel(channel), origin, None)
    }

    fn codes(issues: &[ReadinessIssue]) -> Vec<(IssueCode, String, IssueOrigin)> {
        issues
            .iter()
            .map(|i| (i.code, i.subject.clone(), i.origin))
            .collect()
    }

    #[test]
    fn default_channel_names_are_one_channel() {
        for name in [
            None,
            Some(""),
            Some("[default]"),
            Some("__default_job_channel__"),
        ] {
            assert_eq!(ChannelName::of(name), ChannelName::Default, "{name:?}");
        }
        assert_eq!(ChannelName::of(Some("llm")), named("llm"));
        assert_eq!(ChannelName::Default.label(), "[default]");
    }

    #[test]
    fn a_channel_an_active_instance_serves_is_met() {
        let facts = ServerFacts {
            channels: channels(&[ChannelName::Default, named("llm")], &[]),
            ..Default::default()
        };
        let requirements = [
            need_channel(named("llm"), IssueOrigin::TargetChannel),
            need_channel(ChannelName::Default, IssueOrigin::TargetChannel),
        ];
        assert!(evaluate(&requirements, &facts).is_empty());
    }

    #[test]
    fn a_channel_only_stopped_instances_serve_is_a_warning() {
        let facts = ServerFacts {
            channels: channels(&[ChannelName::Default], &[named("llm")]),
            ..Default::default()
        };
        let issues = evaluate(
            &[need_channel(named("llm"), IssueOrigin::TargetChannel)],
            &facts,
        );
        assert_eq!(
            codes(&issues),
            vec![(
                IssueCode::ChannelInactive,
                "llm".to_string(),
                IssueOrigin::TargetChannel
            )]
        );
        assert_eq!(issues[0].severity, Severity::Warning);
    }

    #[test]
    fn a_channel_no_instance_serves_is_an_error_including_a_disabled_default() {
        let facts = ServerFacts {
            channels: channels(&[named("batch")], &[]),
            ..Default::default()
        };
        let issues = evaluate(
            &[
                need_channel(named("llm"), IssueOrigin::TargetChannel),
                need_channel(ChannelName::Default, IssueOrigin::WorkflowTask),
            ],
            &facts,
        );
        assert_eq!(
            codes(&issues),
            vec![
                (
                    IssueCode::ChannelMissing,
                    "llm".to_string(),
                    IssueOrigin::TargetChannel
                ),
                (
                    IssueCode::ChannelMissing,
                    "[default]".to_string(),
                    IssueOrigin::WorkflowTask
                ),
            ]
        );
    }

    #[test]
    fn channels_of_a_server_reporting_none_are_not_judged() {
        let facts = ServerFacts::default();
        let issues = evaluate(
            &[
                need_channel(named("llm"), IssueOrigin::TargetChannel),
                need_channel(named("other"), IssueOrigin::TargetChannel),
            ],
            &facts,
        );
        assert_eq!(
            codes(&issues),
            vec![(
                IssueCode::ChannelsUnreported,
                String::new(),
                IssueOrigin::TargetChannel
            )]
        );
        assert_eq!(issues[0].severity, Severity::Info);
        assert_eq!(state_of(&issues), ReadinessState::Ready);
    }

    #[test]
    fn a_missing_worker_is_an_error_and_a_present_one_needs_its_channel() {
        let mut facts = ServerFacts {
            channels: channels(&[ChannelName::Default], &[]),
            ..Default::default()
        };
        facts.workers.insert(
            "summarize".to_string(),
            Some(worker("summarize", Some("llm"))),
        );
        facts.workers.insert("missing".to_string(), None);
        let task = Some("do[0].x".to_string());
        let issues = evaluate(
            &[
                Requirement::new(
                    Need::Worker("summarize".to_string()),
                    IssueOrigin::Target,
                    None,
                ),
                Requirement::new(
                    Need::Worker("missing".to_string()),
                    IssueOrigin::WorkflowTask,
                    task.clone(),
                ),
            ],
            &facts,
        );
        assert_eq!(
            codes(&issues),
            vec![
                (
                    IssueCode::ChannelMissing,
                    "llm".to_string(),
                    IssueOrigin::WorkerChannel
                ),
                (
                    IssueCode::WorkerMissing,
                    "missing".to_string(),
                    IssueOrigin::WorkflowTask
                ),
            ]
        );
        assert_eq!(issues[1].task_path, task);
        assert_eq!(state_of(&issues), ReadinessState::NotReady);
    }

    #[test]
    fn a_missing_runner_is_an_error_and_unasked_names_are_skipped() {
        let mut facts = ServerFacts::default();
        facts.runners.insert("DOCKER".to_string(), false);
        facts.runners.insert("COMMAND".to_string(), true);
        let issues = evaluate(
            &[
                Requirement::new(
                    Need::Runner("DOCKER".into()),
                    IssueOrigin::WorkflowTask,
                    None,
                ),
                Requirement::new(
                    Need::Runner("COMMAND".into()),
                    IssueOrigin::WorkflowTask,
                    None,
                ),
                Requirement::new(
                    Need::Runner("UNASKED".into()),
                    IssueOrigin::WorkflowTask,
                    None,
                ),
                Requirement::new(
                    Need::Worker("unasked".into()),
                    IssueOrigin::WorkflowTask,
                    None,
                ),
            ],
            &facts,
        );
        assert_eq!(
            codes(&issues),
            vec![(
                IssueCode::RunnerMissing,
                "DOCKER".to_string(),
                IssueOrigin::WorkflowTask
            )]
        );
    }

    #[test]
    fn the_same_issue_is_reported_once() {
        let facts = ServerFacts {
            channels: channels(&[], &[]),
            ..Default::default()
        };
        let requirement = need_channel(named("llm"), IssueOrigin::WorkflowTask);
        let issues = evaluate(&[requirement.clone(), requirement], &facts);
        assert_eq!(issues.len(), 1);
    }

    #[test]
    fn workers_differing_only_in_runner_id_or_description_are_the_same() {
        let reference = worker("w", Some("llm"));
        let mut other = worker("w", Some("llm"));
        other.data.runner_id = Some(RunnerId { value: 99 });
        other.data.description = "another".to_string();
        assert!(compare_workers(&reference, &other).is_empty());
        assert!(difference_issues(&reference, &other).is_empty());
    }

    #[test]
    fn differing_fields_are_named() {
        let reference = worker("w", Some("llm"));
        let mut other = worker("w", None);
        other.data.retry_policy = Some(RetryPolicy {
            max_retry: 3,
            ..Default::default()
        });
        other.data.store_failure = false;
        other.settings_json = Some(json!({"name": "b"}));
        assert_eq!(
            compare_workers(&reference, &other),
            vec![
                WorkerField::RunnerSettings,
                WorkerField::Channel,
                WorkerField::RetryPolicy,
                WorkerField::StoreFailure,
            ]
        );
        let issues = difference_issues(&reference, &other);
        assert_eq!(issues.len(), 1);
        assert_eq!(issues[0].code, IssueCode::WorkerDiffers);
        assert_eq!(state_of(&issues), ReadinessState::HasWarnings);
    }

    #[test]
    fn settings_compare_as_values_under_one_schema_and_as_bytes_otherwise() {
        let reference = worker("w", None);
        let mut reencoded = worker("w", None);
        reencoded.data.runner_settings = vec![3, 2, 1];
        assert!(same_settings(&reference, &reencoded));

        let mut other_schema = reencoded.clone();
        other_schema.settings_schema = "message S { string extra = 2; }".to_string();
        assert!(!same_settings(&reference, &other_schema));
        let issues = difference_issues(&reference, &other_schema);
        assert_eq!(
            issues.iter().map(|i| i.code).collect::<Vec<_>>(),
            vec![
                IssueCode::WorkerDiffers,
                IssueCode::RunnerSettingsSchemaDiffers
            ]
        );

        let mut undecodable = worker("w", None);
        undecodable.settings_json = None;
        assert!(same_settings(&reference, &undecodable));
    }

    #[test]
    fn a_different_runner_does_not_also_report_its_schema() {
        let reference = worker("w", None);
        let mut other = worker("w", None);
        other.runner_name = "HTTP_REQUEST".to_string();
        other.settings_schema = "message H {}".to_string();
        let issues = difference_issues(&reference, &other);
        assert_eq!(issues.len(), 1);
        assert!(issues[0]
            .differing_fields
            .contains(&WorkerField::RunnerName));
    }
}
