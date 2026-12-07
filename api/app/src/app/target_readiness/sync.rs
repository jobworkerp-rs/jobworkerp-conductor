//! Registering a worker on servers that lack it, or aligning theirs, with one server's
//! definition. The definition is copied as it is (runner settings bytes and description
//! included), with the runner id replaced by the target server's id for the same runner name.

use super::model::{IssueCode, IssueOrigin, ReadinessIssue, SyncOutcome, WorkerField};
use super::requirements::{compare_workers, ChannelFacts, WorkerFacts};
use jobworkerp_client::jobworkerp::data::RunnerData;

#[derive(Debug, PartialEq)]
pub(super) enum Decision {
    Write { creates: bool },
    Unchanged,
    Refuse(ReadinessIssue),
    Fail(ReadinessIssue),
}

impl Decision {
    /// The outcome with the issue that explains a refusal or a failure.
    pub(super) fn into_parts(self) -> (SyncOutcome, Vec<ReadinessIssue>) {
        let outcome = self.outcome();
        match self {
            Self::Refuse(issue) | Self::Fail(issue) => (outcome, vec![issue]),
            _ => (outcome, Vec::new()),
        }
    }

    pub(super) fn outcome(&self) -> SyncOutcome {
        match self {
            Self::Write { creates: true } => SyncOutcome::Created,
            Self::Write { creates: false } => SyncOutcome::Updated,
            Self::Unchanged => SyncOutcome::Unchanged,
            Self::Refuse(_) => SyncOutcome::Refused,
            Self::Fail(_) => SyncOutcome::Failed,
        }
    }
}

/// What to do on one target server, checked in the order a person would fix the causes.
pub(super) fn decide(
    source: &WorkerFacts,
    runner: Option<&RunnerData>,
    channels: &ChannelFacts,
    existing: Option<&WorkerFacts>,
    accept_settings_schema_difference: bool,
    allow_runner_change: bool,
) -> Decision {
    let Some(runner) = runner else {
        return Decision::Fail(ReadinessIssue::new(
            IssueCode::RunnerMissing,
            source.runner_name.clone(),
            IssueOrigin::Target,
        ));
    };
    // jobworkerp refuses a worker on a channel it does not serve; say so before writing.
    let channel = source.channel();
    if channels.reported
        && !channels.active.contains(&channel)
        && !channels.inactive.contains(&channel)
    {
        return Decision::Refuse(ReadinessIssue::new(
            IssueCode::ChannelMissing,
            channel.label(),
            IssueOrigin::WorkerChannel,
        ));
    }
    if let Some(existing) = existing {
        // A worker of the same name on another runner is likely unrelated; keep it unless told.
        if existing.runner_name != source.runner_name && !allow_runner_change {
            let mut issue = ReadinessIssue::new(
                IssueCode::WorkerDiffers,
                existing.data.name.clone(),
                IssueOrigin::Target,
            );
            issue.differing_fields = vec![WorkerField::RunnerName];
            return Decision::Refuse(issue);
        }
    }
    if runner.runner_settings_proto != source.settings_schema && !accept_settings_schema_difference
    {
        return Decision::Refuse(ReadinessIssue::new(
            IssueCode::RunnerSettingsSchemaDiffers,
            source.runner_name.clone(),
            IssueOrigin::Target,
        ));
    }
    match existing {
        // The description marks the workers the conductor UI manages, so it must match too.
        Some(existing)
            if compare_workers(source, existing).is_empty()
                && existing.data.description == source.data.description =>
        {
            Decision::Unchanged
        }
        Some(_) => Decision::Write { creates: false },
        None => Decision::Write { creates: true },
    }
}

#[cfg(test)]
mod tests {
    use super::super::requirements::ChannelName;
    use super::*;
    use jobworkerp_client::jobworkerp::data::{RunnerId, WorkerData};
    use serde_json::json;

    fn facts(channel: Option<&str>) -> WorkerFacts {
        WorkerFacts {
            data: WorkerData {
                name: "w".to_string(),
                description: "managed".to_string(),
                runner_id: Some(RunnerId { value: 1 }),
                runner_settings: vec![1],
                channel: channel.map(str::to_string),
                ..Default::default()
            },
            runner_name: "COMMAND".to_string(),
            settings_schema: "message S {}".to_string(),
            settings_json: Some(json!({})),
        }
    }

    fn runner(schema: &str) -> RunnerData {
        RunnerData {
            name: "COMMAND".to_string(),
            runner_settings_proto: schema.to_string(),
            ..Default::default()
        }
    }

    fn serving(names: &[&str]) -> ChannelFacts {
        ChannelFacts {
            reported: true,
            active: names.iter().map(|n| ChannelName::of(Some(n))).collect(),
            inactive: Default::default(),
        }
    }

    fn code(decision: &Decision) -> Option<IssueCode> {
        match decision {
            Decision::Refuse(issue) | Decision::Fail(issue) => Some(issue.code),
            _ => None,
        }
    }

    #[test]
    fn a_missing_worker_is_created_and_an_equal_one_left_alone() {
        let source = facts(Some("llm"));
        let channels = serving(&["", "llm"]);
        let runner = runner("message S {}");
        assert_eq!(
            decide(&source, Some(&runner), &channels, None, false, false),
            Decision::Write { creates: true }
        );
        let mut same = facts(Some("llm"));
        same.data.runner_id = Some(RunnerId { value: 7 });
        assert_eq!(
            decide(&source, Some(&runner), &channels, Some(&same), false, false),
            Decision::Unchanged
        );
        let mut other_description = same.clone();
        other_description.data.description = "by hand".to_string();
        assert_eq!(
            decide(
                &source,
                Some(&runner),
                &channels,
                Some(&other_description),
                false,
                false
            ),
            Decision::Write { creates: false }
        );
    }

    #[test]
    fn causes_are_reported_in_the_order_they_are_fixed() {
        let source = facts(Some("llm"));
        let runner_ok = runner("message S {}");
        let other_schema = runner("message S { string x = 1; }");
        let no_llm = serving(&[""]);
        assert_eq!(
            code(&decide(&source, None, &no_llm, None, false, false)),
            Some(IssueCode::RunnerMissing)
        );
        assert_eq!(
            decide(&source, None, &no_llm, None, false, false).outcome(),
            SyncOutcome::Failed
        );
        assert_eq!(
            code(&decide(
                &source,
                Some(&other_schema),
                &no_llm,
                None,
                false,
                false
            )),
            Some(IssueCode::ChannelMissing)
        );
        let channels = serving(&["llm"]);
        let mut unrelated = facts(Some("llm"));
        unrelated.runner_name = "HTTP_REQUEST".to_string();
        let refused = decide(
            &source,
            Some(&other_schema),
            &channels,
            Some(&unrelated),
            false,
            false,
        );
        assert_eq!(code(&refused), Some(IssueCode::WorkerDiffers));
        assert_eq!(refused.outcome(), SyncOutcome::Refused);
        assert_eq!(
            code(&decide(
                &source,
                Some(&other_schema),
                &channels,
                Some(&unrelated),
                false,
                true
            )),
            Some(IssueCode::RunnerSettingsSchemaDiffers)
        );
        assert_eq!(
            decide(
                &source,
                Some(&other_schema),
                &channels,
                Some(&unrelated),
                true,
                true
            ),
            Decision::Write { creates: false }
        );
        assert_eq!(
            decide(&source, Some(&runner_ok), &channels, None, false, false),
            Decision::Write { creates: true }
        );
    }

    #[test]
    fn channels_are_not_judged_when_the_server_reports_none() {
        let source = facts(Some("llm"));
        assert_eq!(
            decide(
                &source,
                Some(&runner("message S {}")),
                &ChannelFacts::default(),
                None,
                false,
                false
            ),
            Decision::Write { creates: true }
        );
    }
}
