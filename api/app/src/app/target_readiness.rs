//! Whether an execution target can run on each jobworkerp server: the workers, runners and
//! channels it needs, judged against what each server has. conductor judges it because it
//! reaches every server; a browser reaches only those with a browser URL. The judgment is
//! advisory and never blocks a firing.

mod expression;
mod fetch;
pub mod model;
mod named;
mod requirements;
mod settings;
mod sync;
mod workflow_deps;

pub use model::*;
pub use named::{
    NamedCheckRequest, NamedIssue, NamedReadinessReport, NamedServerReadiness, NamedSyncRequest,
    NamedSyncResult,
};

use crate::app::jobworkerp_server::JobworkerpServerAppImpl;
use crate::app::server_names;
use crate::app::server_operation::{
    failed_precondition, invalid_argument, json_or_text, locate, not_found, runtime_error,
    Connection, Located, OperableServer, WorkerInstanceInfo,
};
use anyhow::Result;
use async_trait::async_trait;
use fetch::{DefinitionFetcher, FetchLimits, MAX_DEFINITION_BYTES};
use futures::future::join_all;
use jobworkerp_client::client::wrapper::shape_args_for_workflow_runner;
use proto::jobworkerp_conductor::data::JobworkerpServerId;
use requirements::{
    difference_issues, evaluate, state_of, ChannelFacts, ChannelName, Need, Requirement,
    ServerFacts, WorkerFacts,
};
use serde_json::Value;
use shared::validation::{
    validate_args, validate_cron_scheduler_servers, MAX_CRON_SCHEDULER_SERVERS,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use workflow_deps::{
    analyze, choose_source_for, literal_source, source_rejected, Analysis, Source, SourceChoice,
    RUN_METHOD, WORKFLOW_RUNNER,
};

/// How long one server may take to answer each round of questions; a stopped host must not
/// hold the whole check, which a person waits for while editing.
const SERVER_LIMIT: Duration = Duration::from_secs(10);
/// How long reading the workflow definition (and the workflows it runs) may take.
const DEFINITION_LIMIT: Duration = Duration::from_secs(10);

#[async_trait]
pub trait TargetReadinessApp: Send + Sync + 'static {
    async fn check_readiness(&self, request: CheckRequest) -> Result<ReadinessReport>;
    /// One result per target server, in order. NOT_FOUND when the source lacks the worker.
    async fn sync_worker(&self, request: SyncRequest) -> Result<Vec<SyncResult>>;
    /// [`Self::check_readiness`] with servers named, for agents. NOT_FOUND for a name that is not
    /// registered; a disabled server is judged as one. Definitions are fetched from public
    /// addresses only: an agent is not trusted with the network conductor sits in.
    async fn check_readiness_by_name(
        &self,
        request: NamedCheckRequest,
    ) -> Result<NamedReadinessReport>;
    /// [`Self::sync_worker`] with servers named. NOT_FOUND for a name that is not registered.
    async fn sync_worker_by_name(&self, request: NamedSyncRequest) -> Result<Vec<NamedSyncResult>>;
}

pub struct TargetReadinessAppImpl {
    jobworkerp_server_app: Arc<JobworkerpServerAppImpl>,
    fetcher: DefinitionFetcher,
    /// Kept apart, cache included, so a definition fetched for an admin is not given to an agent.
    public_fetcher: DefinitionFetcher,
}

impl TargetReadinessAppImpl {
    pub fn new(jobworkerp_server_app: Arc<JobworkerpServerAppImpl>) -> Result<Self> {
        Ok(Self {
            jobworkerp_server_app,
            fetcher: DefinitionFetcher::new(FetchLimits::default())?,
            public_fetcher: DefinitionFetcher::public_only(FetchLimits::default())?,
        })
    }

    async fn locate(&self, id: JobworkerpServerId) -> Result<Located> {
        locate(&self.jobworkerp_server_app, id).await
    }
}

/// What one reachable server answered.
#[derive(Debug, Default)]
struct Probe {
    facts: ServerFacts,
    channels: Vec<ChannelStat>,
    active_instance_count: i32,
}

/// A server that answered, with its connection kept to ask about the definition's names.
struct Answered {
    connection: Connection,
    probe: Probe,
}

enum Reach {
    Deleted,
    Disabled,
    Unreachable(String),
    Answered(Box<Answered>),
}

impl Reach {
    fn answered(&self) -> Option<&Answered> {
        match self {
            Self::Answered(answered) => Some(answered),
            _ => None,
        }
    }

    fn worker(&self, name: &str) -> Option<&WorkerFacts> {
        self.answered()?.probe.facts.workers.get(name)?.as_ref()
    }
}

/// Every server asked, in order, with what it answered.
type Asked = Vec<(JobworkerpServerId, Reach)>;

fn reach_of(asked: &Asked, id: JobworkerpServerId) -> Option<&Reach> {
    asked.iter().find(|(i, _)| *i == id).map(|(_, reach)| reach)
}

fn with_message(
    server_id: JobworkerpServerId,
    outcome: SyncOutcome,
    message: impl Into<String>,
) -> SyncResult {
    SyncResult {
        server_id,
        outcome,
        issues: Vec::new(),
        message: Some(message.into()),
    }
}

/// Every interface's requests go through these shape checks. A target named twice would be
/// written to by two concurrent syncs that both find it lacking the worker.
fn check_sync_shape(request: &SyncRequest) -> Result<()> {
    if request.worker_name.trim().is_empty() {
        return Err(invalid_argument(
            "worker_name must not be empty".to_string(),
        ));
    }
    validate_cron_scheduler_servers(&request.target_server_ids).map_err(invalid_argument)?;
    if request
        .target_server_ids
        .contains(&request.source_server_id)
    {
        return Err(invalid_argument(
            "the source server cannot be a target".to_string(),
        ));
    }
    Ok(())
}

/// The servers are checked like a schedule's, and nothing may be large enough to make the check
/// slow or heavy.
fn check_request_shape(request: &CheckRequest) -> Result<()> {
    let empty = |field: &str| Err(invalid_argument(format!("{field} must not be empty")));
    match &request.target {
        CheckTarget::Worker { name, .. } if name.trim().is_empty() => return empty("worker_name"),
        CheckTarget::WorkflowUrl { url, .. } if url.trim().is_empty() => {
            return empty("workflow_url")
        }
        CheckTarget::InlineWorkflow { definition, .. } if definition.trim().is_empty() => {
            return empty("definition")
        }
        CheckTarget::InlineWorkflow { definition, .. }
            if definition.len() > MAX_DEFINITION_BYTES =>
        {
            return Err(invalid_argument(format!(
                "definition must be at most {MAX_DEFINITION_BYTES} bytes"
            )))
        }
        _ => {}
    }
    validate_cron_scheduler_servers(&request.server_ids).map_err(invalid_argument)?;
    if request.source_candidate_server_ids.len() > MAX_CRON_SCHEDULER_SERVERS {
        return Err(invalid_argument(format!(
            "at most {MAX_CRON_SCHEDULER_SERVERS} source candidate servers can be specified"
        )));
    }
    validate_args(&request.args).map_err(|e| invalid_argument(e.to_string()))
}

/// The servers to ask, once each and in order: judged ones, then the reference, then the
/// candidates only looked at for a missing worker.
fn servers_to_ask(request: &CheckRequest) -> Vec<JobworkerpServerId> {
    let mut seen = HashSet::new();
    request
        .server_ids
        .iter()
        .chain(request.reference_server_id.iter())
        .chain(request.source_candidate_server_ids.iter())
        .filter(|id| seen.insert(**id))
        .copied()
        .collect()
}

#[async_trait]
impl TargetReadinessApp for TargetReadinessAppImpl {
    async fn check_readiness(&self, request: CheckRequest) -> Result<ReadinessReport> {
        self.check(request, &self.fetcher).await
    }

    async fn sync_worker(&self, request: SyncRequest) -> Result<Vec<SyncResult>> {
        check_sync_shape(&request)?;
        let source_server = match self.locate(request.source_server_id).await? {
            Located::Server(server) => server,
            Located::Disabled => {
                return Err(failed_precondition(
                    "the source server is disabled".to_string(),
                ))
            }
            Located::Deleted => {
                return Err(not_found("the source server is not registered".to_string()))
            }
        };
        let source = within_limit(async {
            let connection = source_server.connect().await?;
            worker_facts(&connection, &request.worker_name).await
        })
        .await
        .map_err(runtime_error)?
        .ok_or_else(|| {
            not_found(format!(
                "the source server has no worker '{}'",
                request.worker_name
            ))
        })?;
        if source.runner_name.is_empty() {
            return Err(failed_precondition(
                "the runner of the source worker cannot be found".to_string(),
            ));
        }
        let results = if source.data.periodic_interval > 0 {
            // Registering it would start its periodic jobs on the target at once.
            request
                .target_server_ids
                .iter()
                .map(|id| {
                    with_message(*id, SyncOutcome::Refused, "periodic workers are not copied")
                })
                .collect()
        } else {
            join_all(
                request
                    .target_server_ids
                    .iter()
                    .map(|id| self.sync_one(*id, &source, &request)),
            )
            .await
        };
        for result in &results {
            tracing::info!(
                worker = %request.worker_name,
                source = request.source_server_id.value,
                target = result.server_id.value,
                outcome = ?result.outcome,
                "synced a worker from one jobworkerp server to another"
            );
        }
        Ok(results)
    }

    async fn check_readiness_by_name(
        &self,
        request: NamedCheckRequest,
    ) -> Result<NamedReadinessReport> {
        let target = request.target()?;
        let names = server_names::resolve(&self.jobworkerp_server_app, request.names()?).await?;
        let request = request.into_request(target, &names)?;
        let report = self.check(request, &self.public_fetcher).await?;
        Ok(names.report(report))
    }

    async fn sync_worker_by_name(&self, request: NamedSyncRequest) -> Result<Vec<NamedSyncResult>> {
        let names = server_names::resolve(&self.jobworkerp_server_app, request.names()?).await?;
        let results = self.sync_worker(request.into_request(&names)?).await?;
        Ok(names.sync_results(results))
    }
}

impl TargetReadinessAppImpl {
    async fn check(
        &self,
        request: CheckRequest,
        fetcher: &DefinitionFetcher,
    ) -> Result<ReadinessReport> {
        check_request_shape(&request)?;
        let target_worker = match &request.target {
            CheckTarget::Worker { name, .. } => Some(name.as_str()),
            _ => None,
        };

        // A workflow target's definition does not depend on the servers: read it meanwhile.
        let early_definition = match target_worker {
            None => Some(target_definition(&request, None)),
            Some(_) => None,
        };
        // Round 1: channels and the target worker.
        let round_one = join_all(servers_to_ask(&request).into_iter().map(|id| async move {
            let reach = match self.locate(id).await {
                Ok(Located::Deleted) => Reach::Deleted,
                Ok(Located::Disabled) => Reach::Disabled,
                Ok(Located::Server(server)) => {
                    match within_limit(probe_base(&server, target_worker)).await {
                        Ok((connection, probe)) => {
                            Reach::Answered(Box::new(Answered { connection, probe }))
                        }
                        Err(error) => Reach::Unreachable(error),
                    }
                }
                Err(e) => Reach::Unreachable(format!("{e:#}")),
            };
            (id, reach)
        }));
        let (mut asked, early_analysis): (Asked, Option<Analysis>) =
            tokio::join!(round_one, async {
                match early_definition {
                    Some(definition) => Some(analyze_target(definition, fetcher).await),
                    None => None,
                }
            });

        let reference = choose_reference(&request, &asked, target_worker);
        let reference_worker = reference
            .zip(target_worker)
            .and_then(|(id, name)| reach_of(&asked, id)?.worker(name).cloned());

        let mut requirements = target_requirements(&request.target);
        let mut analysis = match early_analysis {
            Some(analysis) => analysis,
            None => {
                analyze_target(
                    target_definition(&request, reference_worker.as_ref()),
                    fetcher,
                )
                .await
            }
        };
        requirements.append(&mut analysis.requirements);

        // Round 2: the workers and runners the definition uses.
        let workers: Vec<String> = unique(requirements.iter().filter_map(|r| match &r.need {
            Need::Worker(name) if Some(name.as_str()) != target_worker => Some(name.clone()),
            _ => None,
        }));
        let runners: Vec<String> = unique(requirements.iter().filter_map(|r| match &r.need {
            Need::Runner(name) => Some(name.clone()),
            _ => None,
        }));
        if !workers.is_empty() || !runners.is_empty() {
            let answers = join_all(asked.iter().map(|(_, reach)| {
                let (workers, runners) = (&workers, &runners);
                async move {
                    let answered = reach.answered()?;
                    Some(within_limit(probe_names(&answered.connection, workers, runners)).await)
                }
            }))
            .await;
            for ((_, reach), answer) in asked.iter_mut().zip(answers) {
                match (reach, answer) {
                    (Reach::Answered(answered), Some(Ok((w, r)))) => {
                        answered.probe.facts.workers.extend(w);
                        answered.probe.facts.runners.extend(r);
                    }
                    (reach @ Reach::Answered(_), Some(Err(e))) => *reach = Reach::Unreachable(e),
                    _ => {}
                }
            }
        }

        let judging = Judging {
            requirements: &requirements,
            target_worker,
            reference,
            reference_worker: reference_worker.as_ref(),
            asked: &asked,
            // Digests are keyed per response, so they cannot be compared across responses.
            digest_key: rand::random(),
        };
        let unrequested_reference = reference.filter(|id| !request.server_ids.contains(id));
        let servers = request
            .server_ids
            .iter()
            .map(|id| (*id, true))
            .chain(unrequested_reference.map(|id| (id, false)))
            .map(|(id, requested)| judging.judge(id, requested))
            .collect();

        Ok(ReadinessReport {
            servers,
            unresolved: analysis.unresolved,
            notices: analysis.notices,
            reference_server_id: reference,
        })
    }

    async fn sync_one(
        &self,
        target: JobworkerpServerId,
        source: &WorkerFacts,
        request: &SyncRequest,
    ) -> SyncResult {
        let server = match self.locate(target).await {
            Ok(Located::Server(server)) => server,
            Ok(Located::Disabled) => {
                return with_message(target, SyncOutcome::Refused, "the server is disabled")
            }
            Ok(Located::Deleted) => {
                return with_message(target, SyncOutcome::Refused, "the server is not registered")
            }
            Err(e) => return with_message(target, SyncOutcome::Failed, format!("{e:#}")),
        };
        let written = within_limit(async {
            let connection = server.connect().await?;
            let (runner, (active, all), existing) = tokio::try_join!(
                connection.find_runner_by_name(&source.runner_name),
                connection.active_and_all_instances(),
                worker_facts(&connection, &request.worker_name),
            )?;
            let decision = sync::decide(
                source,
                runner.as_ref().map(|(_, data)| data),
                &channel_facts(&active, &all),
                existing.as_ref(),
                request.accept_settings_schema_difference,
                request.allow_runner_change,
            );
            if let (sync::Decision::Write { .. }, Some((runner_id, _))) = (&decision, &runner) {
                let mut data = source.data.clone();
                data.runner_id = Some(*runner_id);
                connection.upsert_worker_data(&data).await?;
            }
            Ok(decision)
        })
        .await;
        match written {
            Ok(decision) => {
                let (outcome, issues) = decision.into_parts();
                SyncResult {
                    server_id: target,
                    outcome,
                    issues,
                    message: None,
                }
            }
            Err(error) => with_message(target, SyncOutcome::Failed, error),
        }
    }
}

/// The definition the target runs, if any, or why jobworkerp would refuse to run it.
type TargetDefinition = std::result::Result<Option<(Source, Option<Value>)>, TargetNotice>;

async fn analyze_target(definition: TargetDefinition, fetcher: &DefinitionFetcher) -> Analysis {
    match definition {
        Ok(Some(definition)) => read_definition(definition, fetcher).await,
        Ok(None) => Analysis::default(),
        Err(notice) => Analysis {
            notices: vec![notice],
            ..Default::default()
        },
    }
}

async fn read_definition(
    (source, input): (Source, Option<Value>),
    fetcher: &DefinitionFetcher,
) -> Analysis {
    tokio::time::timeout(DEFINITION_LIMIT, analyze(source, input, fetcher))
        .await
        .unwrap_or_else(|_| Analysis {
            notices: vec![TargetNotice {
                code: NoticeCode::DefinitionUnavailable,
                detail: Some("reading the definition took too long".to_string()),
            }],
            ..Default::default()
        })
}

fn unique(names: impl Iterator<Item = String>) -> Vec<String> {
    let mut seen = HashSet::new();
    names.filter(|n| seen.insert(n.clone())).collect()
}

/// One round of questions to a server, bounded by [`SERVER_LIMIT`]; the error says why.
async fn within_limit<T>(
    question: impl std::future::Future<Output = Result<T>>,
) -> std::result::Result<T, String> {
    match tokio::time::timeout(SERVER_LIMIT, question).await {
        Ok(Ok(answer)) => Ok(answer),
        Ok(Err(e)) => Err(format!("{e:#}")),
        Err(_) => Err(format!(
            "no answer within {} seconds",
            SERVER_LIMIT.as_secs()
        )),
    }
}

type NamedAnswers = (HashMap<String, Option<WorkerFacts>>, HashMap<String, bool>);

/// The reference is the requested one, else the first judged server that has the worker.
fn choose_reference(
    request: &CheckRequest,
    asked: &Asked,
    target_worker: Option<&str>,
) -> Option<JobworkerpServerId> {
    let worker = target_worker?;
    if let Some(id) = request.reference_server_id {
        return Some(id);
    }
    request
        .server_ids
        .iter()
        .copied()
        .find(|id| reach_of(asked, *id).is_some_and(|reach| reach.worker(worker).is_some()))
}

/// What the target itself needs, whatever its definition uses.
fn target_requirements(target: &CheckTarget) -> Vec<Requirement> {
    match target {
        CheckTarget::Worker { name, .. } => vec![Requirement::new(
            Need::Worker(name.clone()),
            IssueOrigin::Target,
            None,
        )],
        CheckTarget::WorkflowUrl { channel, .. } | CheckTarget::InlineWorkflow { channel, .. } => {
            vec![
                Requirement::new(
                    Need::Runner(WORKFLOW_RUNNER.to_string()),
                    IssueOrigin::Target,
                    None,
                ),
                Requirement::new(
                    Need::Channel(ChannelName::of(channel.as_deref())),
                    IssueOrigin::TargetChannel,
                    None,
                ),
            ]
        }
    }
}

/// How a rejection names the worker the conductor UI keeps for an inline definition.
const MANAGED_WORKER: &str = "the conductor UI's managed worker";

/// The definition the target runs, with its `$workflow.input`: a worker's only when it is a
/// WORKFLOW worker running its `run` method, as the reference server defines it.
fn target_definition(
    request: &CheckRequest,
    reference_worker: Option<&WorkerFacts>,
) -> TargetDefinition {
    let args = || request.args.as_deref().map(json_or_text);
    match &request.target {
        CheckTarget::Worker { name, using } => match reference_worker {
            Some(worker)
                if worker.runner_name == WORKFLOW_RUNNER
                    && using.as_deref().is_none_or(|method| method == RUN_METHOD) =>
            {
                workflow_worker_definition(
                    &format!("worker '{name}'"),
                    worker.settings_json.as_ref(),
                    args(),
                )
            }
            _ => Ok(None),
        },
        CheckTarget::WorkflowUrl { url, .. } => Ok(Some((Source::Url(url.clone()), args()))),
        // The conductor UI stores the definition as the settings of a WORKFLOW worker of its own,
        // without allowing the override, and runs that worker.
        CheckTarget::InlineWorkflow { definition, .. } => workflow_worker_definition(
            MANAGED_WORKER,
            Some(&serde_json::json!({ "workflowData": definition })),
            args(),
        ),
    }
}

/// A WORKFLOW worker runs the definition chosen by [`choose_source_for`] between its settings and
/// what the enqueue path makes of the args, which also gives its input. `whose` names the
/// worker in the notice of a rejection.
fn workflow_worker_definition(
    whose: &str,
    settings: Option<&Value>,
    args: Option<Value>,
) -> TargetDefinition {
    let shaped = args.and_then(|args| shape_args_for_workflow_runner(true, whose, args).ok());
    let Some(source) = (match choose_source_for(settings, shaped.as_ref()) {
        SourceChoice::Settings => settings.and_then(literal_source),
        SourceChoice::Arguments => shaped.as_ref().and_then(literal_source),
        SourceChoice::Rejected => return Err(source_rejected(whose)),
        SourceChoice::Missing => None,
    }) else {
        return Ok(None);
    };
    let input = shaped
        .as_ref()
        .and_then(|shaped| shaped.get("input"))
        .and_then(Value::as_str)
        .map(json_or_text);
    Ok(Some((source, input)))
}

async fn probe_base(
    server: &OperableServer,
    target_worker: Option<&str>,
) -> Result<(Connection, Probe)> {
    let connection = server.connect().await?;
    let ((active, all), worker) = tokio::try_join!(connection.active_and_all_instances(), async {
        match target_worker {
            Some(name) => worker_facts(&connection, name).await.map(Some),
            None => Ok(None),
        }
    })?;
    let mut probe = Probe {
        facts: ServerFacts {
            channels: channel_facts(&active, &all),
            ..Default::default()
        },
        channels: channel_stats(&active, &all),
        active_instance_count: active.len() as i32,
    };
    if let (Some(name), Some(worker)) = (target_worker, worker) {
        probe.facts.workers.insert(name.to_string(), worker);
    }
    Ok((connection, probe))
}

/// Looks the names up at once. Only the existence and the channel of these workers matter, so
/// their runners are not read. A name whose lookup fails is left out, so it is not judged on
/// this server, rather than taking the whole server for unreachable.
async fn probe_names(
    connection: &Connection,
    workers: &[String],
    runners: &[String],
) -> Result<NamedAnswers> {
    let (found_workers, found_runners) = tokio::join!(
        join_all(workers.iter().map(|name| async move {
            connection.find_worker(name).await.map(|found| {
                let facts = found.map(|(_, data)| WorkerFacts {
                    data,
                    runner_name: String::new(),
                    settings_schema: String::new(),
                    settings_json: None,
                });
                (name.clone(), facts)
            })
        })),
        join_all(runners.iter().map(|name| async move {
            connection
                .find_runner_by_name(name)
                .await
                .map(|runner| (name.clone(), runner.is_some()))
        })),
    );
    Ok((
        answered(found_workers).collect(),
        answered(found_runners).collect(),
    ))
}

/// The answers that came; failed lookups are logged and left out.
fn answered<T>(answers: Vec<Result<T>>) -> impl Iterator<Item = T> {
    answers.into_iter().filter_map(|answer| {
        answer
            .inspect_err(|e| tracing::debug!("readiness lookup failed: {e:#}"))
            .ok()
    })
}

async fn worker_facts(connection: &Connection, name: &str) -> Result<Option<WorkerFacts>> {
    let Some((_, data)) = connection.find_worker(name).await? else {
        return Ok(None);
    };
    let runner = match data.runner_id {
        Some(id) => connection.find_runner(id).await?,
        None => None,
    };
    let (runner_name, settings_schema, settings_json) = match &runner {
        Some(runner) => (
            runner.name.clone(),
            runner.runner_settings_proto.clone(),
            settings::decode_settings(runner, &data.runner_settings),
        ),
        None => (String::new(), String::new(), None),
    };
    Ok(Some(WorkerFacts {
        data,
        runner_name,
        settings_schema,
        settings_json,
    }))
}

fn instance_channels(instances: &[WorkerInstanceInfo]) -> HashSet<ChannelName> {
    instances
        .iter()
        .flat_map(|i| i.channels.iter())
        .map(|c| ChannelName::of(Some(&c.name)))
        .collect()
}

fn channel_facts(active: &[WorkerInstanceInfo], all: &[WorkerInstanceInfo]) -> ChannelFacts {
    let active_names = instance_channels(active);
    let inactive = instance_channels(all)
        .into_iter()
        .filter(|c| !active_names.contains(c))
        .collect();
    ChannelFacts {
        reported: !all.is_empty() || !active.is_empty(),
        active: active_names,
        inactive,
    }
}

fn channel_stats(active: &[WorkerInstanceInfo], all: &[WorkerInstanceInfo]) -> Vec<ChannelStat> {
    let mut stats: BTreeMap<ChannelName, (u32, i32)> = BTreeMap::new();
    for instance in active {
        for channel in &instance.channels {
            let entry = stats
                .entry(ChannelName::of(Some(&channel.name)))
                .or_default();
            entry.0 += channel.concurrency;
            entry.1 += 1;
        }
    }
    for channel in all.iter().flat_map(|i| i.channels.iter()) {
        stats
            .entry(ChannelName::of(Some(&channel.name)))
            .or_default();
    }
    stats
        .into_iter()
        .map(|(name, (concurrency, active_instances))| ChannelStat {
            is_default: name == ChannelName::Default,
            name: name.into_name().unwrap_or_default(),
            concurrency,
            active_instances,
        })
        .collect()
}

/// What every server is judged against.
struct Judging<'a> {
    requirements: &'a [Requirement],
    target_worker: Option<&'a str>,
    reference: Option<JobworkerpServerId>,
    reference_worker: Option<&'a WorkerFacts>,
    asked: &'a Asked,
    digest_key: [u8; 32],
}

impl Judging<'_> {
    fn judge(&self, id: JobworkerpServerId, requested: bool) -> ServerReadiness {
        let bare = |state, error| ServerReadiness {
            server_id: id,
            requested,
            state,
            issues: Vec::new(),
            channels: Vec::new(),
            active_instance_count: 0,
            worker: None,
            error,
        };
        let (reach, probe) = match reach_of(self.asked, id) {
            Some(reach @ Reach::Answered(answered)) => (reach, &answered.probe),
            Some(Reach::Deleted) | None => return bare(ReadinessState::Deleted, None),
            Some(Reach::Disabled) => return bare(ReadinessState::Disabled, None),
            Some(Reach::Unreachable(error)) => {
                return bare(ReadinessState::Unreachable, Some(error.clone()))
            }
        };
        let mut issues = evaluate(self.requirements, &probe.facts);
        let own_worker = self.target_worker.and_then(|name| reach.worker(name));
        let reference_worker = self.reference_worker.filter(|_| Some(id) != self.reference);
        if let (Some(reference), Some(own)) = (reference_worker, own_worker) {
            issues.extend(difference_issues(reference, own));
        }
        for issue in issues
            .iter_mut()
            .filter(|i| i.code == IssueCode::WorkerMissing)
        {
            issue.available_on = self
                .asked
                .iter()
                .filter(|(_, reach)| reach.worker(&issue.subject).is_some())
                .map(|(id, _)| *id)
                .collect();
        }
        ServerReadiness {
            server_id: id,
            requested,
            state: state_of(&issues),
            issues,
            channels: probe.channels.clone(),
            active_instance_count: probe.active_instance_count,
            worker: own_worker.map(|worker| settings::summary(worker, &self.digest_key)),
            error: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn workflow_worker(settings: Option<Value>) -> WorkerFacts {
        WorkerFacts {
            data: Default::default(),
            runner_name: WORKFLOW_RUNNER.to_string(),
            settings_schema: String::new(),
            settings_json: settings,
        }
    }

    fn definition_of(settings: Option<Value>, args: Value) -> TargetDefinition {
        workflow_worker_definition("worker 'w'", settings.as_ref(), Some(args))
    }

    fn with_args(target: CheckTarget, args: &str) -> CheckRequest {
        CheckRequest {
            args: Some(args.to_string()),
            ..check_request(target, [1])
        }
    }

    #[test]
    fn a_workflow_worker_runs_the_chosen_definition_with_the_input_the_args_give() {
        let text = |t: &str| Source::Text(t.to_string());
        let url = |u: &str| Source::Url(u.to_string());
        let in_settings = || Some(json!({"workflowData": "do: []"}));
        let replacing = || json!({"workflow_url": "https://x/w.yaml", "input": "{\"k\": 1}"});
        let cases = [
            // Free-form args are wrapped whole as the input.
            (in_settings(), json!({"k": 1}), text("do: []")),
            // An input alone keeps the settings definition.
            (
                in_settings(),
                json!({"input": "{\"k\": 1}"}),
                text("do: []"),
            ),
            // Without a settings definition the args' one runs.
            (None, replacing(), url("https://x/w.yaml")),
            (Some(json!({})), replacing(), url("https://x/w.yaml")),
            (
                Some(json!({"workflowContext": "{}"})),
                replacing(),
                url("https://x/w.yaml"),
            ),
        ];
        for (settings, args, source) in cases {
            assert_eq!(
                definition_of(settings.clone(), args.clone()),
                Ok(Some((source, Some(json!({"k": 1}))))),
                "{settings:?} {args}"
            );
        }
    }

    #[test]
    fn args_replacing_a_settings_definition_are_rejected_unless_allowed() {
        let args = json!({"workflowData": "do: [a]", "input": "{}"});
        for settings in [
            json!({"workflowUrl": "https://x/s.yaml"}),
            json!({"workflowUrl": "https://x/s.yaml", "allowWorkflowSourceOverride": false}),
        ] {
            let notice = definition_of(Some(settings), args.clone()).unwrap_err();
            assert_eq!(notice.code, NoticeCode::WorkflowSourceRejected);
            let detail = notice.detail.unwrap();
            assert!(detail.starts_with("worker 'w':"), "{detail}");
            assert!(
                detail.contains("allow_workflow_source_override"),
                "{detail}"
            );
        }
        for flag in [
            "allowWorkflowSourceOverride",
            "allow_workflow_source_override",
        ] {
            let settings = json!({"workflowUrl": "https://x/s.yaml", flag: true});
            assert_eq!(
                definition_of(Some(settings), args.clone()),
                Ok(Some((Source::Text("do: [a]".to_string()), Some(json!({})))))
            );
        }
    }

    #[test]
    fn a_worker_target_follows_the_rule_only_for_the_run_method() {
        let reference = workflow_worker(Some(json!({"workflowData": "do: []"})));
        let args = r#"{"workflow_data": "do: [a]", "name": "made"}"#;
        for using in [None, Some("run")] {
            let target = CheckTarget::Worker {
                name: "w".to_string(),
                using: using.map(str::to_string),
            };
            let notice = target_definition(&with_args(target, args), Some(&reference)).unwrap_err();
            assert_eq!(notice.code, NoticeCode::WorkflowSourceRejected, "{using:?}");
        }
        // `create` ignores the settings and makes a worker of the args' definition.
        let target = CheckTarget::Worker {
            name: "w".to_string(),
            using: Some("create".to_string()),
        };
        assert_eq!(
            target_definition(&with_args(target, args), Some(&reference)),
            Ok(None)
        );
    }

    #[test]
    fn an_inline_workflow_is_judged_as_the_managed_worker_that_runs_it() {
        let inline = || CheckTarget::InlineWorkflow {
            definition: "do: []".to_string(),
            channel: None,
        };
        let notice = target_definition(
            &with_args(
                inline(),
                r#"{"workflow_url": "https://x/a.yaml", "input": "{}"}"#,
            ),
            None,
        )
        .unwrap_err();
        assert_eq!(notice.code, NoticeCode::WorkflowSourceRejected);
        assert!(notice
            .detail
            .unwrap()
            .starts_with("the conductor UI's managed worker:"));
        // The managed worker reads WorkflowRunArgs' input, not the whole args.
        assert_eq!(
            target_definition(&with_args(inline(), r#"{"input": "{\"k\": 1}"}"#), None),
            Ok(Some((
                Source::Text("do: []".to_string()),
                Some(json!({"k": 1}))
            )))
        );
        assert_eq!(
            target_definition(&with_args(inline(), r#"{"k": 1}"#), None),
            Ok(Some((
                Source::Text("do: []".to_string()),
                Some(json!({"k": 1}))
            )))
        );
    }

    fn sync_request(source: i64, targets: &[i64]) -> SyncRequest {
        SyncRequest {
            worker_name: "w".to_string(),
            source_server_id: JobworkerpServerId { value: source },
            target_server_ids: ids(targets.iter().copied()),
            accept_settings_schema_difference: false,
            allow_runner_change: false,
        }
    }

    fn ids(values: impl IntoIterator<Item = i64>) -> Vec<JobworkerpServerId> {
        values
            .into_iter()
            .map(|value| JobworkerpServerId { value })
            .collect()
    }

    fn check_request(target: CheckTarget, servers: impl IntoIterator<Item = i64>) -> CheckRequest {
        CheckRequest {
            target,
            server_ids: ids(servers),
            reference_server_id: None,
            args: None,
            source_candidate_server_ids: Vec::new(),
        }
    }

    fn worker(name: &str) -> CheckTarget {
        CheckTarget::Worker {
            name: name.to_string(),
            using: None,
        }
    }

    fn refusal(result: Result<()>) -> String {
        let error = result.expect_err("the request must be refused");
        match error.downcast_ref::<infra::error::UiEventHandlerError>() {
            Some(infra::error::UiEventHandlerError::InvalidArgument(message)) => message.clone(),
            _ => panic!("not an invalid argument: {error:#}"),
        }
    }

    #[test]
    fn sync_targets_are_distinct_servers_other_than_the_source() {
        assert!(check_sync_shape(&sync_request(1, &[2, 3])).is_ok());
        for targets in [&[][..], &[2, 2], &[2, 1]] {
            refusal(check_sync_shape(&sync_request(1, targets)));
        }
    }

    #[test]
    fn a_sync_needs_a_worker_name() {
        let mut request = sync_request(1, &[2]);
        request.worker_name = " ".to_string();
        assert!(refusal(check_sync_shape(&request)).contains("worker_name"));
    }

    #[test]
    fn a_well_formed_check_passes() {
        let mut request = check_request(worker("w"), [1, 2]);
        request.reference_server_id = Some(JobworkerpServerId { value: 3 });
        request.source_candidate_server_ids = ids([1, 4]);
        request.args = Some("x".repeat(65536));
        assert!(check_request_shape(&request).is_ok());
        let inline = CheckTarget::InlineWorkflow {
            definition: "x".repeat(MAX_DEFINITION_BYTES),
            channel: None,
        };
        assert!(check_request_shape(&check_request(inline, [1])).is_ok());
    }

    #[test]
    fn the_server_list_is_checked_like_a_schedules() {
        refusal(check_request_shape(&check_request(worker("w"), [])));
        refusal(check_request_shape(&check_request(worker("w"), [1, 1])));
        assert!(check_request_shape(&check_request(worker("w"), 1..=32)).is_ok());
        refusal(check_request_shape(&check_request(worker("w"), 1..=33)));

        let mut request = check_request(worker("w"), [1]);
        request.source_candidate_server_ids = ids(1..=32);
        assert!(check_request_shape(&request).is_ok());
        request.source_candidate_server_ids = ids(1..=33);
        assert!(refusal(check_request_shape(&request)).contains("source candidate"));
    }

    #[test]
    fn an_empty_or_oversized_target_is_refused() {
        let empty_url = CheckTarget::WorkflowUrl {
            url: " ".to_string(),
            channel: None,
        };
        let oversized = CheckTarget::InlineWorkflow {
            definition: "x".repeat(MAX_DEFINITION_BYTES + 1),
            channel: None,
        };
        let empty_definition = CheckTarget::InlineWorkflow {
            definition: String::new(),
            channel: None,
        };
        for (target, field) in [
            (worker(" "), "worker_name"),
            (empty_url, "workflow_url"),
            (oversized, "definition"),
            (empty_definition, "definition"),
        ] {
            let message = refusal(check_request_shape(&check_request(target, [1])));
            assert!(message.contains(field), "{message}");
        }

        let mut request = check_request(worker("w"), [1]);
        request.args = Some("x".repeat(65537));
        refusal(check_request_shape(&request));
    }
}
