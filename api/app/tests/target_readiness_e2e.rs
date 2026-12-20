//! The readiness check against real jobworkerp all-in-one processes with different channels.
//!
//! Run with `TEST_JOBWORKERP_ALL_IN_ONE_BIN=<all-in-one 0.26.0 or later>`:
//! `cargo test -p app --test target_readiness_e2e -- --ignored --test-threads=1`

#[path = "../../../conductor-main/tests/support/jobworkerp_process.rs"]
mod jobworkerp_process;
#[path = "support/test_rdb.rs"]
mod test_rdb;

use app::app::jobworkerp_server::JobworkerpServerAppImpl;
use app::app::notification::ConfigChangeNotificationServiceImpl;
use app::app::target_readiness::{
    CheckRequest, CheckTarget, IssueCode, IssueOrigin, NamedCheckRequest, NamedSyncRequest,
    NoticeCode, ReadinessReport, ReadinessState, ServerReadiness, SyncOutcome, SyncRequest,
    SyncResult, TargetNotice, TargetReadinessApp, TargetReadinessAppImpl, WorkerField,
};
use infra::error::UiEventHandlerError;
use infra::infra::jobworkerp_server::rdb::{
    JobworkerpServerRepository, JobworkerpServerRepositoryImpl,
};
use infra::infra::IdGeneratorWrapper;
use jobworkerp_client::client::helper::UseJobworkerpClientHelper;
use jobworkerp_client::client::wrapper::JobworkerpClientWrapper;
use jobworkerp_client::jobworkerp::data::{ResponseType, WorkerData};
use jobworkerp_process::{all_in_one_binary, JobworkerpProcess};
use memory_utils::cache::stretto::{new_memory_cache, MemoryCacheConfig};
use proto::jobworkerp_conductor::data::{JobworkerpServerData, JobworkerpServerId};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use test_rdb::run;

/// Serves the default channel and `batch`.
const PLAIN: &[(&str, &str)] = &[
    ("WORKER_DEFAULT_CONCURRENCY", "2"),
    ("WORKER_CHANNELS", "batch"),
    ("WORKER_CHANNEL_CONCURRENCIES", "1"),
];
/// Also serves `second-only`.
const WIDER: &[(&str, &str)] = &[
    ("WORKER_DEFAULT_CONCURRENCY", "2"),
    ("WORKER_CHANNELS", "batch,second-only"),
    ("WORKER_CHANNEL_CONCURRENCIES", "1,1"),
];

struct Harness {
    app: TargetReadinessAppImpl,
    servers: JobworkerpServerRepositoryImpl,
    pool: &'static infra_utils::infra::rdb::RdbPool,
}

async fn setup() -> Harness {
    let pool = test_rdb::setup_pool().await;
    test_rdb::clean_test_tables(pool).await;
    let servers = JobworkerpServerRepositoryImpl::new(IdGeneratorWrapper::new(), pool);
    let notification = Arc::new(
        ConfigChangeNotificationServiceImpl::new_memory_default().expect("in-memory notification"),
    );
    let server_app = Arc::new(JobworkerpServerAppImpl::new(
        servers.clone(),
        new_memory_cache(&MemoryCacheConfig::default()),
        notification,
    ));
    Harness {
        app: TargetReadinessAppImpl::new(server_app).expect("readiness app"),
        servers,
        pool,
    }
}

impl Harness {
    async fn register(&self, name: &str, port: u16, enabled: bool) -> JobworkerpServerId {
        self.servers
            .create(
                self.pool,
                &JobworkerpServerData {
                    name: name.to_string(),
                    host: "127.0.0.1".to_string(),
                    port: port.to_string(),
                    ssl_enabled: false,
                    description: None,
                    enabled,
                    created_at: 0,
                    updated_at: 0,
                },
            )
            .await
            .expect("register server")
    }

    async fn check(&self, target: CheckTarget, servers: &[JobworkerpServerId]) -> ReadinessReport {
        self.check_request(CheckRequest {
            target,
            server_ids: servers.to_vec(),
            reference_server_id: None,
            args: None,
            source_candidate_server_ids: Vec::new(),
        })
        .await
    }

    async fn check_request(&self, request: CheckRequest) -> ReadinessReport {
        self.app
            .check_readiness(request)
            .await
            .expect("check readiness")
    }
}

/// A COMMAND worker on a server, whose jobs can be waited for.
async fn create_worker(process: &JobworkerpProcess, name: &str, channel: Option<&str>) {
    write_worker(
        process,
        "COMMAND",
        WorkerData {
            name: name.to_string(),
            description: "[jobworkerp-conductor-ui] managed".to_string(),
            channel: channel.map(str::to_string),
            response_type: ResponseType::Direct as i32,
            broadcast_results: true,
            store_failure: true,
            ..Default::default()
        },
    )
    .await;
}

async fn write_worker(process: &JobworkerpProcess, runner: &str, mut data: WorkerData) {
    let client = JobworkerpClientWrapper::new(process.url(), None)
        .await
        .expect("connect jobworkerp");
    let metadata = Arc::new(HashMap::new());
    let (runner_id, _) = client
        .find_runner_or_error(None, metadata.clone(), runner)
        .await
        .expect("runner");
    data.runner_id = Some(runner_id);
    client
        .upsert_worker(None, metadata, &data)
        .await
        .expect("write worker");
}

async fn read_worker(process: &JobworkerpProcess, name: &str) -> Option<WorkerData> {
    JobworkerpClientWrapper::new(process.url(), None)
        .await
        .expect("connect jobworkerp")
        .find_worker_by_name(None, Arc::new(HashMap::new()), name)
        .await
        .expect("find worker")
        .map(|(_, data)| data)
}

fn sync(name: &str, source: JobworkerpServerId, targets: &[JobworkerpServerId]) -> SyncRequest {
    SyncRequest {
        worker_name: name.to_string(),
        source_server_id: source,
        target_server_ids: targets.to_vec(),
        accept_settings_schema_difference: false,
        allow_runner_change: false,
    }
}

fn outcomes(results: &[SyncResult]) -> Vec<SyncOutcome> {
    results.iter().map(|r| r.outcome).collect()
}

fn worker(name: &str) -> CheckTarget {
    CheckTarget::Worker {
        name: name.to_string(),
        using: None,
    }
}

fn server(report: &ReadinessReport, id: JobworkerpServerId) -> &ServerReadiness {
    report
        .servers
        .iter()
        .find(|s| s.server_id == id)
        .unwrap_or_else(|| panic!("server {} in {report:#?}", id.value))
}

fn issue_codes(server: &ServerReadiness) -> Vec<(IssueCode, String, IssueOrigin)> {
    server
        .issues
        .iter()
        .map(|i| (i.code, i.subject.clone(), i.origin))
        .collect()
}

fn app_error(error: anyhow::Error) -> UiEventHandlerError {
    error
        .downcast::<UiEventHandlerError>()
        .expect("an error of the app")
}

fn named_check(servers: &[&str]) -> NamedCheckRequest {
    NamedCheckRequest {
        servers: servers.iter().map(|s| s.to_string()).collect(),
        worker: Some("w".to_string()),
        workflow_url: None,
        channel: None,
        arguments: None,
        reference_server: None,
        source_candidates: Vec::new(),
    }
}

fn named_sync(source: &str, target: &str) -> NamedSyncRequest {
    NamedSyncRequest {
        worker: "w".to_string(),
        source: source.to_string(),
        servers: vec![target.to_string()],
        accept_settings_schema_difference: false,
        allow_runner_change: false,
    }
}

/// Needs no jobworkerp: a disabled server is not asked, and names are resolved first.
#[test]
fn servers_are_named_and_a_disabled_one_is_reported_as_such() {
    run(async {
        let h = setup().await;
        let off_id = h.register("off", 1, false).await;

        let report = h
            .app
            .check_readiness_by_name(named_check(&["off"]))
            .await
            .expect("check by name");
        assert_eq!(report.servers.len(), 1);
        assert_eq!(report.servers[0].server, "off");
        assert_eq!(report.servers[0].server_id, off_id.value);
        assert_eq!(report.servers[0].state, ReadinessState::Disabled);

        let unknown = h
            .app
            .check_readiness_by_name(named_check(&["off", "nowhere"]))
            .await
            .expect_err("an unknown name");
        assert!(matches!(
            app_error(unknown),
            UiEventHandlerError::NotFound(message) if message == "server 'nowhere' is not registered"
        ));

        let unknown_target = h
            .app
            .sync_worker_by_name(named_sync("off", "nowhere"))
            .await
            .expect_err("an unknown target");
        assert!(matches!(
            app_error(unknown_target),
            UiEventHandlerError::NotFound(_)
        ));
        h.register("off-too", 2, false).await;
        let disabled_source = h
            .app
            .sync_worker_by_name(named_sync("off", "off-too"))
            .await
            .expect_err("a disabled source");
        assert!(matches!(
            app_error(disabled_source),
            UiEventHandlerError::FailedPrecondition(_)
        ));
    });
}

fn unavailable(notices: &[TargetNotice]) -> String {
    notices
        .iter()
        .find(|n| n.code == NoticeCode::DefinitionUnavailable)
        .and_then(|n| n.detail.clone())
        .unwrap_or_else(|| panic!("no unavailable notice in {notices:?}"))
}

/// Callers by name are agents, which are not trusted with the network conductor sits in.
#[test]
fn a_check_by_name_fetches_definitions_from_public_addresses_only() {
    run(async {
        let h = setup().await;
        let off_id = h.register("off", 1, false).await;
        // Nothing listens there: a fetch that is attempted fails to connect.
        let url = "http://127.0.0.1:1/wf.yaml";
        let by_id = h
            .check(
                CheckTarget::WorkflowUrl {
                    url: url.to_string(),
                    channel: None,
                },
                &[off_id],
            )
            .await;
        let attempted = unavailable(&by_id.notices);
        assert!(attempted.contains("cannot fetch"), "{attempted}");

        let by_name = h
            .app
            .check_readiness_by_name(NamedCheckRequest {
                worker: None,
                workflow_url: Some(url.to_string()),
                ..named_check(&["off"])
            })
            .await
            .expect("check by name");
        let refused = unavailable(&by_name.notices);
        assert!(
            refused.contains("only public addresses are fetched"),
            "{refused}"
        );
    });
}

#[test]
#[ignore = "needs TEST_JOBWORKERP_ALL_IN_ONE_BIN (jobworkerp all-in-one 0.26.0+)"]
fn a_worker_missing_on_one_server_names_the_servers_that_have_it() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn_with_env(&all_in_one_binary(), PLAIN);
        let b = JobworkerpProcess::spawn_with_env(&all_in_one_binary(), WIDER);
        let a_id = h.register("a", a.port(), true).await;
        let b_id = h.register("b", b.port(), true).await;
        create_worker(&b, "only-on-b", Some("second-only")).await;

        let report = h.check(worker("only-on-b"), &[a_id, b_id]).await;
        assert_eq!(report.reference_server_id, Some(b_id));
        let on_b = server(&report, b_id);
        assert_eq!(on_b.state, ReadinessState::Ready, "{on_b:#?}");
        assert!(on_b.worker.is_some());
        let on_a = server(&report, a_id);
        assert_eq!(on_a.state, ReadinessState::NotReady);
        assert_eq!(
            issue_codes(on_a),
            vec![(
                IssueCode::WorkerMissing,
                "only-on-b".to_string(),
                IssueOrigin::Target
            )]
        );
        assert_eq!(on_a.issues[0].available_on, vec![b_id]);

        // Moving from b to a: b is no longer judged but still offers its worker.
        let moving = h
            .check_request(CheckRequest {
                target: worker("only-on-b"),
                server_ids: vec![a_id],
                reference_server_id: None,
                args: None,
                source_candidate_server_ids: vec![b_id],
            })
            .await;
        assert_eq!(moving.servers.len(), 1);
        assert_eq!(server(&moving, a_id).issues[0].available_on, vec![b_id]);
    });
}

#[test]
#[ignore = "needs TEST_JOBWORKERP_ALL_IN_ONE_BIN (jobworkerp all-in-one 0.26.0+)"]
fn differing_workers_are_warned_and_equal_settings_share_a_digest() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn_with_env(&all_in_one_binary(), PLAIN);
        let b = JobworkerpProcess::spawn_with_env(&all_in_one_binary(), WIDER);
        let a_id = h.register("a", a.port(), true).await;
        let b_id = h.register("b", b.port(), true).await;
        create_worker(&a, "shared", None).await;
        create_worker(&b, "shared", Some("batch")).await;

        let report = h.check(worker("shared"), &[a_id, b_id]).await;
        let (on_a, on_b) = (server(&report, a_id), server(&report, b_id));
        assert_eq!(on_a.state, ReadinessState::Ready);
        assert_eq!(on_b.state, ReadinessState::HasWarnings);
        assert_eq!(on_b.issues[0].code, IssueCode::WorkerDiffers);
        assert_eq!(on_b.issues[0].differing_fields, vec![WorkerField::Channel]);
        let (wa, wb) = (on_a.worker.as_ref().unwrap(), on_b.worker.as_ref().unwrap());
        assert_eq!(wa.settings_digest, wb.settings_digest);
        assert_eq!(wa.runner_name, "COMMAND");
        assert_eq!(wb.channel.as_deref(), Some("batch"));

        // The reference need not be judged; it is reported after the judged servers.
        let report = h
            .check_request(CheckRequest {
                target: worker("shared"),
                server_ids: vec![b_id],
                reference_server_id: Some(a_id),
                args: None,
                source_candidate_server_ids: Vec::new(),
            })
            .await;
        assert_eq!(report.servers.len(), 2);
        assert!(report.servers[0].requested);
        assert_eq!(report.servers[1].server_id, a_id);
        assert!(!report.servers[1].requested);
        assert_eq!(report.servers[0].state, ReadinessState::HasWarnings);
    });
}

#[test]
#[ignore = "needs TEST_JOBWORKERP_ALL_IN_ONE_BIN (jobworkerp all-in-one 0.26.0+)"]
fn channels_of_the_target_and_of_the_definition_are_checked_per_server() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn_with_env(&all_in_one_binary(), PLAIN);
        let b = JobworkerpProcess::spawn_with_env(&all_in_one_binary(), WIDER);
        let a_id = h.register("a", a.port(), true).await;
        let b_id = h.register("b", b.port(), true).await;

        let report = h
            .check(
                CheckTarget::WorkflowUrl {
                    // Refused at once, so the definition is reported unavailable quickly.
                    url: "http://127.0.0.1:9/workflow.yaml".to_string(),
                    channel: Some("second-only".to_string()),
                },
                &[a_id, b_id],
            )
            .await;
        assert_eq!(server(&report, b_id).state, ReadinessState::Ready);
        assert_eq!(
            issue_codes(server(&report, a_id)),
            vec![(
                IssueCode::ChannelMissing,
                "second-only".to_string(),
                IssueOrigin::TargetChannel
            )]
        );
        assert_eq!(report.notices[0].code, NoticeCode::DefinitionUnavailable);
        let channels: Vec<&str> = server(&report, b_id)
            .channels
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(channels, vec!["", "batch", "second-only"]);
        assert!(server(&report, b_id).channels[0].is_default);

        let definition = r#"
do:
  - summarize:
      run:
        runner:
          name: COMMAND
          options: { channel: second-only }
          arguments: { command: echo }
  - missingRunner:
      run:
        runner: { name: NO_SUCH_RUNNER, arguments: {} }
"#;
        let report = h
            .check(
                CheckTarget::InlineWorkflow {
                    definition: definition.to_string(),
                    channel: Some("batch".to_string()),
                },
                &[a_id, b_id],
            )
            .await;
        let on_a = server(&report, a_id);
        assert!(on_a
            .issues
            .iter()
            .any(|i| i.code == IssueCode::ChannelMissing
                && i.subject == "second-only"
                && i.origin == IssueOrigin::WorkflowTask
                && i.task_path.as_deref() == Some("do[0].summarize")));
        for id in [a_id, b_id] {
            assert!(server(&report, id)
                .issues
                .iter()
                .any(|i| i.code == IssueCode::RunnerMissing
                    && i.subject == "NO_SUCH_RUNNER"
                    && i.task_path.as_deref() == Some("do[1].missingRunner")));
        }
        assert!(!server(&report, b_id)
            .issues
            .iter()
            .any(|i| i.code == IssueCode::ChannelMissing));
    });
}

#[test]
#[ignore = "needs TEST_JOBWORKERP_ALL_IN_ONE_BIN (jobworkerp all-in-one 0.26.0+)"]
fn servers_that_cannot_be_judged_say_why() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn_with_env(&all_in_one_binary(), PLAIN);
        let stopped = JobworkerpProcess::spawn_with_env(&all_in_one_binary(), PLAIN);
        let unregistered = JobworkerpProcess::spawn_with_env(
            &all_in_one_binary(),
            &[
                ("WORKER_DEFAULT_CONCURRENCY", "2"),
                ("WORKER_INSTANCE_ENABLED", "false"),
            ],
        );
        let a_id = h.register("a", a.port(), true).await;
        let stopped_id = h.register("stopped", stopped.port(), true).await;
        let unregistered_id = h.register("unregistered", unregistered.port(), true).await;
        let disabled_id = h.register("disabled", a.port(), false).await;
        let deleted_id = JobworkerpServerId { value: 424242 };
        stopped.signal("STOP");

        let started = Instant::now();
        let report = h
            .check(
                CheckTarget::WorkflowUrl {
                    url: "/srv/workflows/local.yaml".to_string(),
                    channel: Some("batch".to_string()),
                },
                &[a_id, stopped_id, unregistered_id, disabled_id, deleted_id],
            )
            .await;
        assert!(
            started.elapsed() < Duration::from_secs(25),
            "{:?}",
            started.elapsed()
        );
        stopped.signal("CONT");

        assert_eq!(server(&report, a_id).state, ReadinessState::Ready);
        let on_stopped = server(&report, stopped_id);
        assert_eq!(on_stopped.state, ReadinessState::Unreachable);
        assert!(on_stopped.error.is_some());
        let on_unregistered = server(&report, unregistered_id);
        assert_eq!(on_unregistered.state, ReadinessState::Ready);
        assert_eq!(
            issue_codes(on_unregistered),
            vec![(
                IssueCode::ChannelsUnreported,
                String::new(),
                IssueOrigin::TargetChannel
            )]
        );
        assert_eq!(server(&report, disabled_id).state, ReadinessState::Disabled);
        assert_eq!(server(&report, deleted_id).state, ReadinessState::Deleted);
        assert_eq!(report.notices[0].code, NoticeCode::LocalWorkflowPath);
    });
}

#[test]
#[ignore = "needs TEST_JOBWORKERP_ALL_IN_ONE_BIN (jobworkerp all-in-one 0.26.0+)"]
fn a_missing_worker_is_registered_from_another_server_and_runs() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn_with_env(&all_in_one_binary(), PLAIN);
        let b = JobworkerpProcess::spawn_with_env(&all_in_one_binary(), WIDER);
        let a_id = h.register("a", a.port(), true).await;
        let b_id = h.register("b", b.port(), true).await;
        create_worker(&b, "copied", Some("batch")).await;

        let results = h
            .app
            .sync_worker(sync("copied", b_id, &[a_id]))
            .await
            .unwrap();
        assert_eq!(
            outcomes(&results),
            vec![SyncOutcome::Created],
            "{results:#?}"
        );
        let (source, copy) = (
            read_worker(&b, "copied").await.unwrap(),
            read_worker(&a, "copied").await.unwrap(),
        );
        assert_eq!(copy.runner_settings, source.runner_settings);
        assert_eq!(copy.description, source.description);
        assert_eq!(copy.channel.as_deref(), Some("batch"));
        // The copy names a's own COMMAND runner, found by name.
        let a_runner = JobworkerpClientWrapper::new(a.url(), None)
            .await
            .unwrap()
            .find_runner_or_error(None, Arc::new(HashMap::new()), "COMMAND")
            .await
            .unwrap()
            .0;
        assert_eq!(copy.runner_id, Some(a_runner));

        let again = h
            .app
            .sync_worker(sync("copied", b_id, &[a_id]))
            .await
            .unwrap();
        assert_eq!(outcomes(&again), vec![SyncOutcome::Unchanged]);
        let report = h.check(worker("copied"), &[a_id, b_id]).await;
        assert_eq!(server(&report, a_id).state, ReadinessState::Ready);

        shared::workflow_executor::execute_worker_by_name(
            "copied",
            a.url(),
            Some(r#"{"command": "true"}"#),
            None,
        )
        .await
        .expect("the registered worker runs");

        let mut changed = read_worker(&b, "copied").await.unwrap();
        changed.store_success = true;
        write_worker(&b, "COMMAND", changed).await;
        let updated = h
            .app
            .sync_worker(sync("copied", b_id, &[a_id]))
            .await
            .unwrap();
        assert_eq!(outcomes(&updated), vec![SyncOutcome::Updated]);
        assert!(read_worker(&a, "copied").await.unwrap().store_success);
    });
}

#[test]
#[ignore = "needs TEST_JOBWORKERP_ALL_IN_ONE_BIN (jobworkerp all-in-one 0.26.0+)"]
fn workers_are_not_written_where_they_would_be_wrong() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn_with_env(&all_in_one_binary(), PLAIN);
        let b = JobworkerpProcess::spawn_with_env(&all_in_one_binary(), WIDER);
        let a_id = h.register("a", a.port(), true).await;
        let b_id = h.register("b", b.port(), true).await;
        let disabled_id = h.register("disabled", a.port(), false).await;

        // A channel a does not serve.
        create_worker(&b, "on-second", Some("second-only")).await;
        let results = h
            .app
            .sync_worker(sync("on-second", b_id, &[a_id, disabled_id]))
            .await
            .unwrap();
        assert_eq!(
            outcomes(&results),
            vec![SyncOutcome::Refused, SyncOutcome::Refused]
        );
        assert_eq!(results[0].issues[0].code, IssueCode::ChannelMissing);
        assert!(results[1].message.is_some());
        assert!(read_worker(&a, "on-second").await.is_none());

        // An unrelated worker of the same name on another runner.
        create_worker(&b, "clash", None).await;
        write_worker(
            &a,
            "HTTP_REQUEST",
            WorkerData {
                name: "clash".to_string(),
                store_failure: true,
                ..Default::default()
            },
        )
        .await;
        let refused = h
            .app
            .sync_worker(sync("clash", b_id, &[a_id]))
            .await
            .unwrap();
        assert_eq!(outcomes(&refused), vec![SyncOutcome::Refused]);
        assert_eq!(refused[0].issues[0].code, IssueCode::WorkerDiffers);
        let mut allowed = sync("clash", b_id, &[a_id]);
        allowed.allow_runner_change = true;
        let written = h.app.sync_worker(allowed).await.unwrap();
        assert_eq!(outcomes(&written), vec![SyncOutcome::Updated]);

        // A periodic worker would start running on the target at once.
        write_worker(
            &b,
            "COMMAND",
            WorkerData {
                name: "periodic".to_string(),
                periodic_interval: 3_600_000,
                store_failure: true,
                ..Default::default()
            },
        )
        .await;
        let periodic = h
            .app
            .sync_worker(sync("periodic", b_id, &[a_id]))
            .await
            .unwrap();
        assert_eq!(outcomes(&periodic), vec![SyncOutcome::Refused]);
        assert!(read_worker(&a, "periodic").await.is_none());

        // A worker the source does not have.
        let error = h
            .app
            .sync_worker(sync("nowhere", b_id, &[a_id]))
            .await
            .unwrap_err();
        assert!(matches!(app_error(error), UiEventHandlerError::NotFound(_)));
    });
}

/// A WORKFLOW worker holding `definition` in its settings, encoded by the server's own settings
/// schema, which has `allow_workflow_source_override` from jobworkerp 0.29.0.
async fn write_workflow_worker(
    process: &JobworkerpProcess,
    name: &str,
    definition: &str,
    allow_override: bool,
) {
    JobworkerpClientWrapper::new(process.url(), None)
        .await
        .expect("connect jobworkerp")
        .register_worker(
            None,
            Arc::new(HashMap::new()),
            "WORKFLOW",
            WorkerData {
                name: name.to_string(),
                response_type: ResponseType::Direct as i32,
                ..Default::default()
            },
            Some(&serde_json::json!({
                "workflowData": definition,
                "allowWorkflowSourceOverride": allow_override,
            })),
        )
        .await
        .expect("register workflow worker");
}

fn missing_workers(server: &ServerReadiness) -> Vec<String> {
    issue_codes(server)
        .into_iter()
        .filter(|(code, _, _)| *code == IssueCode::WorkerMissing)
        .map(|(_, name, _)| name)
        .collect()
}

#[test]
#[ignore = "needs TEST_JOBWORKERP_ALL_IN_ONE_BIN (jobworkerp all-in-one 0.29.0+)"]
fn args_replacing_a_workflow_fixed_in_settings_are_reported_unless_allowed() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn_with_env(&all_in_one_binary(), PLAIN);
        let a_id = h.register("a", a.port(), true).await;
        let settings_definition =
            "do: [ { s: { run: { worker: { name: from-settings, arguments: {} } } } } ]";
        for (name, allow) in [("fixed", false), ("replaceable", true)] {
            write_workflow_worker(&a, name, settings_definition, allow).await;
        }
        let args = serde_json::json!({
            "workflow_data": "do: [ { a: { run: { worker: { name: from-args, arguments: {} } } } } ]",
            "input": "{}",
        })
        .to_string();
        let check = |name: &str| CheckRequest {
            target: worker(name),
            server_ids: vec![a_id],
            reference_server_id: None,
            args: Some(args.clone()),
            source_candidate_server_ids: Vec::new(),
        };

        // jobworkerp fails the job before reading either definition.
        let fixed = h.check_request(check("fixed")).await;
        let rejected: Vec<&TargetNotice> = fixed
            .notices
            .iter()
            .filter(|n| n.code == NoticeCode::WorkflowSourceRejected)
            .collect();
        assert_eq!(rejected.len(), 1, "{:?}", fixed.notices);
        assert!(rejected[0]
            .detail
            .as_deref()
            .is_some_and(|d| d.starts_with("worker 'fixed':")));
        assert!(missing_workers(server(&fixed, a_id)).is_empty());

        // With the flag the args' definition runs, so the worker it uses is required.
        let replaceable = h.check_request(check("replaceable")).await;
        assert!(
            !replaceable
                .notices
                .iter()
                .any(|n| n.code == NoticeCode::WorkflowSourceRejected),
            "{:?}",
            replaceable.notices
        );
        assert_eq!(
            missing_workers(server(&replaceable, a_id)),
            vec!["from-args".to_string()]
        );
    });
}
