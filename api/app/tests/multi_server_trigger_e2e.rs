//! Enqueueing to several jobworkerp servers: the time limit on an enqueue to a host that hangs,
//! and manual triggers / re-executions of a scheduler that runs on several servers.
//!
//! The tests start jobworkerp all-in-one processes, so they are ignored by default. Run with
//! `TEST_JOBWORKERP_ALL_IN_ONE_BIN=<all-in-one> cargo test -p app --test multi_server_trigger_e2e
//! -- --ignored --test-threads=1`.

#[path = "../../../conductor-main/tests/support/jobworkerp_process.rs"]
mod jobworkerp_process;
#[path = "support/test_rdb.rs"]
#[allow(dead_code)]
mod test_rdb;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use app::app::cron_scheduler::{CronSchedulerApp, CronSchedulerAppImpl};
use app::app::execution_status::{ExecutionStatusApp, ExecutionStatusAppImpl, TriggerResult};
use app::app::jobworkerp_server::{JobworkerpServerApp, JobworkerpServerAppImpl};
use app::app::notification::ConfigChangeNotificationServiceImpl;
use app::app::source_resolver::CronSourceResolver;
use infra::error::UiEventHandlerError;
use infra::infra::cron_scheduler::rdb::CronSchedulerRepositoryImpl;
use infra::infra::execution_ref::rdb::ExecutionRefRepositoryImpl;
use infra::infra::jobworkerp_server::rdb::JobworkerpServerRepositoryImpl;
use infra::infra::IdGeneratorWrapper;
use jobworkerp_client::client::helper::UseJobworkerpClientHelper;
use jobworkerp_client::client::wrapper::JobworkerpClientWrapper;
use jobworkerp_process::{all_in_one_binary, JobworkerpProcess};
use memory_utils::cache::stretto::{new_memory_cache, MemoryCacheConfig};
use proto::jobworkerp_conductor::data::{
    cron_scheduler_data, CronSchedulerData, CronSchedulerId, ExecutionSourceType,
    JobworkerpServerData, JobworkerpServerId, ResolvedExecutionStatus, WorkerExecution,
};
use shared::{ExecutionPlan, ResolvedTarget};
use test_rdb::{clean_test_tables, run, setup_pool};

/// The limit on connecting to a server and getting an enqueue answered.
const LIMIT: Duration = Duration::from_secs(5);

fn worker_plan(endpoint: &str) -> ExecutionPlan {
    ExecutionPlan {
        endpoint: endpoint.to_string(),
        target: ResolvedTarget::Worker {
            worker_name: "missing-worker".to_string(),
            using: None,
        },
        args: None,
        job_timeout_sec: None,
    }
}

#[test]
#[ignore = "needs TEST_JOBWORKERP_ALL_IN_ONE_BIN"]
fn an_enqueue_to_a_hung_server_gives_up_at_the_limit() {
    let jobworkerp = JobworkerpProcess::spawn(&all_in_one_binary());
    // The port stays open but nothing answers, like a host that hangs.
    jobworkerp.signal("STOP");
    let runtime = tokio::runtime::Runtime::new().unwrap();

    let started = Instant::now();
    let result = runtime.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(30),
            shared::enqueue_by_target(&worker_plan(jobworkerp.url())),
        )
        .await
    });
    let elapsed = started.elapsed();
    jobworkerp.signal("CONT");

    let error = match result {
        Ok(Err(error)) => error,
        Ok(Ok(_)) => panic!("a hung server cannot accept the enqueue"),
        Err(_) => panic!("the enqueue did not give up by itself"),
    };
    assert!(
        elapsed >= LIMIT - Duration::from_millis(500) && elapsed < LIMIT * 2,
        "gave up after {elapsed:?}"
    );
    assert!(format!("{error:#}").contains("5 seconds"), "{error:#}");
}

/// The COMMAND runner's worker, named after the runner.
const WORKER: &str = "COMMAND";

struct Harness {
    app: ExecutionStatusAppImpl,
    servers: JobworkerpServerAppImpl,
    schedulers: Arc<CronSchedulerAppImpl>,
}

async fn harness() -> Harness {
    let pool = setup_pool().await;
    clean_test_tables(pool).await;
    let mc = MemoryCacheConfig::default();
    let notification = Arc::new(
        ConfigChangeNotificationServiceImpl::new_memory_default().expect("in-memory notification"),
    );
    let server_repo = JobworkerpServerRepositoryImpl::new(IdGeneratorWrapper::new(), pool);
    let schedulers = Arc::new(CronSchedulerAppImpl::new(
        CronSchedulerRepositoryImpl::new(IdGeneratorWrapper::new(), pool),
        new_memory_cache(&mc),
        notification.clone(),
    ));
    let servers =
        JobworkerpServerAppImpl::new(server_repo.clone(), new_memory_cache(&mc), notification);
    let resolver = Arc::new(CronSourceResolver::new(
        schedulers.clone(),
        server_repo.clone(),
    ));
    Harness {
        app: ExecutionStatusAppImpl::new(
            ExecutionRefRepositoryImpl::new(IdGeneratorWrapper::new(), pool),
            server_repo,
            resolver,
        ),
        servers,
        schedulers,
    }
}

impl Harness {
    /// Registers `jobworkerp` with a COMMAND worker on it.
    async fn server(&self, name: &str, jobworkerp: &JobworkerpProcess) -> JobworkerpServerId {
        JobworkerpClientWrapper::new(jobworkerp.url(), None)
            .await
            .expect("connect to jobworkerp")
            .create_worker_from_runner(None, Arc::new(HashMap::new()), WORKER, vec![], None)
            .await
            .expect("create the COMMAND worker");
        self.servers
            .create_jobworkerp_server(&JobworkerpServerData {
                name: name.to_string(),
                host: "127.0.0.1".to_string(),
                port: jobworkerp.port().to_string(),
                enabled: true,
                ..Default::default()
            })
            .await
            .expect("register the server")
    }

    async fn scheduler(&self, servers: &[JobworkerpServerId]) -> CronSchedulerId {
        self.schedulers
            .create_cron_scheduler(&CronSchedulerData {
                name: "manual".to_string(),
                jobworkerp_server_ids: servers.to_vec(),
                // Never fires on its own during the test.
                crontab: "0 0 0 1 1 *".to_string(),
                enabled: true,
                args: Some(r#"{"command": "sh", "args": ["-c", "touch triggered"]}"#.to_string()),
                execution_target: Some(cron_scheduler_data::ExecutionTarget::Worker(
                    WorkerExecution {
                        worker_name: WORKER.to_string(),
                        r#using: None,
                    },
                )),
                ..Default::default()
            })
            .await
            .expect("create the scheduler")
    }

    async fn set_servers(&self, id: &CronSchedulerId, servers: &[JobworkerpServerId]) {
        let mut data = self
            .schedulers
            .find_cron_scheduler(id, None)
            .await
            .unwrap()
            .and_then(|found| found.data)
            .unwrap();
        data.jobworkerp_server_id = None;
        data.jobworkerp_server_ids = servers.to_vec();
        assert!(self
            .schedulers
            .update_cron_scheduler(id, &Some(data))
            .await
            .unwrap());
    }

    async fn trigger(
        &self,
        scheduler: &CronSchedulerId,
        server: Option<JobworkerpServerId>,
    ) -> anyhow::Result<Vec<TriggerResult>> {
        self.app
            .trigger_execution(
                ExecutionSourceType::CronScheduler,
                scheduler.value,
                None,
                server,
            )
            .await
    }
}

fn servers_of(results: &[TriggerResult]) -> Vec<JobworkerpServerId> {
    results.iter().map(|r| r.jobworkerp_server_id).collect()
}

fn resolved(result: &TriggerResult) -> ResolvedExecutionStatus {
    ResolvedExecutionStatus::try_from(result.outcome.status.resolved_status).unwrap()
}

fn triggered_at(result: &TriggerResult) -> i64 {
    result
        .outcome
        .status
        .execution_ref
        .as_ref()
        .expect("the created ref")
        .triggered_at
}

fn error_kind(error: &anyhow::Error) -> &'static str {
    match error.downcast_ref::<UiEventHandlerError>() {
        Some(UiEventHandlerError::InvalidArgument(_)) => "InvalidArgument",
        Some(UiEventHandlerError::FailedPrecondition(_)) => "FailedPrecondition",
        Some(UiEventHandlerError::NotFound(_)) => "NotFound",
        _ => "other",
    }
}

/// Waits until `file` exists in the workspace of `jobworkerp`.
fn wait_for_file(jobworkerp: &JobworkerpProcess, file: &str) {
    let path = jobworkerp.workspace().join(file);
    let found =
        jobworkerp_process::poll_until(Duration::from_secs(30), || path.exists().then_some(()));
    assert!(found.is_some(), "{} was not created", path.display());
}

#[test]
#[ignore = "needs TEST_JOBWORKERP_ALL_IN_ONE_BIN"]
fn a_manual_trigger_runs_on_every_enabled_server_or_the_one_named() {
    let a = JobworkerpProcess::spawn(&all_in_one_binary());
    let b = JobworkerpProcess::spawn(&all_in_one_binary());
    run(async {
        let h = harness().await;
        let (server_a, server_b) = (h.server("a", &a).await, h.server("b", &b).await);
        let scheduler = h.scheduler(&[server_b, server_a]).await;

        let results = h.trigger(&scheduler, None).await.unwrap();
        assert_eq!(servers_of(&results), [server_b, server_a]);
        assert_eq!(triggered_at(&results[0]), triggered_at(&results[1]));
        assert!(results.iter().all(|r| r.outcome.execution_ref_id.is_some()));
        wait_for_file(&a, "triggered");
        wait_for_file(&b, "triggered");

        std::fs::remove_file(a.workspace().join("triggered")).unwrap();
        let only_a = h.trigger(&scheduler, Some(server_a)).await.unwrap();
        assert_eq!(servers_of(&only_a), [server_a]);
        wait_for_file(&a, "triggered");

        // A deleted server in the list is left out; the rest still runs.
        let gone = h
            .servers
            .create_jobworkerp_server(&JobworkerpServerData {
                name: "gone".to_string(),
                host: "127.0.0.1".to_string(),
                port: "1".to_string(),
                enabled: true,
                ..Default::default()
            })
            .await
            .unwrap();
        h.set_servers(&scheduler, &[gone, server_a]).await;
        assert!(h.servers.delete_jobworkerp_server(&gone).await.unwrap());
        let results = h.trigger(&scheduler, None).await.unwrap();
        assert_eq!(servers_of(&results), [server_a]);
        let error = h.trigger(&scheduler, Some(gone)).await.unwrap_err();
        assert_eq!(error_kind(&error), "FailedPrecondition", "{error:#}");
        let error = h.trigger(&scheduler, Some(server_b)).await.unwrap_err();
        assert_eq!(error_kind(&error), "InvalidArgument", "{error:#}");
    });
}

#[test]
#[ignore = "needs TEST_JOBWORKERP_ALL_IN_ONE_BIN"]
fn a_hung_server_does_not_hold_back_a_manual_trigger() {
    let a = JobworkerpProcess::spawn(&all_in_one_binary());
    let b = JobworkerpProcess::spawn(&all_in_one_binary());
    run(async {
        let h = harness().await;
        let (server_a, server_b) = (h.server("a", &a).await, h.server("b", &b).await);
        let scheduler = h.scheduler(&[server_a, server_b]).await;
        b.signal("STOP");

        let started = Instant::now();
        let results = h.trigger(&scheduler, None).await.unwrap();
        let elapsed = started.elapsed();
        b.signal("CONT");

        assert!(elapsed < LIMIT * 2, "answered after {elapsed:?}");
        assert_eq!(servers_of(&results), [server_a, server_b]);
        assert_ne!(
            resolved(&results[0]),
            ResolvedExecutionStatus::EnqueueFailed
        );
        assert_eq!(
            resolved(&results[1]),
            ResolvedExecutionStatus::EnqueueFailed
        );
        wait_for_file(&a, "triggered");
    });
}

#[test]
#[ignore = "needs TEST_JOBWORKERP_ALL_IN_ONE_BIN"]
fn a_re_execution_runs_on_the_original_server_only() {
    let a = JobworkerpProcess::spawn(&all_in_one_binary());
    let b = JobworkerpProcess::spawn(&all_in_one_binary());
    run(async {
        let h = harness().await;
        let (server_a, server_b) = (h.server("a", &a).await, h.server("b", &b).await);
        let scheduler = h.scheduler(&[server_a, server_b]).await;
        let results = h.trigger(&scheduler, None).await.unwrap();
        let on_b = results[1].outcome.execution_ref_id.unwrap();
        wait_for_file(&a, "triggered");
        wait_for_file(&b, "triggered");
        std::fs::remove_file(a.workspace().join("triggered")).unwrap();
        std::fs::remove_file(b.workspace().join("triggered")).unwrap();

        let again = h.app.re_execute(&on_b).await.unwrap();
        let again_ref = again.status.execution_ref.unwrap();
        assert_eq!(again_ref.jobworkerp_server_id, Some(server_b));
        wait_for_file(&b, "triggered");
        assert!(!a.workspace().join("triggered").exists());

        // Once the server is no longer one of the scheduler's, the record cannot be re-run.
        h.set_servers(&scheduler, &[server_a]).await;
        let error = h.app.re_execute(&on_b).await.unwrap_err();
        assert_eq!(error_kind(&error), "FailedPrecondition", "{error:#}");
    });
}
