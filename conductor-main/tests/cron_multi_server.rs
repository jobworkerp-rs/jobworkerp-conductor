//! A cron scheduler running on two jobworkerp servers, exercised against the built conductor:
//! every firing enqueues on each enabled server with one shared `triggered_at`, a server that
//! goes away fails alone, and changes to the servers apply from the next firing.
//!
//! Needs `TEST_JOBWORKERP_ALL_IN_ONE_BIN`:
//! `cargo test -p conductor-main --test cron_multi_server -- --ignored --test-threads=1`.

#[path = "support/conductor_process.rs"]
mod conductor_process;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use conductor_process::{all_in_one_binary, server_data, ConductorProcess, JobworkerpProcess};
use grpc_admin::proto::jobworkerp_conductor::service::{
    cron_scheduler_service_client::CronSchedulerServiceClient,
    execution_status_service_client::ExecutionStatusServiceClient,
    jobworkerp_server_service_client::JobworkerpServerServiceClient, ExecutionSourceRequest,
};
use jobworkerp_client::client::helper::UseJobworkerpClientHelper;
use jobworkerp_client::client::wrapper::JobworkerpClientWrapper;
use jobworkerp_client::jobworkerp::data::ResultStatus;
use proto::jobworkerp_conductor::data::{
    cron_scheduler_data, CronSchedulerData, ExecutionRef, ExecutionSourceType, JobworkerpServer,
    JobworkerpServerData, JobworkerpServerId, WorkerExecution,
};
use tonic::transport::Channel;

/// The COMMAND runner's worker, named after the runner, on each jobworkerp.
const WORKER: &str = "COMMAND";
const WAIT: Duration = Duration::from_secs(30);

async fn create_command_worker(jobworkerp: &JobworkerpProcess) {
    let client = JobworkerpClientWrapper::new(jobworkerp.url(), None)
        .await
        .expect("connect to jobworkerp");
    client
        .create_worker_from_runner(None, Arc::new(HashMap::new()), WORKER, vec![], None)
        .await
        .expect("create the COMMAND worker");
}

struct Admin {
    servers: JobworkerpServerServiceClient<Channel>,
    schedulers: CronSchedulerServiceClient<Channel>,
    executions: ExecutionStatusServiceClient<Channel>,
}

impl Admin {
    async fn connect(conductor: &mut ConductorProcess) -> Self {
        let servers = conductor.admin_client().await;
        let channel = Channel::from_shared(conductor.url())
            .unwrap()
            .connect()
            .await
            .expect("connect to the admin API");
        Self {
            servers,
            schedulers: CronSchedulerServiceClient::new(channel.clone()),
            executions: ExecutionStatusServiceClient::new(channel),
        }
    }

    async fn register(&mut self, name: &str, port: u16) -> JobworkerpServerId {
        self.servers
            .create(server_data(name, &port.to_string()))
            .await
            .expect("register the jobworkerp server")
            .into_inner()
            .id
            .expect("server id")
    }

    async fn update_server(&mut self, id: JobworkerpServerId, data: JobworkerpServerData) {
        let updated = self
            .servers
            .update(JobworkerpServer {
                id: Some(id),
                data: Some(data),
            })
            .await
            .expect("update the server")
            .into_inner();
        assert!(updated.is_success);
    }

    async fn refs(&mut self, scheduler: i64) -> Vec<ExecutionRef> {
        let mut stream = self
            .executions
            .find_list_by_source(ExecutionSourceRequest {
                source_type: ExecutionSourceType::CronScheduler as i32,
                source_id: scheduler,
                limit: Some(1000),
                offset: None,
            })
            .await
            .expect("list execution refs")
            .into_inner();
        let mut refs = Vec::new();
        while let Some(found) = stream.message().await.expect("read execution refs") {
            refs.push(found);
        }
        refs
    }

    /// Polls the scheduler's records until `done` holds for the records triggered from `since`.
    async fn wait_for(
        &mut self,
        scheduler: i64,
        since: i64,
        what: &str,
        done: impl Fn(&[ExecutionRef]) -> bool,
    ) -> Vec<ExecutionRef> {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            let refs: Vec<_> = self
                .refs(scheduler)
                .await
                .into_iter()
                .filter(|r| r.triggered_at >= since)
                .collect();
            if done(&refs) {
                return refs;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "waiting for {what}: {refs:#?}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

fn server_of(r: &ExecutionRef) -> i64 {
    r.jobworkerp_server_id.map_or(0, |id| id.value)
}

fn succeeded(r: &ExecutionRef) -> bool {
    r.result_status == Some(ResultStatus::Success as i32)
}

fn failed_to_enqueue(r: &ExecutionRef) -> bool {
    r.enqueue_error.is_some()
}

/// Servers of the finished records of each firing, by `triggered_at`.
fn firings(refs: &[ExecutionRef]) -> BTreeMap<i64, BTreeSet<i64>> {
    let mut by_firing: BTreeMap<i64, BTreeSet<i64>> = BTreeMap::new();
    for r in refs.iter().filter(|r| succeeded(r)) {
        by_firing
            .entry(r.triggered_at)
            .or_default()
            .insert(server_of(r));
    }
    by_firing
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

#[tokio::test]
#[ignore = "needs a jobworkerp all-in-one binary (TEST_JOBWORKERP_ALL_IN_ONE_BIN)"]
async fn a_scheduler_runs_on_every_enabled_server_and_follows_server_changes() {
    let a = JobworkerpProcess::spawn(&all_in_one_binary());
    let b = JobworkerpProcess::spawn(&all_in_one_binary());
    create_command_worker(&a).await;
    create_command_worker(&b).await;
    let mut conductor = ConductorProcess::spawn();
    let mut admin = Admin::connect(&mut conductor).await;
    let server_a = admin.register("host-a", a.port()).await;
    let server_b = admin.register("host-b", b.port()).await;

    let scheduler = admin
        .schedulers
        .create(CronSchedulerData {
            name: "everywhere".to_string(),
            jobworkerp_server_ids: vec![server_a, server_b],
            crontab: "* * * * * *".to_string(),
            enabled: true,
            args: Some(r#"{"command": "sh", "args": ["-c", "touch fired"]}"#.to_string()),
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
        .into_inner()
        .id
        .expect("scheduler id")
        .value;
    let both: BTreeSet<i64> = [server_a.value, server_b.value].into();

    // One firing runs on both servers with the same triggered_at.
    admin
        .wait_for(scheduler, 0, "a firing on both servers", |refs| {
            firings(refs).values().any(|servers| *servers == both)
        })
        .await;
    assert!(a.workspace().join("fired").exists());
    assert!(b.workspace().join("fired").exists());

    // A server that goes away fails alone; the other keeps running.
    drop(b);
    let gone_at = now() + 1;
    admin
        .wait_for(scheduler, gone_at, "b failing while a runs", |refs| {
            refs.iter()
                .any(|r| server_of(r) == server_b.value && failed_to_enqueue(r))
                && refs
                    .iter()
                    .any(|r| server_of(r) == server_a.value && succeeded(r))
        })
        .await;

    // A disabled server is left out from the next firing, and runs again once enabled.
    let mut disabled = server_data("host-a", &a.port().to_string());
    disabled.enabled = false;
    admin.update_server(server_a, disabled).await;
    let disabled_at = now() + 1;
    let refs = admin
        .wait_for(scheduler, disabled_at, "firings without a", |refs| {
            refs.iter()
                .filter(|r| server_of(r) == server_b.value)
                .count()
                >= 3
        })
        .await;
    assert!(
        refs.iter().all(|r| server_of(r) != server_a.value),
        "a disabled server must not run: {refs:#?}"
    );
    admin
        .update_server(server_a, server_data("host-a", &a.port().to_string()))
        .await;
    let enabled_at = now() + 1;
    admin
        .wait_for(scheduler, enabled_at, "a running again", |refs| {
            refs.iter()
                .any(|r| server_of(r) == server_a.value && succeeded(r))
        })
        .await;

    // A new address applies from the next firing: b's record now points at a's process.
    admin
        .update_server(server_b, server_data("host-b", &a.port().to_string()))
        .await;
    let moved_at = now() + 1;
    admin
        .wait_for(
            scheduler,
            moved_at,
            "b running at its new address",
            |refs| firings(refs).values().any(|servers| *servers == both),
        )
        .await;
}
