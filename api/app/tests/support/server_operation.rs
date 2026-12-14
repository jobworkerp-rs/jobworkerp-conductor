//! Harness of the server-operation integration tests: the app wired over the
//! test RDB, and jobworkerp all-in-one processes to operate on.
#![allow(dead_code)]

#[path = "../../../../conductor-main/tests/support/jobworkerp_process.rs"]
mod jobworkerp_process;
#[path = "test_rdb.rs"]
mod test_rdb;

use std::sync::Arc;
use std::time::Duration;

use app::app::cron_scheduler::CronSchedulerAppImpl;
use app::app::execution_status::ExecutionStatusAppImpl;
use app::app::jobworkerp_server::JobworkerpServerAppImpl;
use app::app::node_registration::{NodeRegistrationAppImpl, NodeRegistrationSettings};
use app::app::notification::ConfigChangeNotificationServiceImpl;
use app::app::server_operation::{
    ExecuteRequest, ExecuteTarget, ExecutionReport, ExecutionState, ServerOperationApp,
    ServerOperationAppImpl,
};
use app::app::source_resolver::CronSourceResolver;
use infra::infra::cron_scheduler::rdb::CronSchedulerRepositoryImpl;
use infra::infra::execution_ref::rdb::{
    ExecutionRefListFilter, ExecutionRefRepository, ExecutionRefRepositoryImpl,
};
use infra::infra::jobworkerp_node::rdb::JobworkerpNodeRepositoryImpl;
use infra::infra::jobworkerp_server::rdb::{
    JobworkerpServerRepository, JobworkerpServerRepositoryImpl,
};
use infra::infra::IdGeneratorWrapper;
use memory_utils::cache::stretto::{new_memory_cache, MemoryCacheConfig};
use proto::jobworkerp_conductor::data::{
    ExecutionRef, ExecutionSourceType, JobworkerpServerData, JobworkerpServerId,
};
use serde_json::json;

// Each test file uses only some of these.
#[allow(unused_imports)]
pub use jobworkerp_process::{all_in_one_binary, free_port, JobworkerpProcess};
pub use test_rdb::run;

/// The join token the harness accepts nodes with.
pub const JOIN_TOKEN: &str = "test-join-token";

pub struct Harness {
    pub app: ServerOperationAppImpl,
    /// Registers nodes the way the gRPC service does.
    pub nodes: Arc<NodeRegistrationAppImpl>,
    server_repo: JobworkerpServerRepositoryImpl,
    exec_repo: ExecutionRefRepositoryImpl,
    pool: &'static infra_utils::infra::rdb::RdbPool,
}

/// Wires the app over a clean test RDB the way `AppModule::new_by_env` does.
pub async fn setup() -> Harness {
    let pool = test_rdb::setup_pool().await;
    test_rdb::clean_test_tables(pool).await;

    let notification = Arc::new(
        ConfigChangeNotificationServiceImpl::new_memory_default().expect("in-memory notification"),
    );
    let exec_repo = ExecutionRefRepositoryImpl::new(IdGeneratorWrapper::new(), pool);
    let server_repo = JobworkerpServerRepositoryImpl::new(IdGeneratorWrapper::new(), pool);
    let cron_app = Arc::new(CronSchedulerAppImpl::new(
        CronSchedulerRepositoryImpl::new(IdGeneratorWrapper::new(), pool),
        new_memory_cache(&MemoryCacheConfig::default()),
        notification.clone(),
    ));
    let nodes = Arc::new(NodeRegistrationAppImpl::new(
        Arc::new(JobworkerpServerAppImpl::new(
            server_repo.clone(),
            new_memory_cache(&MemoryCacheConfig::default()),
            notification,
        )),
        JobworkerpNodeRepositoryImpl::new(pool),
        NodeRegistrationSettings {
            join_token: Some(JOIN_TOKEN.to_string()),
            heartbeat_interval: Duration::from_secs(30),
        },
    ));
    let resolver = Arc::new(CronSourceResolver::new(cron_app, server_repo.clone()));
    let status_app = Arc::new(ExecutionStatusAppImpl::new(
        exec_repo.clone(),
        server_repo.clone(),
        resolver,
    ));
    Harness {
        app: ServerOperationAppImpl::new(server_repo.clone(), status_app, nodes.clone()),
        nodes,
        server_repo,
        exec_repo,
        pool,
    }
}

impl Harness {
    pub fn pool(&self) -> &'static infra_utils::infra::rdb::RdbPool {
        self.pool
    }

    /// Registers a server on 127.0.0.1 and returns its id.
    pub async fn register(&self, name: &str, port: u16, enabled: bool) -> i64 {
        let id: JobworkerpServerId = self
            .server_repo
            .create(
                self.pool,
                &JobworkerpServerData {
                    name: name.to_string(),
                    host: "127.0.0.1".to_string(),
                    port: port.to_string(),
                    ssl_enabled: false,
                    description: Some(format!("test server {name}")),
                    enabled,
                    created_at: 0,
                    updated_at: 0,
                },
            )
            .await
            .expect("register server");
        id.value
    }

    /// Records an execution the way another event source (a cron schedule)
    /// does, and returns its id.
    pub async fn record_cron_execution(&self, server_id: i64) -> i64 {
        let ref_id = self
            .exec_repo
            .create(
                self.pool,
                &ExecutionRef {
                    source_type: ExecutionSourceType::CronScheduler as i32,
                    source_id: 1,
                    source_name: "nightly".to_string(),
                    jobworkerp_server_id: Some(JobworkerpServerId { value: server_id }),
                    job_id: Some(42),
                    ..Default::default()
                },
            )
            .await
            .expect("record a cron execution");
        ref_id.value
    }

    /// The executions recorded for agent operations, of one server or of all.
    pub async fn agent_refs(&self, server_id: Option<i64>) -> Vec<ExecutionRef> {
        let source_type = ExecutionSourceType::AgentOperation;
        match server_id {
            Some(id) => {
                self.exec_repo
                    .find_list_by_source(source_type, id, None, None)
                    .await
            }
            None => {
                let filter = ExecutionRefListFilter {
                    source_type: Some(source_type as i32),
                    ..Default::default()
                };
                self.exec_repo.find_list(&filter, None, None).await
            }
        }
        .expect("list execution refs")
    }

    /// Polls an execution until it has finished, failing after 30 seconds.
    pub async fn wait_until_finished(&self, execution_id: i64) -> ExecutionReport {
        self.wait_until(execution_id, ExecutionState::is_finished)
            .await
    }

    /// Polls an execution until its state satisfies `reached`, failing after
    /// 30 seconds.
    pub async fn wait_until(
        &self,
        execution_id: i64,
        reached: impl Fn(ExecutionState) -> bool,
    ) -> ExecutionReport {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let report = self
                .app
                .get_execution(execution_id)
                .await
                .expect("get execution");
            if reached(report.state) {
                return report;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "execution {execution_id} did not get there: {report:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

/// A waited COMMAND runner call running `script` with `sh -c`.
pub fn command(server: &str, script: &str) -> ExecuteRequest {
    ExecuteRequest {
        server: server.to_string(),
        target: ExecuteTarget::Runner {
            name: "COMMAND".to_string(),
            settings: None,
            channel: None,
        },
        method: None,
        arguments: json!({"command": "sh", "args": ["-c", script]}),
        wait: true,
        timeout_sec: Some(60),
    }
}
