//! Find / FindByName caches must not outlive an update or a delete.
//!
//! Each case warms both caches with a TTL (as the gRPC layer does), changes the entity through
//! the app, then reads again. The same cases run against JobworkerpServer, CronScheduler,
//! WorkerResultHandler and SlackEventHandler over a real RDB.
//! Run with `cargo test -p app --test cache_invalidation_e2e`.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use app::app::cron_scheduler::{CronSchedulerApp, CronSchedulerAppImpl};
use app::app::jobworkerp_server::{JobworkerpServerApp, JobworkerpServerAppImpl};
use app::app::notification::ConfigChangeNotificationServiceImpl;
use app::app::slack_event_handler::{SlackEventHandlerApp, SlackEventHandlerAppImpl};
use app::app::worker_result_handler::{WorkerResultHandlerApp, WorkerResultHandlerAppImpl};
use async_trait::async_trait;
use infra::infra::config_management::rdb::{
    ConfigManagementRepository, ConfigManagementRepositoryImpl,
};
use infra::infra::cron_scheduler::rdb::CronSchedulerRepositoryImpl;
use infra::infra::jobworkerp_server::rdb::JobworkerpServerRepositoryImpl;
use infra::infra::slack_event_handler::rdb::SlackEventHandlerRepositoryImpl;
use infra::infra::worker_result_handler::rdb::WorkerResultHandlerRepositoryImpl;
use infra::infra::IdGeneratorWrapper;
use infra_utils::infra::rdb::RdbPool;
use infra_utils::infra::test::{setup_test_rdb_from, TEST_RUNTIME};
use memory_utils::cache::stretto::{new_memory_cache, MemoryCacheConfig};
use proto::jobworkerp_conductor::data::{
    cron_scheduler_data, slack_event_handler_data, worker_result_handler_data, CronSchedulerData,
    CronSchedulerId, JobworkerpServerData, JobworkerpServerId, SlackEventHandlerData,
    SlackEventHandlerId, WorkerExecution, WorkerResultHandlerData, WorkerResultHandlerId,
};
use shared::notification::service::ConfigChangeNotificationService;

#[cfg(not(feature = "mysql"))]
const MIGRATIONS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../infra/sql/sqlite");
#[cfg(feature = "mysql")]
const MIGRATIONS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../infra/sql/mysql");

static LOCK: Mutex<()> = Mutex::new(());

const TTL: Duration = Duration::from_secs(60);

/// What the tests observe of an entity: its name and description.
type View = (String, String);

/// One entity kind behind the operations the cache tests need.
#[async_trait]
trait Subject: Sync {
    async fn create(&self, name: &str, description: &str) -> i64;
    async fn update(&self, id: i64, name: &str, description: &str) -> bool;
    async fn delete(&self, id: i64) -> bool;
    async fn find(&self, id: i64) -> Option<View>;
    async fn find_by_name(&self, name: &str) -> Option<View>;
}

fn worker() -> WorkerExecution {
    WorkerExecution {
        worker_name: "w".to_string(),
        using: None,
    }
}

struct Cron {
    app: CronSchedulerAppImpl,
    server: JobworkerpServerId,
}

impl Cron {
    fn data(&self, name: &str, description: &str) -> CronSchedulerData {
        CronSchedulerData {
            name: name.to_string(),
            jobworkerp_server_id: Some(self.server),
            crontab: "0 0 * * * *".to_string(),
            enabled: true,
            description: Some(description.to_string()),
            execution_target: Some(cron_scheduler_data::ExecutionTarget::Worker(worker())),
            ..Default::default()
        }
    }
}

fn cron_view(found: Option<proto::jobworkerp_conductor::data::CronScheduler>) -> Option<View> {
    found
        .and_then(|c| c.data)
        .map(|d| (d.name, d.description.unwrap_or_default()))
}

#[async_trait]
impl Subject for Cron {
    async fn create(&self, name: &str, description: &str) -> i64 {
        let data = self.data(name, description);
        self.app.create_cron_scheduler(&data).await.unwrap().value
    }
    async fn update(&self, id: i64, name: &str, description: &str) -> bool {
        let data = Some(self.data(name, description));
        self.app
            .update_cron_scheduler(&CronSchedulerId { value: id }, &data)
            .await
            .unwrap()
    }
    async fn delete(&self, id: i64) -> bool {
        self.app
            .delete_cron_scheduler(&CronSchedulerId { value: id })
            .await
            .unwrap()
    }
    async fn find(&self, id: i64) -> Option<View> {
        let found = self
            .app
            .find_cron_scheduler(&CronSchedulerId { value: id }, Some(&TTL))
            .await
            .unwrap();
        cron_view(found)
    }
    async fn find_by_name(&self, name: &str) -> Option<View> {
        let found = self
            .app
            .find_cron_scheduler_by_name(name, Some(&TTL))
            .await
            .unwrap();
        cron_view(found)
    }
}

struct Listener {
    app: WorkerResultHandlerAppImpl,
    server: JobworkerpServerId,
}

impl Listener {
    fn data(&self, name: &str, description: &str) -> WorkerResultHandlerData {
        WorkerResultHandlerData {
            name: name.to_string(),
            listen_jobworkerp_server_id: Some(self.server),
            listen_worker_name: "src".to_string(),
            process_jobworkerp_server_id: Some(self.server),
            enabled: true,
            description: Some(description.to_string()),
            execution_target: Some(worker_result_handler_data::ExecutionTarget::Worker(worker())),
            ..Default::default()
        }
    }
}

fn listener_view(
    found: Option<proto::jobworkerp_conductor::data::WorkerResultHandler>,
) -> Option<View> {
    found
        .and_then(|c| c.data)
        .map(|d| (d.name, d.description.unwrap_or_default()))
}

#[async_trait]
impl Subject for Listener {
    async fn create(&self, name: &str, description: &str) -> i64 {
        let data = self.data(name, description);
        self.app
            .create_worker_result_handler(&data)
            .await
            .unwrap()
            .value
    }
    async fn update(&self, id: i64, name: &str, description: &str) -> bool {
        let data = Some(self.data(name, description));
        self.app
            .update_worker_result_handler(&WorkerResultHandlerId { value: id }, &data)
            .await
            .unwrap()
    }
    async fn delete(&self, id: i64) -> bool {
        self.app
            .delete_worker_result_handler(&WorkerResultHandlerId { value: id })
            .await
            .unwrap()
    }
    async fn find(&self, id: i64) -> Option<View> {
        let found = self
            .app
            .find_worker_result_handler(&WorkerResultHandlerId { value: id }, Some(&TTL))
            .await
            .unwrap();
        listener_view(found)
    }
    async fn find_by_name(&self, name: &str) -> Option<View> {
        let found = self
            .app
            .find_worker_result_handler_by_name(name, Some(&TTL))
            .await
            .unwrap();
        listener_view(found)
    }
}

struct Slack {
    app: SlackEventHandlerAppImpl,
    server: JobworkerpServerId,
}

impl Slack {
    fn data(&self, name: &str, description: &str) -> SlackEventHandlerData {
        SlackEventHandlerData {
            name: name.to_string(),
            description: description.to_string(),
            enabled: true,
            message_pattern: Some("^go".to_string()),
            timeout_sec: Some(60),
            jobworkerp_server_id: Some(self.server),
            execution_target: Some(slack_event_handler_data::ExecutionTarget::Worker(worker())),
            ..Default::default()
        }
    }
}

fn slack_view(found: Option<proto::jobworkerp_conductor::data::SlackEventHandler>) -> Option<View> {
    found.and_then(|c| c.data).map(|d| (d.name, d.description))
}

#[async_trait]
impl Subject for Slack {
    async fn create(&self, name: &str, description: &str) -> i64 {
        let data = self.data(name, description);
        self.app
            .create_slack_event_handler(&data)
            .await
            .unwrap()
            .value
    }
    async fn update(&self, id: i64, name: &str, description: &str) -> bool {
        let data = self.data(name, description);
        self.app
            .update_slack_event_handler(&SlackEventHandlerId { value: id }, &data)
            .await
            .unwrap()
    }
    async fn delete(&self, id: i64) -> bool {
        self.app
            .delete_slack_event_handler(&SlackEventHandlerId { value: id })
            .await
            .unwrap()
    }
    async fn find(&self, id: i64) -> Option<View> {
        let found = self
            .app
            .find_slack_event_handler(&SlackEventHandlerId { value: id }, Some(&TTL))
            .await
            .unwrap();
        slack_view(found)
    }
    async fn find_by_name(&self, name: &str) -> Option<View> {
        let found = self
            .app
            .find_slack_event_handler_by_name(name, Some(&TTL))
            .await
            .unwrap();
        slack_view(found)
    }
}

struct Server {
    app: JobworkerpServerAppImpl,
}

fn server_data(name: &str, description: &str) -> JobworkerpServerData {
    JobworkerpServerData {
        name: name.to_string(),
        host: "localhost".to_string(),
        port: "9000".to_string(),
        enabled: true,
        description: Some(description.to_string()),
        ..Default::default()
    }
}

fn server_view(found: Option<proto::jobworkerp_conductor::data::JobworkerpServer>) -> Option<View> {
    found
        .and_then(|c| c.data)
        .map(|d| (d.name, d.description.unwrap_or_default()))
}

#[async_trait]
impl Subject for Server {
    async fn create(&self, name: &str, description: &str) -> i64 {
        self.app
            .create_jobworkerp_server(&server_data(name, description))
            .await
            .unwrap()
            .value
    }
    async fn update(&self, id: i64, name: &str, description: &str) -> bool {
        self.app
            .update_jobworkerp_server(
                &JobworkerpServerId { value: id },
                &Some(server_data(name, description)),
            )
            .await
            .unwrap()
    }
    async fn delete(&self, id: i64) -> bool {
        self.app
            .delete_jobworkerp_server(&JobworkerpServerId { value: id })
            .await
            .unwrap()
    }
    async fn find(&self, id: i64) -> Option<View> {
        let found = self
            .app
            .find_jobworkerp_server(&JobworkerpServerId { value: id }, Some(&TTL))
            .await
            .unwrap();
        server_view(found)
    }
    async fn find_by_name(&self, name: &str) -> Option<View> {
        let found = self
            .app
            .find_jobworkerp_server_by_name(name, Some(&TTL))
            .await
            .unwrap();
        server_view(found)
    }
}

/// Every subject over one freshly emptied database.
async fn subjects() -> Vec<(&'static str, Box<dyn Subject>)> {
    let pool: &'static RdbPool = setup_test_rdb_from(MIGRATIONS).await;
    let mut conn = pool.acquire().await.expect("connection");
    ConfigManagementRepositoryImpl::new(pool)
        .delete_all_configs(&mut conn)
        .await
        .expect("start from no settings");
    let mc = MemoryCacheConfig::default();
    let notifier: Arc<dyn ConfigChangeNotificationService> = Arc::new(
        ConfigChangeNotificationServiceImpl::new_memory_default().expect("in-memory notification"),
    );
    let server_repo = JobworkerpServerRepositoryImpl::new(IdGeneratorWrapper::new(), pool);
    let server =
        JobworkerpServerAppImpl::new(server_repo.clone(), new_memory_cache(&mc), notifier.clone())
            .create_jobworkerp_server(&server_data("srv", ""))
            .await
            .expect("seed server");

    vec![
        (
            "jobworkerp_server",
            Box::new(Server {
                app: JobworkerpServerAppImpl::new(
                    server_repo.clone(),
                    new_memory_cache(&mc),
                    notifier.clone(),
                ),
            }),
        ),
        (
            "cron_scheduler",
            Box::new(Cron {
                app: CronSchedulerAppImpl::new(
                    CronSchedulerRepositoryImpl::new(IdGeneratorWrapper::new(), pool),
                    new_memory_cache(&mc),
                    notifier.clone(),
                ),
                server,
            }),
        ),
        (
            "worker_result_handler",
            Box::new(Listener {
                app: WorkerResultHandlerAppImpl::new(
                    WorkerResultHandlerRepositoryImpl::new(IdGeneratorWrapper::new(), pool),
                    new_memory_cache(&mc),
                    notifier.clone(),
                ),
                server,
            }),
        ),
        (
            "slack_event_handler",
            Box::new(Slack {
                app: SlackEventHandlerAppImpl::new(
                    SlackEventHandlerRepositoryImpl::new(IdGeneratorWrapper::new(), pool.clone()),
                    server_repo,
                    new_memory_cache(&mc),
                    notifier,
                ),
                server,
            }),
        ),
    ]
}

fn view(name: &str, description: &str) -> Option<View> {
    Some((name.to_string(), description.to_string()))
}

/// Creates `old` and fills both caches with it.
async fn warm(s: &dyn Subject, name: &str) -> i64 {
    let id = s.create(name, "before").await;
    assert_eq!(s.find(id).await, view(name, "before"));
    assert_eq!(s.find_by_name(name).await, view(name, "before"));
    id
}

fn run(test: impl std::future::Future<Output = ()>) {
    let _guard = LOCK.lock().unwrap_or_else(|e| e.into_inner());
    TEST_RUNTIME.block_on(test);
}

#[test]
fn update_with_the_same_name_is_visible_to_find_and_find_by_name() {
    run(async {
        for (kind, s) in subjects().await {
            let id = warm(s.as_ref(), "same").await;
            assert!(s.update(id, "same", "after").await, "{kind}");
            assert_eq!(s.find(id).await, view("same", "after"), "{kind}: find");
            assert_eq!(
                s.find_by_name("same").await,
                view("same", "after"),
                "{kind}: find_by_name"
            );
        }
    });
}

#[test]
fn rename_drops_the_old_name_and_serves_the_new_one() {
    run(async {
        for (kind, s) in subjects().await {
            let id = warm(s.as_ref(), "old").await;
            assert!(s.update(id, "new", "after").await, "{kind}");
            assert_eq!(s.find(id).await, view("new", "after"), "{kind}: find");
            assert_eq!(s.find_by_name("old").await, None, "{kind}: old name");
            assert_eq!(
                s.find_by_name("new").await,
                view("new", "after"),
                "{kind}: new name"
            );
        }
    });
}

#[test]
fn delete_is_visible_to_find_and_find_by_name() {
    run(async {
        for (kind, s) in subjects().await {
            let id = warm(s.as_ref(), "gone").await;
            assert!(s.delete(id).await, "{kind}");
            assert_eq!(s.find(id).await, None, "{kind}: find");
            assert_eq!(s.find_by_name("gone").await, None, "{kind}: find_by_name");
        }
    });
}

#[test]
fn a_name_freed_by_rename_can_be_looked_up_again_after_reuse() {
    run(async {
        for (kind, s) in subjects().await {
            let id = warm(s.as_ref(), "reused").await;
            assert!(s.update(id, "moved", "after").await, "{kind}");
            let other = s.create("reused", "second").await;
            assert_ne!(other, id, "{kind}");
            assert_eq!(
                s.find_by_name("reused").await,
                view("reused", "second"),
                "{kind}"
            );
        }
    });
}

#[test]
fn unknown_id_is_not_an_error_and_leaves_other_cache_entries_alone() {
    run(async {
        for (kind, s) in subjects().await {
            let id = warm(s.as_ref(), "kept").await;
            let missing = id + 1000;
            // Whether the repository reports a missing row as updated differs per entity.
            s.update(missing, "x", "y").await;
            assert!(!s.delete(missing).await, "{kind}: delete");
            assert_eq!(s.find(missing).await, None, "{kind}");
            assert_eq!(s.find(id).await, view("kept", "before"), "{kind}");
            assert_eq!(
                s.find_by_name("kept").await,
                view("kept", "before"),
                "{kind}"
            );
        }
    });
}
