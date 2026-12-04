//! The servers a cron scheduler runs on, saved through the app over a real RDB: normalization of
//! the deprecated single server, validation, the existence check of added servers, updates of a
//! missing scheduler, and what the change notifications carry.
//!
//! Run with `cargo test -p app --test cron_scheduler_servers_e2e`
//! (add `--features mysql` and `TEST_MYSQL_URL` for MySQL).

use std::sync::Arc;
use std::time::Duration;

use app::app::cron_scheduler::{CronSchedulerApp, CronSchedulerAppImpl};
use app::app::jobworkerp_server::{JobworkerpServerApp, JobworkerpServerAppImpl};
use app::app::notification::ConfigChangeNotificationServiceImpl;
use infra::error::UiEventHandlerError;
use infra::infra::cron_scheduler::rdb::CronSchedulerRepositoryImpl;
use infra::infra::jobworkerp_server::rdb::JobworkerpServerRepositoryImpl;
use infra::infra::IdGeneratorWrapper;
use infra_utils::infra::rdb::RdbPool;
use memory_utils::cache::stretto::{new_memory_cache, MemoryCacheConfig};
use proto::jobworkerp_conductor::data::{
    cron_scheduler_data, CronSchedulerData, CronSchedulerId, JobworkerpServerData,
    JobworkerpServerId, WorkerExecution,
};
use shared::notification::service::{ConfigChangeEventReceiver, ConfigChangeNotificationService};

#[path = "support/test_rdb.rs"]
#[allow(dead_code)]
mod test_rdb;
use test_rdb::{clean_test_tables, run, setup_pool};

struct Harness {
    pool: &'static RdbPool,
    servers: JobworkerpServerAppImpl,
    schedulers: CronSchedulerAppImpl,
    notification: Arc<ConfigChangeNotificationServiceImpl>,
}

async fn harness() -> Harness {
    let pool = setup_pool().await;
    clean_test_tables(pool).await;
    let mc = MemoryCacheConfig::default();
    let notification = Arc::new(
        ConfigChangeNotificationServiceImpl::new_memory_default().expect("in-memory notification"),
    );
    let notifier: Arc<dyn ConfigChangeNotificationService> = notification.clone();
    Harness {
        pool,
        servers: JobworkerpServerAppImpl::new(
            JobworkerpServerRepositoryImpl::new(IdGeneratorWrapper::new(), pool),
            new_memory_cache(&mc),
            notifier.clone(),
        ),
        schedulers: CronSchedulerAppImpl::new(
            CronSchedulerRepositoryImpl::new(IdGeneratorWrapper::new(), pool),
            new_memory_cache(&mc),
            notifier,
        ),
        notification,
    }
}

impl Harness {
    async fn server(&self, name: &str) -> JobworkerpServerId {
        self.servers
            .create_jobworkerp_server(&JobworkerpServerData {
                name: name.to_string(),
                host: "127.0.0.1".to_string(),
                port: "9000".to_string(),
                enabled: true,
                ..Default::default()
            })
            .await
            .expect("create server")
    }

    async fn stored(&self, id: &CronSchedulerId) -> CronSchedulerData {
        self.schedulers
            .find_cron_scheduler(id, None)
            .await
            .expect("find")
            .and_then(|found| found.data)
            .expect("scheduler exists")
    }

    async fn server_rows(&self) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM cron_scheduler_server")
            .fetch_one(self.pool)
            .await
            .expect("count rows")
    }

    async fn scheduler_rows(&self) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM cron_scheduler")
            .fetch_one(self.pool)
            .await
            .expect("count rows")
    }
}

fn data(single: Option<JobworkerpServerId>, list: &[JobworkerpServerId]) -> CronSchedulerData {
    CronSchedulerData {
        name: "nightly".to_string(),
        jobworkerp_server_id: single,
        jobworkerp_server_ids: list.to_vec(),
        crontab: "0 0 3 * * *".to_string(),
        enabled: true,
        execution_target: Some(cron_scheduler_data::ExecutionTarget::Worker(
            WorkerExecution {
                worker_name: "report".to_string(),
                using: None,
            },
        )),
        ..Default::default()
    }
}

fn assert_invalid_argument(result: anyhow::Result<impl std::fmt::Debug>, expected: &str) {
    let error = result.expect_err("must be rejected");
    match error.downcast_ref::<UiEventHandlerError>() {
        Some(UiEventHandlerError::InvalidArgument(message)) => {
            assert!(message.contains(expected), "{message}")
        }
        other => panic!("expected InvalidArgument, got {other:?} ({error:#})"),
    }
}

/// The server lists of the cron scheduler events delivered so far, in order.
async fn notified_servers(
    receiver: &mut Box<dyn ConfigChangeEventReceiver>,
) -> Vec<Vec<JobworkerpServerId>> {
    let mut lists = Vec::new();
    while let Ok(Ok(Some(event))) =
        tokio::time::timeout(Duration::from_millis(300), receiver.receive()).await
    {
        if let Some(cron) = event.as_cron_scheduler() {
            let data = cron.data.clone().unwrap_or_default();
            assert_eq!(
                data.jobworkerp_server_id,
                data.jobworkerp_server_ids.first().copied(),
                "field 2 mirrors the first server"
            );
            lists.push(data.jobworkerp_server_ids);
        }
    }
    lists
}

#[test]
fn servers_are_stored_in_order_and_notified() {
    run(async {
        let h = harness().await;
        let (a, b) = (h.server("a").await, h.server("b").await);
        let mut receiver = h.notification.subscribe().await.unwrap();

        let id = h
            .schedulers
            .create_cron_scheduler(&data(None, &[b, a]))
            .await
            .unwrap();

        let stored = h.stored(&id).await;
        assert_eq!(stored.jobworkerp_server_ids, [b, a]);
        assert_eq!(stored.jobworkerp_server_id, Some(b));
        assert_eq!(notified_servers(&mut receiver).await, [vec![b, a]]);
    });
}

#[test]
fn the_deprecated_single_server_of_old_clients_becomes_the_list() {
    run(async {
        let h = harness().await;
        let (a, b) = (h.server("a").await, h.server("b").await);
        let mut receiver = h.notification.subscribe().await.unwrap();

        let id = h
            .schedulers
            .create_cron_scheduler(&data(Some(a), &[]))
            .await
            .unwrap();
        assert_eq!(h.stored(&id).await.jobworkerp_server_ids, [a]);

        // The list wins over field 2, and unset ids (0) are dropped.
        let unset = JobworkerpServerId { value: 0 };
        let updated = h
            .schedulers
            .update_cron_scheduler(&id, &Some(data(Some(a), &[unset, b])))
            .await
            .unwrap();
        assert!(updated);
        assert_eq!(h.stored(&id).await.jobworkerp_server_ids, [b]);

        // An old client updating a multi-server scheduler sends field 2 only, so it goes back to
        // one server (a documented limitation). First make it a two-server scheduler.
        h.schedulers
            .update_cron_scheduler(&id, &Some(data(None, &[a, b])))
            .await
            .unwrap();
        h.schedulers
            .update_cron_scheduler(&id, &Some(data(Some(a), &[])))
            .await
            .unwrap();
        assert_eq!(h.stored(&id).await.jobworkerp_server_ids, [a]);
        assert_eq!(
            notified_servers(&mut receiver).await,
            [vec![a], vec![b], vec![a, b], vec![a]]
        );
    });
}

#[test]
fn invalid_server_lists_are_rejected_without_writing() {
    run(async {
        let h = harness().await;
        let a = h.server("a").await;
        let too_many: Vec<_> = (1..=33).map(|value| JobworkerpServerId { value }).collect();

        for (list, expected) in [
            (vec![], "at least one"),
            (vec![a, a], "more than once"),
            (too_many, "at most 32"),
            (vec![a, JobworkerpServerId { value: 4242 }], "4242"),
        ] {
            let result = h.schedulers.create_cron_scheduler(&data(None, &list)).await;
            assert_invalid_argument(result, expected);
        }
        assert_eq!(h.scheduler_rows().await, 0);
        assert_eq!(h.server_rows().await, 0);
    });
}

#[test]
fn only_added_servers_must_exist() {
    run(async {
        let h = harness().await;
        let (a, b, c) = (
            h.server("a").await,
            h.server("b").await,
            h.server("c").await,
        );
        let id = h
            .schedulers
            .create_cron_scheduler(&data(None, &[a, b]))
            .await
            .unwrap();
        assert!(h.servers.delete_jobworkerp_server(&b).await.unwrap());

        // A deleted server already in the list does not block saving the scheduler.
        let mut disabled = data(None, &[a, b]);
        disabled.enabled = false;
        assert!(h
            .schedulers
            .update_cron_scheduler(&id, &Some(disabled))
            .await
            .unwrap());
        assert!(h
            .schedulers
            .update_cron_scheduler(&id, &Some(data(None, &[a, b, c])))
            .await
            .unwrap());
        assert_eq!(h.stored(&id).await.jobworkerp_server_ids, [a, b, c]);

        // A server that does not exist cannot be added, and nothing changes.
        let missing = JobworkerpServerId { value: 4242 };
        let result = h
            .schedulers
            .update_cron_scheduler(&id, &Some(data(None, &[a, missing])))
            .await;
        assert_invalid_argument(result, "4242");
        let stored = h.stored(&id).await;
        assert_eq!(stored.jobworkerp_server_ids, [a, b, c]);
        assert!(stored.enabled);
    });
}

#[test]
fn updating_a_missing_scheduler_writes_and_notifies_nothing() {
    run(async {
        let h = harness().await;
        let a = h.server("a").await;
        let mut receiver = h.notification.subscribe().await.unwrap();

        let missing = CronSchedulerId { value: 4242 };
        let updated = h
            .schedulers
            .update_cron_scheduler(&missing, &Some(data(None, &[a])))
            .await
            .unwrap();

        assert!(!updated);
        assert_eq!(h.server_rows().await, 0);
        assert!(notified_servers(&mut receiver).await.is_empty());
    });
}

#[test]
fn deleting_a_scheduler_deletes_its_servers() {
    run(async {
        let h = harness().await;
        let (a, b) = (h.server("a").await, h.server("b").await);
        let id = h
            .schedulers
            .create_cron_scheduler(&data(None, &[a, b]))
            .await
            .unwrap();

        assert!(h.schedulers.delete_cron_scheduler(&id).await.unwrap());

        assert_eq!(h.server_rows().await, 0);
    });
}
