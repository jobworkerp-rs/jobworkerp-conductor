//! jobworkerp servers that registered themselves (nodes), and the processes
//! (registrars) keeping them registered.

use super::rows::{NodeRecord, NodeRow, RegistrarRecord, RegistrarRow};
use crate::error::UiEventHandlerError;
use anyhow::{Context, Result};
use async_trait::async_trait;
use infra_utils::infra::rdb::{Rdb, RdbPool, UseRdbPool};
use proto::jobworkerp_conductor::data::JobworkerpServerId;
use sqlx::Executor;

/// Node names and registrar ids are kept unique by their first 255
/// characters (the MySQL key length), so longer ones could collide.
pub const MAX_KEY_CHARS: usize = 255;

#[cfg(not(feature = "mysql"))]
const UPSERT_NODE: &str = "INSERT INTO `jobworkerp_node`
    (`jobworkerp_server_id`, `kind`, `version`, `created_at`, `updated_at`) VALUES (?,?,?,?,?)
    ON CONFLICT(`jobworkerp_server_id`) DO UPDATE SET
    `kind` = excluded.`kind`, `version` = excluded.`version`, `updated_at` = excluded.`updated_at`";
// VALUES() rather than a row alias: MariaDB has no row alias.
#[cfg(feature = "mysql")]
const UPSERT_NODE: &str = "INSERT INTO `jobworkerp_node`
    (`jobworkerp_server_id`, `kind`, `version`, `created_at`, `updated_at`) VALUES (?,?,?,?,?)
    ON DUPLICATE KEY UPDATE
    `kind` = VALUES(`kind`), `version` = VALUES(`version`), `updated_at` = VALUES(`updated_at`)";

#[cfg(not(feature = "mysql"))]
const UPSERT_REGISTRAR: &str = "INSERT INTO `jobworkerp_node_registrar`
    (`jobworkerp_server_id`, `registrar_id`, `registered_at`, `last_heartbeat_at`) VALUES (?,?,?,?)
    ON CONFLICT(`jobworkerp_server_id`, `registrar_id`) DO UPDATE SET
    `last_heartbeat_at` = excluded.`last_heartbeat_at`";
#[cfg(feature = "mysql")]
const UPSERT_REGISTRAR: &str = "INSERT INTO `jobworkerp_node_registrar`
    (`jobworkerp_server_id`, `registrar_id`, `registered_at`, `last_heartbeat_at`) VALUES (?,?,?,?)
    ON DUPLICATE KEY UPDATE `last_heartbeat_at` = VALUES(`last_heartbeat_at`)";

#[async_trait]
pub trait JobworkerpNodeRepository: UseRdbPool + Sync + Send {
    async fn find_node(&self, server_id: &JobworkerpServerId) -> Result<Option<NodeRecord>> {
        sqlx::query_as::<Rdb, NodeRow>(
            "SELECT * FROM `jobworkerp_node` WHERE `jobworkerp_server_id` = ?",
        )
        .bind(server_id.value)
        .fetch_optional(self.db_pool())
        .await
        .map(|row| row.map(NodeRecord::from))
        .map_err(UiEventHandlerError::DBError)
        .context(format!(
            "error in find_node: server_id = {}",
            server_id.value
        ))
    }

    async fn find_nodes(&self) -> Result<Vec<NodeRecord>> {
        sqlx::query_as::<Rdb, NodeRow>("SELECT * FROM `jobworkerp_node`")
            .fetch_all(self.db_pool())
            .await
            .map(|rows| rows.into_iter().map(NodeRecord::from).collect())
            .map_err(UiEventHandlerError::DBError)
            .context("error in find_nodes")
    }

    /// Creates the node, or updates its kind and version.
    async fn upsert_node_tx<'c, E: Executor<'c, Database = Rdb>>(
        &self,
        tx: E,
        server_id: &JobworkerpServerId,
        kind: i32,
        version: &str,
        now: i64,
    ) -> Result<()> {
        sqlx::query::<Rdb>(UPSERT_NODE)
            .bind(server_id.value)
            .bind(kind)
            .bind(version)
            .bind(now)
            .bind(now)
            .execute(tx)
            .await
            .map_err(UiEventHandlerError::DBError)
            .context(format!(
                "error in upsert_node: server_id = {}",
                server_id.value
            ))?;
        Ok(())
    }

    /// Adds the registrar, or refreshes its heartbeat when it is known.
    async fn upsert_registrar_tx<'c, E: Executor<'c, Database = Rdb>>(
        &self,
        tx: E,
        server_id: &JobworkerpServerId,
        registrar_id: &str,
        now: i64,
    ) -> Result<()> {
        sqlx::query::<Rdb>(UPSERT_REGISTRAR)
            .bind(server_id.value)
            .bind(registrar_id)
            .bind(now)
            .bind(now)
            .execute(tx)
            .await
            .map_err(UiEventHandlerError::DBError)
            .context(format!(
                "error in upsert_registrar: server_id = {}, registrar = {registrar_id}",
                server_id.value
            ))?;
        Ok(())
    }

    /// Removes the registrars of the node whose last heartbeat is before
    /// `before`: processes that ended without unregistering (killed, or their
    /// host lost power), which would otherwise pile up with every restart.
    async fn delete_stale_registrars_tx<'c, E: Executor<'c, Database = Rdb>>(
        &self,
        tx: E,
        server_id: &JobworkerpServerId,
        before: i64,
    ) -> Result<u64> {
        sqlx::query::<Rdb>(
            "DELETE FROM `jobworkerp_node_registrar`
             WHERE `jobworkerp_server_id` = ? AND `last_heartbeat_at` < ?",
        )
        .bind(server_id.value)
        .bind(before)
        .execute(tx)
        .await
        .map(|r| r.rows_affected())
        .map_err(UiEventHandlerError::DBError)
        .context(format!(
            "error in delete_stale_registrars: server_id = {}",
            server_id.value
        ))
    }

    /// Refreshes the heartbeat of a known registrar; false when it is unknown.
    async fn touch_registrar(
        &self,
        server_id: &JobworkerpServerId,
        registrar_id: &str,
        now: i64,
    ) -> Result<bool> {
        sqlx::query::<Rdb>(
            "UPDATE `jobworkerp_node_registrar` SET `last_heartbeat_at` = ?
             WHERE `jobworkerp_server_id` = ? AND `registrar_id` = ?",
        )
        .bind(now)
        .bind(server_id.value)
        .bind(registrar_id)
        .execute(self.db_pool())
        .await
        .map(|r| r.rows_affected() > 0)
        .map_err(UiEventHandlerError::DBError)
        .context(format!(
            "error in touch_registrar: server_id = {}, registrar = {registrar_id}",
            server_id.value
        ))
    }

    async fn delete_registrar(
        &self,
        server_id: &JobworkerpServerId,
        registrar_id: &str,
    ) -> Result<bool> {
        sqlx::query::<Rdb>(
            "DELETE FROM `jobworkerp_node_registrar`
             WHERE `jobworkerp_server_id` = ? AND `registrar_id` = ?",
        )
        .bind(server_id.value)
        .bind(registrar_id)
        .execute(self.db_pool())
        .await
        .map(|r| r.rows_affected() > 0)
        .map_err(UiEventHandlerError::DBError)
        .context(format!(
            "error in delete_registrar: server_id = {}, registrar = {registrar_id}",
            server_id.value
        ))
    }

    /// Registrars of the node other than `registrar_id` whose last heartbeat
    /// is at or after `since`.
    async fn count_other_live_registrars(
        &self,
        server_id: &JobworkerpServerId,
        registrar_id: &str,
        since: i64,
    ) -> Result<i64> {
        sqlx::query_scalar::<Rdb, i64>(
            "SELECT COUNT(*) FROM `jobworkerp_node_registrar`
             WHERE `jobworkerp_server_id` = ? AND `registrar_id` <> ? AND `last_heartbeat_at` >= ?",
        )
        .bind(server_id.value)
        .bind(registrar_id)
        .bind(since)
        .fetch_one(self.db_pool())
        .await
        .map_err(UiEventHandlerError::DBError)
        .context(format!(
            "error in count_other_live_registrars: server_id = {}",
            server_id.value
        ))
    }

    async fn find_registrars_of(
        &self,
        server_id: &JobworkerpServerId,
    ) -> Result<Vec<RegistrarRecord>> {
        sqlx::query_as::<Rdb, RegistrarRow>(
            "SELECT * FROM `jobworkerp_node_registrar` WHERE `jobworkerp_server_id` = ?",
        )
        .bind(server_id.value)
        .fetch_all(self.db_pool())
        .await
        .map(|rows| rows.into_iter().map(RegistrarRecord::from).collect())
        .map_err(UiEventHandlerError::DBError)
        .context(format!(
            "error in find_registrars_of: server_id = {}",
            server_id.value
        ))
    }

    async fn find_registrars(&self) -> Result<Vec<RegistrarRecord>> {
        sqlx::query_as::<Rdb, RegistrarRow>("SELECT * FROM `jobworkerp_node_registrar`")
            .fetch_all(self.db_pool())
            .await
            .map(|rows| rows.into_iter().map(RegistrarRecord::from).collect())
            .map_err(UiEventHandlerError::DBError)
            .context("error in find_registrars")
    }
}

#[derive(Clone, Debug)]
pub struct JobworkerpNodeRepositoryImpl {
    pool: &'static RdbPool,
}

impl JobworkerpNodeRepositoryImpl {
    pub fn new(pool: &'static RdbPool) -> Self {
        Self { pool }
    }
}

impl UseRdbPool for JobworkerpNodeRepositoryImpl {
    fn db_pool(&self) -> &RdbPool {
        self.pool
    }
}

impl JobworkerpNodeRepository for JobworkerpNodeRepositoryImpl {}

#[cfg(test)]
mod tests {
    use super::super::rows::NodeRecord;
    use super::{JobworkerpNodeRepository, JobworkerpNodeRepositoryImpl};
    use infra_utils::infra::rdb::{RdbPool, UseRdbPool};
    use proto::jobworkerp_conductor::data::JobworkerpServerId;

    const SERVER_1: JobworkerpServerId = JobworkerpServerId { value: 1 };
    const SERVER_2: JobworkerpServerId = JobworkerpServerId { value: 2 };

    #[cfg(feature = "mysql")]
    const MYSQL_SCHEMA: &str = include_str!("../../../sql/mysql/002_schema.sql");
    #[cfg(feature = "mysql")]
    static MYSQL_POOL: tokio::sync::OnceCell<RdbPool> = tokio::sync::OnceCell::const_new();

    macro_rules! test_async {
        ($name:ident, $body:block) => {
            #[test]
            fn $name() {
                infra_utils::infra::test::TEST_RUNTIME.block_on(async $body);
            }
        };
    }

    #[cfg(not(feature = "mysql"))]
    async fn setup() -> JobworkerpNodeRepositoryImpl {
        let pool = Box::leak(Box::new(RdbPool::connect("sqlite::memory:").await.unwrap()));
        sqlx::raw_sql(sqlx::AssertSqlSafe(
            include_str!("../../../sql/sqlite/003_jobworkerp_node.sql").to_string(),
        ))
        .execute(&*pool)
        .await
        .unwrap();
        JobworkerpNodeRepositoryImpl::new(pool)
    }

    #[cfg(feature = "mysql")]
    async fn setup() -> JobworkerpNodeRepositoryImpl {
        let pool = MYSQL_POOL
            .get_or_init(|| async {
                let pool = infra_utils::infra::rdb::new_rdb_pool(
                    &infra_utils::infra::test::MYSQL_CONFIG,
                    None,
                )
                .await
                .expect("init mysql pool");
                sqlx::raw_sql(sqlx::AssertSqlSafe(MYSQL_SCHEMA.to_string()))
                    .execute(&pool)
                    .await
                    .expect("init mysql schema");
                pool
            })
            .await;
        sqlx::raw_sql(sqlx::AssertSqlSafe(
            "TRUNCATE TABLE `jobworkerp_node`; TRUNCATE TABLE `jobworkerp_node_registrar`;"
                .to_string(),
        ))
        .execute(pool)
        .await
        .expect("clean node tables");
        JobworkerpNodeRepositoryImpl::new(pool)
    }

    test_async!(a_node_is_created_then_updated_in_place, {
        let repo = setup().await;
        assert_eq!(repo.find_node(&SERVER_1).await.unwrap(), None);

        repo.upsert_node_tx(repo.db_pool(), &SERVER_1, 1, "0.26.0", 100)
            .await
            .unwrap();
        repo.upsert_node_tx(repo.db_pool(), &SERVER_1, 2, "0.27.0", 200)
            .await
            .unwrap();

        assert_eq!(
            repo.find_node(&SERVER_1).await.unwrap(),
            Some(NodeRecord {
                jobworkerp_server_id: SERVER_1,
                kind: 2,
                version: "0.27.0".to_string(),
                created_at: 100,
                updated_at: 200,
            })
        );
        assert_eq!(repo.find_nodes().await.unwrap().len(), 1);
    });

    test_async!(registrars_count_as_live_until_their_heartbeat_is_too_old, {
        let repo = setup().await;
        for registrar in ["a", "b"] {
            repo.upsert_registrar_tx(repo.db_pool(), &SERVER_1, registrar, 1_000)
                .await
                .unwrap();
        }
        // Registering again only refreshes the heartbeat.
        repo.upsert_registrar_tx(repo.db_pool(), &SERVER_1, "a", 5_000)
            .await
            .unwrap();

        let others = |registrar: &'static str, since: i64| {
            let repo = repo.clone();
            async move {
                repo.count_other_live_registrars(&SERVER_1, registrar, since)
                    .await
                    .unwrap()
            }
        };
        assert_eq!(others("x", 1_000).await, 2);
        assert_eq!(
            others("a", 1_000).await,
            1,
            "the asking registrar is left out"
        );
        assert_eq!(others("x", 1_001).await, 1);

        assert!(repo.touch_registrar(&SERVER_1, "b", 6_000).await.unwrap());
        assert!(!repo
            .touch_registrar(&SERVER_1, "unknown", 6_000)
            .await
            .unwrap());
        assert_eq!(others("a", 5_500).await, 1);

        let of_node = repo.find_registrars_of(&SERVER_1).await.unwrap();
        assert_eq!(of_node.len(), 2);
        let a = of_node.iter().find(|r| r.registrar_id == "a").unwrap();
        assert_eq!((a.registered_at, a.last_heartbeat_at), (1_000, 5_000));
        assert!(repo.find_registrars_of(&SERVER_2).await.unwrap().is_empty());
        assert_eq!(repo.find_registrars().await.unwrap().len(), 2);
    });

    test_async!(unregistering_removes_only_that_registrar, {
        let repo = setup().await;
        repo.upsert_registrar_tx(repo.db_pool(), &SERVER_1, "a", 1_000)
            .await
            .unwrap();
        repo.upsert_registrar_tx(repo.db_pool(), &SERVER_2, "a", 1_000)
            .await
            .unwrap();

        assert!(repo.delete_registrar(&SERVER_1, "a").await.unwrap());
        assert!(!repo.delete_registrar(&SERVER_1, "a").await.unwrap());
        let left = repo.find_registrars().await.unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].jobworkerp_server_id, SERVER_2);
    });

    test_async!(registrars_that_stopped_long_ago_are_pruned_per_node, {
        let repo = setup().await;
        repo.upsert_registrar_tx(repo.db_pool(), &SERVER_1, "crashed", 1_000)
            .await
            .unwrap();
        repo.upsert_registrar_tx(repo.db_pool(), &SERVER_1, "alive", 9_000)
            .await
            .unwrap();
        repo.upsert_registrar_tx(repo.db_pool(), &SERVER_2, "other-node", 1_000)
            .await
            .unwrap();

        let removed = repo
            .delete_stale_registrars_tx(repo.db_pool(), &SERVER_1, 5_000)
            .await
            .unwrap();

        assert_eq!(removed, 1);
        let left: Vec<_> = repo
            .find_registrars()
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.registrar_id)
            .collect();
        assert_eq!(left.len(), 2);
        assert!(left.contains(&"alive".to_string()));
        assert!(left.contains(&"other-node".to_string()));
    });
}
