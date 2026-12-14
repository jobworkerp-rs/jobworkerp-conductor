//! The plugins wanted on each jobworkerp server, and the install and uninstall operations.

use super::rows::{PluginOperationRow, ServerPluginRow};
use crate::error::{is_unique_violation, UiEventHandlerError};
use crate::infra::{IdGeneratorWrapper, UseIdGenerator};
use anyhow::{Context, Result};
use async_trait::async_trait;
use infra_utils::infra::rdb::{Rdb, RdbPool, UseRdbPool};
use proto::jobworkerp_conductor::data::PluginOperationStatus;
use sqlx::{Executor, QueryBuilder};

/// An operation as it is accepted.
#[derive(Debug, Clone)]
pub struct NewOperation<'a> {
    pub server_id: i64,
    pub plugin_id: &'a str,
    pub action: i32,
    pub version: Option<&'a str>,
    pub variant: Option<&'a str>,
    pub status: PluginOperationStatus,
    pub bytes_total: Option<u64>,
    pub source: i32,
    pub owner: &'a str,
    pub now: i64,
    /// Names the server in the error when it has an operation of the plugin in progress.
    pub server_label: &'a str,
}

/// How an operation ended.
#[derive(Debug, Clone, Default)]
pub struct Outcome {
    pub succeeded: bool,
    /// The step it ended at and the bytes sent by then; the last progress is kept when None.
    pub phase: Option<i32>,
    pub bytes_done: Option<u64>,
    pub sha256: Option<String>,
    pub previous_version: Option<String>,
    pub runner_id: Option<i64>,
    pub error_code: Option<String>,
    pub error_details: Option<String>,
    pub error: Option<String>,
    pub outcome_uncertain: bool,
}

/// Written on the operations a stopped conductor process left unfinished.
const INTERRUPTED_ERROR: &str = "the conductor process carrying out the operation stopped";

fn to_i64(bytes: u64) -> i64 {
    i64::try_from(bytes).unwrap_or(i64::MAX)
}

#[async_trait]
pub trait PluginInstallRepository: UseRdbPool + UseIdGenerator + Sync + Send {
    /// Fails with `AlreadyExists` when the server has an unfinished operation of the plugin.
    async fn create_operation_tx<'c, E: Executor<'c, Database = Rdb>>(
        &self,
        tx: E,
        op: &NewOperation<'_>,
    ) -> Result<i64> {
        let id = self.id_generator().generate_id()?;
        sqlx::query::<Rdb>(
            "INSERT INTO `plugin_operation` (`id`, `jobworkerp_server_id`, `plugin_id`, `action`,
                `version`, `variant`, `status`, `bytes_done`, `bytes_total`, `source`,
                `outcome_uncertain`, `active`, `owner`, `created_at`, `updated_at`)
             VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, 1, ?, ?, ?)",
        )
        .bind(id)
        .bind(op.server_id)
        .bind(op.plugin_id)
        .bind(op.action)
        .bind(op.version)
        .bind(op.variant)
        .bind(op.status as i32)
        .bind(op.bytes_total.map(to_i64))
        .bind(op.source)
        .bind(false)
        .bind(op.owner)
        .bind(op.now)
        .bind(op.now)
        .execute(tx)
        .await
        .map_err(|e| {
            if is_unique_violation(&e) {
                UiEventHandlerError::AlreadyExists(format!(
                    "plugin '{}' already has an operation in progress on server '{}'",
                    op.plugin_id, op.server_label
                ))
            } else {
                UiEventHandlerError::DBError(e)
            }
        })?;
        Ok(id)
    }

    /// Records the operations of one request with what they make wanted, all or none: an
    /// install (with a version and variant) sets the plugin wanted on its server, an uninstall
    /// removes it. Fails with `AlreadyExists` when a server has an operation of the plugin in
    /// progress.
    async fn accept_operations(&self, ops: &[NewOperation<'_>]) -> Result<Vec<i64>> {
        let mut tx = self
            .db_pool()
            .begin()
            .await
            .map_err(UiEventHandlerError::DBError)
            .context("cannot start recording the plugin operations")?;
        // In the order of the servers, whatever the order of the request: two requests over the
        // same servers then lock their rows in the same order and cannot deadlock.
        let mut order: Vec<usize> = (0..ops.len()).collect();
        order.sort_by_key(|i| (ops[*i].server_id, ops[*i].plugin_id));
        let mut ids = vec![0; ops.len()];
        for i in order {
            let op = &ops[i];
            ids[i] = self.create_operation_tx(&mut *tx, op).await?;
            match (op.version, op.variant) {
                (Some(version), Some(variant)) => {
                    let row = ServerPluginRow {
                        jobworkerp_server_id: op.server_id,
                        plugin_id: op.plugin_id.to_string(),
                        version: version.to_string(),
                        variant: variant.to_string(),
                        updated_at: op.now,
                    };
                    self.upsert_desired_tx(&mut *tx, &row).await?;
                }
                _ => {
                    self.delete_desired_tx(&mut *tx, op.server_id, op.plugin_id)
                        .await?
                }
            }
        }
        tx.commit()
            .await
            .map_err(UiEventHandlerError::DBError)
            .context("cannot record the plugin operations")?;
        Ok(ids)
    }

    async fn upsert_desired_tx<'c, E: Executor<'c, Database = Rdb>>(
        &self,
        tx: E,
        row: &ServerPluginRow,
    ) -> Result<()> {
        #[cfg(not(feature = "mysql"))]
        const UPSERT: &str = "INSERT INTO `jobworkerp_server_plugin`
            (`jobworkerp_server_id`, `plugin_id`, `version`, `variant`, `updated_at`) VALUES (?,?,?,?,?)
            ON CONFLICT(`jobworkerp_server_id`, `plugin_id`) DO UPDATE SET
            `version` = excluded.`version`, `variant` = excluded.`variant`,
            `updated_at` = excluded.`updated_at`";
        // VALUES() rather than a row alias: MariaDB has no row alias.
        #[cfg(feature = "mysql")]
        const UPSERT: &str = "INSERT INTO `jobworkerp_server_plugin`
            (`jobworkerp_server_id`, `plugin_id`, `version`, `variant`, `updated_at`) VALUES (?,?,?,?,?)
            ON DUPLICATE KEY UPDATE `version` = VALUES(`version`), `variant` = VALUES(`variant`),
            `updated_at` = VALUES(`updated_at`)";
        sqlx::query::<Rdb>(UPSERT)
            .bind(row.jobworkerp_server_id)
            .bind(&row.plugin_id)
            .bind(&row.version)
            .bind(&row.variant)
            .bind(row.updated_at)
            .execute(tx)
            .await
            .map_err(UiEventHandlerError::DBError)
            .context("error in upsert_desired_tx")?;
        Ok(())
    }

    async fn delete_desired_tx<'c, E: Executor<'c, Database = Rdb>>(
        &self,
        tx: E,
        server_id: i64,
        plugin_id: &str,
    ) -> Result<()> {
        sqlx::query::<Rdb>(
            "DELETE FROM `jobworkerp_server_plugin` WHERE `jobworkerp_server_id` = ? AND `plugin_id` = ?",
        )
        .bind(server_id)
        .bind(plugin_id)
        .execute(tx)
        .await
        .map_err(UiEventHandlerError::DBError)
        .context("error in delete_desired_tx")?;
        Ok(())
    }

    async fn find_desired(&self, server_ids: &[i64]) -> Result<Vec<ServerPluginRow>> {
        if server_ids.is_empty() {
            return Ok(vec![]);
        }
        let mut qb = QueryBuilder::<Rdb>::new(
            "SELECT * FROM `jobworkerp_server_plugin` WHERE `jobworkerp_server_id` IN (",
        );
        push_ids(&mut qb, server_ids);
        qb.push(") ORDER BY `jobworkerp_server_id`, `plugin_id`");
        qb.build_query_as::<ServerPluginRow>()
            .fetch_all(self.db_pool())
            .await
            .map_err(UiEventHandlerError::DBError)
            .context("error in find_desired")
    }

    /// Moves an unfinished operation on: its status, step and progress.
    async fn update_progress(
        &self,
        id: i64,
        status: PluginOperationStatus,
        phase: Option<i32>,
        bytes_done: u64,
        now: i64,
    ) -> Result<()> {
        sqlx::query::<Rdb>(
            "UPDATE `plugin_operation` SET `status` = ?, `phase` = ?, `bytes_done` = ?, `updated_at` = ?
             WHERE `id` = ? AND `active` = 1",
        )
        .bind(status as i32)
        .bind(phase)
        .bind(to_i64(bytes_done))
        .bind(now)
        .bind(id)
        .execute(self.db_pool())
        .await
        .map_err(UiEventHandlerError::DBError)
        .context("error in update_progress")?;
        Ok(())
    }

    /// Ends an unfinished operation. Returns false when it had ended already (taken as
    /// interrupted by another conductor process after a long silence).
    async fn finish_operation(&self, id: i64, outcome: &Outcome, now: i64) -> Result<bool> {
        let status = if outcome.succeeded {
            PluginOperationStatus::Succeeded
        } else {
            PluginOperationStatus::Failed
        };
        let done = sqlx::query::<Rdb>(
            "UPDATE `plugin_operation` SET `status` = ?, `phase` = COALESCE(?, `phase`),
                `bytes_done` = COALESCE(?, `bytes_done`), `sha256` = ?, `previous_version` = ?,
                `runner_id` = ?, `error_code` = ?, `error_details` = ?, `error` = ?,
                `outcome_uncertain` = ?, `active` = NULL, `updated_at` = ?, `finished_at` = ?
             WHERE `id` = ? AND `active` = 1",
        )
        .bind(status as i32)
        .bind(outcome.phase)
        .bind(outcome.bytes_done.map(to_i64))
        .bind(&outcome.sha256)
        .bind(&outcome.previous_version)
        .bind(outcome.runner_id)
        .bind(&outcome.error_code)
        .bind(&outcome.error_details)
        .bind(&outcome.error)
        .bind(outcome.outcome_uncertain)
        .bind(now)
        .bind(now)
        .bind(id)
        .execute(self.db_pool())
        .await
        .map_err(UiEventHandlerError::DBError)
        .context("error in finish_operation")?;
        Ok(done.rows_affected() > 0)
    }

    /// Shows that these operations are still being carried out.
    async fn touch(&self, ids: &[i64], now: i64) -> Result<u64> {
        if ids.is_empty() {
            return Ok(0);
        }
        let mut qb = QueryBuilder::<Rdb>::new("UPDATE `plugin_operation` SET `updated_at` = ");
        qb.push_bind(now).push(" WHERE `active` = 1 AND `id` IN (");
        push_ids(&mut qb, ids);
        qb.push(")");
        let done = qb
            .build()
            .execute(self.db_pool())
            .await
            .map_err(UiEventHandlerError::DBError)
            .context("error in touch")?;
        Ok(done.rows_affected())
    }

    /// Ends as interrupted the unfinished operations not updated since `before`, whoever owns
    /// them, but those in `running`: nothing carries the others on any more.
    async fn interrupt_stale(&self, before: i64, now: i64, running: &[i64]) -> Result<u64> {
        let mut qb = QueryBuilder::<Rdb>::new("");
        push_interrupt(&mut qb, now);
        qb.push(" AND `updated_at` < ").push_bind(before);
        if !running.is_empty() {
            qb.push(" AND `id` NOT IN (");
            push_ids(&mut qb, running);
            qb.push(")");
        }
        execute_interrupt(self.db_pool(), qb, "interrupt_stale").await
    }

    /// Ends as interrupted the unfinished operations of `owner`, as its process stops.
    async fn interrupt_owned(&self, owner: &str, now: i64) -> Result<u64> {
        let mut qb = QueryBuilder::<Rdb>::new("");
        push_interrupt(&mut qb, now);
        qb.push(" AND `owner` = ").push_bind(owner.to_string());
        execute_interrupt(self.db_pool(), qb, "interrupt_owned").await
    }

    async fn find_operations_by_ids(&self, ids: &[i64]) -> Result<Vec<PluginOperationRow>> {
        if ids.is_empty() {
            return Ok(vec![]);
        }
        let mut qb = QueryBuilder::<Rdb>::new("SELECT * FROM `plugin_operation` WHERE `id` IN (");
        push_ids(&mut qb, ids);
        qb.push(") ORDER BY `created_at` DESC, `id` DESC");
        qb.build_query_as::<PluginOperationRow>()
            .fetch_all(self.db_pool())
            .await
            .map_err(UiEventHandlerError::DBError)
            .context("error in find_operations_by_ids")
    }

    /// The newest operations first. By creation time: ids do not grow with time.
    async fn find_operations(
        &self,
        server_id: Option<i64>,
        plugin_id: Option<&str>,
        limit: i64,
    ) -> Result<Vec<PluginOperationRow>> {
        let mut qb = QueryBuilder::<Rdb>::new("SELECT * FROM `plugin_operation` WHERE 1 = 1");
        if let Some(server_id) = server_id {
            qb.push(" AND `jobworkerp_server_id` = ")
                .push_bind(server_id);
        }
        if let Some(plugin_id) = plugin_id {
            qb.push(" AND `plugin_id` = ")
                .push_bind(plugin_id.to_string());
        }
        qb.push(" ORDER BY `created_at` DESC, `id` DESC LIMIT ")
            .push_bind(limit);
        qb.build_query_as::<PluginOperationRow>()
            .fetch_all(self.db_pool())
            .await
            .map_err(UiEventHandlerError::DBError)
            .context("error in find_operations")
    }

    /// The newest operation of each plugin on each of the servers.
    async fn last_operations(&self, server_ids: &[i64]) -> Result<Vec<PluginOperationRow>> {
        if server_ids.is_empty() {
            return Ok(vec![]);
        }
        // The one no later operation of the same server and plugin follows.
        let mut qb = QueryBuilder::<Rdb>::new(
            "SELECT p.* FROM `plugin_operation` p WHERE p.`jobworkerp_server_id` IN (",
        );
        push_ids(&mut qb, server_ids);
        qb.push(
            ") AND NOT EXISTS (SELECT 1 FROM `plugin_operation` q
                WHERE q.`jobworkerp_server_id` = p.`jobworkerp_server_id` AND q.`plugin_id` = p.`plugin_id`
                AND (q.`created_at` > p.`created_at` OR (q.`created_at` = p.`created_at` AND q.`id` > p.`id`)))
             ORDER BY p.`jobworkerp_server_id`, p.`plugin_id`",
        );
        qb.build_query_as::<PluginOperationRow>()
            .fetch_all(self.db_pool())
            .await
            .map_err(UiEventHandlerError::DBError)
            .context("error in last_operations")
    }
}

/// The ids of an `IN (...)` list, without its parentheses.
fn push_ids(qb: &mut QueryBuilder<Rdb>, ids: &[i64]) {
    let mut list = qb.separated(", ");
    for id in ids {
        list.push_bind(*id);
    }
}

fn push_interrupt(qb: &mut QueryBuilder<Rdb>, now: i64) {
    qb.push("UPDATE `plugin_operation` SET `status` = ")
        .push_bind(PluginOperationStatus::Interrupted as i32)
        .push(", `error_code` = 'INTERRUPTED', `error` = ")
        .push_bind(INTERRUPTED_ERROR)
        .push(", `outcome_uncertain` = ")
        .push_bind(true)
        .push(", `active` = NULL, `updated_at` = ")
        .push_bind(now)
        .push(", `finished_at` = ")
        .push_bind(now)
        .push(" WHERE `active` = 1");
}

async fn execute_interrupt(
    pool: &RdbPool,
    mut qb: QueryBuilder<Rdb>,
    action: &'static str,
) -> Result<u64> {
    let done = qb
        .build()
        .execute(pool)
        .await
        .map_err(UiEventHandlerError::DBError)
        .context(action)?;
    Ok(done.rows_affected())
}

#[derive(Clone)]
pub struct PluginInstallRepositoryImpl {
    id_generator: IdGeneratorWrapper,
    pool: &'static RdbPool,
}

impl PluginInstallRepositoryImpl {
    pub fn new(id_generator: IdGeneratorWrapper, pool: &'static RdbPool) -> Self {
        Self { id_generator, pool }
    }
}

impl UseRdbPool for PluginInstallRepositoryImpl {
    fn db_pool(&self) -> &RdbPool {
        self.pool
    }
}

impl UseIdGenerator for PluginInstallRepositoryImpl {
    fn id_generator(&self) -> &IdGeneratorWrapper {
        &self.id_generator
    }
}

impl PluginInstallRepository for PluginInstallRepositoryImpl {}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::jobworkerp_conductor::data::{PluginOperation, PluginOperationAction};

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
    async fn setup() -> PluginInstallRepositoryImpl {
        let pool = Box::leak(Box::new(RdbPool::connect("sqlite::memory:").await.unwrap()));
        sqlx::raw_sql(sqlx::AssertSqlSafe(
            include_str!("../../../sql/sqlite/005_plugin_install.sql").to_string(),
        ))
        .execute(&*pool)
        .await
        .unwrap();
        PluginInstallRepositoryImpl::new(IdGeneratorWrapper::new(), pool)
    }

    #[cfg(feature = "mysql")]
    async fn setup() -> PluginInstallRepositoryImpl {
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
            "TRUNCATE TABLE `jobworkerp_server_plugin`; TRUNCATE TABLE `plugin_operation`;"
                .to_string(),
        ))
        .execute(pool)
        .await
        .expect("clean plugin tables");
        PluginInstallRepositoryImpl::new(IdGeneratorWrapper::new(), pool)
    }

    fn install<'a>(
        server_id: i64,
        plugin_id: &'a str,
        owner: &'a str,
        now: i64,
    ) -> NewOperation<'a> {
        NewOperation {
            server_id,
            plugin_id,
            action: PluginOperationAction::Install as i32,
            version: Some("0.1.2"),
            variant: Some("cpu"),
            status: PluginOperationStatus::Pending,
            bytes_total: Some(1000),
            source: 1,
            owner,
            now,
            server_label: "a",
        }
    }

    async fn operation(repo: &PluginInstallRepositoryImpl, id: i64) -> PluginOperationRow {
        repo.find_operations_by_ids(&[id]).await.unwrap().remove(0)
    }

    fn desired(server: i64, plugin: &str, version: &str, at: i64) -> ServerPluginRow {
        ServerPluginRow {
            jobworkerp_server_id: server,
            plugin_id: plugin.to_string(),
            version: version.to_string(),
            variant: "cpu".to_string(),
            updated_at: at,
        }
    }

    test_async!(the_wanted_plugins_are_written_replaced_and_removed, {
        let repo = setup().await;
        let pool = repo.db_pool();
        repo.upsert_desired_tx(pool, &desired(1, "whisper", "0.1.1", 10))
            .await
            .unwrap();
        repo.upsert_desired_tx(pool, &desired(1, "whisper", "0.1.2", 20))
            .await
            .unwrap();
        repo.upsert_desired_tx(pool, &desired(2, "whisper", "0.1.2", 30))
            .await
            .unwrap();
        assert_eq!(
            repo.find_desired(&[1]).await.unwrap(),
            [desired(1, "whisper", "0.1.2", 20)]
        );
        repo.delete_desired_tx(pool, 1, "whisper").await.unwrap();
        assert_eq!(repo.find_desired(&[1]).await.unwrap(), []);
        assert_eq!(repo.find_desired(&[1, 2]).await.unwrap().len(), 1);
        assert_eq!(repo.find_desired(&[]).await.unwrap(), []);
    });

    test_async!(an_operation_moves_on_and_ends_once, {
        let repo = setup().await;
        let id = repo
            .create_operation_tx(repo.db_pool(), &install(1, "whisper", "me", 100))
            .await
            .unwrap();
        repo.update_progress(id, PluginOperationStatus::Running, Some(3), 400, 110)
            .await
            .unwrap();
        let running = operation(&repo, id).await;
        assert_eq!(running.status, PluginOperationStatus::Running as i32);
        assert_eq!(
            (running.phase, running.bytes_done, running.updated_at),
            (Some(3), 400, 110)
        );

        let outcome = Outcome {
            succeeded: true,
            phase: Some(4),
            bytes_done: Some(1000),
            sha256: Some("a".repeat(64)),
            previous_version: Some("0.1.1".to_string()),
            runner_id: Some(7),
            ..Default::default()
        };
        assert!(repo.finish_operation(id, &outcome, 120).await.unwrap());
        // An ended operation is neither moved on nor ended again.
        assert!(!repo
            .finish_operation(id, &Outcome::default(), 130)
            .await
            .unwrap());
        repo.update_progress(id, PluginOperationStatus::Running, Some(1), 0, 140)
            .await
            .unwrap();
        let PluginOperation { data, .. } = operation(&repo, id).await.into();
        let data = data.unwrap();
        assert_eq!(data.status, PluginOperationStatus::Succeeded as i32);
        assert_eq!(data.runner_id, Some(7));
        assert_eq!(data.previous_version.as_deref(), Some("0.1.1"));
        assert_eq!((data.finished_at, data.updated_at), (Some(120), 120));
        assert_eq!((data.bytes_done, data.bytes_total), (1000, Some(1000)));
        assert_eq!(data.phase, Some(4));

        // Without them, the end keeps the last progress.
        let other = repo
            .create_operation_tx(repo.db_pool(), &install(2, "whisper", "me", 200))
            .await
            .unwrap();
        repo.update_progress(other, PluginOperationStatus::Running, Some(2), 300, 210)
            .await
            .unwrap();
        repo.finish_operation(other, &Outcome::default(), 220)
            .await
            .unwrap();
        let kept = operation(&repo, other).await;
        assert_eq!((kept.phase, kept.bytes_done), (Some(2), 300));
    });

    test_async!(only_one_unfinished_operation_per_server_and_plugin, {
        let repo = setup().await;
        let pool = repo.db_pool();
        let first = repo
            .create_operation_tx(pool, &install(1, "whisper", "me", 100))
            .await
            .unwrap();
        let err = repo
            .create_operation_tx(pool, &install(1, "whisper", "me", 101))
            .await
            .unwrap_err();
        assert!(
            matches!(
                err.downcast_ref::<UiEventHandlerError>(),
                Some(UiEventHandlerError::AlreadyExists(_))
            ),
            "{err:?}"
        );
        // Another server or plugin is free, and so is the same once the first ends.
        repo.create_operation_tx(pool, &install(2, "whisper", "me", 102))
            .await
            .unwrap();
        repo.create_operation_tx(pool, &install(1, "other", "me", 103))
            .await
            .unwrap();
        repo.finish_operation(first, &Outcome::default(), 104)
            .await
            .unwrap();
        repo.create_operation_tx(pool, &install(1, "whisper", "me", 105))
            .await
            .unwrap();
    });

    test_async!(
        operations_are_accepted_with_what_they_make_wanted_or_not_at_all,
        {
            let repo = setup().await;
            let ids = repo
                .accept_operations(&[
                    install(1, "whisper", "me", 100),
                    install(2, "whisper", "me", 100),
                ])
                .await
                .unwrap();
            assert_eq!(ids.len(), 2);
            assert_eq!(repo.find_desired(&[1, 2]).await.unwrap().len(), 2);
            // The ids follow the request, whatever order the rows were written in.
            let reversed = repo
                .accept_operations(&[
                    install(5, "whisper", "me", 150),
                    install(4, "whisper", "me", 150),
                ])
                .await
                .unwrap();
            assert_eq!(operation(&repo, reversed[0]).await.jobworkerp_server_id, 5);
            assert_eq!(operation(&repo, reversed[1]).await.jobworkerp_server_id, 4);
            // Server 2 is busy, so nothing of the request is kept, server 3's included.
            let err = repo
                .accept_operations(&[
                    install(3, "whisper", "me", 200),
                    install(2, "whisper", "me", 200),
                ])
                .await
                .unwrap_err();
            assert!(err.to_string().contains("server 'a'"), "{err:#}");
            assert_eq!(repo.find_desired(&[3]).await.unwrap(), []);
            assert_eq!(repo.find_operations(None, None, 10).await.unwrap().len(), 4);
            // An uninstall removes what was wanted.
            for id in ids {
                repo.finish_operation(id, &Outcome::default(), 300)
                    .await
                    .unwrap();
            }
            let uninstall = NewOperation {
                action: PluginOperationAction::Uninstall as i32,
                version: None,
                variant: None,
                bytes_total: None,
                ..install(1, "whisper", "me", 400)
            };
            repo.accept_operations(&[uninstall]).await.unwrap();
            assert_eq!(repo.find_desired(&[1, 2]).await.unwrap().len(), 1);
        }
    );

    test_async!(
        stale_and_owned_operations_are_interrupted_and_fresh_ones_kept,
        {
            let repo = setup().await;
            let pool = repo.db_pool();
            let stale = repo
                .create_operation_tx(pool, &install(1, "a", "gone", 100))
                .await
                .unwrap();
            let fresh = repo
                .create_operation_tx(pool, &install(1, "b", "alive", 100))
                .await
                .unwrap();
            let mine = repo
                .create_operation_tx(pool, &install(1, "c", "me", 100))
                .await
                .unwrap();
            let held = repo
                .create_operation_tx(pool, &install(1, "d", "me", 100))
                .await
                .unwrap();
            // The live processes show they are still working; the stopped one cannot. `held`
            // missed its mark but is still running here, so it is not taken as stale.
            assert_eq!(repo.touch(&[fresh, mine], 500).await.unwrap(), 2);
            assert_eq!(repo.touch(&[], 500).await.unwrap(), 0);
            assert_eq!(repo.interrupt_stale(400, 600, &[held]).await.unwrap(), 1);
            assert_eq!(
                operation(&repo, held).await.status,
                PluginOperationStatus::Pending as i32
            );
            let interrupted = operation(&repo, stale).await;
            assert_eq!(
                interrupted.status,
                PluginOperationStatus::Interrupted as i32
            );
            assert!(interrupted.outcome_uncertain);
            assert_eq!(interrupted.error_code.as_deref(), Some("INTERRUPTED"));
            assert_eq!(interrupted.finished_at, Some(600));
            assert_eq!(
                operation(&repo, fresh).await.status,
                PluginOperationStatus::Pending as i32
            );

            assert_eq!(repo.interrupt_owned("me", 700).await.unwrap(), 2);
            assert_eq!(
                operation(&repo, mine).await.status,
                PluginOperationStatus::Interrupted as i32
            );
            assert_eq!(
                operation(&repo, fresh).await.status,
                PluginOperationStatus::Pending as i32
            );
            // An interrupted operation frees its server and plugin.
            repo.create_operation_tx(pool, &install(1, "a", "me", 800))
                .await
                .unwrap();
        }
    );

    test_async!(
        operations_are_listed_newest_first_and_the_last_per_plugin,
        {
            let repo = setup().await;
            let pool = repo.db_pool();
            let mut ids = vec![];
            for (at, (server, plugin)) in [(1, "a"), (1, "a"), (1, "b"), (2, "a")]
                .into_iter()
                .enumerate()
            {
                let id = repo
                    .create_operation_tx(pool, &install(server, plugin, "me", 100 + at as i64))
                    .await
                    .unwrap();
                repo.finish_operation(id, &Outcome::default(), 200)
                    .await
                    .unwrap();
                ids.push(id);
            }
            let listed =
                |rows: Vec<PluginOperationRow>| rows.iter().map(|r| r.id).collect::<Vec<_>>();
            assert_eq!(
                listed(repo.find_operations(None, None, 10).await.unwrap()),
                [ids[3], ids[2], ids[1], ids[0]]
            );
            assert_eq!(
                listed(repo.find_operations(Some(1), Some("a"), 10).await.unwrap()),
                [ids[1], ids[0]]
            );
            assert_eq!(
                listed(repo.find_operations(None, None, 1).await.unwrap()),
                [ids[3]]
            );
            assert_eq!(
                listed(repo.last_operations(&[1]).await.unwrap()),
                [ids[1], ids[2]]
            );
            assert_eq!(repo.last_operations(&[1, 2]).await.unwrap().len(), 3);
            assert_eq!(
                listed(
                    repo.find_operations_by_ids(&[ids[0], ids[2]])
                        .await
                        .unwrap()
                ),
                [ids[2], ids[0]]
            );
        }
    );
}
