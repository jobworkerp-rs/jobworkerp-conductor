use super::rows::CronSchedulerRow;
use crate::error::{is_unique_violation, UiEventHandlerError};
use crate::infra::Connection;
use crate::infra::IdGeneratorWrapper;
use crate::infra::UseIdGenerator;
use anyhow::{Context, Result};
use async_trait::async_trait;
use infra_utils::infra::rdb::Rdb;
use infra_utils::infra::rdb::RdbPool;
use infra_utils::infra::rdb::RdbTransaction;
use infra_utils::infra::rdb::UseRdbPool;
use proto::jobworkerp_conductor::data::cron_scheduler_data::ExecutionTarget;
use proto::jobworkerp_conductor::data::{
    CronScheduler, CronSchedulerData, CronSchedulerId, JobworkerpServerId,
};
use sqlx::{Executor, QueryBuilder, Row};
use std::collections::{BTreeSet, HashMap};

/// Ids bound per `IN (...)` query, well below the bind limits of SQLite and MySQL.
const IN_CHUNK: usize = 500;

/// Extract flat DB column values from oneof execution_target.
/// Returns (workflow_url, channel, worker_name, using).
/// Note: channel is Option<String> because CronSchedulerData.channel is an optional proto field.
fn flatten_execution_target(
    data: &CronSchedulerData,
) -> (String, Option<String>, Option<String>, Option<String>) {
    match &data.execution_target {
        Some(ExecutionTarget::Workflow(wf)) => {
            (wf.workflow_url.clone(), wf.channel.clone(), None, None)
        }
        Some(ExecutionTarget::Worker(w)) => (
            "".to_string(),
            None,
            Some(w.worker_name.clone()),
            w.using.as_ref().filter(|s| !s.is_empty()).cloned(),
        ),
        None => {
            // Fallback to deprecated fields 3/4
            (data.workflow_url.clone(), data.channel.clone(), None, None)
        }
    }
}

/// The value of the legacy `cron_scheduler.jobworkerp_server_id` column. The column is NOT NULL
/// and never read; it holds the first server so that an older conductor still runs on one.
fn legacy_server_column(data: &CronSchedulerData) -> i64 {
    data.jobworkerp_server_ids
        .first()
        .or(data.jobworkerp_server_id.as_ref())
        .map_or(0, |id| id.value)
}

/// Rows of the scheduler table with the servers of each, in stored order.
fn with_servers(
    rows: Vec<CronSchedulerRow>,
    mut servers: HashMap<i64, Vec<JobworkerpServerId>>,
) -> Result<Vec<CronScheduler>> {
    rows.into_iter()
        .map(|row| {
            let ids = servers.remove(&row.id).unwrap_or_default();
            row.to_proto(ids)
        })
        .collect()
}

/// The rows with their servers, read on `conn` so both come from the same state.
pub(crate) async fn attach_servers(
    conn: &mut Connection,
    rows: Vec<CronSchedulerRow>,
) -> Result<Vec<CronScheduler>> {
    let ids: Vec<i64> = rows.iter().map(|row| row.id).collect();
    let servers = find_scheduler_servers(conn, &ids).await?;
    with_servers(rows, servers)
}

async fn begin(pool: &RdbPool) -> Result<RdbTransaction<'static>> {
    Ok(pool.begin().await.map_err(UiEventHandlerError::DBError)?)
}

/// Attaches the servers to `rows` and ends the read. Reads run in one transaction so that the
/// scheduler rows and their servers come from the same state: read apart, a concurrent update
/// could make a scheduler look serverless.
async fn finish_read(
    mut tx: RdbTransaction<'static>,
    rows: Vec<CronSchedulerRow>,
) -> Result<Vec<CronScheduler>> {
    let found = attach_servers(&mut tx, rows).await?;
    tx.commit().await.map_err(UiEventHandlerError::DBError)?;
    Ok(found)
}

async fn insert_servers(
    conn: &mut Connection,
    id: &CronSchedulerId,
    servers: &[JobworkerpServerId],
) -> Result<()> {
    if servers.is_empty() {
        return Ok(());
    }
    let mut insert = QueryBuilder::<Rdb>::new(
        "INSERT INTO `cron_scheduler_server` \
         (`cron_scheduler_id`, `jobworkerp_server_id`, `position`) ",
    );
    insert.push_values(servers.iter().enumerate(), |mut row, (position, server)| {
        row.push_bind(id.value)
            .push_bind(server.value)
            .push_bind(position as i32);
    });
    insert
        .build()
        .execute(&mut *conn)
        .await
        .map_err(UiEventHandlerError::DBError)
        .context(format!("error in insert_servers: id = {}", id.value))?;
    Ok(())
}

/// See [`CronSchedulerRepository::find_servers`].
async fn find_scheduler_servers(
    conn: &mut Connection,
    scheduler_ids: &[i64],
) -> Result<HashMap<i64, Vec<JobworkerpServerId>>> {
    let mut servers: HashMap<i64, Vec<JobworkerpServerId>> = HashMap::new();
    for chunk in scheduler_ids.chunks(IN_CHUNK) {
        let mut query = QueryBuilder::<Rdb>::new(
            "SELECT `cron_scheduler_id`, `jobworkerp_server_id` FROM `cron_scheduler_server` \
             WHERE `cron_scheduler_id` IN (",
        );
        let mut ids = query.separated(", ");
        for id in chunk {
            ids.push_bind(*id);
        }
        query.push(") ORDER BY `cron_scheduler_id`, `position`");
        let rows = query
            .build()
            .fetch_all(&mut *conn)
            .await
            .map_err(UiEventHandlerError::DBError)
            .context("error in find_servers")?;
        for row in rows {
            servers
                .entry(row.get::<i64, _>(0))
                .or_default()
                .push(JobworkerpServerId {
                    value: row.get::<i64, _>(1),
                });
        }
    }
    Ok(servers)
}

/// Storage of cron schedulers and their servers (`cron_scheduler_server`). Writes take a
/// transaction's connection so that a scheduler and its servers change together; the rules
/// deciding what may be written live in the app layer.
#[async_trait]
pub trait CronSchedulerRepository: UseRdbPool + UseIdGenerator + Sync + Send {
    /// Inserts the scheduler row only; its servers are written by [`Self::replace_servers`].
    async fn create(
        &self,
        conn: &mut Connection,
        cron_scheduler: &CronSchedulerData,
    ) -> Result<CronSchedulerId> {
        let id: i64 = self.id_generator().generate_id()?;
        let (db_workflow_url, db_channel, db_worker_name, db_using) =
            flatten_execution_target(cron_scheduler);
        let res = sqlx::query::<Rdb>(
            "INSERT INTO `cron_scheduler` (
            `id`,
            `name`,
            `jobworkerp_server_id`,
            `workflow_url`,
            `channel`,
            `crontab`,
            `enabled`,
            `description`,
            `created_at`,
            `updated_at`,
            `args`,
            `worker_name`,
            `using`,
            `job_timeout_sec`
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        )
        .bind(id)
        .bind(&cron_scheduler.name)
        .bind(legacy_server_column(cron_scheduler))
        .bind(&db_workflow_url)
        .bind(&db_channel)
        .bind(&cron_scheduler.crontab)
        .bind(cron_scheduler.enabled)
        .bind(&cron_scheduler.description)
        .bind(cron_scheduler.created_at)
        .bind(cron_scheduler.updated_at)
        .bind(&cron_scheduler.args)
        .bind(&db_worker_name)
        .bind(&db_using)
        .bind(cron_scheduler.job_timeout_sec.map(i64::from))
        .execute(&mut *conn)
        .await;
        match res {
            Ok(r) if r.rows_affected() > 0 => Ok(CronSchedulerId { value: id }),
            Ok(_) => Err(UiEventHandlerError::RuntimeError(format!(
                "Cannot insert cron_scheduler (logic error?): {cron_scheduler:?}"
            ))
            .into()),
            Err(e) => {
                // Check for unique constraint violation
                if is_unique_violation(&e) {
                    return Err(UiEventHandlerError::AlreadyExists(format!(
                        "CronScheduler name '{}' already exists",
                        cron_scheduler.name
                    ))
                    .into());
                }
                return Err(UiEventHandlerError::DBError(e).into());
            }
        }
    }

    /// Updates the scheduler row only and returns whether it exists. On MySQL an update that
    /// changes nothing still counts as found (the connection reports matched rows).
    async fn update(
        &self,
        conn: &mut Connection,
        id: &CronSchedulerId,
        cron_scheduler: &CronSchedulerData,
    ) -> Result<bool> {
        let (db_workflow_url, db_channel, db_worker_name, db_using) =
            flatten_execution_target(cron_scheduler);
        sqlx::query(
            "UPDATE `cron_scheduler` SET
            `name` = ?,
            `jobworkerp_server_id` = ?,
            `workflow_url` = ?,
            `channel` = ?,
            `crontab` = ?,
            `enabled` = ?,
            `description` = ?,
            `created_at` = ?,
            `updated_at` = ?,
            `args` = ?,
            `worker_name` = ?,
            `using` = ?,
            `job_timeout_sec` = ?
            WHERE `id` = ?;",
        )
        .bind(&cron_scheduler.name)
        .bind(legacy_server_column(cron_scheduler))
        .bind(&db_workflow_url)
        .bind(&db_channel)
        .bind(&cron_scheduler.crontab)
        .bind(cron_scheduler.enabled)
        .bind(&cron_scheduler.description)
        .bind(cron_scheduler.created_at)
        .bind(cron_scheduler.updated_at)
        .bind(&cron_scheduler.args)
        .bind(&db_worker_name)
        .bind(&db_using)
        .bind(cron_scheduler.job_timeout_sec.map(i64::from))
        .bind(id.value)
        .execute(&mut *conn)
        .await
        .map(|r| r.rows_affected() > 0)
        .map_err(UiEventHandlerError::DBError)
        .context(format!("error in update: id = {}", id.value))
    }

    /// Replaces the scheduler's servers with `servers`, keeping their order.
    async fn replace_servers(
        &self,
        conn: &mut Connection,
        id: &CronSchedulerId,
        servers: &[JobworkerpServerId],
    ) -> Result<()> {
        sqlx::query::<Rdb>("DELETE FROM `cron_scheduler_server` WHERE `cron_scheduler_id` = ?")
            .bind(id.value)
            .execute(&mut *conn)
            .await
            .map_err(UiEventHandlerError::DBError)?;
        insert_servers(conn, id, servers).await
    }

    /// Writes the servers of a scheduler that has none yet, keeping their order.
    async fn insert_servers(
        &self,
        conn: &mut Connection,
        id: &CronSchedulerId,
        servers: &[JobworkerpServerId],
    ) -> Result<()> {
        insert_servers(conn, id, servers).await
    }

    /// The servers of each of `scheduler_ids` in stored order. Schedulers without any are absent.
    async fn find_servers(
        &self,
        conn: &mut Connection,
        scheduler_ids: &[i64],
    ) -> Result<HashMap<i64, Vec<JobworkerpServerId>>> {
        find_scheduler_servers(conn, scheduler_ids).await
    }

    /// The ones of `servers` that are not stored jobworkerp servers.
    async fn find_missing_servers(
        &self,
        conn: &mut Connection,
        servers: &[JobworkerpServerId],
    ) -> Result<Vec<JobworkerpServerId>> {
        let mut stored = BTreeSet::new();
        for chunk in servers.chunks(IN_CHUNK) {
            let mut query =
                QueryBuilder::<Rdb>::new("SELECT `id` FROM `jobworkerp_server` WHERE `id` IN (");
            let mut ids = query.separated(", ");
            for server in chunk {
                ids.push_bind(server.value);
            }
            query.push(")");
            let rows = query
                .build()
                .fetch_all(&mut *conn)
                .await
                .map_err(UiEventHandlerError::DBError)
                .context("error in find_missing_servers")?;
            stored.extend(rows.into_iter().map(|row| row.get::<i64, _>(0)));
        }
        Ok(servers
            .iter()
            .filter(|server| !stored.contains(&server.value))
            .copied()
            .collect())
    }

    async fn delete(&self, id: &CronSchedulerId) -> Result<bool> {
        let mut tx = begin(self.db_pool()).await?;
        let deleted = self.delete_tx(&mut tx, id).await?;
        tx.commit().await.map_err(UiEventHandlerError::DBError)?;
        Ok(deleted)
    }

    /// Deletes the scheduler and its servers.
    async fn delete_tx(&self, conn: &mut Connection, id: &CronSchedulerId) -> Result<bool> {
        let del = sqlx::query::<Rdb>("DELETE FROM `cron_scheduler` WHERE `id` = ?;")
            .bind(id.value)
            .execute(&mut *conn)
            .await
            .map(|r| r.rows_affected() > 0)
            .map_err(UiEventHandlerError::DBError)?;
        self.replace_servers(conn, id, &[]).await?;
        Ok(del)
    }

    async fn find(&self, id: &CronSchedulerId) -> Result<Option<CronScheduler>> {
        let mut tx = begin(self.db_pool()).await?;
        let row = self.find_row_tx(&mut *tx, id).await?;
        let found = finish_read(tx, row.into_iter().collect()).await?;
        Ok(found.into_iter().next())
    }

    async fn find_by_name(&self, name: &str) -> Result<Option<CronScheduler>> {
        let mut tx = begin(self.db_pool()).await?;
        let row = self.find_by_name_tx(&mut *tx, name).await?;
        let found = finish_read(tx, row.into_iter().collect()).await?;
        Ok(found.into_iter().next())
    }

    async fn find_row_tx<'c, E: Executor<'c, Database = Rdb>>(
        &self,
        tx: E,
        id: &CronSchedulerId,
    ) -> Result<Option<CronSchedulerRow>> {
        sqlx::query_as::<Rdb, CronSchedulerRow>("SELECT * FROM `cron_scheduler` WHERE `id` = ?;")
            .bind(id.value)
            .fetch_optional(tx)
            .await
            .map_err(UiEventHandlerError::DBError)
            .context(format!("error in find: id = {}", id.value))
    }

    async fn find_by_name_tx<'c, E: Executor<'c, Database = Rdb>>(
        &self,
        tx: E,
        name: &str,
    ) -> Result<Option<CronSchedulerRow>> {
        sqlx::query_as::<Rdb, CronSchedulerRow>(
            "SELECT * FROM `cron_scheduler` WHERE `name` = ? LIMIT 1;",
        )
        .bind(name)
        .fetch_optional(tx)
        .await
        .map_err(UiEventHandlerError::DBError)
        .context(format!("error in find_by_name: name = {name}"))
    }

    async fn find_list(
        &self,
        limit: Option<&i32>,
        offset: Option<&i64>,
    ) -> Result<Vec<CronScheduler>> {
        let mut tx = begin(self.db_pool()).await?;
        let rows = self.find_row_list_tx(&mut *tx, limit, offset).await?;
        finish_read(tx, rows).await
    }

    async fn find_row_list_tx<'c, E: Executor<'c, Database = Rdb>>(
        &self,
        tx: E,
        limit: Option<&i32>,
        offset: Option<&i64>,
    ) -> Result<Vec<CronSchedulerRow>> {
        if let Some(l) = limit {
            sqlx::query_as::<_, CronSchedulerRow>(
                "SELECT * FROM `cron_scheduler` ORDER BY `id` DESC LIMIT ? OFFSET ?;",
            )
            .bind(l)
            .bind(offset.unwrap_or(&0i64))
            .fetch_all(tx)
        } else {
            // fetch all!
            sqlx::query_as::<_, CronSchedulerRow>(
                "SELECT * FROM `cron_scheduler` ORDER BY `id` DESC;",
            )
            .fetch_all(tx)
        }
        .await
        .map_err(UiEventHandlerError::DBError)
        .context(format!("error in find_list: ({limit:?}, {offset:?})"))
    }

    async fn count_list_tx<'c, E: Executor<'c, Database = Rdb>>(&self, tx: E) -> Result<i64> {
        sqlx::query_scalar("SELECT count(*) as count FROM `cron_scheduler`;")
            .fetch_one(tx)
            .await
            .map_err(UiEventHandlerError::DBError)
            .context("error in count_list".to_string())
    }
}

pub struct CronSchedulerRepositoryImpl {
    id_generator: IdGeneratorWrapper,
    pool: &'static RdbPool,
}

pub trait UseCronSchedulerRepository {
    fn cron_scheduler_repository(&self) -> &CronSchedulerRepositoryImpl;
}

impl CronSchedulerRepositoryImpl {
    pub fn new(id_generator: IdGeneratorWrapper, pool: &'static RdbPool) -> Self {
        Self { id_generator, pool }
    }
}

impl UseRdbPool for CronSchedulerRepositoryImpl {
    fn db_pool(&self) -> &RdbPool {
        self.pool
    }
}

impl UseIdGenerator for CronSchedulerRepositoryImpl {
    fn id_generator(&self) -> &IdGeneratorWrapper {
        &self.id_generator
    }
}

impl CronSchedulerRepository for CronSchedulerRepositoryImpl {}

#[cfg(test)]
mod test {
    use super::CronSchedulerRepository;
    use super::CronSchedulerRepositoryImpl;
    use crate::infra::IdGeneratorWrapper;
    use crate::infra::UseIdGenerator;
    use anyhow::Context;
    use anyhow::Result;
    use infra_utils::infra::rdb::RdbPool;
    use infra_utils::infra::rdb::UseRdbPool;
    use proto::jobworkerp_conductor::data::cron_scheduler_data::ExecutionTarget;
    use proto::jobworkerp_conductor::data::CronSchedulerData;
    use proto::jobworkerp_conductor::data::WorkerExecution;
    use proto::jobworkerp_conductor::data::WorkflowExecution;
    use proto::jobworkerp_conductor::data::{CronSchedulerId, JobworkerpServerId};

    #[cfg(not(feature = "mysql"))]
    #[test]
    fn sqlite_migration_preserves_existing_rows() -> Result<()> {
        infra_utils::infra::test::TEST_RUNTIME.block_on(migration_preserves_existing_rows())
    }

    #[cfg(not(feature = "mysql"))]
    async fn migration_preserves_existing_rows() -> Result<()> {
        // Each pooled connection to `sqlite::memory:` opens a separate database.
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        sqlx::raw_sql("CREATE TABLE cron_scheduler (id BIGINT PRIMARY KEY, name TEXT NOT NULL); INSERT INTO cron_scheduler VALUES (1, 'existing');")
            .execute(&pool)
            .await?;
        sqlx::raw_sql(include_str!(
            "../../../sql/migration/sqlite/004_add_job_timeout_sec.sql"
        ))
        .execute(&pool)
        .await?;
        let row: (String, Option<i64>) =
            sqlx::query_as("SELECT name, job_timeout_sec FROM cron_scheduler WHERE id = 1")
                .fetch_one(&pool)
                .await?;
        assert_eq!(("existing".to_string(), None), row);
        Ok(())
    }

    #[cfg(feature = "mysql")]
    #[test]
    fn mysql_migration_fills_only_schedules_without_targets() -> Result<()> {
        use infra_utils::infra::test::{setup_test_rdb_from, truncate_tables, TEST_RUNTIME};
        TEST_RUNTIME.block_on(async {
            let pool = setup_test_rdb_from("sql/mysql").await;
            truncate_tables(pool, vec!["cron_scheduler", "cron_scheduler_server"]).await;
            sqlx::raw_sql(
                "INSERT INTO cron_scheduler (id, name, jobworkerp_server_id, workflow_url, crontab, enabled, created_at, updated_at) VALUES \
                 (1, 'without_targets', 5, '', '0 0 * * * *', 1, 0, 0), \
                 (2, 'with_targets', 6, '', '0 0 * * * *', 1, 0, 0); \
                 INSERT INTO cron_scheduler_server (cron_scheduler_id, jobworkerp_server_id, position) VALUES (2, 9, 0);",
            )
            .execute(pool)
            .await?;

            for _ in 0..2 {
                sqlx::raw_sql(include_str!(
                    "../../../sql/migration/mysql/006_add_cron_scheduler_server.sql"
                ))
                .execute(pool)
                .await?;
            }

            let rows: Vec<(i64, i64, i32)> = sqlx::query_as(
                "SELECT cron_scheduler_id, jobworkerp_server_id, position \
                 FROM cron_scheduler_server ORDER BY cron_scheduler_id, position",
            )
            .fetch_all(pool)
            .await?;
            assert_eq!(rows, [(1, 5, 0), (2, 9, 0)]);
            truncate_tables(pool, vec!["cron_scheduler", "cron_scheduler_server"]).await;
            Ok(())
        })
    }

    fn servers(values: &[i64]) -> Vec<JobworkerpServerId> {
        values
            .iter()
            .map(|&value| JobworkerpServerId { value })
            .collect()
    }

    fn with_servers(name: &str, values: &[i64]) -> CronSchedulerData {
        CronSchedulerData {
            name: name.to_string(),
            jobworkerp_server_id: servers(values).first().copied(),
            jobworkerp_server_ids: servers(values),
            crontab: "0 * * * * *".to_string(),
            enabled: true,
            execution_target: Some(ExecutionTarget::Worker(WorkerExecution {
                worker_name: "w".to_string(),
                r#using: None,
            })),
            ..Default::default()
        }
    }

    async fn stored_servers(
        repository: &CronSchedulerRepositoryImpl,
        id: &CronSchedulerId,
    ) -> Result<Vec<JobworkerpServerId>> {
        Ok(repository
            .find(id)
            .await?
            .and_then(|found| found.data)
            .map(|data| data.jobworkerp_server_ids)
            .unwrap_or_default())
    }

    async fn _test_servers(pool: &'static RdbPool) -> Result<()> {
        let repository = CronSchedulerRepositoryImpl::new(IdGeneratorWrapper::new(), pool);
        let mut tx = pool.begin().await?;
        let a = repository
            .create(&mut tx, &with_servers("a", &[12, 11]))
            .await?;
        repository
            .replace_servers(&mut tx, &a, &servers(&[12, 11]))
            .await?;
        let b = repository
            .create(&mut tx, &with_servers("b", &[13]))
            .await?;
        repository
            .replace_servers(&mut tx, &b, &servers(&[13]))
            .await?;
        tx.commit().await?;

        let found = repository.find(&a).await?.unwrap().data.unwrap();
        assert_eq!(found.jobworkerp_server_ids, servers(&[12, 11]));
        assert_eq!(
            found.jobworkerp_server_id,
            Some(JobworkerpServerId { value: 12 })
        );
        let by_name = repository.find_by_name("a").await?.unwrap().data.unwrap();
        assert_eq!(by_name.jobworkerp_server_ids, servers(&[12, 11]));
        let legacy: i64 =
            sqlx::query_scalar("SELECT jobworkerp_server_id FROM cron_scheduler WHERE id = ?")
                .bind(a.value)
                .fetch_one(pool)
                .await?;
        assert_eq!(legacy, 12, "the legacy column holds the first server");
        let listed: std::collections::HashMap<String, Vec<JobworkerpServerId>> = repository
            .find_list(None, None)
            .await?
            .into_iter()
            .filter_map(|found| found.data)
            .map(|data| (data.name, data.jobworkerp_server_ids))
            .collect();
        assert_eq!(listed["a"], servers(&[12, 11]));
        assert_eq!(listed["b"], servers(&[13]));

        // The legacy column is written for older conductors but never read.
        sqlx::query("UPDATE cron_scheduler SET jobworkerp_server_id = 99 WHERE id = ?")
            .bind(a.value)
            .execute(pool)
            .await?;
        assert_eq!(stored_servers(&repository, &a).await?, servers(&[12, 11]));

        let mut tx = pool.begin().await?;
        assert!(
            repository
                .update(&mut tx, &a, &with_servers("a", &[11]))
                .await?
        );
        repository
            .replace_servers(&mut tx, &a, &servers(&[11]))
            .await?;
        tx.commit().await?;
        assert_eq!(stored_servers(&repository, &a).await?, servers(&[11]));

        // An update that changes nothing still finds the row (MySQL counts matched rows).
        let mut tx = pool.begin().await?;
        assert!(
            repository
                .update(&mut tx, &a, &with_servers("a", &[11]))
                .await?
        );
        let missing = CronSchedulerId { value: -1 };
        assert!(
            !repository
                .update(&mut tx, &missing, &with_servers("x", &[11]))
                .await?
        );
        tx.commit().await?;

        sqlx::query("DELETE FROM jobworkerp_server WHERE id = 11")
            .execute(pool)
            .await?;
        sqlx::query(
            "INSERT INTO jobworkerp_server (id, name, host, port, ssl_enabled, enabled, created_at, updated_at) \
             VALUES (11, 'cron-server-test', '127.0.0.1', '9000', 0, 1, 0, 0)",
        )
        .execute(pool)
        .await?;
        let mut tx = pool.begin().await?;
        let missing_servers = repository
            .find_missing_servers(&mut tx, &servers(&[11, 77]))
            .await?;
        tx.commit().await?;
        assert_eq!(missing_servers, servers(&[77]));

        assert!(repository.delete(&a).await?);
        let left: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM cron_scheduler_server WHERE cron_scheduler_id = ?",
        )
        .bind(a.value)
        .fetch_one(pool)
        .await?;
        assert_eq!(left, 0, "deleting a scheduler deletes its servers");
        assert!(repository.delete(&b).await?);
        sqlx::query("DELETE FROM jobworkerp_server WHERE id = 11")
            .execute(pool)
            .await?;
        Ok(())
    }

    async fn _test_repository(pool: &'static RdbPool) -> Result<()> {
        let repository = CronSchedulerRepositoryImpl::new(IdGeneratorWrapper::new(), pool);
        let db = repository.db_pool();

        // Test 1: URL execution mode (via execution_target oneof)
        let data = Some(CronSchedulerData {
            name: "hoge1".to_string(),
            jobworkerp_server_id: Some(proto::jobworkerp_conductor::data::JobworkerpServerId {
                value: 3,
            }),
            workflow_url: String::new(), // deprecated field
            channel: None,               // deprecated field
            crontab: "hoge5".to_string(),
            enabled: true,
            description: Some("hoge7".to_string()),
            created_at: 0,
            updated_at: 0,
            args: Some(r#"{"test": "value"}"#.to_string()),
            job_timeout_sec: Some(0),
            jobworkerp_server_ids: vec![],
            execution_target: Some(ExecutionTarget::Workflow(WorkflowExecution {
                workflow_url: "hoge3".to_string(),
                channel: Some("hoge4".to_string()),
            })),
        });

        let mut tx = db.begin().await.context("error in test")?;
        let id = repository.create(&mut tx, &data.clone().unwrap()).await?;
        assert!(id.value > 0);
        tx.commit().await.context("error in test delete commit")?;

        let id1 = id;

        // find and verify execution_target
        let found = repository.find(&id1).await?;
        let found_data = found.as_ref().unwrap().data.as_ref().unwrap();
        assert!(matches!(
            &found_data.execution_target,
            Some(ExecutionTarget::Workflow(wf)) if wf.workflow_url == "hoge3"
        ));
        assert_eq!(Some(0), found_data.job_timeout_sec);

        // Test 2: Update to worker execution mode
        tx = db.begin().await.context("error in test")?;
        let update = CronSchedulerData {
            name: "fuga1".to_string(),
            jobworkerp_server_id: Some(proto::jobworkerp_conductor::data::JobworkerpServerId {
                value: 4,
            }),
            workflow_url: String::new(),
            channel: None,
            crontab: "fuga5".to_string(),
            enabled: false,
            description: Some("fuga7".to_string()),
            created_at: 0,
            updated_at: 0,
            args: Some(r#"{"updated": "args"}"#.to_string()),
            job_timeout_sec: Some(u32::MAX),
            jobworkerp_server_ids: vec![],
            execution_target: Some(ExecutionTarget::Worker(WorkerExecution {
                worker_name: "my-worker".to_string(),
                r#using: Some("chat".to_string()),
            })),
        };
        let updated = repository.update(&mut tx, &id1, &update).await?;
        assert!(updated);
        tx.commit().await.context("error in test delete commit")?;

        // find and verify worker execution_target
        let found = repository.find(&id1).await?;
        let found_data = found.as_ref().unwrap().data.as_ref().unwrap();
        assert!(matches!(
            &found_data.execution_target,
            Some(ExecutionTarget::Worker(w)) if w.worker_name == "my-worker" && w.r#using == Some("chat".to_string())
        ));
        assert_eq!(Some(u32::MAX), found_data.job_timeout_sec);

        let mut clear_timeout = update.clone();
        clear_timeout.job_timeout_sec = None;
        tx = db.begin().await.context("error in test")?;
        repository.update(&mut tx, &id1, &clear_timeout).await?;
        tx.commit().await.context("error clearing timeout")?;
        let found = repository.find(&id1).await?;
        assert_eq!(
            None,
            found
                .and_then(|scheduler| scheduler.data)
                .and_then(|data| data.job_timeout_sec)
        );

        let count = repository.count_list_tx(repository.db_pool()).await?;
        assert_eq!(1, count);

        // delete record
        tx = db.begin().await.context("error in test")?;
        let del = repository.delete_tx(&mut tx, &id1).await?;
        tx.commit().await.context("error in test delete commit")?;
        assert!(del, "delete error");

        // Test 3: Worker execution mode without using (single-method runner)
        let worker_data = CronSchedulerData {
            name: "worker_only".to_string(),
            jobworkerp_server_id: Some(proto::jobworkerp_conductor::data::JobworkerpServerId {
                value: 5,
            }),
            workflow_url: String::new(),
            channel: None,
            crontab: "0 * * * *".to_string(),
            enabled: true,
            description: None,
            created_at: 0,
            updated_at: 0,
            args: None,
            job_timeout_sec: None,
            jobworkerp_server_ids: vec![],
            execution_target: Some(ExecutionTarget::Worker(WorkerExecution {
                worker_name: "cleanup-command".to_string(),
                r#using: None,
            })),
        };

        tx = db.begin().await.context("error in test")?;
        let id2 = repository.create(&mut tx, &worker_data).await?;
        tx.commit().await.context("error in test commit")?;

        let found = repository.find(&id2).await?;
        let found_data = found.as_ref().unwrap().data.as_ref().unwrap();
        assert!(matches!(
            &found_data.execution_target,
            Some(ExecutionTarget::Worker(w)) if w.worker_name == "cleanup-command" && w.r#using.is_none()
        ));

        // cleanup
        tx = db.begin().await.context("error in test")?;
        repository.delete_tx(&mut tx, &id2).await?;
        tx.commit().await.context("error in test commit")?;

        // Test 4: Legacy fallback (execution_target=None, deprecated workflow_url non-empty)
        // Simulate old data inserted without execution_target
        tx = db.begin().await.context("error in test")?;
        let legacy_id: i64 = repository.id_generator().generate_id()?;
        sqlx::query::<infra_utils::infra::rdb::Rdb>(
            "INSERT INTO `cron_scheduler` (
                `id`, `name`, `jobworkerp_server_id`, `workflow_url`, `channel`,
                `crontab`, `enabled`, `description`, `created_at`, `updated_at`, `args`
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        )
        .bind(legacy_id)
        .bind("legacy_scheduler")
        .bind(1i64)
        .bind("https://legacy.example.com/workflow.yml")
        .bind(Some("legacy-channel"))
        .bind("0 * * * *")
        .bind(true)
        .bind(None::<String>)
        .bind(0i64)
        .bind(0i64)
        .bind(None::<String>)
        .execute(&mut *tx)
        .await?;
        tx.commit().await.context("error in test commit")?;

        let legacy_cid = proto::jobworkerp_conductor::data::CronSchedulerId { value: legacy_id };
        let found = repository.find(&legacy_cid).await?;
        let found_data = found.as_ref().unwrap().data.as_ref().unwrap();
        // to_proto() should construct WorkflowExecution from deprecated fields
        assert!(matches!(
            &found_data.execution_target,
            Some(ExecutionTarget::Workflow(wf)) if wf.workflow_url == "https://legacy.example.com/workflow.yml"
                && wf.channel == Some("legacy-channel".to_string())
        ));

        // cleanup
        tx = db.begin().await.context("error in test")?;
        repository.delete_tx(&mut tx, &legacy_cid).await?;
        tx.commit().await.context("error in test commit")?;

        Ok(())
    }

    #[test]
    fn run_test() -> Result<()> {
        use infra_utils::infra::test::setup_test_rdb_from;
        use infra_utils::infra::test::TEST_RUNTIME;
        TEST_RUNTIME.block_on(async {
            let rdb_pool = if cfg!(feature = "mysql") {
                let pool = setup_test_rdb_from("sql/mysql").await;
                sqlx::raw_sql(
                    "TRUNCATE TABLE cron_scheduler; TRUNCATE TABLE cron_scheduler_server;",
                )
                .execute(pool)
                .await?;
                pool
            } else {
                let pool = setup_test_rdb_from("sql/sqlite").await;
                sqlx::raw_sql("DELETE FROM cron_scheduler; DELETE FROM cron_scheduler_server;")
                    .execute(pool)
                    .await?;
                pool
            };
            _test_repository(rdb_pool).await?;
            _test_servers(rdb_pool).await
        })
    }
}
