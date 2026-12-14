//! The RDB the app integration tests run on: a temporary SQLite file, or the
//! MySQL of `TEST_MYSQL_URL` with the `mysql` feature.

use std::future::Future;
use std::sync::Mutex;

use infra_utils::infra::rdb::RdbPool;
use infra_utils::infra::test::TEST_RUNTIME;

#[cfg(not(feature = "mysql"))]
const MIGRATIONS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../infra/sql/sqlite");
#[cfg(feature = "mysql")]
const MIGRATIONS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../infra/sql/mysql");

/// Every test cleans the shared tables first, so two at once would wipe each
/// other's rows.
static LOCK: Mutex<()> = Mutex::new(());

/// Runs a test that uses the shared pool. The pool is static, and sqlx hands
/// its connections back through tasks on the runtime that made them, so all
/// such tests share one runtime instead of each having its own.
pub fn run(test: impl Future<Output = ()>) {
    let _guard = LOCK.lock().unwrap_or_else(|e| e.into_inner());
    TEST_RUNTIME.block_on(test);
}

/// The pool of the process, created and migrated on first use.
pub async fn setup_pool() -> &'static RdbPool {
    infra_utils::infra::test::setup_test_rdb_from(MIGRATIONS).await
}

#[cfg(not(feature = "mysql"))]
pub async fn clean_test_tables(pool: &RdbPool) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(
        "DELETE FROM `execution_ref`;
         DELETE FROM `cron_scheduler`;
         DELETE FROM `cron_scheduler_server`;
         DELETE FROM `jobworkerp_server`;
         DELETE FROM `jobworkerp_node`;
         DELETE FROM `jobworkerp_node_registrar`;
         DELETE FROM `jobworkerp_server_plugin`;
         DELETE FROM `plugin_operation`;"
            .to_string(),
    ))
    .execute(pool)
    .await
    .expect("clean sqlite test tables");
}

#[cfg(feature = "mysql")]
pub async fn clean_test_tables(pool: &RdbPool) {
    infra_utils::infra::test::truncate_tables(
        pool,
        vec![
            "execution_ref",
            "cron_scheduler",
            "cron_scheduler_server",
            "jobworkerp_server",
            "jobworkerp_node",
            "jobworkerp_node_registrar",
            "jobworkerp_server_plugin",
            "plugin_operation",
        ],
    )
    .await;
}
