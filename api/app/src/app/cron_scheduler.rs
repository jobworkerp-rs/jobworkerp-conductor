use crate::app::cache_invalidation::clear_cached_lookups;
use anyhow::Result;
use async_trait::async_trait;
use infra::error::UiEventHandlerError;
use infra::infra::cron_scheduler::rdb::{
    CronSchedulerRepository, CronSchedulerRepositoryImpl, UseCronSchedulerRepository,
};
use infra::infra::Connection;
use infra_utils::infra::rdb::UseRdbPool;
use memory_utils::cache::stretto::UseMemoryCache;
use memory_utils::lock::RwLockWithKey;
use proto::jobworkerp_conductor::data::{
    CronScheduler, CronSchedulerData, CronSchedulerId, JobworkerpServerId,
};
use shared::notification::service::ConfigChangeNotificationService;
use std::{sync::Arc, time::Duration};
use stretto::TokioCache;

#[async_trait]
pub trait CronSchedulerApp:
    UseCronSchedulerRepository
    + UseMemoryCache<Arc<String>, CronScheduler>
    + Send
    + Sync
    + Sized
    + 'static
{
    fn notification_service(&self) -> &Arc<dyn ConfigChangeNotificationService>;
    fn validate_execution_target(data: &CronSchedulerData) -> Result<()>;
    async fn create_cron_scheduler(
        &self,
        cron_scheduler: &CronSchedulerData,
    ) -> Result<CronSchedulerId>;
    async fn update_cron_scheduler(
        &self,
        id: &CronSchedulerId,
        cron_scheduler: &Option<CronSchedulerData>,
    ) -> Result<bool>;
    async fn delete_cron_scheduler(&self, id: &CronSchedulerId) -> Result<bool>;
    /// Validates everything that can be checked without storage: execution target, crontab and
    /// the server list, which must be normalized first (see [`prepare_cron_scheduler`]).
    /// Failures are `InvalidArgument` so that the gRPC layer reports them as client errors.
    fn validate_data(data: &CronSchedulerData) -> Result<()> {
        Self::validate_execution_target(data)?;
        shared::validation::validate_crontab(&data.crontab)
            .and_then(|()| {
                shared::validation::validate_cron_scheduler_servers(&data.jobworkerp_server_ids)
            })
            .map_err(|msg| UiEventHandlerError::InvalidArgument(msg).into())
    }

    fn find_cache_key(id: &i64) -> String;
    fn find_by_name_cache_key(name: &str) -> String;
    async fn find_cron_scheduler(
        &self,
        id: &CronSchedulerId,
        ttl: Option<&Duration>,
    ) -> Result<Option<CronScheduler>>
    where
        Self: Send + 'static;
    async fn find_cron_scheduler_by_name(
        &self,
        name: &str,
        ttl: Option<&Duration>,
    ) -> Result<Option<CronScheduler>>
    where
        Self: Send + 'static;
    async fn find_cron_scheduler_list(
        &self,
        limit: Option<&i32>,
        offset: Option<&i64>,
        _ttl: Option<&Duration>,
    ) -> Result<Vec<CronScheduler>>
    where
        Self: Send + 'static;
    async fn find_cron_scheduler_all_list(
        &self,
        _ttl: Option<&Duration>,
    ) -> Result<Vec<CronScheduler>>
    where
        Self: Send + 'static;
    async fn count(&self) -> Result<i64>
    where
        Self: Send + 'static;
}
pub struct CronSchedulerAppImpl {
    cron_scheduler_repository: CronSchedulerRepositoryImpl,
    memory_cache: TokioCache<Arc<String>, CronScheduler>,
    key_lock: RwLockWithKey<Arc<String>>,
    default_ttl: Duration,
    // Phase 4: 通知サービス（コンストラクタ注入）
    notification_service: Arc<dyn ConfigChangeNotificationService>,
}

impl CronSchedulerAppImpl {
    const DEFAULT_TTL_SEC: u64 = 60; // XXX fix it
    pub fn new(
        cron_scheduler_repository: CronSchedulerRepositoryImpl,
        memory_cache: TokioCache<Arc<String>, CronScheduler>,
        notification_service: Arc<dyn ConfigChangeNotificationService>,
    ) -> Self {
        Self {
            cron_scheduler_repository,
            memory_cache,
            key_lock: RwLockWithKey::new(16 * 1024), // XXX fix it
            default_ttl: Duration::from_secs(Self::DEFAULT_TTL_SEC),
            notification_service,
        }
    }
}

impl UseCronSchedulerRepository for CronSchedulerAppImpl {
    fn cron_scheduler_repository(&self) -> &CronSchedulerRepositoryImpl {
        &self.cron_scheduler_repository
    }
}
#[async_trait]
impl CronSchedulerApp for CronSchedulerAppImpl {
    fn notification_service(&self) -> &Arc<dyn ConfigChangeNotificationService> {
        &self.notification_service
    }

    // Intentionally duplicates gRPC-layer validation so App layer is independently safe
    // (e.g. when called from TOML import without gRPC).
    shared::define_validate_execution_target_app!(
        CronSchedulerData,
        proto::jobworkerp_conductor::data::cron_scheduler_data
    );

    fn find_cache_key(id: &i64) -> String {
        ["cron_scheduler_id:", &id.to_string()].join("")
    }

    fn find_by_name_cache_key(name: &str) -> String {
        ["cron_scheduler_name:", name].join("")
    }

    async fn find_cron_scheduler(
        &self,
        id: &CronSchedulerId,
        ttl: Option<&Duration>,
    ) -> Result<Option<CronScheduler>>
    where
        Self: Send + 'static,
    {
        let k = Arc::new(Self::find_cache_key(&id.value));
        self.with_cache_if_some(&k, ttl, || async {
            self.cron_scheduler_repository().find(id).await
        })
        .await
    }

    async fn find_cron_scheduler_by_name(
        &self,
        name: &str,
        ttl: Option<&Duration>,
    ) -> Result<Option<CronScheduler>>
    where
        Self: Send + 'static,
    {
        let k = Arc::new(Self::find_by_name_cache_key(name));
        self.with_cache_if_some(&k, ttl, || async {
            self.cron_scheduler_repository().find_by_name(name).await
        })
        .await
    }

    async fn find_cron_scheduler_list(
        &self,
        limit: Option<&i32>,
        offset: Option<&i64>,
        _ttl: Option<&Duration>,
    ) -> Result<Vec<CronScheduler>>
    where
        Self: Send + 'static,
    {
        // TODO list cache
        self.cron_scheduler_repository()
            .find_list(limit, offset)
            .await
    }

    async fn find_cron_scheduler_all_list(
        &self,
        _ttl: Option<&Duration>,
    ) -> Result<Vec<CronScheduler>>
    where
        Self: Send + 'static,
    {
        // TODO list cache
        self.cron_scheduler_repository().find_list(None, None).await
    }

    async fn count(&self) -> Result<i64>
    where
        Self: Send + 'static,
    {
        // TODO cache
        self.cron_scheduler_repository()
            .count_list_tx(self.cron_scheduler_repository().db_pool())
            .await
    }

    async fn create_cron_scheduler(
        &self,
        cron_scheduler: &CronSchedulerData,
    ) -> Result<CronSchedulerId> {
        let data = prepare_cron_scheduler(cron_scheduler)?;

        let repository = self.cron_scheduler_repository();
        let mut tx = repository
            .db_pool()
            .begin()
            .await
            .map_err(UiEventHandlerError::DBError)?;
        let id = insert_cron_scheduler(repository, &mut tx, &data).await?;
        tx.commit().await.map_err(UiEventHandlerError::DBError)?;

        // The running schedulers take the server list from the event, so it carries the
        // normalized data rather than what the client sent.
        let event =
            shared::config_events_proto::ConfigChangeEventWrapper::create_cron_scheduler_created(
                data.name.clone(),
                Some(id),
                Some(data),
                None,
            );
        if let Err(e) = self.notification_service().notify(event).await {
            tracing::warn!("Failed to send cron_scheduler created notification: {}", e);
        }

        Ok(id)
    }

    async fn update_cron_scheduler(
        &self,
        id: &CronSchedulerId,
        cron_scheduler: &Option<CronSchedulerData>,
    ) -> Result<bool> {
        let Some(w) = cron_scheduler else {
            self.clear_cached(id, &[]).await;
            // all empty, no update
            return Ok(false);
        };
        let data = prepare_cron_scheduler(w)?;
        // An update may rename the entity, so lookups cached under the
        // previous name go stale as well.
        let repository = self.cron_scheduler_repository();
        let previous_name = match repository.find_row_tx(repository.db_pool(), id).await {
            Ok(found) => found.map(|row| row.name),
            Err(e) => {
                tracing::warn!(
                    "Failed to read cron_scheduler {} before updating; a lookup cached \
                     under its previous name may stay stale until it expires: {:?}",
                    id.value,
                    e
                );
                None
            }
        };
        let mut tx = repository
            .db_pool()
            .begin()
            .await
            .map_err(UiEventHandlerError::DBError)?;
        if !update_cron_scheduler_in(repository, &mut tx, id, &data).await? {
            tx.rollback().await.map_err(UiEventHandlerError::DBError)?;
            return Ok(false);
        }
        tx.commit().await.map_err(UiEventHandlerError::DBError)?;
        let mut names = vec![data.name.as_str()];
        names.extend(previous_name.as_deref());
        self.clear_cached(id, &names).await;

        let event =
            shared::config_events_proto::ConfigChangeEventWrapper::create_cron_scheduler_updated(
                data.name.clone(),
                Some(*id),
                Some(data),
                None,
            );
        if let Err(e) = self.notification_service().notify(event).await {
            tracing::warn!("Failed to send cron_scheduler updated notification: {}", e);
        }

        Ok(true)
    }

    async fn delete_cron_scheduler(&self, id: &CronSchedulerId) -> Result<bool> {
        // 削除前にデータを取得（通知用）
        let existing = self.cron_scheduler_repository().find(id).await;

        let r = self.cron_scheduler_repository().delete(id).await;

        match r {
            Ok(true) => {
                let name = existing
                    .as_ref()
                    .ok()
                    .and_then(Option::as_ref)
                    .and_then(|found| found.data.as_ref())
                    .map(|data| data.name.as_str());
                self.clear_cached(id, name.as_slice()).await;

                // 🚀 Phase 4: 削除イベント通知（完全データ送信）
                if let Ok(Some(existing_data)) = existing {
                    let event = shared::config_events_proto::ConfigChangeEventWrapper::create_cron_scheduler_deleted(
                        existing_data.data.as_ref().unwrap().name.clone(),
                        Some(*id)
                    );
                    if let Err(e) = self.notification_service().notify(event).await {
                        tracing::warn!("Failed to send cron_scheduler deleted notification: {}", e);
                    }
                }

                Ok(true)
            }
            other => other,
        }
    }
}

/// The scheduler as it is stored: the servers normalized (see
/// [`shared::validation::normalize_cron_scheduler_servers`]) and everything checkable without
/// storage validated. Every way of saving a scheduler goes through here first.
pub fn prepare_cron_scheduler(data: &CronSchedulerData) -> Result<CronSchedulerData> {
    let mut data = data.clone();
    shared::validation::normalize_cron_scheduler_servers(&mut data);
    CronSchedulerAppImpl::validate_data(&data)?;
    Ok(data)
}

/// Inserts a prepared scheduler and its servers. Every server must exist; otherwise the
/// result is `InvalidArgument` and the caller's transaction must be rolled back.
pub async fn insert_cron_scheduler(
    repository: &CronSchedulerRepositoryImpl,
    conn: &mut Connection,
    data: &CronSchedulerData,
) -> Result<CronSchedulerId> {
    let id = repository.create(&mut *conn, data).await?;
    ensure_servers_exist(repository, conn, &data.jobworkerp_server_ids).await?;
    repository
        .insert_servers(conn, &id, &data.jobworkerp_server_ids)
        .await?;
    Ok(id)
}

/// Updates a prepared scheduler and its servers, and returns whether the scheduler exists.
/// Only servers added to the stored list must exist: a server deleted after it was chosen must
/// not keep the scheduler from being saved (it is skipped when firing). On `InvalidArgument`
/// the caller's transaction must be rolled back.
async fn update_cron_scheduler_in(
    repository: &CronSchedulerRepositoryImpl,
    conn: &mut Connection,
    id: &CronSchedulerId,
    data: &CronSchedulerData,
) -> Result<bool> {
    // The row is written before anything is read: a deferred SQLite transaction that reads
    // first fails at once ("database is locked") when another connection writes, and on MySQL
    // the row lock keeps concurrent updates of one scheduler in order.
    if !repository.update(&mut *conn, id, data).await? {
        return Ok(false);
    }
    let stored = repository
        .find_servers(&mut *conn, &[id.value])
        .await?
        .remove(&id.value)
        .unwrap_or_default();
    let added: Vec<JobworkerpServerId> = data
        .jobworkerp_server_ids
        .iter()
        .filter(|server| !stored.contains(server))
        .copied()
        .collect();
    ensure_servers_exist(repository, conn, &added).await?;
    if stored != data.jobworkerp_server_ids {
        repository
            .replace_servers(conn, id, &data.jobworkerp_server_ids)
            .await?;
    }
    Ok(true)
}

async fn ensure_servers_exist(
    repository: &CronSchedulerRepositoryImpl,
    conn: &mut Connection,
    servers: &[JobworkerpServerId],
) -> Result<()> {
    let missing = repository.find_missing_servers(conn, servers).await?;
    if missing.is_empty() {
        return Ok(());
    }
    let ids: Vec<String> = missing.iter().map(|id| id.value.to_string()).collect();
    Err(UiEventHandlerError::InvalidArgument(format!(
        "jobworkerp server not found: {}",
        ids.join(", ")
    ))
    .into())
}

impl CronSchedulerAppImpl {
    /// Drops the cached lookups by id and by each of `names`.
    async fn clear_cached(&self, id: &CronSchedulerId, names: &[&str]) {
        clear_cached_lookups::<_, CronScheduler>(
            self,
            Self::find_cache_key(&id.value),
            names,
            Self::find_by_name_cache_key,
        )
        .await;
    }
}

impl UseMemoryCache<Arc<String>, CronScheduler> for CronSchedulerAppImpl {
    fn cache(&self) -> &TokioCache<Arc<String>, CronScheduler> {
        &self.memory_cache
    }
    #[doc = " default cache ttl"]
    fn default_ttl(&self) -> Option<&Duration> {
        Some(&self.default_ttl)
    }
    fn key_lock(&self) -> &RwLockWithKey<Arc<String>> {
        &self.key_lock
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::jobworkerp_conductor::data::{cron_scheduler_data, WorkerExecution};

    fn data(crontab: &str) -> CronSchedulerData {
        CronSchedulerData {
            crontab: crontab.to_string(),
            jobworkerp_server_ids: vec![JobworkerpServerId { value: 1 }],
            execution_target: Some(cron_scheduler_data::ExecutionTarget::Worker(
                WorkerExecution {
                    worker_name: "w".to_string(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
    }

    #[test]
    fn validate_data_accepts_six_field_crontab() {
        assert!(CronSchedulerAppImpl::validate_data(&data("0 */5 * * * *")).is_ok());
    }

    #[test]
    fn validate_data_reports_invalid_input_as_invalid_argument() {
        let no_target = CronSchedulerData {
            crontab: "0 */5 * * * *".to_string(),
            jobworkerp_server_ids: vec![JobworkerpServerId { value: 1 }],
            ..Default::default()
        };
        let no_server = CronSchedulerData {
            jobworkerp_server_ids: vec![],
            ..data("0 */5 * * * *")
        };
        for invalid in [data("invalid"), no_target, no_server] {
            let err = CronSchedulerAppImpl::validate_data(&invalid).unwrap_err();
            assert!(
                matches!(
                    err.downcast_ref::<UiEventHandlerError>(),
                    Some(UiEventHandlerError::InvalidArgument(_))
                ),
                "unexpected error: {err:?}"
            );
        }
    }
}
