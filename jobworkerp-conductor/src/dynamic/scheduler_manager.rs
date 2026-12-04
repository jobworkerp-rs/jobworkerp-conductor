use anyhow::Result;
use chrono_tz::Tz;
use proto::jobworkerp_conductor::data::cron_scheduler_data::ExecutionTarget;
use proto::jobworkerp_conductor::data::{
    CronScheduler, ExecutionRef, ExecutionSourceType, JobworkerpServerId,
};
use shared::config_events_proto::ConfigChangeEventWrapper;
use shared::{LocalConfigStore, SharedLocalConfigStore};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio_cron_scheduler::{Job, JobScheduler};
use uuid::Uuid;

/// Resolve the timezone used to interpret cron expressions.
///
/// Why: tokio-cron-scheduler defaults to UTC, which surprises operators who
/// expect local-time semantics (e.g. `0 0 */6 * * *` firing every 6h on local
/// boundaries). Reads `CONDUCTOR_CRON_TIMEZONE` first, falls back to `TZ`,
/// then UTC. An invalid value is logged and falls back to UTC rather than
/// failing job registration.
fn resolve_cron_timezone() -> Tz {
    fn read_non_empty(key: &str) -> Option<String> {
        std::env::var(key)
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    }

    let raw = read_non_empty("CONDUCTOR_CRON_TIMEZONE").or_else(|| read_non_empty("TZ"));

    match raw {
        Some(name) => match name.parse::<Tz>() {
            Ok(tz) => tz,
            Err(e) => {
                tracing::warn!(
                    "Invalid cron timezone '{}': {}. Falling back to UTC.",
                    name,
                    e
                );
                Tz::UTC
            }
        },
        None => Tz::UTC,
    }
}

use shared::grpc_endpoint::Unrunnable as SkipReason;

/// Where one firing runs, read from the store at that moment so that changes to the servers
/// (address, enabled) apply from the next firing without reloading the scheduler.
#[derive(Debug, PartialEq)]
struct FiringTargets {
    /// Servers to enqueue on with their endpoints, in the scheduler's order.
    run: Vec<(JobworkerpServerId, String)>,
    skipped: Vec<(JobworkerpServerId, SkipReason)>,
}

fn firing_targets(store: &LocalConfigStore, servers: &[JobworkerpServerId]) -> FiringTargets {
    let mut targets = FiringTargets {
        run: Vec::new(),
        skipped: Vec::new(),
    };
    for id in servers {
        let data = store
            .get_jobworkerp_server(id)
            .and_then(|s| s.data.as_ref());
        match shared::grpc_endpoint::runnable_endpoint(data) {
            Ok(endpoint) => targets.run.push((*id, endpoint)),
            Err(reason) => targets.skipped.push((*id, reason)),
        }
    }
    targets
}

/// The servers the previous firing left out, so that a scheduler firing every second warns once
/// when they change instead of at every firing.
#[derive(Default)]
struct SkipLog(Mutex<Vec<(JobworkerpServerId, SkipReason)>>);

impl SkipLog {
    fn changed(&self, skipped: &[(JobworkerpServerId, SkipReason)]) -> bool {
        let mut last = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if last.as_slice() == skipped {
            return false;
        }
        *last = skipped.to_vec();
        true
    }
}

/// What every firing of one scheduler needs.
struct Firing {
    scheduler_id: i64,
    name: String,
    servers: Vec<JobworkerpServerId>,
    target: Option<shared::ResolvedTarget>,
    args: Option<String>,
    job_timeout_sec: Option<u32>,
    store: SharedLocalConfigStore,
    recorder: shared::SharedExecutionRefRecorder,
    skip_log: SkipLog,
}

impl Firing {
    async fn run(&self) {
        // One enqueue time for every server, so the records of one firing can be grouped.
        let triggered_at = chrono::Utc::now().timestamp();
        let targets = match self.store.read() {
            Ok(store) => firing_targets(&store, &self.servers),
            Err(_) => {
                tracing::error!(
                    "CronScheduler '{}': the config store lock is poisoned; skipping this firing",
                    self.name
                );
                return;
            }
        };
        self.log_skipped(&targets);
        if targets.run.is_empty() {
            return;
        }
        // Servers run independently: one failing or hanging does not hold the others back.
        futures::future::join_all(
            targets
                .run
                .into_iter()
                .map(|(server, endpoint)| self.run_on(server, endpoint, triggered_at)),
        )
        .await;
    }

    fn log_skipped(&self, targets: &FiringTargets) {
        let changed = self.skip_log.changed(&targets.skipped);
        if targets.skipped.is_empty() {
            if changed {
                tracing::info!("CronScheduler '{}': every server runs again", self.name);
            }
            return;
        }
        let nothing_left = targets.run.is_empty();
        if changed {
            tracing::warn!(
                skipped = ?targets.skipped,
                nothing_left,
                "CronScheduler '{}': leaving out deleted or disabled jobworkerp servers",
                self.name
            );
        } else {
            tracing::debug!(
                skipped = ?targets.skipped,
                nothing_left,
                "CronScheduler '{}': leaving out deleted or disabled jobworkerp servers",
                self.name
            );
        }
    }

    async fn run_on(&self, server: JobworkerpServerId, endpoint: String, triggered_at: i64) {
        let enqueue = async {
            let target = self
                .target
                .clone()
                .ok_or_else(|| anyhow::anyhow!("No execution target specified"))?;
            shared::enqueue_by_target(&shared::ExecutionPlan {
                endpoint,
                target,
                args: self.args.clone(),
                job_timeout_sec: self.job_timeout_sec,
            })
            .await
        };
        let pending = ExecutionRef {
            source_type: ExecutionSourceType::CronScheduler as i32,
            source_id: self.scheduler_id,
            source_name: self.name.clone(),
            jobworkerp_server_id: Some(server),
            triggered_at,
            created_at: triggered_at,
            ..Default::default()
        };
        match shared::record_pending_then_update(&self.recorder, pending, enqueue).await {
            Ok(outcome) if outcome.success => {
                tracing::info!(
                    "Successfully executed job: {} on server {}",
                    self.name,
                    server.value
                );
            }
            Ok(outcome) => {
                outcome.log_failure(&format!(
                    "cron job '{}' on server {}",
                    self.name, server.value
                ));
            }
            Err(e) => {
                tracing::error!(
                    "Failed to enqueue job {} on server {}: {:#}",
                    self.name,
                    server.value,
                    e
                );
            }
        }
    }
}

/// 動的スケジューラー管理（プロトタイプ実装）
///
/// tokio-cron-schedulerの動的制御安全性を検証するための
/// プロトタイプ実装。完全停止→再起動方式を採用。
pub struct DynamicSchedulerManager {
    scheduler: JobScheduler,
    active_jobs: Arc<Mutex<HashMap<proto::jobworkerp_conductor::data::CronSchedulerId, JobHandle>>>,
    local_config_store: SharedLocalConfigStore,
    execution_ref_recorder: shared::SharedExecutionRefRecorder,
}

#[derive(Debug, Clone)]
struct JobHandle {
    name: String,
    job_id: Uuid,
    #[allow(dead_code)]
    config_hash: String,
}

impl DynamicSchedulerManager {
    pub async fn new() -> Result<Self> {
        let scheduler = JobScheduler::new().await?;

        Ok(Self {
            scheduler,
            active_jobs: Arc::new(Mutex::new(HashMap::new())),
            local_config_store: std::sync::Arc::new(std::sync::RwLock::new(
                shared::LocalConfigStore::new(),
            )),
            execution_ref_recorder: shared::noop_execution_ref_recorder(),
        })
    }

    pub async fn new_with_local_config(
        local_config_store: SharedLocalConfigStore,
        execution_ref_recorder: shared::SharedExecutionRefRecorder,
    ) -> Self {
        let scheduler = JobScheduler::new().await.unwrap();

        Self {
            scheduler,
            active_jobs: Arc::new(Mutex::new(HashMap::new())),
            local_config_store,
            execution_ref_recorder,
        }
    }

    /// スケジューラー開始
    pub async fn start(&self) -> Result<()> {
        self.scheduler.start().await?;
        tracing::info!("DynamicSchedulerManager started");
        Ok(())
    }

    /// 全ジョブ停止（安全な動的制御のための完全停止）
    pub async fn stop_all(&self) -> Result<()> {
        tracing::info!("Stopping all scheduler jobs for safe reconfiguration");

        // ロック取得してジョブリストを取得
        let jobs_to_remove = {
            let mut jobs = self.active_jobs.lock().unwrap();
            let jobs_list: Vec<_> = jobs.drain().collect();
            jobs_list
        };

        // ロック外でスケジューラーから削除
        for (id, handle) in jobs_to_remove {
            if let Err(e) = self.scheduler.remove(&handle.job_id).await {
                tracing::warn!(
                    "Failed to remove job id={}, name={}: {:?}",
                    id.value,
                    handle.name,
                    e
                );
            } else {
                tracing::debug!("Removed job: id={}, name={}", id.value, handle.name);
            }
        }

        tracing::info!("All scheduler jobs stopped successfully");
        Ok(())
    }

    /// アクティブジョブ数取得
    pub fn active_job_count(&self) -> usize {
        self.active_jobs.lock().unwrap().len()
    }

    /// 安全な設定リロード（完全停止→再起動方式）
    pub async fn safe_reload(&self, schedulers: Vec<CronScheduler>) -> Result<()> {
        tracing::info!("Starting safe scheduler reload");

        // Step 1: 全ジョブ停止
        self.stop_all().await?;

        // Step 2: 新しい設定でジョブ追加
        for scheduler in schedulers {
            if let Some(id) = &scheduler.id {
                self.add_scheduler_from_local(id).await?;
            }
        }

        tracing::info!("Safe scheduler reload completed");
        Ok(())
    }

    /// ローカル設定から新しいスケジューラーを追加（IDベース）
    pub async fn add_scheduler_from_local(
        &self,
        scheduler_id: &proto::jobworkerp_conductor::data::CronSchedulerId,
    ) -> Result<()> {
        let scheduler = {
            let store = self
                .local_config_store
                .read()
                .map_err(|e| anyhow::anyhow!("Failed to read config store: {e}"))?;
            store
                .get_cron_scheduler(scheduler_id)
                .ok_or_else(|| {
                    anyhow::anyhow!("CronScheduler id={} not found", scheduler_id.value)
                })?
                .clone()
        };

        let mut data = scheduler
            .data
            .clone()
            .ok_or_else(|| anyhow::anyhow!("CronScheduler data is missing"))?;
        // An older conductor sharing the notifications announces the deprecated single server
        // only; without this its updates would leave the scheduler unscheduled.
        shared::validation::normalize_cron_scheduler_servers(&mut data);

        // 🚀 安全性チェック: enabledがfalseの場合は追加しない
        if !data.enabled {
            tracing::debug!(
                "CronScheduler id={} is disabled, skipping",
                scheduler_id.value
            );
            return Ok(());
        }

        let name = data.name.clone();
        if data.jobworkerp_server_ids.is_empty() {
            // Every stored scheduler has servers since the migration; one without is a broken
            // setting, left out so that the other schedulers still load.
            tracing::error!(
                "CronScheduler id={} '{}' has no jobworkerp server; not scheduling it",
                scheduler_id.value,
                name
            );
            return Ok(());
        }
        let firing = Arc::new(Firing {
            scheduler_id: scheduler_id.value,
            name: name.clone(),
            servers: data.jobworkerp_server_ids.clone(),
            target: shared::ResolvedTarget::from_cron_target(
                &data.execution_target,
                &data.workflow_url,
                data.channel.as_deref(),
            ),
            args: data.args.clone(),
            job_timeout_sec: data.job_timeout_sec,
            store: self.local_config_store.clone(),
            recorder: self.execution_ref_recorder.clone(),
            skip_log: SkipLog::default(),
        });

        let tz = resolve_cron_timezone();
        // Firings are not serialized: a firing still waiting for its jobs does not hold back
        // the next one.
        let job = Job::new_async_tz(data.crontab.as_str(), tz, move |_uuid, _l| {
            let firing = firing.clone();
            Box::pin(async move { firing.run().await })
        })?;

        let job_id = self.scheduler.add(job).await?;
        let config_hash = Self::compute_config_hash(&scheduler);

        let handle = JobHandle {
            name: name.to_string(),
            job_id,
            config_hash,
        };

        self.active_jobs
            .lock()
            .unwrap()
            .insert(*scheduler_id, handle);
        tracing::info!(
            "Added CronScheduler: id={}, name={}",
            scheduler_id.value,
            name
        );

        Ok(())
    }

    /// イベントからスケジューラーを更新（IDベース）
    pub async fn update_scheduler_from_event(
        &self,
        config_event: &ConfigChangeEventWrapper,
    ) -> Result<()> {
        use proto::jobworkerp_conductor::data::ChangeAction;
        use shared::config_events_proto::EntityId;

        let scheduler_id = match config_event.typed_id() {
            Some(EntityId::CronScheduler(id)) => id,
            _ => {
                return Err(anyhow::anyhow!(
                    "CronScheduler event has no id or wrong type"
                ))
            }
        };

        match config_event.action() {
            ChangeAction::Created | ChangeAction::Updated => {
                // 既存のジョブを削除してから再追加
                self.remove_scheduler_by_id(&scheduler_id).await?;
                self.add_scheduler_from_local(&scheduler_id).await?;
            }
            ChangeAction::Deleted => {
                self.remove_scheduler_by_id(&scheduler_id).await?;
            }
            _ => {}
        }

        Ok(())
    }

    /// IDベースでスケジューラーを削除
    async fn remove_scheduler_by_id(
        &self,
        scheduler_id: &proto::jobworkerp_conductor::data::CronSchedulerId,
    ) -> Result<()> {
        let handle = { self.active_jobs.lock().unwrap().remove(scheduler_id) };

        if let Some(handle) = handle {
            self.scheduler.remove(&handle.job_id).await?;
            tracing::info!(
                "Removed CronScheduler: id={}, name={}",
                scheduler_id.value,
                handle.name
            );
        }

        Ok(())
    }

    /// 設定ハッシュを計算
    fn compute_config_hash(scheduler: &CronScheduler) -> String {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut hasher = DefaultHasher::new();

        if let Some(data) = &scheduler.data {
            data.name.hash(&mut hasher);
            data.crontab.hash(&mut hasher);
            data.jobworkerp_server_ids.hash(&mut hasher);
            data.enabled.hash(&mut hasher);
            data.args.hash(&mut hasher);
            data.job_timeout_sec.hash(&mut hasher);
            match &data.execution_target {
                Some(ExecutionTarget::Workflow(wf)) => {
                    "workflow".hash(&mut hasher);
                    wf.workflow_url.hash(&mut hasher);
                    wf.channel.hash(&mut hasher);
                }
                Some(ExecutionTarget::Worker(w)) => {
                    "worker".hash(&mut hasher);
                    w.worker_name.hash(&mut hasher);
                    w.r#using.hash(&mut hasher);
                }
                None => {
                    // Backward compat: DB-loaded data always has execution_target
                    // (see CronSchedulerRow::to_proto). This branch only handles
                    // stale proto data that predates the oneof migration.
                    "legacy".hash(&mut hasher);
                    data.workflow_url.hash(&mut hasher);
                    data.channel.hash(&mut hasher);
                }
            }
        }

        format!("{:x}", hasher.finish())
    }

    /// テストジョブ追加（検証用）
    #[cfg(test)]
    pub async fn add_test_job(&self, id: i64, name: String, cron_expr: String) -> Result<()> {
        let job_name = name.clone();
        let tz = resolve_cron_timezone();
        let job = Job::new_async_tz(cron_expr.as_str(), tz, move |_uuid, _l| {
            let job_name = job_name.clone();
            Box::pin(async move {
                tracing::info!("Executing test job: {}", job_name);
            })
        })?;

        let job_id = self.scheduler.add(job).await?;

        let handle = JobHandle {
            name: name.clone(),
            job_id,
            config_hash: "test".to_string(),
        };

        let scheduler_id = proto::jobworkerp_conductor::data::CronSchedulerId { value: id };
        self.active_jobs
            .lock()
            .unwrap()
            .insert(scheduler_id, handle);
        tracing::info!(
            "Added test job: id={}, name={} with cron: {}",
            id,
            name,
            cron_expr
        );

        Ok(())
    }
    /// テスト専用の安全な設定リロード（テスト用）
    #[cfg(test)]
    pub async fn safe_reload_test(&self, test_jobs: Vec<(i64, String, String)>) -> Result<()> {
        tracing::info!("Starting safe scheduler reload (TEST MODE)");

        // Step 1: 全ジョブ停止
        self.stop_all().await?;

        // Step 2: テスト用ジョブ追加
        for (id, name, cron_expr) in test_jobs {
            self.add_test_job(id, name, cron_expr).await?;
        }

        tracing::info!("Safe scheduler reload completed (TEST MODE)");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex as StdMutex;

    // Serialize env-var tests: they mutate process-global state and would
    // race with each other or with concurrent reads in other tests.
    static ENV_LOCK: StdMutex<()> = StdMutex::new(());

    #[test]
    fn cron_job_timeout_changes_and_clearing_config_hash() {
        use proto::jobworkerp_conductor::data::{CronScheduler, CronSchedulerData};
        let scheduler = |job_timeout_sec| CronScheduler {
            data: Some(CronSchedulerData {
                job_timeout_sec,
                ..Default::default()
            }),
            ..Default::default()
        };
        let default_hash = DynamicSchedulerManager::compute_config_hash(&scheduler(None));
        assert_ne!(
            default_hash,
            DynamicSchedulerManager::compute_config_hash(&scheduler(Some(1)))
        );
        assert_ne!(
            default_hash,
            DynamicSchedulerManager::compute_config_hash(&scheduler(Some(0)))
        );
    }

    fn with_env<F: FnOnce()>(vars: &[(&str, Option<&str>)], f: F) {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let saved: Vec<(String, Option<String>)> = vars
            .iter()
            .map(|(k, _)| (k.to_string(), std::env::var(k).ok()))
            .collect();
        for (k, v) in vars {
            match v {
                Some(val) => std::env::set_var(k, val),
                None => std::env::remove_var(k),
            }
        }
        f();
        for (k, v) in saved {
            match v {
                Some(val) => std::env::set_var(&k, val),
                None => std::env::remove_var(&k),
            }
        }
    }

    #[test]
    fn resolve_cron_timezone_defaults_to_utc() {
        with_env(&[("CONDUCTOR_CRON_TIMEZONE", None), ("TZ", None)], || {
            assert_eq!(resolve_cron_timezone(), Tz::UTC)
        });
    }

    #[test]
    fn resolve_cron_timezone_uses_conductor_var() {
        with_env(
            &[
                ("CONDUCTOR_CRON_TIMEZONE", Some("Asia/Tokyo")),
                ("TZ", Some("Europe/Paris")),
            ],
            || assert_eq!(resolve_cron_timezone(), chrono_tz::Asia::Tokyo),
        );
    }

    #[test]
    fn resolve_cron_timezone_falls_back_to_tz_var() {
        with_env(
            &[
                ("CONDUCTOR_CRON_TIMEZONE", None),
                ("TZ", Some("Europe/Paris")),
            ],
            || assert_eq!(resolve_cron_timezone(), chrono_tz::Europe::Paris),
        );
    }

    #[test]
    fn resolve_cron_timezone_invalid_value_falls_back_to_utc() {
        with_env(
            &[
                ("CONDUCTOR_CRON_TIMEZONE", Some("Not/A_Zone")),
                ("TZ", None),
            ],
            || assert_eq!(resolve_cron_timezone(), Tz::UTC),
        );
    }

    #[test]
    fn resolve_cron_timezone_empty_string_falls_back() {
        with_env(
            &[
                ("CONDUCTOR_CRON_TIMEZONE", Some("   ")),
                ("TZ", Some("Asia/Tokyo")),
            ],
            || assert_eq!(resolve_cron_timezone(), chrono_tz::Asia::Tokyo),
        );
    }

    fn server(
        id: i64,
        enabled: bool,
        ssl_enabled: bool,
    ) -> proto::jobworkerp_conductor::data::JobworkerpServer {
        use proto::jobworkerp_conductor::data::{JobworkerpServer, JobworkerpServerData};
        JobworkerpServer {
            id: Some(JobworkerpServerId { value: id }),
            data: Some(JobworkerpServerData {
                name: format!("server-{id}"),
                host: format!("host{id}"),
                port: "9000".to_string(),
                ssl_enabled,
                enabled,
                ..Default::default()
            }),
        }
    }

    fn ids(values: &[i64]) -> Vec<JobworkerpServerId> {
        values
            .iter()
            .map(|&value| JobworkerpServerId { value })
            .collect()
    }

    fn store_with(
        servers: Vec<proto::jobworkerp_conductor::data::JobworkerpServer>,
    ) -> shared::LocalConfigStore {
        let mut store = shared::LocalConfigStore::new();
        for s in servers {
            store.upsert_jobworkerp_server(s).unwrap();
        }
        store
    }

    #[test]
    fn firing_runs_on_the_enabled_servers_in_order() {
        let store = store_with(vec![server(1, true, false), server(2, true, true)]);
        let targets = firing_targets(&store, &ids(&[2, 1]));
        assert_eq!(
            targets.run,
            vec![
                (
                    JobworkerpServerId { value: 2 },
                    "https://host2:9000".to_string()
                ),
                (
                    JobworkerpServerId { value: 1 },
                    "http://host1:9000".to_string()
                ),
            ]
        );
        assert!(targets.skipped.is_empty());
    }

    #[test]
    fn firing_skips_deleted_and_disabled_servers() {
        let store = store_with(vec![server(1, true, false), server(2, false, false)]);
        let targets = firing_targets(&store, &ids(&[3, 2, 1]));
        assert_eq!(
            targets.run,
            vec![(
                JobworkerpServerId { value: 1 },
                "http://host1:9000".to_string()
            )]
        );
        assert_eq!(
            targets.skipped,
            vec![
                (JobworkerpServerId { value: 3 }, SkipReason::Deleted),
                (JobworkerpServerId { value: 2 }, SkipReason::Disabled),
            ]
        );

        let none_left = firing_targets(&store, &ids(&[2, 3]));
        assert!(none_left.run.is_empty());
        assert_eq!(none_left.skipped.len(), 2);
    }

    #[tokio::test]
    async fn a_scheduler_without_servers_is_not_registered() {
        use proto::jobworkerp_conductor::data::{
            cron_scheduler_data, CronSchedulerData, CronSchedulerId, WorkerExecution,
        };
        let scheduler = |id: i64, single: Option<i64>, servers: &[i64]| CronScheduler {
            id: Some(CronSchedulerId { value: id }),
            data: Some(CronSchedulerData {
                name: format!("scheduler-{id}"),
                crontab: "0 0 0 1 1 *".to_string(),
                enabled: true,
                jobworkerp_server_id: single.map(|value| JobworkerpServerId { value }),
                jobworkerp_server_ids: ids(servers),
                execution_target: Some(cron_scheduler_data::ExecutionTarget::Worker(
                    WorkerExecution {
                        worker_name: "w".to_string(),
                        r#using: None,
                    },
                )),
                ..Default::default()
            }),
        };
        let mut store = shared::LocalConfigStore::new();
        store
            .upsert_cron_scheduler(scheduler(1, None, &[]))
            .unwrap();
        // A server that is not known yet is resolved at each firing, not at registration.
        store
            .upsert_cron_scheduler(scheduler(2, None, &[42]))
            .unwrap();
        // An older conductor announces the deprecated single server only.
        store
            .upsert_cron_scheduler(scheduler(3, Some(7), &[]))
            .unwrap();
        let manager = DynamicSchedulerManager::new_with_local_config(
            Arc::new(std::sync::RwLock::new(store)),
            shared::noop_execution_ref_recorder(),
        )
        .await;

        manager
            .add_scheduler_from_local(&CronSchedulerId { value: 1 })
            .await
            .unwrap();
        assert_eq!(manager.active_job_count(), 0);
        manager
            .add_scheduler_from_local(&CronSchedulerId { value: 2 })
            .await
            .unwrap();
        assert_eq!(manager.active_job_count(), 1);
        manager
            .add_scheduler_from_local(&CronSchedulerId { value: 3 })
            .await
            .unwrap();
        assert_eq!(manager.active_job_count(), 2);
    }

    #[test]
    fn skipped_servers_are_warned_about_only_when_they_change() {
        let log = SkipLog::default();
        let deleted = vec![(JobworkerpServerId { value: 3 }, SkipReason::Deleted)];
        assert!(log.changed(&deleted));
        assert!(!log.changed(&deleted));
        assert!(log.changed(&[]));
        assert!(!log.changed(&[]));
    }

    #[tokio::test]
    async fn test_scheduler_creation() {
        let manager = DynamicSchedulerManager::new().await.unwrap();
        assert_eq!(manager.active_job_count(), 0);
    }

    #[tokio::test]
    async fn test_safe_dynamic_control() {
        let manager = DynamicSchedulerManager::new().await.unwrap();
        manager.start().await.unwrap();

        // 初期ジョブ追加
        manager
            .add_test_job(1, "test1".to_string(), "0/5 * * * * *".to_string())
            .await
            .unwrap();
        manager
            .add_test_job(2, "test2".to_string(), "0/10 * * * * *".to_string())
            .await
            .unwrap();
        assert_eq!(manager.active_job_count(), 2);

        // 安全なリロード
        let new_jobs = vec![
            (3, "test3".to_string(), "0/3 * * * * *".to_string()),
            (4, "test4".to_string(), "0/7 * * * * *".to_string()),
            (5, "test5".to_string(), "0/15 * * * * *".to_string()),
        ];

        manager.safe_reload_test(new_jobs).await.unwrap();
        assert_eq!(manager.active_job_count(), 3);

        // 全停止テスト
        manager.stop_all().await.unwrap();
        assert_eq!(manager.active_job_count(), 0);
    }
}
