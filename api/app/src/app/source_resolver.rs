//! Source resolution + a DB-only ExecutionRef recorder for the manual trigger (B2).
//!
//! [`ExecutionSourceResolver`] turns a `(source_type, source_id)` into the concrete
//! [`shared::ResolvedTarget`] + endpoint + configured args needed to enqueue, keeping the
//! `ExecutionStatusApp` dependency on the config apps one-directional (ExecutionStatus → Cron, never
//! the reverse) so there is no dependency cycle.
//!
//! [`DbExecutionRefRecorder`] is the [`shared::ExecutionRefRecorder`] passed to
//! [`shared::spawn_and_record`]'s detached terminal task; it only touches the execution_ref
//! repository, so it can be cloned into a spawned task without dragging in the whole app.

use crate::app::cron_scheduler::{CronSchedulerApp, CronSchedulerAppImpl};
use anyhow::Result;
use async_trait::async_trait;
use infra::error::UiEventHandlerError;
use infra::infra::execution_ref::rdb::{ExecutionRefRepository, ExecutionRefRepositoryImpl};
use infra::infra::jobworkerp_server::rdb::{
    JobworkerpServerRepository, JobworkerpServerRepositoryImpl,
};
use infra_utils::infra::rdb::UseRdbPool;
use proto::jobworkerp_conductor::data::{
    ExecutionRef, ExecutionRefId, ExecutionSourceType, JobworkerpServerData, JobworkerpServerId,
};
use std::collections::HashMap;
use std::sync::Arc;

/// The execution information resolved from a source configuration: where/what to run plus the
/// identity fields needed to record the pending ExecutionRefs.
pub struct ResolvedSource {
    /// Servers to run on with their endpoints, in the scheduler's order.
    pub servers: Vec<(JobworkerpServerId, String)>,
    pub target: shared::ResolvedTarget,
    pub configured_args: Option<String>,
    pub source_name: String,
    pub job_timeout_sec: Option<u32>,
}

#[async_trait]
pub trait ExecutionSourceResolver: Send + Sync {
    /// Resolve a source config into a [`ResolvedSource`] running on `server`, or on every enabled
    /// server of the source when `server` is `None`. Returns `UiEventHandlerError::Unimplemented`
    /// for source types not yet supported by the manual trigger, `NotFound` when the config is
    /// missing, and the errors of [`choose_servers`].
    async fn resolve(
        &self,
        source_type: ExecutionSourceType,
        source_id: i64,
        server: Option<JobworkerpServerId>,
    ) -> Result<ResolvedSource>;
}

/// The servers a manual trigger runs on, with their endpoints. `stored` holds the data of each
/// stored server; a server missing from it has been deleted.
///
/// - Without `requested`, every enabled server of `servers` runs, in order. Deleted and disabled
///   servers are left out, as when the scheduler fires; `FailedPrecondition` when none is left.
/// - With `requested`, only that server runs. `InvalidArgument` when it is not one of `servers`,
///   `FailedPrecondition` when it has been deleted or disabled.
pub(crate) fn choose_servers(
    servers: &[JobworkerpServerId],
    requested: Option<JobworkerpServerId>,
    stored: &HashMap<i64, JobworkerpServerData>,
) -> Result<Vec<(JobworkerpServerId, String)>> {
    let runnable = |id: &JobworkerpServerId| {
        shared::grpc_endpoint::runnable_endpoint(stored.get(&id.value))
            .ok()
            .map(|endpoint| (*id, endpoint))
    };
    match requested {
        Some(id) if !servers.contains(&id) => Err(UiEventHandlerError::InvalidArgument(format!(
            "jobworkerp server {} is not one of the cron scheduler's servers",
            id.value
        ))
        .into()),
        Some(id) => runnable(&id).map(|target| vec![target]).ok_or_else(|| {
            UiEventHandlerError::FailedPrecondition(format!(
                "jobworkerp server {} has been deleted or disabled",
                id.value
            ))
            .into()
        }),
        None => {
            let chosen: Vec<_> = servers.iter().filter_map(runnable).collect();
            if chosen.is_empty() {
                return Err(UiEventHandlerError::FailedPrecondition(
                    "every jobworkerp server of the cron scheduler has been deleted or disabled"
                        .to_string(),
                )
                .into());
            }
            Ok(chosen)
        }
    }
}

/// Resolves CRON_SCHEDULER sources. Holds a one-way `Arc` to the cron app (and the server repo);
/// nothing here points back at `ExecutionStatusApp`.
pub struct CronSourceResolver {
    cron_scheduler_app: Arc<CronSchedulerAppImpl>,
    jobworkerp_server_repository: JobworkerpServerRepositoryImpl,
}

impl CronSourceResolver {
    pub fn new(
        cron_scheduler_app: Arc<CronSchedulerAppImpl>,
        jobworkerp_server_repository: JobworkerpServerRepositoryImpl,
    ) -> Self {
        Self {
            cron_scheduler_app,
            jobworkerp_server_repository,
        }
    }

    /// The stored data of each of `servers` that still exists.
    async fn stored_servers(
        &self,
        servers: &[JobworkerpServerId],
    ) -> Result<HashMap<i64, JobworkerpServerData>> {
        let found = self
            .jobworkerp_server_repository
            .find_list_by_ids(servers)
            .await?;
        Ok(found
            .into_iter()
            .filter_map(|server| Some((server.id?.value, server.data?)))
            .collect())
    }
}

#[async_trait]
impl ExecutionSourceResolver for CronSourceResolver {
    async fn resolve(
        &self,
        source_type: ExecutionSourceType,
        source_id: i64,
        server: Option<JobworkerpServerId>,
    ) -> Result<ResolvedSource> {
        // MVP: only Cron is supported. Slack / WorkerResult need a synthetic event / result to build
        // args and are explicitly unimplemented here (plan §4.3.1).
        if source_type != ExecutionSourceType::CronScheduler {
            return Err(UiEventHandlerError::Unimplemented(format!(
                "manual trigger is only supported for CRON_SCHEDULER, got {source_type:?}"
            ))
            .into());
        }

        let cron = self
            .cron_scheduler_app
            .find_cron_scheduler(
                &proto::jobworkerp_conductor::data::CronSchedulerId { value: source_id },
                None,
            )
            .await?
            .ok_or_else(|| {
                UiEventHandlerError::NotFound(format!("cron scheduler not found: id={source_id}"))
            })?;
        let data = cron.data.ok_or_else(|| {
            UiEventHandlerError::NotFound("cron scheduler data is missing".to_string())
        })?;
        let stored = self.stored_servers(&data.jobworkerp_server_ids).await?;
        let servers = choose_servers(&data.jobworkerp_server_ids, server, &stored)?;
        let target = shared::ResolvedTarget::from_cron_target(
            &data.execution_target,
            &data.workflow_url,
            data.channel.as_deref(),
        )
        .ok_or_else(|| {
            UiEventHandlerError::FailedPrecondition(
                "cron scheduler has no execution target configured".to_string(),
            )
        })?;

        Ok(ResolvedSource {
            servers,
            target,
            configured_args: data.args,
            source_name: data.name,
            job_timeout_sec: data.job_timeout_sec,
        })
    }
}

/// A minimal [`shared::ExecutionRefRecorder`] backed only by the execution_ref repository. Used by
/// the manual trigger's detached terminal task, where carrying the full app (and its other
/// dependencies) into a `tokio::spawn` would be needless.
#[derive(Clone)]
pub struct DbExecutionRefRecorder {
    execution_ref_repository: ExecutionRefRepositoryImpl,
}

impl DbExecutionRefRecorder {
    pub fn new(execution_ref_repository: ExecutionRefRepositoryImpl) -> Self {
        Self {
            execution_ref_repository,
        }
    }
}

#[async_trait]
impl shared::ExecutionRefRecorder for DbExecutionRefRecorder {
    async fn record_execution_ref(&self, execution_ref: ExecutionRef) -> Result<ExecutionRefId> {
        let db = self.execution_ref_repository.db_pool();
        let mut tx = db.begin().await?;
        let id = self
            .execution_ref_repository
            .create(&mut *tx, &execution_ref)
            .await?;
        tx.commit().await?;
        Ok(id)
    }
    async fn update_job_id(&self, id: &ExecutionRefId, job_id: i64) -> Result<()> {
        let db = self.execution_ref_repository.db_pool();
        self.execution_ref_repository
            .update_job_id(db, id, job_id)
            .await
    }
    async fn update_result(
        &self,
        id: &ExecutionRefId,
        job_id: Option<i64>,
        result_status: i32,
    ) -> Result<()> {
        let db = self.execution_ref_repository.db_pool();
        self.execution_ref_repository
            .update_result(db, id, job_id, result_status)
            .await
    }
    async fn update_enqueue_error(&self, id: &ExecutionRefId, error: &str) -> Result<()> {
        let db = self.execution_ref_repository.db_pool();
        self.execution_ref_repository
            .update_enqueue_error(db, id, error)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(values: &[i64]) -> Vec<JobworkerpServerId> {
        values
            .iter()
            .map(|&value| JobworkerpServerId { value })
            .collect()
    }

    /// Servers 1 and 2 are enabled, 3 is disabled; any other id is deleted.
    fn stored() -> HashMap<i64, JobworkerpServerData> {
        [(1, true), (2, true), (3, false)]
            .into_iter()
            .map(|(id, enabled)| {
                let data = JobworkerpServerData {
                    host: format!("host{id}"),
                    port: "9000".to_string(),
                    enabled,
                    ..Default::default()
                };
                (id, data)
            })
            .collect()
    }

    fn chosen(list: &[i64], requested: Option<i64>) -> Result<Vec<i64>> {
        choose_servers(
            &ids(list),
            requested.map(|value| JobworkerpServerId { value }),
            &stored(),
        )
        .map(|servers| servers.into_iter().map(|(id, _)| id.value).collect())
    }

    fn error_kind(result: Result<Vec<i64>>) -> String {
        match result
            .expect_err("must be rejected")
            .downcast_ref::<UiEventHandlerError>()
        {
            Some(UiEventHandlerError::InvalidArgument(_)) => "InvalidArgument".to_string(),
            Some(UiEventHandlerError::FailedPrecondition(_)) => "FailedPrecondition".to_string(),
            other => format!("{other:?}"),
        }
    }

    #[test]
    fn without_a_server_every_enabled_server_runs_in_order() {
        assert_eq!(chosen(&[2, 3, 9, 1], None).unwrap(), [2, 1]);
        let endpoints = choose_servers(&ids(&[1]), None, &stored()).unwrap();
        assert_eq!(endpoints[0].1, "http://host1:9000");
    }

    #[test]
    fn without_any_enabled_server_nothing_runs() {
        assert_eq!(error_kind(chosen(&[3, 9], None)), "FailedPrecondition");
    }

    #[test]
    fn a_named_server_runs_alone_when_it_is_one_of_the_schedulers() {
        assert_eq!(chosen(&[1, 2], Some(2)).unwrap(), [2]);
        assert_eq!(error_kind(chosen(&[1, 2], Some(5))), "InvalidArgument");
        assert_eq!(error_kind(chosen(&[1, 3], Some(3))), "FailedPrecondition");
        assert_eq!(error_kind(chosen(&[1, 9], Some(9))), "FailedPrecondition");
    }
}
