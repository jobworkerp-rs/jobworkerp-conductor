//! Carrying out accepted installs and uninstalls in the background, and recording how each
//! went. Runs apart from the request that accepted it, so a cancelled request or a dropped
//! connection does not leave a record unfinished.

use super::artifact::{self, ArtifactError, PreparedArtifact};
use super::model::Artifact;
use super::work_dir::WorkDir;
use crate::app::safe_fetch::SafeFetcher;
use crate::app::server_operation::{error_message, OperableServer};
use command_utils::util::datetime::now_millis;
use futures::stream::{self, StreamExt};
use infra::infra::plugin_install::rdb::{
    Outcome, PluginInstallRepository, PluginInstallRepositoryImpl,
};
use jobworkerp_client::client::plugin::{
    ArtifactDigest, PluginInstallErrorReason, PluginInstallSpec, PluginServiceError,
};
use proto::jobworkerp_conductor::data::{PluginOperationPhase, PluginOperationStatus};
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tracing::Instrument;

/// Servers one install or uninstall sends to at once.
const SERVERS_AT_ONCE: usize = 4;
/// How often the progress of a transfer is written.
const PROGRESS_INTERVAL: Duration = Duration::from_secs(5);
/// A transfer that sends nothing for this long is given up.
const SEND_STALL: Duration = Duration::from_secs(60);
/// How often a process shows its operations are alive, and looks for those nobody carries on.
const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(60);
/// An unfinished operation not updated for this long is not carried on by anyone.
const STALE_AFTER: Duration = Duration::from_secs(5 * 60);
/// The text columns of an operation; what jobworkerp sends back is cut to fit.
const MAX_CODE_CHARS: usize = 64;
/// The reason of a failure as recorded. jobworkerp's messages are short, but one longer than a
/// MySQL TEXT would make the end impossible to record and leave the operation to be taken as
/// interrupted, its reason lost.
const MAX_ERROR_CHARS: usize = 4096;

/// What the operations share across requests.
pub(super) struct Operations {
    pub(super) repository: PluginInstallRepositoryImpl,
    pub(super) fetcher: Arc<SafeFetcher>,
    pub(super) work: Arc<WorkDir>,
    pub(super) max_bytes: u64,
    /// Fetches running at once in this process; the operations waiting for one stay PENDING.
    pub(super) fetch_slots: Semaphore,
    /// The operations this process is carrying out, which its upkeep keeps alive. An
    /// operation whose end could not be recorded leaves the set with its task, so it is
    /// interrupted later instead of blocking its server and plugin until a restart.
    pub(super) running: Mutex<HashSet<i64>>,
}

/// Keeps operations among those carried out until dropped, which happens when their task
/// ends, panics included.
pub(super) struct Tracked {
    operations: Arc<Operations>,
    ids: Vec<i64>,
}

impl Drop for Tracked {
    fn drop(&mut self) {
        let mut running = self.operations.lock_running();
        for id in &self.ids {
            running.remove(id);
        }
    }
}

/// One variant of an accepted install and the servers it goes to.
pub(super) struct InstallGroup {
    pub(super) spec: PluginInstallSpec,
    /// The build target the variant is for: variant names are unique within a target only.
    pub(super) target: String,
    pub(super) artifact: Artifact,
    pub(super) targets: Vec<(i64, OperableServer)>,
}

/// How a call to jobworkerp ended, as recorded.
fn failure(code: &str, error: String) -> Outcome {
    Outcome {
        error_code: Some(code.to_string()),
        error: Some(error),
        ..Default::default()
    }
}

fn fit(text: &str, max_chars: usize) -> String {
    text.chars().take(max_chars).collect()
}

fn service_failure(e: PluginServiceError) -> Outcome {
    let uncertain = e.outcome_may_have_completed();
    let (code, details) = match &e {
        PluginServiceError::Rejected { reason, .. } => {
            let details = match reason {
                PluginInstallErrorReason::InUse(usage) => Some(
                    serde_json::json!({
                        "workers": usage.workers,
                        "function_sets": usage.function_sets,
                        "worker_count": usage.worker_count,
                        "function_set_count": usage.function_set_count,
                    })
                    .to_string(),
                ),
                _ => None,
            };
            (fit(reason.as_str(), MAX_CODE_CHARS), details)
        }
        PluginServiceError::Unsupported(_) => ("UNSUPPORTED_SERVER".to_string(), None),
        PluginServiceError::Io(error) => {
            // The path of the work directory stays in the log.
            tracing::warn!("cannot read the prepared plugin file: {error}");
            return failure(
                "WORK_DIR",
                "cannot read the prepared plugin file".to_string(),
            );
        }
        _ => (
            match e.code() {
                Some(tonic::Code::Unauthenticated) => "AUTH_REQUIRED",
                Some(tonic::Code::DeadlineExceeded) => "TIMEOUT",
                Some(tonic::Code::Unavailable | tonic::Code::Cancelled | tonic::Code::Unknown) => {
                    "UNREACHABLE"
                }
                _ => "SERVER_ERROR",
            }
            .to_string(),
            None,
        ),
    };
    Outcome {
        error_code: Some(code),
        error_details: details,
        error: Some(e.to_string()),
        outcome_uncertain: uncertain,
        ..Default::default()
    }
}

fn artifact_failure(e: &ArtifactError) -> Outcome {
    let code = match e {
        ArtifactError::TooLarge { .. } => "TOO_LARGE",
        ArtifactError::Fetch(_) => "FETCH_FAILED",
        ArtifactError::DigestMismatch(_) => "SHA256_MISMATCH",
        ArtifactError::SizeMismatch { .. } | ArtifactError::OverLimit(_) => "SIZE_MISMATCH",
        ArtifactError::CorruptXz(_) => "CORRUPT_FILE",
        ArtifactError::Io(error) => {
            tracing::warn!("cannot write the plugin work files: {error}");
            return failure("WORK_DIR", "cannot write the plugin work files".to_string());
        }
    };
    failure(code, e.to_string())
}

impl Operations {
    /// A panic while the set was held leaves it as it was, which is still right.
    fn lock_running(&self) -> std::sync::MutexGuard<'_, HashSet<i64>> {
        self.running.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn track(self: &Arc<Self>, ids: &[i64]) -> Tracked {
        self.lock_running().extend(ids.iter().copied());
        Tracked {
            operations: self.clone(),
            ids: ids.to_vec(),
        }
    }

    fn running(&self) -> Vec<i64> {
        self.lock_running().iter().copied().collect()
    }

    pub(super) fn owner(&self) -> &str {
        self.work.instance_id()
    }

    /// At start-up and then every minute until `shutdown`.
    pub(super) async fn maintain(&self, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        loop {
            self.maintain_once().await;
            tokio::select! {
                _ = tokio::time::sleep(MAINTENANCE_INTERVAL) => {}
                _ = shutdown.changed() => return,
            }
        }
    }

    /// Shows the operations being carried out here are alive, ends as interrupted the others
    /// nobody updated for a while, and removes the work files of stopped processes.
    pub(super) async fn maintain_once(&self) {
        let now = now_millis();
        let running = self.running();
        if let Err(e) = self.repository.touch(&running, now).await {
            tracing::warn!("cannot mark the plugin operations of this process alive: {e:#}");
        }
        let before = now - STALE_AFTER.as_millis() as i64;
        match self.repository.interrupt_stale(before, now, &running).await {
            Ok(0) => {}
            Ok(n) => tracing::warn!("{n} plugin operations nobody carried on were interrupted"),
            Err(e) => tracing::warn!("cannot interrupt stale plugin operations: {e:#}"),
        }
        let work = self.work.clone();
        let cleaned = tokio::task::spawn_blocking(move || work.clean_stale())
            .await
            .map_err(std::io::Error::other)
            .and_then(|cleaned| cleaned);
        if let Err(e) = cleaned {
            tracing::warn!("cannot clean the plugin work directory: {e}");
        }
    }

    /// As the process stops: its unfinished operations end as interrupted, since nothing will
    /// carry them on.
    pub(super) async fn interrupt_own(&self) {
        match self
            .repository
            .interrupt_owned(self.owner(), now_millis())
            .await
        {
            Ok(0) => {}
            Ok(n) => tracing::warn!("{n} plugin operations were interrupted by the shutdown"),
            Err(e) => tracing::warn!("cannot interrupt the plugin operations: {e:#}"),
        }
    }

    async fn progress(&self, id: i64, phase: PluginOperationPhase, bytes_done: u64) {
        let phase = Some(phase as i32);
        let written = self
            .repository
            .update_progress(
                id,
                PluginOperationStatus::Running,
                phase,
                bytes_done,
                now_millis(),
            )
            .await;
        if let Err(e) = written {
            tracing::warn!("cannot record the progress of plugin operation {id}: {e:#}");
        }
    }

    async fn finish(&self, id: i64, mut outcome: Outcome) {
        outcome.error = outcome.error.map(|e| fit(&e, MAX_ERROR_CHARS));
        match self
            .repository
            .finish_operation(id, &outcome, now_millis())
            .await
        {
            Ok(true) => {}
            Ok(false) => tracing::warn!(
                "plugin operation {id} had already ended (interrupted) when it finished"
            ),
            Err(e) => tracing::warn!("cannot record the end of plugin operation {id}: {e:#}"),
        }
    }

    /// Fetches each variant once and sends it to its servers.
    pub(super) async fn install(self: Arc<Self>, groups: Vec<InstallGroup>, _tracked: Tracked) {
        futures::future::join_all(groups.into_iter().map(|g| self.install_group(g))).await;
    }

    async fn install_group(&self, group: InstallGroup) {
        let span = tracing::info_span!("plugin install", plugin = %group.spec.plugin_id,
            version = %group.spec.version, variant = %group.spec.variant);
        self.install_variant(group).instrument(span).await
    }

    async fn install_variant(&self, group: InstallGroup) {
        let ids: Vec<i64> = group.targets.iter().map(|(id, _)| *id).collect();
        let prepared = {
            let _slot = self.fetch_slots.acquire().await;
            futures::future::join_all(
                ids.iter()
                    .map(|id| self.progress(*id, PluginOperationPhase::Fetching, 0)),
            )
            .await;
            artifact::prepare(&self.fetcher, &self.work, &group.artifact, self.max_bytes).await
        };
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(e) => {
                tracing::warn!("cannot prepare the plugin file: {e}");
                let outcome = artifact_failure(&e);
                futures::future::join_all(
                    ids.into_iter().map(|id| self.finish(id, outcome.clone())),
                )
                .await;
                return;
            }
        };
        stream::iter(group.targets)
            .for_each_concurrent(SERVERS_AT_ONCE, |(id, server)| {
                let (spec, prepared) = (&group.spec, &prepared);
                async move {
                    let outcome = self.transfer(id, &server, spec, prepared).await;
                    self.finish(id, outcome).await;
                }
            })
            .await;
        // The file can be as large as the plugin; removing it is blocking work.
        let _ = tokio::task::spawn_blocking(move || drop(prepared)).await;
    }

    async fn transfer(
        &self,
        id: i64,
        server: &OperableServer,
        spec: &PluginInstallSpec,
        prepared: &PreparedArtifact,
    ) -> Outcome {
        self.progress(id, PluginOperationPhase::Transferring, 0)
            .await;
        let connection = match server.connect().await {
            Ok(connection) => connection,
            Err(e) => return failure("UNREACHABLE", error_message(&e)),
        };
        let total = prepared.size;
        let digest = ArtifactDigest {
            size: total,
            sha256: prepared.sha256.clone(),
        };
        let sent = Arc::new(AtomicU64::new(0));
        let install = connection.install_plugin(spec, prepared.path(), digest, sent.clone());
        tokio::pin!(install);
        let mut tick = tokio::time::interval(PROGRESS_INTERVAL);
        let mut phase = PluginOperationPhase::Transferring;
        let mut last = (0, Instant::now());
        let answer = loop {
            tokio::select! {
                answer = &mut install => break answer,
                _ = tick.tick() => {
                    let done = sent.load(Ordering::Relaxed);
                    // Once every byte is read for sending, jobworkerp checks and loads it.
                    let now_at = if done >= total {
                        PluginOperationPhase::Registering
                    } else {
                        PluginOperationPhase::Transferring
                    };
                    // Written only when it moved: the upkeep shows the operation is alive.
                    if done != last.0 || now_at != phase {
                        (phase, last) = (now_at, (done, Instant::now()));
                        self.progress(id, phase, done).await;
                    } else if done < total && last.1.elapsed() >= SEND_STALL {
                        return failure(
                            "TIMEOUT",
                            format!("nothing could be sent for {} seconds", SEND_STALL.as_secs()),
                        );
                    }
                }
            }
        };
        // Where it ended, even when it ended before the first progress was written.
        let done = sent.load(Ordering::Relaxed);
        let ended_at = if done >= total {
            PluginOperationPhase::Registering
        } else {
            PluginOperationPhase::Transferring
        };
        let progress = Outcome {
            phase: Some(ended_at as i32),
            bytes_done: Some(done),
            sha256: Some(prepared.sha256.clone()),
            ..Default::default()
        };
        match answer {
            Ok(response) => {
                let installed = response.installed.unwrap_or_default();
                Outcome {
                    succeeded: true,
                    previous_version: response.previous.map(|p| fit(&p.version, MAX_CODE_CHARS)),
                    runner_id: installed.runner_id.map(|r| r.value),
                    ..progress
                }
            }
            Err(e) => {
                tracing::warn!(
                    "plugin install failed on server '{}': {e}",
                    server.data.name
                );
                let failed = service_failure(e);
                Outcome {
                    error_code: failed.error_code,
                    error_details: failed.error_details,
                    error: failed.error,
                    outcome_uncertain: failed.outcome_uncertain,
                    ..progress
                }
            }
        }
    }

    /// Removes the plugin from each server. A plugin the server does not have is removed
    /// already.
    pub(super) async fn uninstall(
        self: Arc<Self>,
        plugin_id: String,
        force: bool,
        targets: Vec<(i64, OperableServer)>,
        _tracked: Tracked,
    ) {
        let span = tracing::info_span!("plugin uninstall", plugin = %plugin_id);
        let operations = &*self;
        stream::iter(targets)
            .for_each_concurrent(SERVERS_AT_ONCE, |(id, server)| {
                let plugin_id = &plugin_id;
                let this = operations;
                async move {
                    this.progress(id, PluginOperationPhase::Registering, 0)
                        .await;
                    let outcome = match server.connect().await {
                        Err(e) => failure("UNREACHABLE", error_message(&e)),
                        Ok(connection) => match connection.uninstall_plugin(plugin_id, force).await
                        {
                            Ok(response) => Outcome {
                                succeeded: true,
                                runner_id: response.removed_runner_id.map(|r| r.value),
                                ..Default::default()
                            },
                            Err(PluginServiceError::Rejected {
                                reason: PluginInstallErrorReason::PluginNotFound,
                                ..
                            }) => Outcome {
                                succeeded: true,
                                ..Default::default()
                            },
                            Err(e) => service_failure(e),
                        },
                    };
                    this.finish(id, outcome).await;
                }
            })
            .instrument(span)
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::super::model::Stage;
    use super::*;
    use jobworkerp_client::client::plugin::PLUGIN_INSTALL_ERROR_DOMAIN;
    use tonic_types::{ErrorDetails, StatusExt};

    fn rejected(code: tonic::Code, reason: &str, metadata: &[(&str, &str)]) -> PluginServiceError {
        let metadata: std::collections::HashMap<String, String> = metadata
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        PluginServiceError::from_status(tonic::Status::with_error_details(
            code,
            "refused",
            ErrorDetails::with_error_info(reason, PLUGIN_INSTALL_ERROR_DOMAIN, metadata),
        ))
    }

    use crate::app::safe_fetch::ClientLimits;
    use infra::infra::plugin_install::rdb::NewOperation;
    use infra::infra::IdGeneratorWrapper;
    use infra_utils::infra::rdb::RdbPool;

    async fn operations(dir: &tempfile::TempDir) -> Arc<Operations> {
        let pool = Box::leak(Box::new(RdbPool::connect("sqlite::memory:").await.unwrap()));
        sqlx::raw_sql(sqlx::AssertSqlSafe(
            include_str!("../../../../infra/sql/sqlite/005_plugin_install.sql").to_string(),
        ))
        .execute(&*pool)
        .await
        .unwrap();
        Arc::new(Operations {
            repository: PluginInstallRepositoryImpl::new(IdGeneratorWrapper::new(), pool),
            fetcher: Arc::new(SafeFetcher::new(ClientLimits::default()).unwrap()),
            work: Arc::new(WorkDir::create(&dir.path().join("work")).unwrap()),
            max_bytes: 1024,
            fetch_slots: Semaphore::new(1),
            running: Default::default(),
        })
    }

    /// An install accepted long ago (at time 0), so stale unless something keeps it alive.
    async fn accepted(ops: &Operations, server: i64, owner: &str) -> i64 {
        let op = NewOperation {
            server_id: server,
            plugin_id: "p",
            action: 1,
            version: Some("1.0.0"),
            variant: Some("cpu"),
            status: PluginOperationStatus::Pending,
            bytes_total: None,
            source: 1,
            owner,
            now: 0,
            server_label: "s",
        };
        ops.repository.accept_operations(&[op]).await.unwrap()[0]
    }

    async fn status(ops: &Operations, id: i64) -> i32 {
        ops.repository.find_operations_by_ids(&[id]).await.unwrap()[0].status
    }

    #[tokio::test]
    async fn the_upkeep_keeps_running_operations_and_interrupts_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let ops = operations(&dir).await;
        let me = ops.owner().to_string();
        let running = accepted(&ops, 1, &me).await;
        // Its task ended without recording the end: nothing carries it on any more.
        let orphan = accepted(&ops, 2, &me).await;
        let other = accepted(&ops, 3, "a stopped process").await;
        let tracked = ops.track(&[running]);

        ops.maintain_once().await;
        assert_eq!(
            status(&ops, running).await,
            PluginOperationStatus::Pending as i32
        );
        assert_eq!(
            status(&ops, orphan).await,
            PluginOperationStatus::Interrupted as i32
        );
        assert_eq!(
            status(&ops, other).await,
            PluginOperationStatus::Interrupted as i32
        );
        // The orphan no longer blocks its server and plugin.
        accepted(&ops, 2, &me).await;

        drop(tracked);
        assert!(ops.running().is_empty());
        ops.interrupt_own().await;
        assert_eq!(
            status(&ops, running).await,
            PluginOperationStatus::Interrupted as i32
        );
    }

    #[tokio::test]
    async fn a_long_reason_is_cut_so_that_the_end_is_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let ops = operations(&dir).await;
        let id = accepted(&ops, 1, "me").await;
        ops.finish(id, failure("LOAD_FAILED", "é".repeat(MAX_ERROR_CHARS + 10)))
            .await;
        let row = &ops.repository.find_operations_by_ids(&[id]).await.unwrap()[0];
        assert_eq!(row.status, PluginOperationStatus::Failed as i32);
        assert_eq!(
            row.error.as_deref().map(|e| e.chars().count()),
            Some(MAX_ERROR_CHARS)
        );
    }

    #[tokio::test]
    async fn a_task_that_panics_stops_keeping_its_operations_alive() {
        let dir = tempfile::tempdir().unwrap();
        let ops = operations(&dir).await;
        let tracked = ops.track(&[7, 8]);
        assert_eq!(ops.running().len(), 2);
        let task = tokio::spawn(async move {
            let _tracked = tracked;
            panic!("the operation's task failed");
        });
        assert!(task.await.is_err());
        assert!(ops.running().is_empty());
    }

    #[test]
    fn what_jobworkerp_sends_back_is_cut_to_the_columns() {
        let long = "R".repeat(100);
        let outcome = service_failure(rejected(tonic::Code::FailedPrecondition, &long, &[]));
        assert_eq!(outcome.error_code.unwrap().chars().count(), MAX_CODE_CHARS);
    }

    #[test]
    fn a_refusal_is_recorded_by_its_reason_with_what_uses_the_runner() {
        let outcome = service_failure(rejected(
            tonic::Code::FailedPrecondition,
            "IN_USE",
            &[("workers", r#"["w1"]"#), ("worker_count", "1")],
        ));
        assert_eq!(outcome.error_code.as_deref(), Some("IN_USE"));
        let details: serde_json::Value =
            serde_json::from_str(outcome.error_details.as_deref().unwrap()).unwrap();
        assert_eq!(details["workers"], serde_json::json!(["w1"]));
        assert_eq!(details["worker_count"], 1);
        assert!(!outcome.outcome_uncertain);
        assert!(!outcome.succeeded);

        let load = service_failure(rejected(
            tonic::Code::FailedPrecondition,
            "LOAD_FAILED",
            &[],
        ));
        assert_eq!(load.error_code.as_deref(), Some("LOAD_FAILED"));
        assert_eq!(load.error_details, None);
    }

    #[test]
    fn a_call_cut_off_is_recorded_as_possibly_carried_out() {
        let timeout = service_failure(PluginServiceError::from_status(
            tonic::Status::deadline_exceeded("late"),
        ));
        assert_eq!(timeout.error_code.as_deref(), Some("TIMEOUT"));
        assert!(timeout.outcome_uncertain);
        let gone = service_failure(PluginServiceError::from_status(tonic::Status::unavailable(
            "reset",
        )));
        assert_eq!(gone.error_code.as_deref(), Some("UNREACHABLE"));
        assert!(gone.outcome_uncertain);
        let token = service_failure(PluginServiceError::from_status(
            tonic::Status::unauthenticated("token"),
        ));
        assert_eq!(token.error_code.as_deref(), Some("AUTH_REQUIRED"));
        assert!(!token.outcome_uncertain);
        let old = service_failure(PluginServiceError::from_status(
            tonic::Status::unimplemented("no service"),
        ));
        assert_eq!(old.error_code.as_deref(), Some("UNSUPPORTED_SERVER"));
    }

    #[test]
    fn local_file_errors_keep_their_paths_out_of_the_record() {
        let io = service_failure(PluginServiceError::Io(std::io::Error::other(
            "/tmp/secret-work-dir/x: denied",
        )));
        assert_eq!(io.error_code.as_deref(), Some("WORK_DIR"));
        assert!(!io.error.unwrap().contains("secret-work-dir"));
        let write = artifact_failure(&ArtifactError::Io("/tmp/secret-work-dir: full".to_string()));
        assert_eq!(write.error_code.as_deref(), Some("WORK_DIR"));
        assert!(!write.error.unwrap().contains("secret-work-dir"));
    }

    #[test]
    fn a_file_that_does_not_match_the_registry_is_recorded_by_why() {
        let code = |e: ArtifactError| artifact_failure(&e).error_code.unwrap();
        assert_eq!(
            code(ArtifactError::DigestMismatch(Stage::Compressed)),
            "SHA256_MISMATCH"
        );
        assert_eq!(code(ArtifactError::OverLimit(10)), "SIZE_MISMATCH");
        assert_eq!(
            code(ArtifactError::CorruptXz("bad".to_string())),
            "CORRUPT_FILE"
        );
        assert_eq!(
            code(ArtifactError::TooLarge {
                stage: Stage::Uncompressed,
                size: 2,
                limit: 1
            }),
            "TOO_LARGE"
        );
    }
}
