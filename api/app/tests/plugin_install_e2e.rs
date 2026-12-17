//! Installing a test plugin from a local registry on real jobworkerp all-in-one servers.
//!
//! Run with `TEST_JOBWORKERP_ALL_IN_ONE_BIN=<all-in-one 0.28.0 or later>` after building the
//! test plugins:
//!
//! ```sh
//! cargo build --release --manifest-path test-plugins/install-test/Cargo.toml
//! cargo test -p app --test plugin_install_e2e -- --ignored --test-threads=1
//! ```
#[path = "support/plugin_registry.rs"]
mod plugin_registry;
#[path = "support/server_operation.rs"]
mod support;

use app::app::plugin_install::model::{IssueCode, Verdict};
use app::app::plugin_install::{
    DriftKind, InstallRequest, OperationQuery, PluginCheckRequest, PluginInstallApp,
    PluginInstallAppImpl, PluginTarget, ServerPluginStatus, UninstallRequest,
};
use plugin_registry::{kind, plugin_app, sha256_hex, RegistryServer, Release, PLUGIN_ID};
use proto::jobworkerp_conductor::data::{
    JobworkerpServerId, PluginOperation, PluginOperationData, PluginOperationId,
    PluginOperationPhase, PluginOperationSource, PluginOperationStatus, ServerInstalledPluginState,
};
use std::collections::HashMap;
use std::time::Duration;
use support::{all_in_one_binary, run, setup, JobworkerpProcess};
use tempfile::TempDir;

/// A jobworkerp that accepts plugin installs into a directory of its own.
fn installing_server() -> (JobworkerpProcess, TempDir) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let process = JobworkerpProcess::spawn_with_env(
        &all_in_one_binary(),
        &[
            ("PLUGIN_INSTALL_ENABLED", "true"),
            ("PLUGIN_INSTALL_DIR", path.as_str()),
        ],
    );
    (process, dir)
}

fn check(servers: &[i64], version: Option<&str>) -> PluginCheckRequest {
    PluginCheckRequest {
        plugin_id: PLUGIN_ID.to_string(),
        version: version.map(str::to_string),
        targets: servers
            .iter()
            .map(|id| PluginTarget {
                server_id: JobworkerpServerId { value: *id },
                variant: None,
            })
            .collect(),
    }
}

fn install(servers: &[i64], version: Option<&str>) -> InstallRequest {
    InstallRequest {
        check: check(servers, version),
        accept_warnings: false,
        source: PluginOperationSource::AdminApi,
    }
}

async fn operation(app: &PluginInstallAppImpl, id: PluginOperationId) -> PluginOperationData {
    app.operations(OperationQuery {
        ids: vec![id],
        ..Default::default()
    })
    .await
    .unwrap()
    .remove(0)
    .data
    .unwrap()
}

/// Polls an operation until `reached`, failing after 60 seconds.
async fn wait_for(
    app: &PluginInstallAppImpl,
    id: PluginOperationId,
    reached: impl Fn(&PluginOperationData) -> bool,
) -> PluginOperationData {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let data = operation(app, id).await;
        if reached(&data) {
            return data;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "operation {} did not get there: {data:?}",
            id.value
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn finished(data: &PluginOperationData) -> bool {
    data.status != PluginOperationStatus::Pending as i32
        && data.status != PluginOperationStatus::Running as i32
}

async fn status(app: &PluginInstallAppImpl, server: i64) -> ServerPluginStatus {
    app.server_statuses(vec![JobworkerpServerId { value: server }])
        .await
        .unwrap()
        .remove(0)
}

#[test]
#[ignore = "needs TEST_JOBWORKERP_ALL_IN_ONE_BIN (jobworkerp all-in-one 0.28.0+) and the built test plugins"]
fn a_plugin_is_installed_upgraded_and_removed_on_the_servers_that_accept_it() {
    run(async {
        let h = setup().await;
        let (v1, v2) = (Release::of("v1"), Release::of("v2"));
        let registry = RegistryServer::start(&[("1.1.0", &v2), ("1.0.0", &v1)], None).await;
        let work = TempDir::new().unwrap();
        let app = plugin_app(h.pool(), &registry, &work);
        let (a, _a_dir) = installing_server();
        let b = JobworkerpProcess::spawn(&all_in_one_binary());
        let a_id = h.register("a", a.port(), true).await;
        let b_id = h.register("b", b.port(), true).await;

        // b does not accept installs, so nothing starts on a either.
        let refused = app
            .install(install(&[a_id, b_id], Some("1.0.0")))
            .await
            .unwrap();
        assert!(!refused.started, "{refused:?}");
        assert_eq!(
            refused.servers[0].compatibility.verdict,
            Verdict::Compatible
        );
        assert_eq!(
            refused.servers[1].compatibility.verdict,
            Verdict::Incompatible
        );
        assert!(refused.servers[1]
            .compatibility
            .issues
            .iter()
            .any(|i| i.code == IssueCode::InstallDisabled));
        assert!(app
            .operations(OperationQuery::default())
            .await
            .unwrap()
            .is_empty());
        assert!(status(&app, a_id).await.desired.is_empty());

        // On a alone it is installed, and wanted there.
        let started = app.install(install(&[a_id], Some("1.0.0"))).await.unwrap();
        assert!(started.started, "{started:?}");
        let first = wait_for(&app, started.operation_ids[0], finished).await;
        assert_eq!(
            first.status,
            PluginOperationStatus::Succeeded as i32,
            "{first:?}"
        );
        assert_eq!(
            first.sha256.as_deref(),
            Some(sha256_hex(&v1.library).as_str())
        );
        // The end records where it got to, however quickly it got there.
        assert_eq!(first.bytes_total, Some(v1.library.len() as u64));
        assert_eq!(first.bytes_done, v1.library.len() as u64);
        assert_eq!(first.phase, Some(PluginOperationPhase::Registering as i32));
        let runner_id = first.runner_id.expect("the runner jobworkerp created");
        let after = status(&app, a_id).await;
        assert!(after.reachable, "{after:?}");
        assert_eq!(after.installed.len(), 1, "{after:?}");
        assert_eq!(
            after.installed[0].state,
            ServerInstalledPluginState::Loaded as i32
        );
        assert_eq!(after.installed[0].version.as_deref(), Some("1.0.0"));
        assert_eq!(after.desired[0].version, "1.0.0");
        assert!(after.drift.is_empty(), "{after:?}");
        let again = app.check(check(&[a_id], Some("1.0.0"))).await.unwrap();
        assert!(again.servers[0]
            .compatibility
            .issues
            .iter()
            .any(|i| i.code == IssueCode::AlreadyInstalled));

        // The default version is the newest: an upgrade that keeps the runner.
        let upgrade = app.check(check(&[a_id], None)).await.unwrap();
        assert_eq!(upgrade.version, "1.1.0");
        assert!(upgrade.servers[0]
            .compatibility
            .issues
            .iter()
            .any(|i| i.code == IssueCode::Upgrade));
        let started = app.install(install(&[a_id], None)).await.unwrap();
        let second = wait_for(&app, started.operation_ids[0], finished).await;
        assert_eq!(
            second.status,
            PluginOperationStatus::Succeeded as i32,
            "{second:?}"
        );
        assert_eq!(second.runner_id, Some(runner_id));
        assert_eq!(second.previous_version.as_deref(), Some("1.0.0"));
        let upgraded = status(&app, a_id).await;
        assert_eq!(upgraded.installed[0].version.as_deref(), Some("1.1.0"));
        assert_eq!(
            upgraded.installed[0].state,
            ServerInstalledPluginState::Loaded as i32
        );
        assert_eq!(upgraded.desired[0].version, "1.1.0");

        // Removed behind conductor's back: wanted but missing.
        let client = jobworkerp_client::client::JobworkerpClient::new(a.url().to_string(), None)
            .await
            .unwrap();
        jobworkerp_client::client::plugin::uninstall(&client, &HashMap::new(), PLUGIN_ID, false)
            .await
            .unwrap();
        let missing = status(&app, a_id).await;
        assert_eq!(missing.drift.len(), 1, "{missing:?}");
        assert_eq!(missing.drift[0].kind, DriftKind::Missing);

        // Uninstalling what jobworkerp no longer has succeeds, and nothing is wanted any more.
        let ids = app
            .uninstall(UninstallRequest {
                plugin_id: PLUGIN_ID.to_string(),
                server_ids: vec![JobworkerpServerId { value: a_id }],
                force: false,
                source: PluginOperationSource::AdminApi,
            })
            .await
            .unwrap();
        let removed = wait_for(&app, ids[0], finished).await;
        assert_eq!(
            removed.status,
            PluginOperationStatus::Succeeded as i32,
            "{removed:?}"
        );
        let gone = status(&app, a_id).await;
        assert!(gone.desired.is_empty() && gone.drift.is_empty(), "{gone:?}");
        let history: Vec<PluginOperation> = app
            .operations(OperationQuery {
                server_id: Some(JobworkerpServerId { value: a_id }),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(history.len(), 3);
        assert_eq!(gone.last_operations.len(), 1);
        assert_eq!(gone.last_operations[0].id, Some(ids[0]));
        drop(b);
    });
}

#[test]
#[ignore = "needs TEST_JOBWORKERP_ALL_IN_ONE_BIN (jobworkerp all-in-one 0.28.0+) and the built test plugins"]
fn a_server_gone_during_an_install_fails_it_and_stays_wanted() {
    run(async {
        let h = setup().await;
        let v1 = Release::of("v1");
        let registry = RegistryServer::start(&[("1.0.0", &v1)], Some(&v1.file)).await;
        let work = TempDir::new().unwrap();
        let app = plugin_app(h.pool(), &registry, &work);
        let (a, a_dir) = installing_server();
        let a_id = h.register("a", a.port(), true).await;

        let started = app.install(install(&[a_id], None)).await.unwrap();
        assert!(started.started, "{started:?}");
        // The file is being fetched (and held) when the server goes away.
        wait_for(&app, started.operation_ids[0], |d| {
            d.phase == Some(PluginOperationPhase::Fetching as i32)
        })
        .await;
        // Another install of the plugin there waits for this one to end.
        let busy = app.install(install(&[a_id], None)).await.unwrap_err();
        assert_eq!(kind(&busy), "failed precondition", "{busy:#}");
        drop(a);
        drop(a_dir);
        registry.release_held();

        let failed = wait_for(&app, started.operation_ids[0], finished).await;
        assert_eq!(
            failed.status,
            PluginOperationStatus::Failed as i32,
            "{failed:?}"
        );
        assert_eq!(
            failed.error_code.as_deref(),
            Some("UNREACHABLE"),
            "{failed:?}"
        );
        let after = status(&app, a_id).await;
        assert!(!after.reachable, "{after:?}");
        assert_eq!(after.desired.len(), 1, "{after:?}");
        assert_eq!(after.last_operations[0].id, Some(started.operation_ids[0]));
        // The work files of the failed install are gone with it.
        let left = std::fs::read_dir(work.path().join("plugins"))
            .unwrap()
            .flatten()
            .flat_map(|e| std::fs::read_dir(e.path()).into_iter().flatten().flatten())
            .count();
        assert_eq!(left, 0);
    });
}
