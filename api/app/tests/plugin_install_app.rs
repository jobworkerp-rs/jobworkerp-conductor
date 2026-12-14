//! The plugin install app without a jobworkerp: the requests it refuses and the servers it does
//! not reach. The installs themselves are in `plugin_install_e2e.rs`.
#[path = "support/plugin_registry.rs"]
mod plugin_registry;
#[path = "support/server_operation.rs"]
mod support;

use app::app::plugin_install::model::{IssueCode, Verdict};
use app::app::plugin_install::{
    InstallRequest, OperationQuery, PluginCheckRequest, PluginInstallApp, PluginInstallAppImpl,
    PluginTarget, UninstallRequest, MAX_OPERATION_IDS, MAX_OPERATION_LIMIT,
};
use plugin_registry::{kind, plugin_app, RegistryServer, Release, PLUGIN_ID};
use proto::jobworkerp_conductor::data::{
    JobworkerpServerId, PluginOperationId, PluginOperationSource,
};
use support::{run, setup};
use tempfile::TempDir;

fn server(id: i64) -> JobworkerpServerId {
    JobworkerpServerId { value: id }
}

fn check(plugin_id: &str, version: Option<&str>, servers: &[i64]) -> PluginCheckRequest {
    PluginCheckRequest {
        plugin_id: plugin_id.to_string(),
        version: version.map(str::to_string),
        targets: servers
            .iter()
            .map(|id| PluginTarget {
                server_id: server(*id),
                variant: None,
            })
            .collect(),
    }
}

fn uninstall(plugin_id: &str, servers: &[i64]) -> UninstallRequest {
    UninstallRequest {
        plugin_id: plugin_id.to_string(),
        server_ids: servers.iter().map(|id| server(*id)).collect(),
        force: false,
        source: PluginOperationSource::AdminApi,
    }
}

async fn nothing_recorded(app: &PluginInstallAppImpl, servers: &[i64]) {
    assert!(app
        .operations(OperationQuery::default())
        .await
        .unwrap()
        .is_empty());
    let statuses = app
        .server_statuses(servers.iter().map(|id| server(*id)).collect())
        .await
        .unwrap();
    assert!(
        statuses.iter().all(|s| s.desired.is_empty()),
        "{statuses:?}"
    );
}

#[test]
fn requests_of_the_wrong_shape_are_refused() {
    run(async {
        let h = setup().await;
        let release = Release::fake("p");
        let registry = RegistryServer::start(&[("1.0.0", &release)], None).await;
        let work = TempDir::new().unwrap();
        let app = plugin_app(h.pool(), &registry, &work);
        let a = h.register("a", 1, true).await;

        // jobworkerp's rule for plugin ids, checked before anything is recorded.
        let too_long = "p".repeat(65);
        for bad in ["", " p", "P", ".p", "p/q", too_long.as_str()] {
            let error = app.uninstall(uninstall(bad, &[a])).await.unwrap_err();
            assert_eq!(kind(&error), "invalid argument", "{bad:?}: {error:#}");
            let error = app.check(check(bad, None, &[a])).await.unwrap_err();
            assert_eq!(kind(&error), "invalid argument", "{bad:?}: {error:#}");
        }
        let ok = "p".repeat(64);
        assert_eq!(
            kind(&app.check(check(&ok, None, &[a])).await.unwrap_err()),
            "not found"
        );
        // One to 32 distinct servers.
        for servers in [vec![], vec![a, a]] {
            let error = app
                .check(check(PLUGIN_ID, None, &servers))
                .await
                .unwrap_err();
            assert_eq!(kind(&error), "invalid argument", "{servers:?}");
            let error = app
                .uninstall(uninstall(PLUGIN_ID, &servers))
                .await
                .unwrap_err();
            assert_eq!(kind(&error), "invalid argument", "{servers:?}");
        }
        // The limits of the operation list.
        for limit in [0, MAX_OPERATION_LIMIT + 1] {
            let error = app
                .operations(OperationQuery {
                    limit: Some(limit),
                    ..Default::default()
                })
                .await
                .unwrap_err();
            assert_eq!(kind(&error), "invalid argument", "{limit}");
        }
        app.operations(OperationQuery {
            limit: Some(MAX_OPERATION_LIMIT),
            ..Default::default()
        })
        .await
        .unwrap();
        let error = app
            .operations(OperationQuery {
                ids: (1..=MAX_OPERATION_IDS as i64 + 1)
                    .map(|value| PluginOperationId { value })
                    .collect(),
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(kind(&error), "invalid argument");
        nothing_recorded(&app, &[a]).await;
    });
}

#[test]
fn servers_gone_or_disabled_and_plugins_not_listed_are_refused_before_anything_starts() {
    run(async {
        let h = setup().await;
        let release = Release::fake("p");
        let registry = RegistryServer::start(&[("1.0.0", &release)], None).await;
        let work = TempDir::new().unwrap();
        let app = plugin_app(h.pool(), &registry, &work);
        // Disabled servers are never reached, so no jobworkerp is needed.
        let off = h.register("off", 1, false).await;
        let gone = off + 1_000_000;

        let error = app
            .uninstall(uninstall(PLUGIN_ID, &[off]))
            .await
            .unwrap_err();
        assert_eq!(kind(&error), "failed precondition", "{error:#}");
        let error = app
            .uninstall(uninstall(PLUGIN_ID, &[gone]))
            .await
            .unwrap_err();
        assert_eq!(kind(&error), "not found", "{error:#}");
        let error = app
            .check(check(PLUGIN_ID, None, &[off, gone]))
            .await
            .unwrap_err();
        assert_eq!(kind(&error), "not found", "{error:#}");
        let error = app.server_statuses(vec![server(gone)]).await.unwrap_err();
        assert_eq!(kind(&error), "not found", "{error:#}");

        // Not in the registry.
        let error = app.check(check("other", None, &[off])).await.unwrap_err();
        assert_eq!(kind(&error), "not found", "{error:#}");
        let error = app
            .check(check(PLUGIN_ID, Some("9.9.9"), &[off]))
            .await
            .unwrap_err();
        assert_eq!(kind(&error), "not found", "{error:#}");

        // A disabled server is judged as one, and the install starts nowhere, even with
        // warnings accepted.
        let report = app
            .install(InstallRequest {
                check: check(PLUGIN_ID, None, &[off]),
                accept_warnings: true,
                source: PluginOperationSource::AdminApi,
            })
            .await
            .unwrap();
        assert!(!report.started, "{report:?}");
        assert_eq!(report.version, "1.0.0");
        let judged = &report.servers[0].compatibility;
        assert_eq!(judged.verdict, Verdict::Incompatible);
        assert_eq!(judged.issues[0].code, IssueCode::ServerDisabled);
        let statuses = app.server_statuses(vec![server(off)]).await.unwrap();
        assert!(!statuses[0].enabled && !statuses[0].reachable);
        nothing_recorded(&app, &[off]).await;
    });
}
