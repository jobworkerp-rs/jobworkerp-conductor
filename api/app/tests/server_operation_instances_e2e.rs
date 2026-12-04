//! Server-operation tests that read the worker instance registry of a
//! standalone jobworkerp. They need a jobworkerp that reports its own worker
//! instance in Standalone storage; releases up to 0.25.0 report none there, so
//! this file is kept apart from `server_operation_e2e` and is not run in CI
//! until the pinned all-in-one is newer.
//!
//! `cargo test -p app --test server_operation_instances_e2e -- --ignored --test-threads=1`

#[path = "support/server_operation.rs"]
mod support;

use app::app::server_operation::{
    ExecuteRequest, ExecuteTarget, ExecutionState, ServerOperationApp, UpsertWorkerRequest,
};
use support::{all_in_one_binary, command, run, setup, JobworkerpProcess};

const CHANNELS: &[(&str, &str)] = &[
    ("WORKER_DEFAULT_CONCURRENCY", "2"),
    ("WORKER_CHANNELS", "heavy"),
    ("WORKER_CHANNEL_CONCURRENCIES", "1"),
];

fn on_channel(server: &str, script: &str, channel: &str) -> ExecuteRequest {
    ExecuteRequest {
        target: ExecuteTarget::Runner {
            name: "COMMAND".to_string(),
            settings: None,
            channel: Some(channel.to_string()),
        },
        ..command(server, script)
    }
}

#[test]
#[ignore = "needs a jobworkerp all-in-one binary that registers its standalone worker instance"]
fn a_server_lists_its_worker_instance_and_channels() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn_with_env(&all_in_one_binary(), CHANNELS);
        h.register("a", a.port(), true).await;

        let servers = h.app.list_servers().await.unwrap();
        assert_eq!(servers[0].worker_instance_count, Some(1));

        let detail = h.app.get_server("a").await.unwrap();
        assert_eq!(detail.name, "a");
        assert_eq!(detail.worker_instances.len(), 1);
        let instance = &detail.worker_instances[0];
        assert!(!instance.ip_address.is_empty());
        assert!(instance.last_heartbeat > 0);
        let mut instance_channels: Vec<(&str, u32)> = instance
            .channels
            .iter()
            .map(|c| (c.name.as_str(), c.concurrency))
            .collect();
        instance_channels.sort_unstable();
        assert_eq!(instance_channels, [("[default]", 2), ("heavy", 1)]);

        let heavy = detail.channels.iter().find(|c| c.name == "heavy").unwrap();
        assert_eq!(heavy.total_concurrency, 1);
        assert_eq!(heavy.active_instances, 1);
        let default = detail
            .channels
            .iter()
            .find(|c| c.name == "[default]")
            .unwrap();
        assert_eq!(default.total_concurrency, 2);
    });
}

#[test]
#[ignore = "needs a jobworkerp all-in-one binary that registers its standalone worker instance"]
fn a_server_reports_what_its_host_is_and_how_busy_it_is() {
    run(async {
        let h = setup().await;
        let mut envs = CHANNELS.to_vec();
        envs.push(("WORKER_INSTANCE_LABELS", "role=test"));
        let a = JobworkerpProcess::spawn_with_env(&all_in_one_binary(), &envs);
        h.register("a", a.port(), true).await;

        let servers = h.app.list_servers().await.unwrap();
        let hosts = servers[0]
            .hosts
            .as_ref()
            .expect("a reachable server has hosts");
        assert!(hosts.cpu_cores > 0, "{hosts:?}");
        assert!(hosts.memory_total_bytes > 0, "{hosts:?}");
        assert_eq!(hosts.labels, ["role=test"]);

        // The status comes with the first heartbeat after start-up.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        let instance = loop {
            let detail = h.app.get_server("a").await.unwrap();
            let instance = detail.worker_instances[0].clone();
            if instance.host_status.is_some() {
                break instance;
            }
            assert!(tokio::time::Instant::now() < deadline, "{instance:?}");
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        };
        let info = instance.host_info.expect("the host info is registered");
        assert_eq!(info.cpu_cores, hosts.cpu_cores);
        assert_eq!(info.labels.get("role").map(String::as_str), Some("test"));
        assert!(instance.host_status.unwrap().updated_at > 0);
    });
}

#[test]
#[ignore = "needs a jobworkerp all-in-one binary that registers its standalone worker instance"]
fn the_last_seen_instances_are_shown_while_a_server_is_down() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn_with_env(&all_in_one_binary(), CHANNELS);
        h.register("a", a.port(), true).await;
        let seen = h.app.get_server("a").await.unwrap();
        assert_eq!(seen.stale, None);
        drop(a);

        let detail = h.app.get_server("a").await.unwrap();
        let stale = detail
            .stale
            .as_ref()
            .expect("the detail says it is not current");
        assert!(stale.fetched_at > 0);
        assert!(!stale.error.is_empty());
        assert!(detail.channels.is_empty());
        assert_eq!(detail.worker_instances, seen.worker_instances);
    });
}

#[test]
#[ignore = "needs a jobworkerp all-in-one binary that registers its standalone worker instance"]
fn a_call_runs_on_the_channel_named_and_an_unknown_channel_is_rejected() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn_with_env(&all_in_one_binary(), CHANNELS);
        let id = h.register("a", a.port(), true).await;

        let report = h
            .app
            .execute(on_channel("a", "touch on-heavy", "heavy"))
            .await
            .unwrap();
        assert_eq!(report.state, ExecutionState::Succeeded, "{report:?}");
        assert!(a.workspace().join("on-heavy").exists());
        let refs = h.agent_refs(Some(id)).await;
        assert!(refs[0]
            .trigger_context_json
            .as_deref()
            .unwrap()
            .contains(r#""channel":"heavy""#));

        // No worker serves this channel, so the job would wait in its queue forever.
        let rejected = h
            .app
            .execute(on_channel("a", "touch on-missing", "no-such-channel"))
            .await
            .unwrap();
        assert_eq!(
            rejected.state,
            ExecutionState::EnqueueFailed,
            "{rejected:?}"
        );
        let error = rejected.error.as_deref().unwrap();
        assert!(
            error.contains("has no channel 'no-such-channel'") && error.contains("heavy"),
            "{error}"
        );
        assert!(!a.workspace().join("on-missing").exists());

        // The label of the default channel selects it, like naming none.
        let on_default = h
            .app
            .execute(on_channel("a", "touch on-default", "[default]"))
            .await
            .unwrap();
        assert_eq!(
            on_default.state,
            ExecutionState::Succeeded,
            "{on_default:?}"
        );

        let results = h
            .app
            .upsert_worker(UpsertWorkerRequest {
                servers: vec!["a".to_string()],
                runner_name: "COMMAND".to_string(),
                name: "shell".to_string(),
                description: None,
                settings: None,
                channel: Some("no-such-channel".to_string()),
            })
            .await
            .unwrap();
        assert!(!results[0].success);
        assert!(results[0]
            .error
            .as_deref()
            .unwrap()
            .contains("has no channel 'no-such-channel'"));
    });
}
