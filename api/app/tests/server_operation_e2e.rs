//! Integration tests of `ServerOperationAppImpl` against real jobworkerp
//! all-in-one processes and a real RDB.
//!
//! The tests that reach a jobworkerp are `#[ignore]`d and need
//! `TEST_JOBWORKERP_ALL_IN_ONE_BIN`:
//! `cargo test -p app --test server_operation_e2e -- --ignored --test-threads=1`.
//! The rest are resolved before any jobworkerp answers and run by default.

#[path = "support/server_operation.rs"]
mod support;

use app::app::node_registration::NodeRegistrationApp;
use app::app::server_operation::{
    ExecuteRequest, ExecuteTarget, ExecutionState, FunctionKind, ServerOperationApp,
    UpsertWorkerRequest,
};
use jobworkerp_client::jobworkerp::data::ResultStatus;
use jobworkerp_client::jobworkerp_outbound::registry::v1::{
    NodeKind, RegisterNodeRequest, UnregisterNodeRequest,
};
use serde_json::{json, Value};
use std::time::Duration;
use support::{all_in_one_binary, command, free_port, run, setup, JobworkerpProcess, JOIN_TOKEN};

fn worker_request(server: &str, worker: &str, script: &str, wait: bool) -> ExecuteRequest {
    ExecuteRequest {
        target: ExecuteTarget::Worker {
            name: worker.to_string(),
        },
        wait,
        ..command(server, script)
    }
}

fn upsert_command_worker(servers: &[&str], name: &str) -> UpsertWorkerRequest {
    UpsertWorkerRequest {
        servers: servers.iter().map(ToString::to_string).collect(),
        runner_name: "COMMAND".to_string(),
        name: name.to_string(),
        description: Some("runs a shell command".to_string()),
        settings: None,
        channel: None,
    }
}

// --- resolved without a jobworkerp ---

#[test]
fn an_unregistered_server_is_rejected_by_name() {
    run(async {
        let h = setup().await;
        let error = h.app.list_functions("nowhere").await.unwrap_err();
        assert!(
            format!("{error:#}").contains("server 'nowhere' is not registered"),
            "{error:#}"
        );
        let error = h.app.execute(command("nowhere", "true")).await.unwrap_err();
        assert!(format!("{error:#}").contains("not registered"), "{error:#}");
        assert_eq!(h.agent_refs(None).await.len(), 0, "nothing was attempted");
    });
}

#[test]
fn a_disabled_server_is_rejected() {
    run(async {
        let h = setup().await;
        h.register("off", free_port(), false).await;
        for error in [
            h.app.get_server("off").await.unwrap_err(),
            h.app.execute(command("off", "true")).await.unwrap_err(),
            h.app.delete_worker("off", "w").await.unwrap_err(),
        ] {
            assert!(
                format!("{error:#}").contains("server 'off' is disabled"),
                "{error:#}"
            );
        }
    });
}

#[test]
fn a_runner_cannot_be_queued_without_waiting() {
    run(async {
        let h = setup().await;
        h.register("a", free_port(), true).await;
        let error = h
            .app
            .execute(ExecuteRequest {
                wait: false,
                ..command("a", "true")
            })
            .await
            .unwrap_err();
        assert!(
            format!("{error:#}").contains("only a worker can be queued"),
            "{error:#}"
        );
        assert_eq!(h.agent_refs(None).await.len(), 0);
    });
}

#[test]
fn a_stopped_server_is_listed_unreachable_and_its_execution_is_recorded() {
    run(async {
        let h = setup().await;
        let id = h.register("down", free_port(), true).await;
        h.register("off", free_port(), false).await;

        let servers = h.app.list_servers().await.unwrap();
        let down = servers.iter().find(|s| s.name == "down").unwrap();
        assert!(!down.reachable);
        assert_eq!(down.worker_instance_count, None);
        assert!(down.error.is_some());
        let off = servers.iter().find(|s| s.name == "off").unwrap();
        assert!(!off.enabled && !off.reachable && off.error.is_none());

        let error = h.app.get_server("down").await.unwrap_err();
        assert!(
            format!("{error:#}").contains("cannot connect to server 'down'"),
            "{error:#}"
        );

        let report = h.app.execute(command("down", "true")).await.unwrap();
        assert_eq!(report.state, ExecutionState::EnqueueFailed);
        assert!(report
            .error
            .as_deref()
            .unwrap()
            .contains("cannot connect to server 'down'"));
        let refs = h.agent_refs(Some(id)).await;
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].source_name, "COMMAND");
        assert!(refs[0].enqueue_error.is_some());
        assert_eq!(refs[0].job_id, None);

        let stored = h.app.get_execution(report.execution_id).await.unwrap();
        assert_eq!(stored.state, ExecutionState::EnqueueFailed);
        assert_eq!(stored.server, "down");

        // No job was ever made, so there is nothing to cancel.
        let error = h
            .app
            .cancel_execution(report.execution_id)
            .await
            .unwrap_err();
        assert!(
            format!("{error:#}").contains("has no job to cancel"),
            "{error:#}"
        );
    });
}

#[test]
fn a_self_registered_server_shows_whether_its_node_is_alive() {
    run(async {
        let h = setup().await;
        h.register("manual", free_port(), true).await;
        let registration = RegisterNodeRequest {
            name: "node-a".to_string(),
            url: format!("http://127.0.0.1:{}", free_port()),
            kind: NodeKind::Standalone as i32,
            version: "0.26.0".to_string(),
            description: None,
            registrar_id: "r1".to_string(),
            join_token: JOIN_TOKEN.to_string(),
        };
        h.nodes.register(&registration).await.unwrap();

        let servers = h.app.list_servers().await.unwrap();
        let node = servers.iter().find(|s| s.name == "node-a").unwrap();
        let status = node
            .node
            .as_ref()
            .expect("a self-registered server has a node");
        assert_eq!(status.kind, "standalone");
        assert_eq!(status.version, "0.26.0");
        assert!(status.alive);
        assert_eq!(status.live_registrars, 1);
        assert!(status.last_heartbeat_at.is_some());
        let manual = servers.iter().find(|s| s.name == "manual").unwrap();
        assert_eq!(manual.node, None, "a server added by hand has no node");

        h.nodes
            .unregister(&UnregisterNodeRequest {
                name: "node-a".to_string(),
                registrar_id: "r1".to_string(),
                join_token: JOIN_TOKEN.to_string(),
            })
            .await
            .unwrap();
        let servers = h.app.list_servers().await.unwrap();
        let node = servers.iter().find(|s| s.name == "node-a").unwrap();
        let status = node.node.as_ref().unwrap();
        assert!(!status.alive, "nobody keeps the node registered");
        assert_eq!(status.live_registrars, 0);
    });
}

#[test]
fn an_unknown_execution_is_not_found() {
    run(async {
        let h = setup().await;
        let error = h.app.get_execution(123_456).await.unwrap_err();
        assert!(format!("{error:#}").contains("execution 123456 does not exist"));
        let error = h.app.cancel_execution(123_456).await.unwrap_err();
        assert!(format!("{error:#}").contains("execution 123456 does not exist"));
    });
}

#[test]
fn executions_of_other_event_sources_are_out_of_reach() {
    run(async {
        let h = setup().await;
        let server_id = h.register("a", free_port(), true).await;
        let cron = h.record_cron_execution(server_id).await;

        let expected = format!("execution {cron} does not exist");
        let error = h.app.get_execution(cron).await.unwrap_err();
        assert!(format!("{error:#}").contains(&expected), "{error:#}");
        let error = h.app.cancel_execution(cron).await.unwrap_err();
        assert!(format!("{error:#}").contains(&expected), "{error:#}");
    });
}

#[test]
fn registering_a_worker_needs_a_server() {
    run(async {
        let h = setup().await;
        let error = h
            .app
            .upsert_worker(upsert_command_worker(&[], "w"))
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("at least one server"));
    });
}

#[test]
fn a_server_named_twice_is_registered_once() {
    run(async {
        let h = setup().await;
        let results = h
            .app
            .upsert_worker(upsert_command_worker(&["nowhere", "nowhere"], "w"))
            .await
            .unwrap();
        assert_eq!(results.len(), 1, "{results:?}");
        assert_eq!(results[0].server, "nowhere");
    });
}

// --- against real jobworkerp processes ---

#[test]
#[ignore = "needs a jobworkerp all-in-one binary (TEST_JOBWORKERP_ALL_IN_ONE_BIN)"]
fn commands_run_on_the_server_named() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn(&all_in_one_binary());
        let b = JobworkerpProcess::spawn(&all_in_one_binary());
        let id_a = h.register("a", a.port(), true).await;
        h.register("b", b.port(), true).await;

        let servers = h.app.list_servers().await.unwrap();
        assert_eq!(servers.len(), 2);
        assert!(servers.iter().all(|s| s.reachable && s.error.is_none()));

        let on_a = h
            .app
            .execute(command("a", "echo from-a; touch marker-a"))
            .await
            .unwrap();
        let on_b = h
            .app
            .execute(command("b", "echo from-b; touch marker-b"))
            .await
            .unwrap();

        assert_eq!(on_a.state, ExecutionState::Succeeded, "{on_a:?}");
        assert_eq!(on_b.state, ExecutionState::Succeeded, "{on_b:?}");
        assert!(on_a.output.as_ref().unwrap().to_string().contains("from-a"));
        assert!(on_b.output.as_ref().unwrap().to_string().contains("from-b"));
        assert!(a.workspace().join("marker-a").exists());
        assert!(!a.workspace().join("marker-b").exists());
        assert!(b.workspace().join("marker-b").exists());
        assert!(!b.workspace().join("marker-a").exists());

        // The execution is recorded against the server it ran on.
        let refs = h.agent_refs(Some(id_a)).await;
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].source_name, "COMMAND");
        assert_eq!(
            refs[0].job_id, on_a.job_id,
            "the job id the server assigned is recorded"
        );
        assert!(on_a.job_id.is_some());
        let context: Value =
            serde_json::from_str(refs[0].trigger_context_json.as_deref().unwrap()).unwrap();
        assert_eq!(context["kind"], "runner");
        assert_eq!(context["wait"], true);
        assert_eq!(context["arguments"]["command"], "sh");
        assert_eq!(h.agent_refs(None).await.len(), 2);
    });
}

#[test]
#[ignore = "needs a jobworkerp all-in-one binary (TEST_JOBWORKERP_ALL_IN_ONE_BIN)"]
fn functions_are_listed_and_described() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn(&all_in_one_binary());
        h.register("a", a.port(), true).await;
        h.app
            .upsert_worker(upsert_command_worker(&["a"], "shell"))
            .await
            .unwrap();

        let functions = h.app.list_functions("a").await.unwrap();
        let runner = functions.iter().find(|f| f.name == "COMMAND").unwrap();
        assert_eq!(runner.kind, FunctionKind::Runner);
        assert!(!runner.methods.is_empty());
        let worker = functions.iter().find(|f| f.name == "shell").unwrap();
        assert_eq!(worker.kind, FunctionKind::Worker);
        assert_eq!(worker.description, "runs a shell command");

        let detail = h
            .app
            .get_function("a", FunctionKind::Runner, "COMMAND")
            .await
            .unwrap();
        assert_eq!(detail.name, "COMMAND");
        let arguments = &detail.methods[0].arguments_schema;
        assert!(
            arguments["properties"]["command"].is_object(),
            "the arguments schema is parsed JSON: {arguments}"
        );
        let worker_detail = h
            .app
            .get_function("a", FunctionKind::Worker, "shell")
            .await
            .unwrap();
        assert_eq!(worker_detail.settings_schema, None);

        let error = h
            .app
            .get_function("a", FunctionKind::Runner, "NO_SUCH_RUNNER")
            .await
            .unwrap_err();
        assert!(
            format!("{error:#}").contains("no runner named 'NO_SUCH_RUNNER'"),
            "{error:#}"
        );
    });
}

#[test]
#[ignore = "needs a jobworkerp all-in-one binary (TEST_JOBWORKERP_ALL_IN_ONE_BIN)"]
fn a_failing_call_is_reported_and_recorded() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn(&all_in_one_binary());
        let id = h.register("a", a.port(), true).await;

        // A function the server does not have.
        let missing = h
            .app
            .execute(ExecuteRequest {
                target: ExecuteTarget::Runner {
                    name: "NO_SUCH_RUNNER".to_string(),
                    settings: None,
                    channel: None,
                },
                ..command("a", "true")
            })
            .await
            .unwrap();
        // Refused before anything ran.
        assert_eq!(missing.state, ExecutionState::EnqueueFailed, "{missing:?}");
        assert!(
            missing.error.as_deref().unwrap().contains("NO_SUCH_RUNNER"),
            "{missing:?}"
        );

        // Arguments that do not match the schema of the runner.
        let invalid = h
            .app
            .execute(ExecuteRequest {
                arguments: json!({"command": 42, "no_such_field": true}),
                ..command("a", "true")
            })
            .await
            .unwrap();
        assert_eq!(invalid.state, ExecutionState::EnqueueFailed, "{invalid:?}");
        assert!(invalid.error.is_some(), "{invalid:?}");

        // A command that exits with an error.
        let failed = h
            .app
            .execute(ExecuteRequest {
                arguments: json!({
                    "command": "sh",
                    "args": ["-c", "echo broken >&2; exit 3"],
                    "treat_nonzero_as_error": true,
                }),
                ..command("a", "true")
            })
            .await
            .unwrap();
        assert_eq!(failed.state, ExecutionState::Failed, "{failed:?}");

        assert_eq!(
            h.agent_refs(Some(id)).await.len(),
            3,
            "every attempt is recorded, failures included"
        );
    });
}

#[test]
#[ignore = "needs a jobworkerp all-in-one binary (TEST_JOBWORKERP_ALL_IN_ONE_BIN)"]
fn a_worker_is_registered_on_several_servers_and_run_by_name() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn(&all_in_one_binary());
        let b = JobworkerpProcess::spawn(&all_in_one_binary());
        h.register("a", a.port(), true).await;
        h.register("b", b.port(), true).await;
        h.register("down", free_port(), true).await;

        let results = h
            .app
            .upsert_worker(upsert_command_worker(
                &["a", "b", "down", "nowhere"],
                "shell",
            ))
            .await
            .unwrap();
        assert_eq!(results.len(), 4);
        for server in ["a", "b"] {
            let result = results.iter().find(|r| r.server == server).unwrap();
            assert!(result.success && result.worker_id.is_some(), "{result:?}");
        }
        let down = results.iter().find(|r| r.server == "down").unwrap();
        assert!(!down.success);
        assert!(down.error.as_deref().unwrap().contains("cannot connect"));
        let nowhere = results.iter().find(|r| r.server == "nowhere").unwrap();
        assert!(nowhere.error.as_deref().unwrap().contains("not registered"));

        // Registering again updates in place.
        let again = h
            .app
            .upsert_worker(upsert_command_worker(&["a"], "shell"))
            .await
            .unwrap();
        assert!(again[0].success);

        for (server, process) in [("a", &a), ("b", &b)] {
            let report = h
                .app
                .execute(worker_request(server, "shell", "touch by-worker", true))
                .await
                .unwrap();
            assert_eq!(report.state, ExecutionState::Succeeded, "{report:?}");
            assert!(process.workspace().join("by-worker").exists());
        }

        assert!(h.app.delete_worker("a", "shell").await.unwrap());
        assert!(
            !h.app.delete_worker("a", "shell").await.unwrap(),
            "deleting a missing worker reports false"
        );
        let gone = h
            .app
            .execute(worker_request("a", "shell", "true", true))
            .await
            .unwrap();
        assert_ne!(gone.state, ExecutionState::Succeeded, "{gone:?}");
        // The other server keeps its own copy.
        let kept = h
            .app
            .execute(worker_request("b", "shell", "true", true))
            .await
            .unwrap();
        assert_eq!(kept.state, ExecutionState::Succeeded, "{kept:?}");
    });
}

#[test]
#[ignore = "needs a jobworkerp all-in-one binary (TEST_JOBWORKERP_ALL_IN_ONE_BIN)"]
fn a_queued_job_is_followed_to_its_result() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn(&all_in_one_binary());
        h.register("a", a.port(), true).await;
        h.app
            .upsert_worker(upsert_command_worker(&["a"], "shell"))
            .await
            .unwrap();

        let queued = h
            .app
            .execute(worker_request(
                "a",
                "shell",
                "sleep 1; echo finished",
                false,
            ))
            .await
            .unwrap();
        assert_eq!(queued.state, ExecutionState::Pending, "{queued:?}");
        assert!(queued.job_id.is_some());
        assert_eq!(queued.output, None);
        let id = queued.execution_id;

        let running = h.app.get_execution(id).await.unwrap();
        assert!(
            matches!(
                running.state,
                ExecutionState::Pending | ExecutionState::Running
            ),
            "{running:?}"
        );

        let done = h.wait_until_finished(id).await;
        assert_eq!(done.state, ExecutionState::Succeeded, "{done:?}");
        assert_eq!(done.server, "a");
        assert_eq!(done.function, "shell");
        assert!(
            done.output
                .as_ref()
                .unwrap()
                .to_string()
                .contains("finished"),
            "{done:?}"
        );

        // A failed job keeps its result as well.
        let mut failing = worker_request("a", "shell", "exit 3", false);
        failing.arguments["treat_nonzero_as_error"] = json!(true);
        let queued = h.app.execute(failing).await.unwrap();
        let failed = h.wait_until_finished(queued.execution_id).await;
        assert_eq!(failed.state, ExecutionState::Failed, "{failed:?}");

        // A worker the server does not have cannot be queued.
        let missing = h
            .app
            .execute(worker_request("a", "no-such-worker", "true", false))
            .await
            .unwrap();
        assert_eq!(missing.state, ExecutionState::EnqueueFailed, "{missing:?}");
        assert!(missing.error.as_deref().unwrap().contains("no-such-worker"));
    });
}

#[test]
#[ignore = "needs a jobworkerp all-in-one binary (TEST_JOBWORKERP_ALL_IN_ONE_BIN)"]
fn a_queued_job_can_be_cancelled() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn(&all_in_one_binary());
        h.register("a", a.port(), true).await;
        h.app
            .upsert_worker(upsert_command_worker(&["a"], "shell"))
            .await
            .unwrap();

        let queued = h
            .app
            .execute(worker_request("a", "shell", "sleep 60", false))
            .await
            .unwrap();
        let id = queued.execution_id;
        h.wait_until(id, |state| state == ExecutionState::Running)
            .await;

        assert!(h.app.cancel_execution(id).await.unwrap());
        let cancelled = h.wait_until_finished(id).await;
        assert_eq!(cancelled.state, ExecutionState::Cancelled, "{cancelled:?}");

        // A finished execution, cancelled, waited for or queued, is not
        // cancelled again.
        let waited = h.app.execute(command("a", "true")).await.unwrap();
        assert_eq!(waited.state, ExecutionState::Succeeded, "{waited:?}");
        let queued = h
            .app
            .execute(worker_request("a", "shell", "true", false))
            .await
            .unwrap();
        let done = h.wait_until_finished(queued.execution_id).await;
        assert_eq!(done.state, ExecutionState::Succeeded, "{done:?}");
        for finished in [id, waited.execution_id, queued.execution_id] {
            let error = h.app.cancel_execution(finished).await.unwrap_err();
            assert!(
                format!("{error:#}").contains("has already finished"),
                "{error:#}"
            );
        }
        for finished in [waited.execution_id, queued.execution_id] {
            let still = h.app.get_execution(finished).await.unwrap();
            assert_eq!(still.state, ExecutionState::Succeeded, "{still:?}");
        }
    });
}

#[test]
#[ignore = "needs a jobworkerp all-in-one binary (TEST_JOBWORKERP_ALL_IN_ONE_BIN)"]
fn a_call_cut_off_by_its_timeout_is_recorded_as_failed() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn(&all_in_one_binary());
        let id = h.register("a", a.port(), true).await;

        let report = h
            .app
            .execute(ExecuteRequest {
                timeout_sec: Some(1),
                ..command("a", "sleep 5")
            })
            .await
            .unwrap();
        // The server took the job, so it is not reported as never queued.
        assert_eq!(report.state, ExecutionState::Failed, "{report:?}");
        assert!(report.error.is_some(), "{report:?}");
        let refs = h.agent_refs(Some(id)).await;
        assert_eq!(refs[0].enqueue_error, None, "{refs:?}");
        assert!(refs[0].result_status.is_some(), "{refs:?}");
        let stored = h.app.get_execution(report.execution_id).await.unwrap();
        assert_eq!(stored.state, ExecutionState::Failed, "{stored:?}");
    });
}

#[test]
#[ignore = "needs a jobworkerp all-in-one binary (TEST_JOBWORKERP_ALL_IN_ONE_BIN)"]
fn a_call_to_a_server_that_stops_answering_is_given_up_and_recorded() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn(&all_in_one_binary());
        let id = h.register("a", a.port(), true).await;

        let started = tokio::time::Instant::now();
        let (report, ()) = tokio::join!(
            h.app.execute(ExecuteRequest {
                timeout_sec: Some(1),
                ..command("a", "sleep 5")
            }),
            async {
                // Long enough for the call to be taken, well short of its timeout.
                tokio::time::sleep(Duration::from_millis(300)).await;
                a.signal("STOP");
            }
        );
        let report = report.unwrap();
        assert!(started.elapsed() < Duration::from_secs(30), "{report:?}");
        assert_eq!(report.state, ExecutionState::Failed, "{report:?}");
        assert!(
            report
                .error
                .as_deref()
                .is_some_and(|e| e.contains("no reply")),
            "{report:?}"
        );
        let refs = h.agent_refs(Some(id)).await;
        assert_eq!(refs[0].enqueue_error, None, "{refs:?}");
        assert!(refs[0].result_status.is_some(), "{refs:?}");
    });
}

#[test]
#[ignore = "needs a jobworkerp all-in-one binary (TEST_JOBWORKERP_ALL_IN_ONE_BIN)"]
fn a_recorded_outcome_is_reported_while_its_server_is_down() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn(&all_in_one_binary());
        h.register("a", a.port(), true).await;
        let waited = h.app.execute(command("a", "echo hi")).await.unwrap();
        assert_eq!(waited.state, ExecutionState::Succeeded, "{waited:?}");
        drop(a);

        let report = h.app.get_execution(waited.execution_id).await.unwrap();
        assert_eq!(report.state, ExecutionState::Succeeded, "{report:?}");
        assert_eq!(report.output, None, "{report:?}");
        assert!(
            report
                .error
                .as_deref()
                .is_some_and(|e| e.contains("output")),
            "{report:?}"
        );
    });
}

#[test]
#[ignore = "needs a jobworkerp all-in-one binary (TEST_JOBWORKERP_ALL_IN_ONE_BIN)"]
fn a_waited_execution_is_recorded_after_its_caller_gives_up() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn(&all_in_one_binary());
        let id = h.register("a", a.port(), true).await;

        let gave_up = tokio::time::timeout(
            Duration::from_secs(1),
            h.app.execute(command("a", "sleep 3; touch late")),
        )
        .await;
        assert!(gave_up.is_err(), "the call must outlast the caller");

        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let recorded = loop {
            let refs = h.agent_refs(Some(id)).await;
            if refs[0].result_status.is_some() {
                break refs[0].clone();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the outcome was never recorded: {refs:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        assert_eq!(
            recorded.result_status,
            Some(ResultStatus::Success as i32),
            "{recorded:?}"
        );
        assert!(recorded.job_id.is_some());
        assert!(a.workspace().join("late").exists());
    });
}

#[test]
#[ignore = "needs a jobworkerp all-in-one binary (TEST_JOBWORKERP_ALL_IN_ONE_BIN)"]
fn a_workflow_created_as_a_worker_can_be_run_again() {
    run(async {
        let h = setup().await;
        let a = JobworkerpProcess::spawn(&all_in_one_binary());
        h.register("a", a.port(), true).await;
        let workflow = r#"
document:
  name: touch-marker
  namespace: default
  title: touch a marker file
  version: 0.0.1
  dsl: 0.0.2
input:
  schema:
    document:
      type: object
do:
  - Touch:
      run:
        runner:
          name: COMMAND
          settings: {}
          arguments:
            command: sh
            args: ["-c", "echo ran >> workflow-runs"]
"#;

        let created = h
            .app
            .execute(ExecuteRequest {
                target: ExecuteTarget::Runner {
                    name: "WORKFLOW".to_string(),
                    settings: None,
                    channel: None,
                },
                method: Some("create".to_string()),
                arguments: json!({"workflow_data": workflow, "name": "touch-marker"}),
                ..command("a", "")
            })
            .await
            .unwrap();
        assert_eq!(created.state, ExecutionState::Succeeded, "{created:?}");

        for _ in 0..2 {
            let run = h
                .app
                .execute(ExecuteRequest {
                    target: ExecuteTarget::Worker {
                        name: "touch-marker".to_string(),
                    },
                    arguments: json!({"input": "{}"}),
                    ..command("a", "")
                })
                .await
                .unwrap();
            assert_eq!(run.state, ExecutionState::Succeeded, "{run:?}");
        }
        let runs = std::fs::read_to_string(a.workspace().join("workflow-runs")).unwrap();
        assert_eq!(runs.lines().count(), 2);
    });
}
