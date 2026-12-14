//! The MCP server of conductor-main, exercised over real HTTP with the rmcp
//! client against the built binary.
//!
//! The tests that run functions are `#[ignore]`d and need
//! `TEST_JOBWORKERP_ALL_IN_ONE_BIN`:
//! `cargo test -p conductor-main --test mcp_server -- --ignored --test-threads=1`.

#[path = "support/conductor_process.rs"]
mod conductor_process;
#[path = "../../api/app/tests/support/plugin_registry_server.rs"]
mod plugin_registry_server;

use std::net::SocketAddr;
use std::time::Duration;

use conductor_process::{
    all_in_one_binary, free_port, local_addr, poll_until, send_signal, server_data, ChildGuard,
    ConductorProcess, JobworkerpProcess,
};
use plugin_registry_server::{RegistryServer, Release, PLUGIN_ID, RUNNER_NAME};
use proto::jobworkerp_conductor::data::JobworkerpServerData;
use rmcp::model::{CallToolRequestParams, CallToolResult};
use rmcp::service::{RoleClient, RunningService};
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::ServiceExt;
use serde_json::{json, Value};

const TOOLS: [&str; 16] = [
    "cancel_execution",
    "check_plugin",
    "check_readiness",
    "delete_worker",
    "execute_function",
    "get_execution",
    "get_function",
    "get_plugin_operation",
    "get_server",
    "install_plugin",
    "list_functions",
    "list_plugins",
    "list_servers",
    "sync_worker",
    "uninstall_plugin",
    "upsert_worker",
];
const LISTENING_LOG: &str = "MCP server listening on";

type McpClient = RunningService<RoleClient, ()>;

/// A conductor with its MCP server on a free local port.
struct McpConductor {
    conductor: ConductorProcess,
    addr: SocketAddr,
}

impl McpConductor {
    fn spawn(envs: &[(&str, &str)]) -> Self {
        let addr = local_addr();
        let addr_text = addr.to_string();
        let mut envs = envs.to_vec();
        envs.push(("MCP_ADDR", &addr_text));
        let mut conductor = ConductorProcess::spawn_with_env(&envs);
        conductor.wait_until_ready();
        conductor.wait_for_log(LISTENING_LOG);
        Self { conductor, addr }
    }

    fn url(&self) -> String {
        format!("http://{}/mcp", self.addr)
    }

    async fn connect(&self, token: Option<&str>) -> Result<McpClient, String> {
        let mut config = StreamableHttpClientTransportConfig::with_uri(self.url());
        if let Some(token) = token {
            config = config.auth_header(token);
        }
        ().serve(StreamableHttpClientTransport::from_config(config))
            .await
            .map_err(|e| format!("{e:?}"))
    }

    async fn client(&self) -> McpClient {
        self.connect(None).await.expect("connect to the MCP server")
    }

    async fn register(&mut self, name: &str, port: u16) {
        self.register_data(server_data(name, &port.to_string()))
            .await;
    }

    async fn register_data(&mut self, data: JobworkerpServerData) {
        self.conductor
            .admin_client()
            .await
            .create(data)
            .await
            .expect("register the jobworkerp server");
    }
}

async fn try_call(
    client: &McpClient,
    tool: &str,
    arguments: Value,
) -> Result<CallToolResult, rmcp::ServiceError> {
    let Value::Object(arguments) = arguments else {
        panic!("tool arguments must be an object");
    };
    client
        .call_tool(CallToolRequestParams::new(tool.to_string()).with_arguments(arguments))
        .await
}

async fn call(client: &McpClient, tool: &str, arguments: Value) -> CallToolResult {
    try_call(client, tool, arguments)
        .await
        .unwrap_or_else(|e| panic!("{tool} failed: {e:?}"))
}

/// The structured result of a tool call that must not report an error.
async fn call_ok(client: &McpClient, tool: &str, arguments: Value) -> Value {
    let result = call(client, tool, arguments).await;
    assert_ne!(result.is_error, Some(true), "{tool}: {result:?}");
    result.structured_content.expect("structured content")
}

/// The structured result of a tool call that must report an error.
async fn call_err(client: &McpClient, tool: &str, arguments: Value) -> Value {
    let result = call(client, tool, arguments).await;
    assert_eq!(result.is_error, Some(true), "{tool}: {result:?}");
    result.structured_content.expect("structured content")
}

/// Polls an execution until it is in `state`, failing after 30 seconds or
/// when it has failed.
async fn wait_for_state(client: &McpClient, execution_id: &Value, state: &str) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let report = call_ok(
            client,
            "get_execution",
            json!({"execution_id": execution_id}),
        )
        .await;
        if report["state"] == state {
            return report;
        }
        assert!(
            tokio::time::Instant::now() < deadline && report["state"] != "failed",
            "waiting for {state}: {report}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// An initialize request sent by hand, to see the HTTP status the server
/// answers before any MCP session exists.
async fn raw_initialize(url: &str, headers: &[(&str, &str)]) -> reqwest::StatusCode {
    let mut request = reqwest::Client::new()
        .post(url)
        .header("Accept", "application/json, text/event-stream")
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "raw-test", "version": "0"},
            },
        }));
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    request.send().await.expect("send initialize").status()
}

#[tokio::test]
async fn the_tools_are_listed_with_instructions() {
    let mcp = McpConductor::spawn(&[]);
    let client = mcp.client().await;

    let mut names: Vec<String> = client
        .list_all_tools()
        .await
        .unwrap()
        .into_iter()
        .map(|tool| tool.name.to_string())
        .collect();
    names.sort();
    assert_eq!(names, TOOLS);

    let instructions = client
        .peer_info()
        .and_then(|info| info.instructions.clone())
        .expect("the server sends instructions");
    assert!(instructions.contains("list_servers"), "{instructions}");
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn servers_are_listed_and_failures_are_reported_as_tool_errors() {
    let mut mcp = McpConductor::spawn(&[]);
    mcp.register("down", free_port()).await;
    let client = mcp.client().await;

    let servers = call_ok(&client, "list_servers", json!({})).await;
    assert_eq!(servers["servers"][0]["name"], "down");
    assert_eq!(servers["servers"][0]["enabled"], true);
    assert_eq!(servers["servers"][0]["reachable"], false);

    // An operation that fails is a result the model can read.
    let unknown = call_err(&client, "list_functions", json!({"server": "nowhere"})).await;
    assert_eq!(unknown["error"], "server 'nowhere' is not registered");

    // An attempted execution that fails is recorded and can be read back.
    let report = call_err(
        &client,
        "execute_function",
        json!({"server": "down", "kind": "runner", "name": "COMMAND", "arguments": {}}),
    )
    .await;
    assert_eq!(report["state"], "enqueue_failed");
    let stored = call_ok(
        &client,
        "get_execution",
        json!({"execution_id": report["execution_id"]}),
    )
    .await;
    assert_eq!(stored["state"], "enqueue_failed");
    assert_eq!(stored["server"], "down");

    // A combination the operation does not accept is a tool error as well.
    let refused = call_err(
        &client,
        "execute_function",
        json!({
            "server": "down", "kind": "worker", "name": "w", "arguments": {}, "channel": "heavy",
        }),
    )
    .await;
    assert!(refused["error"]
        .as_str()
        .unwrap()
        .contains("apply to a runner"));

    // Arguments that do not fit are a tool error too, so the model can fix them.
    for (tool, arguments, expected) in [
        ("get_server", json!({}), "missing field `server`"),
        (
            "get_server",
            json!({"server": "down", "extra": 1}),
            "unknown field `extra`",
        ),
        (
            "get_execution",
            json!({"execution_id": "abc"}),
            "execution_id",
        ),
    ] {
        let rejected = call_err(&client, tool, arguments).await;
        let error = rejected["error"].as_str().unwrap();
        assert!(error.contains(expected), "{tool}: {error}");
    }

    // The readiness of a server that does not answer is a result to read, not an error.
    let readiness = call_ok(
        &client,
        "check_readiness",
        json!({"servers": ["down"], "worker": "w"}),
    )
    .await;
    let row = &readiness["servers"][0];
    assert_eq!(row["server"], "down", "{readiness}");
    assert_eq!(row["state"], "unreachable", "{readiness}");
    assert!(
        row["server_id"].is_string() && row["error"].is_string(),
        "{readiness}"
    );
    for (tool, arguments, expected) in [
        (
            "check_readiness",
            json!({"servers": ["down", "nowhere"], "worker": "w"}),
            "server 'nowhere' is not registered",
        ),
        (
            "check_readiness",
            json!({"servers": ["down"]}),
            "give exactly one of worker and workflow_url",
        ),
        (
            "check_readiness",
            json!({"servers": ["down", "down"], "worker": "w"}),
            "server 'down' is given more than once in servers",
        ),
        (
            "sync_worker",
            json!({"worker": "w", "source": "down", "servers": ["down"]}),
            "the source server cannot be a target",
        ),
    ] {
        let rejected = call_err(&client, tool, arguments).await;
        assert_eq!(rejected["error"], expected, "{tool}");
    }
    // The source must answer before anything is copied.
    mcp.register("down-too", free_port()).await;
    let unreachable = call_err(
        &client,
        "sync_worker",
        json!({"worker": "w", "source": "down", "servers": ["down-too"]}),
    )
    .await;
    assert!(unreachable["error"].is_string(), "{unreachable}");

    // A tool that does not exist is a protocol error.
    let error = try_call(&client, "no_such_tool", json!({}))
        .await
        .expect_err("an unknown tool must be rejected");
    assert!(format!("{error:?}").contains("-32602"), "{error:?}");
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn a_token_is_required_once_authentication_is_enabled() {
    let mcp = McpConductor::spawn(&[
        ("MCP_AUTH_ENABLED", "true"),
        ("MCP_AUTH_TOKENS", "first-token, second-token"),
    ]);

    assert_eq!(
        raw_initialize(&mcp.url(), &[]).await,
        reqwest::StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        raw_initialize(&mcp.url(), &[("Authorization", "Bearer wrong-token")]).await,
        reqwest::StatusCode::UNAUTHORIZED
    );
    assert!(mcp.connect(None).await.is_err());
    assert!(mcp.connect(Some("wrong-token")).await.is_err());

    let client = mcp
        .connect(Some("second-token"))
        .await
        .expect("a listed token connects");
    assert_eq!(client.list_all_tools().await.unwrap().len(), TOOLS.len());
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn the_token_file_is_read_and_kept() {
    let dir = tempfile::tempdir().unwrap();
    let token_file = dir.path().join("mcp-token");
    std::fs::write(&token_file, "file-token\n").unwrap();
    let mcp = McpConductor::spawn(&[
        ("MCP_AUTH_ENABLED", "true"),
        ("MCP_AUTH_TOKEN_FILE", token_file.to_str().unwrap()),
    ]);

    assert!(mcp.connect(Some("file-token")).await.is_ok());
    assert!(mcp.connect(None).await.is_err());
    assert!(token_file.exists());
}

/// Starts conductor with the MCP server and `auth` settings, and expects it
/// to exit with `reason` in its log instead of serving.
fn assert_start_up_fails(auth: (&str, &str), reason: &str) {
    let addr = local_addr().to_string();
    let mut conductor = ConductorProcess::spawn_with_env(&[("MCP_ADDR", &addr), auth]);
    let status = conductor
        .wait_for_exit(Duration::from_secs(30))
        .expect("conductor-main must not keep running");
    assert!(!status.success());
    assert!(conductor.log().contains(reason), "{}", conductor.log());
}

#[test]
fn enabled_authentication_without_a_token_stops_the_start_up() {
    assert_start_up_fails(("MCP_AUTH_ENABLED", "true"), "needs a token");
}

#[test]
fn a_token_without_enabled_authentication_stops_the_start_up() {
    assert_start_up_fails(("MCP_AUTH_TOKENS", "secret"), "MCP_AUTH_ENABLED=true");
}

#[tokio::test]
async fn only_allowed_host_headers_are_served() {
    // Loopback names by default.
    let mcp = McpConductor::spawn(&[]);
    assert_eq!(
        raw_initialize(&mcp.url(), &[("Host", "evil.example")]).await,
        reqwest::StatusCode::FORBIDDEN
    );
    assert!(raw_initialize(&mcp.url(), &[]).await.is_success());

    // A list replaces the default.
    let listed = McpConductor::spawn(&[("MCP_ALLOWED_HOSTS", "conductor.lan")]);
    assert!(raw_initialize(&listed.url(), &[("Host", "conductor.lan")])
        .await
        .is_success());
    assert_eq!(
        raw_initialize(&listed.url(), &[("Host", "evil.example")]).await,
        reqwest::StatusCode::FORBIDDEN
    );

    // A listed port must match the one the client sends.
    let with_port = McpConductor::spawn(&[("MCP_ALLOWED_HOSTS", "conductor.lan:8000")]);
    assert!(
        raw_initialize(&with_port.url(), &[("Host", "conductor.lan:8000")])
            .await
            .is_success()
    );
    assert_eq!(
        raw_initialize(&with_port.url(), &[("Host", "conductor.lan:9999")]).await,
        reqwest::StatusCode::FORBIDDEN
    );

    // `*` turns the check off.
    let any = McpConductor::spawn(&[("MCP_ALLOWED_HOSTS", "*")]);
    assert!(raw_initialize(&any.url(), &[("Host", "evil.example")])
        .await
        .is_success());
}

#[tokio::test]
async fn the_mcp_server_stays_off_without_an_address() {
    let mut conductor = ConductorProcess::spawn();
    conductor.wait_until_ready();
    conductor.assert_stops_cleanly_on("TERM");
    assert!(
        !conductor.log().contains(LISTENING_LOG),
        "{}",
        conductor.log()
    );
}

#[tokio::test]
async fn sigterm_stops_the_conductor_while_a_client_is_connected() {
    let mut mcp = McpConductor::spawn(&[]);
    let client = mcp.client().await;
    assert_eq!(client.list_all_tools().await.unwrap().len(), TOOLS.len());

    // The client stays connected on purpose: it must not hold the shutdown
    // up, not even for the grace given to open connections.
    mcp.conductor.assert_stops_cleanly_on("TERM");
    assert!(
        !mcp.conductor.log().contains("still had open connections"),
        "{}",
        mcp.conductor.log()
    );
    drop(client);
}

#[tokio::test]
#[ignore = "needs a jobworkerp all-in-one binary (TEST_JOBWORKERP_ALL_IN_ONE_BIN)"]
async fn legacy_mode_starts_without_the_mcp_server() {
    let jobworkerp = JobworkerpProcess::spawn(&all_in_one_binary());
    let addr = local_addr();
    let mut conductor = ConductorProcess::spawn_legacy_with_env(
        &format!(
            r#"
[[jobworkerp]]
name = "local"
address = "{url}"

[[listeners]]
name = "legacy-listener"
listen_jobworkerp = "local"
listen_worker_name = "NoSuchWorker"
workflow_url = "unused.yaml"
jobworkerp = "local"
"#,
            url = jobworkerp.url()
        ),
        &[("MCP_ADDR", &addr.to_string())],
    );
    conductor.wait_for_log("worker_name: legacy-listener");
    tokio::time::sleep(Duration::from_millis(500)).await;

    assert!(
        std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(200)).is_err(),
        "legacy mode has no MCP server"
    );
    conductor.assert_stops_cleanly_on("TERM");
    assert!(!conductor.log().contains(LISTENING_LOG));
}

#[tokio::test]
#[ignore = "needs a jobworkerp all-in-one binary (TEST_JOBWORKERP_ALL_IN_ONE_BIN)"]
async fn an_agent_picks_a_host_and_runs_commands_on_it() {
    let a = JobworkerpProcess::spawn(&all_in_one_binary());
    let b = JobworkerpProcess::spawn(&all_in_one_binary());
    let mut mcp = McpConductor::spawn(&[]);
    mcp.register("host-a", a.port()).await;
    mcp.register("host-b", b.port()).await;
    let client = mcp.client().await;

    let servers = call_ok(&client, "list_servers", json!({})).await;
    let servers = servers["servers"].as_array().unwrap();
    assert_eq!(servers.len(), 2);
    assert!(servers.iter().all(|server| server["reachable"] == true));

    let detail = call_ok(&client, "get_server", json!({"server": "host-a"})).await;
    assert_eq!(detail["name"], "host-a");
    assert!(detail["channels"].is_array() && detail["worker_instances"].is_array());

    let functions = call_ok(&client, "list_functions", json!({"server": "host-a"})).await;
    assert!(functions["functions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|f| f["name"] == "COMMAND" && f["kind"] == "runner"));
    let command = call_ok(
        &client,
        "get_function",
        json!({"server": "host-a", "kind": "runner", "name": "COMMAND"}),
    )
    .await;
    assert!(command["methods"][0]["arguments_schema"]["properties"]["command"].is_object());

    // A one-off command runs on the host that was named, and only there.
    let ran = call_ok(
        &client,
        "execute_function",
        json!({
            "server": "host-a", "kind": "runner", "name": "COMMAND",
            "arguments": {"command": "sh", "args": ["-c", "echo on-host-a; touch marker"]},
        }),
    )
    .await;
    assert_eq!(ran["state"], "succeeded", "{ran}");
    assert!(ran["output"].to_string().contains("on-host-a"), "{ran}");
    assert!(a.workspace().join("marker").exists());
    assert!(!b.workspace().join("marker").exists());

    // A worker is registered on both hosts and queued on one without waiting.
    let registered = call_ok(
        &client,
        "upsert_worker",
        json!({
            "servers": ["host-a", "host-b"], "runner_name": "COMMAND", "name": "shell",
            "description": "runs a shell command",
        }),
    )
    .await;
    assert!(registered["results"]
        .as_array()
        .unwrap()
        .iter()
        .all(|result| result["success"] == true));

    let queued = call_ok(
        &client,
        "execute_function",
        json!({
            "server": "host-b", "kind": "worker", "name": "shell", "wait": false,
            "arguments": {"command": "sh", "args": ["-c", "sleep 1; echo queued-on-b"]},
        }),
    )
    .await;
    assert_eq!(queued["state"], "pending", "{queued}");
    let finished = wait_for_state(&client, &queued["execution_id"], "succeeded").await;
    assert!(
        finished["output"].to_string().contains("queued-on-b"),
        "{finished}"
    );
    assert_eq!(finished["server"], "host-b");

    // A long job is cancelled.
    let long = call_ok(
        &client,
        "execute_function",
        json!({
            "server": "host-b", "kind": "worker", "name": "shell", "wait": false,
            "arguments": {"command": "sleep", "args": ["60"]},
        }),
    )
    .await;
    wait_for_state(&client, &long["execution_id"], "running").await;
    let cancelled = call_ok(
        &client,
        "cancel_execution",
        json!({"execution_id": long["execution_id"]}),
    )
    .await;
    assert_eq!(cancelled["cancelled"], true);
    wait_for_state(&client, &long["execution_id"], "cancelled").await;

    // A failing command is reported as a tool error with its full report.
    let failing = call_err(
        &client,
        "execute_function",
        json!({
            "server": "host-a", "kind": "worker", "name": "shell",
            "arguments": {
                "command": "sh", "args": ["-c", "exit 3"], "treat_nonzero_as_error": true,
            },
        }),
    )
    .await;
    assert_eq!(failing["state"], "failed");

    let deleted = call_ok(
        &client,
        "delete_worker",
        json!({"server": "host-a", "name": "shell"}),
    )
    .await;
    assert_eq!(deleted["deleted"], true);
    client.cancel().await.unwrap();
}

/// The row of one server in an answer that lists `servers` by name.
fn server_row<'a>(answer: &'a Value, name: &str) -> &'a Value {
    answer["servers"]
        .as_array()
        .and_then(|rows| rows.iter().find(|row| row["server"] == name))
        .unwrap_or_else(|| panic!("{name} in {answer}"))
}

#[tokio::test]
#[ignore = "needs a jobworkerp all-in-one binary (TEST_JOBWORKERP_ALL_IN_ONE_BIN)"]
async fn an_agent_checks_a_host_and_copies_a_worker_to_it() {
    // jobworkerp ignores the channel settings unless all three are given.
    let a = JobworkerpProcess::spawn_with_env(
        &all_in_one_binary(),
        &[
            ("WORKER_DEFAULT_CONCURRENCY", "1"),
            ("WORKER_CHANNELS", "gpu"),
            ("WORKER_CHANNEL_CONCURRENCIES", "1"),
        ],
    );
    let b = JobworkerpProcess::spawn(&all_in_one_binary());
    let mut mcp = McpConductor::spawn(&[]);
    mcp.register("host-a", a.port()).await;
    mcp.register("host-b", b.port()).await;
    let client = mcp.client().await;
    for (name, channel) in [("shell", None), ("gpu-shell", Some("gpu"))] {
        let registered = call_ok(
            &client,
            "upsert_worker",
            json!({
                "servers": ["host-a"], "runner_name": "COMMAND", "name": name,
                "channel": channel,
            }),
        )
        .await;
        assert_eq!(registered["results"][0]["success"], true, "{registered}");
    }

    // host-b lacks the worker, and the report says where to copy it from.
    let report = call_ok(
        &client,
        "check_readiness",
        json!({"servers": ["host-a", "host-b"], "worker": "shell"}),
    )
    .await;
    assert_eq!(report["reference_server"], "host-a", "{report}");
    assert_eq!(server_row(&report, "host-a")["state"], "ready", "{report}");
    let on_b = server_row(&report, "host-b");
    assert_eq!(on_b["state"], "not_ready", "{report}");
    assert_eq!(on_b["issues"][0]["code"], "worker_missing", "{report}");
    assert_eq!(
        on_b["issues"][0]["available_on"],
        json!(["host-a"]),
        "{report}"
    );
    assert!(on_b["channels"]
        .as_array()
        .unwrap()
        .iter()
        .any(|channel| channel["name"] == "[default]"));

    // Copied, it is ready there and runs there.
    let copied = call_ok(
        &client,
        "sync_worker",
        json!({"worker": "shell", "source": "host-a", "servers": ["host-b"]}),
    )
    .await;
    assert_eq!(copied["results"][0]["server"], "host-b", "{copied}");
    assert_eq!(copied["results"][0]["outcome"], "created", "{copied}");
    let report = call_ok(
        &client,
        "check_readiness",
        json!({"servers": ["host-b"], "worker": "shell", "reference_server": "host-a"}),
    )
    .await;
    assert_eq!(server_row(&report, "host-b")["state"], "ready", "{report}");
    let ran = call_ok(
        &client,
        "execute_function",
        json!({
            "server": "host-b", "kind": "worker", "name": "shell",
            "arguments": {"command": "sh", "args": ["-c", "echo copied-to-b"]},
        }),
    )
    .await;
    assert_eq!(ran["state"], "succeeded", "{ran}");
    assert!(ran["output"].to_string().contains("copied-to-b"), "{ran}");
    let again = call_ok(
        &client,
        "sync_worker",
        json!({"worker": "shell", "source": "host-a", "servers": ["host-b"]}),
    )
    .await;
    assert_eq!(again["results"][0]["outcome"], "unchanged", "{again}");

    // Judged alone, host-b still learns where the worker is when told where to look.
    let report = call_ok(
        &client,
        "check_readiness",
        json!({"servers": ["host-b"], "worker": "gpu-shell", "source_candidates": ["host-a"]}),
    )
    .await;
    let on_b = server_row(&report, "host-b");
    assert_eq!(on_b["issues"][0]["code"], "worker_missing", "{report}");
    assert_eq!(
        on_b["issues"][0]["available_on"],
        json!(["host-a"]),
        "{report}"
    );

    // host-b has no gpu channel, so the copy is refused and reported as a tool error.
    let refused = call_err(
        &client,
        "sync_worker",
        json!({"worker": "gpu-shell", "source": "host-a", "servers": ["host-b"]}),
    )
    .await;
    let result = &refused["results"][0];
    assert_eq!(result["outcome"], "refused", "{refused}");
    assert_eq!(result["issues"][0]["code"], "channel_missing", "{refused}");
    assert_eq!(result["issues"][0]["subject"], "gpu", "{refused}");
    client.cancel().await.unwrap();
}

/// The servers listed by `list_servers`, polled until `done` holds.
async fn wait_for_servers(client: &McpClient, done: impl Fn(&[Value]) -> bool) -> Vec<Value> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let listed = call_ok(client, "list_servers", json!({})).await;
        let servers = listed["servers"].as_array().unwrap().clone();
        if done(&servers) {
            return servers;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the servers never got there: {servers:#?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn server<'a>(servers: &'a [Value], name: &str) -> Option<&'a Value> {
    servers.iter().find(|server| server["name"] == name)
}

fn alive(servers: &[Value], name: &str) -> Option<bool> {
    server(servers, name).and_then(|server| server["node"]["alive"].as_bool())
}

#[tokio::test]
#[ignore = "needs a jobworkerp all-in-one binary that registers itself (0.26.0 or later)"]
async fn nodes_that_register_themselves_are_listed_and_operated() {
    const TOKEN: &str = "join-secret";
    // Registrars count as alive for three intervals: 3 seconds here.
    let mcp = McpConductor::spawn(&[
        ("CONDUCTOR_JOIN_TOKEN", TOKEN),
        ("CONDUCTOR_NODE_HEARTBEAT_INTERVAL_SEC", "1"),
    ]);
    let conductor_url = mcp.conductor.url();
    let node = |name: &str| {
        let label = format!("node={name}");
        JobworkerpProcess::spawn_with_env(
            &all_in_one_binary(),
            &[
                ("CONDUCTOR_URL", &conductor_url),
                ("CONDUCTOR_JOIN_TOKEN", TOKEN),
                ("CONDUCTOR_NODE_NAME", name),
                ("WORKER_INSTANCE_LABELS", &label),
            ],
        )
    };
    let a = node("node-a");
    let b = node("node-b");
    let client = mcp.client().await;

    // Nobody registers them by hand.
    let servers = wait_for_servers(&client, |servers| {
        alive(servers, "node-a") == Some(true) && alive(servers, "node-b") == Some(true)
    })
    .await;
    let listed_a = server(&servers, "node-a").unwrap();
    assert_eq!(listed_a["reachable"], true, "{listed_a}");
    assert_eq!(listed_a["node"]["kind"], "standalone", "{listed_a}");
    assert!(
        listed_a["hosts"]["cpu_cores"].as_u64().unwrap() > 0,
        "{listed_a}"
    );
    assert_eq!(
        listed_a["hosts"]["labels"],
        json!(["node=node-a"]),
        "{listed_a}"
    );

    let detail = call_ok(&client, "get_server", json!({"server": "node-a"})).await;
    assert_eq!(detail["node"]["alive"], true, "{detail}");
    let host = &detail["worker_instances"][0]["host_info"];
    assert!(host["cpu_cores"].as_u64().unwrap() > 0, "{detail}");
    assert_eq!(host["labels"]["node"], "node-a", "{detail}");

    let ran = call_ok(
        &client,
        "execute_function",
        json!({
            "server": "node-a", "kind": "runner", "name": "COMMAND",
            "arguments": {"command": "sh", "args": ["-c", "touch marker"]},
        }),
    )
    .await;
    assert_eq!(ran["state"], "succeeded", "{ran}");
    assert!(a.workspace().join("marker").exists());

    // A node killed outright sends no unregister: it goes quiet once its
    // heartbeats are too old, keeps its record, and shows what it last had.
    let seen_b = call_ok(&client, "get_server", json!({"server": "node-b"})).await;
    assert_eq!(seen_b["stale"], Value::Null, "{seen_b}");
    drop(b);
    let servers =
        wait_for_servers(&client, |servers| alive(servers, "node-b") == Some(false)).await;
    assert_eq!(alive(&servers, "node-a"), Some(true));
    let quiet = call_ok(&client, "get_server", json!({"server": "node-b"})).await;
    assert!(
        quiet["stale"]["fetched_at"].as_i64().unwrap() > 0,
        "{quiet}"
    );
    assert_eq!(
        quiet["worker_instances"], seen_b["worker_instances"],
        "{quiet}"
    );
}

/// Lays out a release like jobworkerp's GitHub one under `root`, holding the
/// binary under test, for the host script to install from `file://`.
fn fake_release(root: &std::path::Path, version: &str) {
    let target = match std::env::consts::ARCH {
        "x86_64" => "x86_64-unknown-linux-gnu",
        "aarch64" => "aarch64-unknown-linux-gnu",
        arch => panic!("jobworkerp has no release for {arch}"),
    };
    let stage = root.join("stage").join(format!("jobworkerp-{target}"));
    let dir = root.join("download").join(format!("v{version}"));
    std::fs::create_dir_all(&stage).unwrap();
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::copy(all_in_one_binary(), stage.join("all-in-one")).unwrap();
    for license in ["LICENSE-MIT", "LICENSE-APACHE", "THIRD-PARTY-LICENSES.txt"] {
        std::fs::write(stage.join(license), license).unwrap();
    }
    let archive = format!("jobworkerp-{target}.tar.gz");
    let packed = std::process::Command::new("sh")
        .arg("-c")
        .arg(r#"tar -cf - -C "$1" "$2" | gzip -1 >"$3/$4" && cd "$3" && sha256sum -- "$4" >SHA256SUMS"#)
        .args(["sh", root.join("stage").to_str().unwrap()])
        .arg(format!("jobworkerp-{target}"))
        .args([dir.to_str().unwrap(), &archive])
        .status()
        .unwrap();
    assert!(packed.success(), "pack the fake release");
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "needs a jobworkerp all-in-one binary that registers itself (0.26.0 or later)"]
async fn a_node_started_by_the_host_script_registers_itself_and_runs_jobs() {
    const TOKEN: &str = "join-secret";
    let mcp = McpConductor::spawn(&[("CONDUCTOR_JOIN_TOKEN", TOKEN)]);
    let dir = tempfile::TempDir::new().unwrap();
    let release = dir.path().join("release");
    fake_release(&release, "9.9.9");
    let prefix = dir.path().join("jobworkerp");
    let token_file = dir.path().join("token");
    std::fs::write(&token_file, format!("{TOKEN}\n")).unwrap();
    let grpc_addr = format!("127.0.0.1:{}", free_port());
    let script =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../scripts/jobworkerp-host.sh");
    let output = std::fs::File::create(dir.path().join("script.out")).unwrap();
    let child = std::process::Command::new("bash")
        .arg(&script)
        .args([
            "--version",
            "9.9.9",
            "--conductor-url",
            &mcp.conductor.url(),
        ])
        .arg("--join-token-file")
        .arg(&token_file)
        .args([
            "--name",
            "scripted",
            "--label",
            "role=scripted",
            "--grpc-addr",
            &grpc_addr,
        ])
        .arg("--prefix")
        .arg(&prefix)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", dir.path())
        .env(
            "JOBWORKERP_HOST_RELEASE_URL",
            format!("file://{}", release.display()),
        )
        .stdout(output.try_clone().unwrap())
        .stderr(output)
        .spawn()
        .expect("run the host script");
    let mut node = ChildGuard {
        child,
        workspace: dir,
    };
    let client = mcp.client().await;

    let servers =
        wait_for_servers(&client, |servers| alive(servers, "scripted") == Some(true)).await;
    let listed = server(&servers, "scripted").unwrap();
    assert_eq!(
        listed["hosts"]["labels"],
        json!(["role=scripted"]),
        "{listed}"
    );
    // The node URL defaults to the LAN address with the listen port.
    let detail = call_ok(&client, "get_server", json!({"server": "scripted"})).await;
    assert_eq!(
        detail["port"],
        grpc_addr.rsplit(':').next().unwrap(),
        "{detail}"
    );
    let ran = call_ok(
        &client,
        "execute_function",
        json!({
            "server": "scripted", "kind": "runner", "name": "COMMAND",
            "arguments": {"command": "sh", "args": ["-c", "touch marker"]},
        }),
    )
    .await;
    assert_eq!(ran["state"], "succeeded", "{ran}");
    assert!(
        prefix.join("work/marker").exists(),
        "jobs run in the work directory"
    );

    // The script replaced itself with jobworkerp, so the signal reaches it.
    send_signal(node.child.id(), "INT");
    let status = poll_until(Duration::from_secs(30), || node.child.try_wait().unwrap());
    assert!(
        status.is_some_and(|status| status.success()),
        "jobworkerp did not stop cleanly: {status:?}\n{}",
        std::fs::read_to_string(node.workspace.path().join("script.out")).unwrap_or_default()
    );
}

/// A conductor reading the plugin registry `registry` serves over plain HTTP on 127.0.0.1.
fn plugin_conductor(registry: &RegistryServer, work: &tempfile::TempDir) -> McpConductor {
    McpConductor::spawn(&[
        ("CONDUCTOR_PLUGIN_REGISTRY_URL", &registry.url),
        ("CONDUCTOR_PLUGIN_FETCH_ALLOW_PRIVATE", "true"),
        ("CONDUCTOR_PLUGIN_WORK_DIR", work.path().to_str().unwrap()),
    ])
}

#[tokio::test]
async fn the_plugin_tools_refuse_what_an_agent_may_not_ask_for() {
    let release = Release::fake("p");
    let registry = RegistryServer::start(&[("1.0.0", &release)], None).await;
    let work = tempfile::TempDir::new().unwrap();
    let mut mcp = plugin_conductor(&registry, &work);
    mcp.register_data(JobworkerpServerData {
        enabled: false,
        ..server_data("off", &free_port().to_string())
    })
    .await;
    mcp.register("down", free_port()).await;
    let client = mcp.client().await;

    // The registry is listed without the URLs it gives.
    let listed = call_ok(&client, "list_plugins", json!({})).await;
    assert_eq!(listed["plugins"][0]["id"], PLUGIN_ID, "{listed}");
    assert!(!listed.to_string().contains("127.0.0.1"), "{listed}");

    // Where the file comes from and a forced removal are not the agent's to say.
    for (tool, arguments, expected) in [
        (
            "install_plugin",
            json!({"plugin": PLUGIN_ID, "servers": ["off"], "url": "http://x/p.so"}),
            "unknown field `url`",
        ),
        (
            "uninstall_plugin",
            json!({"plugin": PLUGIN_ID, "servers": ["off"], "force": true}),
            "unknown field `force`",
        ),
        (
            "check_plugin",
            json!({"plugin": PLUGIN_ID, "servers": ["off", "nowhere"]}),
            "server 'nowhere' is not registered",
        ),
        (
            "uninstall_plugin",
            json!({"plugin": PLUGIN_ID, "servers": ["off"]}),
            "is disabled",
        ),
        (
            "get_plugin_operation",
            json!({"operation_ids": ["abc"]}),
            "operation id 'abc' is not an id",
        ),
    ] {
        let rejected = call_err(&client, tool, arguments).await;
        let error = rejected["error"].as_str().unwrap();
        assert!(error.contains(expected), "{tool}: {error}");
    }

    // A disabled server is judged as one, and nothing starts on it.
    let judged = call_ok(
        &client,
        "check_plugin",
        json!({"plugin": PLUGIN_ID, "servers": ["off"]}),
    )
    .await;
    let off = server_row(&judged, "off");
    assert_eq!(off["verdict"], "incompatible", "{judged}");
    assert_eq!(off["issues"][0]["code"], "server_disabled", "{judged}");
    assert!(off["server_id"].is_string(), "{judged}");
    let refused = call_err(
        &client,
        "install_plugin",
        json!({"plugin": PLUGIN_ID, "servers": ["off"], "accept_warnings": true}),
    )
    .await;
    assert_eq!(refused["started"], false, "{refused}");
    assert_eq!(refused["operations"], json!([]), "{refused}");

    // Without a plugin, every server's state; nothing was recorded.
    let state = call_ok(&client, "check_plugin", json!({})).await;
    assert_eq!(server_row(&state, "off")["enabled"], false, "{state}");
    let down = server_row(&state, "down");
    assert_eq!(down["reachable"], false, "{state}");
    assert!(down["error"].is_string(), "{state}");
    assert_eq!(down["last_operations"], json!([]), "{state}");
    let unknown = call_ok(
        &client,
        "get_plugin_operation",
        json!({"operation_ids": ["1"]}),
    )
    .await;
    assert_eq!(unknown["not_found"], json!(["1"]), "{unknown}");
    client.cancel().await.unwrap();
}

/// Polls a plugin operation until it has finished, failing when it did not succeed.
async fn wait_for_operation(client: &McpClient, operation_id: &Value) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let listed = call_ok(
            client,
            "get_plugin_operation",
            json!({"operation_ids": [operation_id]}),
        )
        .await;
        let operation = listed["operations"][0].clone();
        match operation["status"].as_str() {
            Some("succeeded") => return operation,
            Some("pending" | "running") => {}
            _ => panic!("the operation did not succeed: {listed}"),
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the operation never finished: {listed}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test]
#[ignore = "needs a jobworkerp all-in-one binary that installs plugins (0.27.0 or later) and the test plugins"]
async fn an_agent_installs_a_plugin_and_removes_it() {
    let installed_dir = tempfile::TempDir::new().unwrap();
    let host = JobworkerpProcess::spawn_with_env(
        &all_in_one_binary(),
        &[
            ("PLUGIN_INSTALL_ENABLED", "true"),
            ("PLUGIN_INSTALL_DIR", installed_dir.path().to_str().unwrap()),
        ],
    );
    let release = Release::of("v1");
    let registry = RegistryServer::start(&[("1.0.0", &release)], None).await;
    let work = tempfile::TempDir::new().unwrap();
    let mut mcp = plugin_conductor(&registry, &work);
    mcp.register("host", host.port()).await;
    let client = mcp.client().await;

    let judged = call_ok(
        &client,
        "check_plugin",
        json!({"plugin": PLUGIN_ID, "servers": ["host"]}),
    )
    .await;
    assert_eq!(judged["version"], "1.0.0", "{judged}");
    let row = server_row(&judged, "host");
    assert_eq!(row["verdict"], "compatible", "{judged}");
    assert_eq!(row["variant"], "cpu", "{judged}");

    let started = call_ok(
        &client,
        "install_plugin",
        json!({"plugin": PLUGIN_ID, "servers": ["host"]}),
    )
    .await;
    assert_eq!(started["started"], true, "{started}");
    assert_eq!(started["operations"][0]["server"], "host", "{started}");
    let installed = wait_for_operation(&client, &started["operations"][0]["operation_id"]).await;
    assert_eq!(installed["action"], "install", "{installed}");
    assert_eq!(installed["source"], "agent", "{installed}");
    assert_eq!(
        installed["bytes_done"], installed["bytes_total"],
        "{installed}"
    );

    // The runner is there to run, and the server has what was wanted.
    let functions = call_ok(&client, "list_functions", json!({"server": "host"})).await;
    assert!(functions.to_string().contains(RUNNER_NAME), "{functions}");
    let state = call_ok(&client, "check_plugin", json!({"servers": ["host"]})).await;
    let row = server_row(&state, "host");
    assert_eq!(row["reachable"], true, "{state}");
    assert_eq!(row["drift"], json!([]), "{state}");
    assert_eq!(row["desired"][0]["version"], "1.0.0", "{state}");
    let entry = row["installed"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["plugin_id"] == PLUGIN_ID)
        .unwrap_or_else(|| panic!("{state}"));
    assert_eq!(entry["state"], "loaded", "{state}");
    assert_eq!(row["last_operations"][0]["status"], "succeeded", "{state}");

    // Installing it again is judged as already there.
    let again = call_ok(
        &client,
        "check_plugin",
        json!({"plugin": PLUGIN_ID, "servers": ["host"]}),
    )
    .await;
    let codes = server_row(&again, "host")["issues"].to_string();
    assert!(codes.contains("already_installed"), "{again}");

    let removing = call_ok(
        &client,
        "uninstall_plugin",
        json!({"plugin": PLUGIN_ID, "servers": ["host"]}),
    )
    .await;
    let removed = wait_for_operation(&client, &removing["operations"][0]["operation_id"]).await;
    assert_eq!(removed["action"], "uninstall", "{removed}");
    let state = call_ok(&client, "check_plugin", json!({"servers": ["host"]})).await;
    let row = server_row(&state, "host");
    assert_eq!(row["desired"], json!([]), "{state}");
    assert_eq!(row["drift"], json!([]), "{state}");
    assert!(!row["installed"].to_string().contains(PLUGIN_ID), "{state}");
    client.cancel().await.unwrap();
}
