//! The tools of the MCP server: their definitions and their arguments.

use app::app::server_operation::{
    ExecuteRequest, ExecuteTarget, FunctionKind, DEFAULT_WAIT_TIMEOUT_SEC,
};
use rmcp::model::{JsonObject, Tool};
use serde::Deserialize;
use serde_json::{json, Value};
use shared::validation::MAX_CRON_SCHEDULER_SERVERS;

pub const LIST_SERVERS: &str = "list_servers";
pub const GET_SERVER: &str = "get_server";
pub const LIST_FUNCTIONS: &str = "list_functions";
pub const GET_FUNCTION: &str = "get_function";
pub const EXECUTE_FUNCTION: &str = "execute_function";
pub const UPSERT_WORKER: &str = "upsert_worker";
pub const DELETE_WORKER: &str = "delete_worker";
pub const GET_EXECUTION: &str = "get_execution";
pub const CANCEL_EXECUTION: &str = "cancel_execution";
pub const CHECK_READINESS: &str = "check_readiness";
pub const SYNC_WORKER: &str = "sync_worker";
pub const LIST_PLUGINS: &str = "list_plugins";
pub const CHECK_PLUGIN: &str = "check_plugin";
pub const INSTALL_PLUGIN: &str = "install_plugin";
pub const UNINSTALL_PLUGIN: &str = "uninstall_plugin";
pub const GET_PLUGIN_OPERATION: &str = "get_plugin_operation";

/// Shown to the client when it connects.
pub const INSTRUCTIONS: &str = "\
This server operates jobworkerp servers (hosts) registered in a jobworkerp-conductor.
Typical flow:
1. list_servers to choose a server: each shows whether it is reachable, a summary of its hosts
   (CPU cores, memory, GPUs, labels) and, for a server that registered itself, whether it is alive.
   get_server shows its channels and worker instances, each with host info and current load.
2. list_functions on that server, then get_function for the settings and arguments schema.
3. execute_function to run a runner (one-off, with settings) or a worker (registered, reusable).
   It waits for the result by default. With wait=false (workers only) it returns an execution_id
   at once; poll get_execution for the state and result, or stop it with cancel_execution.
4. upsert_worker registers a runner with fixed settings as a reusable worker on one or more servers.
5. Before running a worker or a workflow on servers it has not run on, check_readiness says per
   server whether the workers, runners and channels it needs are there. A missing worker lists the
   servers that have it (available_on); sync_worker copies it from one of them.
6. Plugins add runners to a server. list_plugins shows the plugin registry; check_plugin judges
   per server whether a plugin can be installed (or, without a plugin, shows what each server has
   and where it differs from what was installed through conductor). install_plugin and
   uninstall_plugin only start the work and return operation ids: poll get_plugin_operation until
   each is succeeded, failed or interrupted. A plugin is code the server runs: ask the user first.
Every execution is recorded with its arguments and shown in the conductor admin UI: pass secrets
in runner settings or a registered worker, not in arguments.
Ask the user before running anything destructive on a host.";

fn string(description: &str) -> Value {
    json!({"type": "string", "description": description})
}

fn object(properties: Value, required: &[&str]) -> JsonObject {
    let schema = json!({
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": false,
    });
    match schema {
        Value::Object(map) => map,
        _ => unreachable!("json! of an object literal is an object"),
    }
}

fn server() -> Value {
    string("Name of a server from list_servers")
}

fn kind() -> Value {
    json!({
        "type": "string",
        "enum": ["runner", "worker"],
        "description": "Whether the name is a runner or a worker (see list_functions)",
    })
}

/// A list of server names; `required` lists need at least one.
fn servers(description: &str, required: bool) -> Value {
    let mut schema = json!({
        "type": "array",
        "items": {"type": "string"},
        "description": format!("{description} (at most {MAX_CRON_SCHEDULER_SERVERS})"),
    });
    if required {
        schema["minItems"] = json!(1);
    }
    schema
}

fn flag(description: &str) -> Value {
    json!({"type": "boolean", "description": description})
}

fn plugin() -> Value {
    string("Plugin id from list_plugins")
}

fn plugin_version() -> Value {
    string("Version to install; by default the newest that is not withdrawn")
}

fn plugin_variant() -> Value {
    string(
        "Variant (for example cpu or a GPU build) for every server; by default each server's \
         is chosen for its platform and GPU",
    )
}

fn execution_id() -> Value {
    string("The execution_id returned by execute_function")
}

/// The tool list. Schemas of the functions themselves are not included: they
/// are fetched per function with `get_function`, which keeps this list small.
pub fn definitions() -> Vec<Tool> {
    vec![
        Tool::new(
            LIST_SERVERS,
            "List the registered jobworkerp servers with whether each is enabled and reachable, \
             how many worker instances it has, and a summary of their hosts (CPU cores, memory, \
             GPUs, labels) to choose by. A server that registered itself also has `node`: its \
             kind (standalone or scalable) and whether it is alive; one that is not alive \
             stopped or lost the network.",
            object(json!({}), &[]),
        ),
        Tool::new(
            GET_SERVER,
            "Show one server: its channels (with concurrency) and its worker instances \
             (hostname, IP address, channels, last heartbeat, host info such as OS, CPU, memory, \
             GPUs, disks and labels, and host status such as free memory, load, free disk space \
             and running jobs). When the server does not answer, the instances it last reported \
             are shown with `stale` saying since when.",
            object(json!({"server": server()}), &["server"]),
        ),
        Tool::new(
            LIST_FUNCTIONS,
            "List the runners and workers of a server by name, kind, description and methods.",
            object(json!({"server": server()}), &["server"]),
        ),
        Tool::new(
            GET_FUNCTION,
            "Show one runner or worker of a server with the JSON Schema of its settings \
             (runners only) and of the arguments and result of each method.",
            object(
                json!({"server": server(), "kind": kind(), "name": string("Function name")}),
                &["server", "kind", "name"],
            ),
        ),
        Tool::new(
            EXECUTE_FUNCTION,
            "Run a runner or a worker on a server. Waits for the result unless wait is false. \
             Returns execution_id, state, output and error. A runner runs once and is not \
             retried when it fails; a worker follows its own retry policy. The arguments are kept \
             with the execution record, so pass secrets in settings or a registered worker \
             instead.",
            object(
                json!({
                    "server": server(),
                    "kind": kind(),
                    "name": string("Function name"),
                    "method": string(
                        "Method to run; required when the function has more than one"
                    ),
                    "arguments": {
                        "type": "object",
                        "description": "Arguments matching the method's arguments schema",
                    },
                    "settings": {
                        "type": "object",
                        "description": "Runner settings matching its settings schema (runner only)",
                    },
                    "channel": string(
                        "Channel to run on (runner only); omit for the default channel"
                    ),
                    "wait": flag(
                        "false queues the job and returns at once (worker only). Default true"
                    ),
                    "timeout_sec": {
                        "type": "integer",
                        "minimum": 1,
                        "description": format!(
                            "Job timeout in seconds. A waited call defaults to \
                             {DEFAULT_WAIT_TIMEOUT_SEC}; queue longer jobs with wait false"
                        ),
                    },
                }),
                &["server", "kind", "name", "arguments"],
            ),
        ),
        Tool::new(
            UPSERT_WORKER,
            "Register a runner with fixed settings as a named, reusable worker on one or more \
             servers (created, or updated when the name exists). Updating replaces the worker's \
             settings and options as a whole. Reports success per server.",
            object(
                json!({
                    "servers": servers("Names of the servers to register the worker on", true),
                    "runner_name": string("Runner the worker is made from"),
                    "name": string("Worker name"),
                    "description": string("What the worker does"),
                    "settings": {
                        "type": "object",
                        "description": "Runner settings matching its settings schema",
                    },
                    "channel": string(
                        "Channel the worker runs on; omit for the default channel"
                    ),
                }),
                &["servers", "runner_name", "name"],
            ),
        ),
        Tool::new(
            DELETE_WORKER,
            "Delete a worker from a server. Returns deleted=false when it does not exist.",
            object(
                json!({"server": server(), "name": string("Worker name")}),
                &["server", "name"],
            ),
        ),
        Tool::new(
            GET_EXECUTION,
            "Show the state of an execution and, once it has finished, its result. The state is \
             one of pending, running, cancelling, succeeded, failed, cancelled (finished), \
             enqueue_failed (never queued), unavailable (the server cannot be asked now) or \
             unknown.",
            object(json!({"execution_id": execution_id()}), &["execution_id"]),
        ),
        Tool::new(
            CANCEL_EXECUTION,
            "Cancel an execution that was queued with wait=false and has not finished.",
            object(json!({"execution_id": execution_id()}), &["execution_id"]),
        ),
        Tool::new(
            CHECK_READINESS,
            "Check, per server, whether a worker or a workflow (by URL) can run there: the \
             workers, runners and channels it needs, including those the workflow's tasks use. \
             Each server is ready, has_warnings, not_ready, unreachable or disabled, with issues \
             such as worker_missing (with available_on: the servers that have it), \
             channel_missing or worker_differs (a worker defined differently from the reference \
             server's; its settings are compared by digest, never shown). Dependencies that \
             cannot be known before a run are listed as unresolved. conductor fetches the \
             workflow_url itself, from public addresses only. Advisory: nothing is changed.",
            object(
                json!({
                    "servers": servers("Names of the servers to check", true),
                    "worker": string("Worker to check; give this or workflow_url"),
                    "workflow_url": string(
                        "URL of a workflow definition to check; give this or worker"
                    ),
                    "channel": string(
                        "Channel the workflow runs on (workflow_url only); omit for the \
                         default channel"
                    ),
                    "arguments": {
                        "description": "Arguments the run would get, to resolve the workflow's \
                                        $workflow.input; an object, or a string sent as is",
                    },
                    "reference_server": string(
                        "Server whose worker the others are compared with; by default the \
                         first of servers that has it"
                    ),
                    "source_candidates": servers(
                        "Other servers to look for a missing worker on, so available_on can \
                         name them",
                        false,
                    ),
                }),
                &["servers"],
            ),
        ),
        Tool::new(
            SYNC_WORKER,
            "Copy a worker from the source server to other servers, creating it or replacing \
             theirs. The whole definition is copied, runner settings included (they are not \
             shown), so values a server had on purpose are overwritten: ask the user first. \
             Reports per server: created, updated, unchanged, or refused with the issues to \
             address (the server lacks the worker's channel or runner, its worker uses another \
             runner, the runner's settings schema differs, or the worker runs periodically, \
             which is never copied), or failed.",
            object(
                json!({
                    "worker": string("Name of the worker to copy"),
                    "source": string("Server to copy the worker from"),
                    "servers": servers("Servers to copy the worker to", true),
                    "accept_settings_schema_difference": flag(
                        "Copy even when the runner's settings schema differs on a server. \
                         Default false"
                    ),
                    "allow_runner_change": flag(
                        "Replace a worker of the same name that uses another runner. \
                         Default false"
                    ),
                }),
                &["worker", "source", "servers"],
            ),
        ),
        Tool::new(
            LIST_PLUGINS,
            "List the plugins of the plugin registry conductor reads: id, runner name, \
             description, license and versions (newest first) with their ABI, whether withdrawn \
             (yanked) and their variants (platform target, GPU requirement with the CUDA runtime \
             it links, x86-64 CPU level, size, or unsupported). Warnings name registry items that were skipped.",
            object(
                json!({"refresh": flag("Read the registry again instead of the cached copy")}),
                &[],
            ),
        ),
        Tool::new(
            CHECK_PLUGIN,
            "With plugin: judge per server whether the plugin can be installed. Each server is \
             compatible, compatible_with_warnings, incompatible or undetermined, with the \
             variant that would be installed, issues (such as abi_mismatch, \
             no_variant_for_target, install_disabled, runner_name_taken, cpu_level_too_low, \
             cuda_runtime_missing, upgrade, downgrade, runner_in_use), what the server has of the plugin, what was installed through \
             conductor (desired) and the last operation. Without plugin: what each server has \
             installed, what is desired there, where they differ (drift: missing, different, \
             not_loaded) and the last operation per plugin; all servers when servers is \
             omitted. Nothing is changed.",
            object(
                json!({
                    "plugin": string("Plugin id from list_plugins; omit to see the servers' state"),
                    "version": plugin_version(),
                    "variant": plugin_variant(),
                    "servers": servers(
                        "Names of the servers; required with plugin, all servers without",
                        false,
                    ),
                }),
                &[],
            ),
        ),
        Tool::new(
            INSTALL_PLUGIN,
            "Start installing a plugin from the registry on every server, or on none: when a \
             server is incompatible, cannot be judged, or has warnings not accepted, nothing \
             starts and the judgment is returned as an error to read. conductor fetches and \
             checks the file itself. Returns an operation id per server; the work goes on in \
             the background, so poll get_plugin_operation. A plugin is code the server runs and \
             an update replaces the running one: ask the user first.",
            object(
                json!({
                    "plugin": plugin(),
                    "version": plugin_version(),
                    "variant": plugin_variant(),
                    "servers": servers("Names of the servers to install on", true),
                    "accept_warnings": flag(
                        "Install even where the judgment has warnings (such as no NVIDIA GPU \
                         seen, or a withdrawn version). Do not accept cpu_level_unverified \
                         without asking the user: on a CPU below the level the plugin crashes \
                         the worker process. Default false"
                    ),
                }),
                &["plugin", "servers"],
            ),
        ),
        Tool::new(
            UNINSTALL_PLUGIN,
            "Start removing a plugin, and the runner it provides, from servers. A server where \
             workers or function sets still use the runner refuses it (failed with error_code \
             IN_USE and the users in error_details): ask the user what to do with them. \
             Returns an operation id per server; poll get_plugin_operation. Ask the user first.",
            object(
                json!({
                    "plugin": plugin(),
                    "servers": servers("Names of the servers to remove the plugin from", true),
                }),
                &["plugin", "servers"],
            ),
        ),
        Tool::new(
            GET_PLUGIN_OPERATION,
            "Show plugin operations by id: status (pending, running, succeeded, failed or \
             interrupted), phase (fetching, transferring, registering), bytes sent of the \
             total, and for a failure error_code, error_details and error. outcome_uncertain \
             or interrupted means the server may have finished it anyway: check_plugin shows \
             what it has. Ids no operation has are listed in not_found.",
            object(
                json!({
                    "operation_ids": {
                        "type": "array",
                        "items": {"type": "string"},
                        "minItems": 1,
                        "description": "Operation ids returned by install_plugin or \
                                        uninstall_plugin",
                    },
                }),
                &["operation_ids"],
            ),
        ),
    ]
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerArgs {
    pub server: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FunctionArgs {
    pub server: String,
    pub kind: FunctionKind,
    pub name: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecuteArgs {
    server: String,
    kind: FunctionKind,
    name: String,
    method: Option<String>,
    arguments: Value,
    settings: Option<Value>,
    channel: Option<String>,
    wait: Option<bool>,
    timeout_sec: Option<u32>,
}

impl ExecuteArgs {
    pub fn into_request(self) -> anyhow::Result<ExecuteRequest> {
        Ok(ExecuteRequest {
            server: self.server,
            target: ExecuteTarget::new(self.kind, self.name, self.settings, self.channel)?,
            method: self.method,
            arguments: self.arguments,
            wait: self.wait.unwrap_or(true),
            timeout_sec: self.timeout_sec,
        })
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerArgs {
    pub server: String,
    pub name: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionArgs {
    execution_id: String,
}

impl ExecutionArgs {
    /// Ids travel as decimal strings: they exceed the integer range JSON
    /// clients keep exact.
    pub fn id(&self) -> Result<i64, String> {
        self.execution_id
            .trim()
            .parse()
            .map_err(|_| format!("execution_id '{}' is not an id", self.execution_id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn execute_args(value: Value) -> ExecuteArgs {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn every_tool_has_a_closed_object_schema_naming_its_required_fields() {
        let tools = definitions();
        assert_eq!(tools.len(), 16);
        for tool in &tools {
            let schema = tool.input_schema.as_ref();
            assert_eq!(schema["type"], "object", "{}", tool.name);
            assert_eq!(schema["additionalProperties"], false, "{}", tool.name);
            for required in schema["required"].as_array().unwrap() {
                assert!(
                    schema["properties"][required.as_str().unwrap()].is_object(),
                    "{}: required field {required} is not defined",
                    tool.name
                );
            }
        }
    }

    #[test]
    fn a_call_waits_unless_told_otherwise() {
        let arguments = json!({
            "server": "a", "kind": "runner", "name": "COMMAND",
            "arguments": {"command": "ls"}, "settings": {}, "channel": "heavy",
        });
        let request = execute_args(arguments).into_request().unwrap();
        assert!(request.wait);
        assert_eq!(
            request.target,
            ExecuteTarget::Runner {
                name: "COMMAND".to_string(),
                settings: Some(json!({})),
                channel: Some("heavy".to_string()),
            }
        );

        let queued = execute_args(json!({
            "server": "a", "kind": "worker", "name": "w", "arguments": {}, "wait": false,
        }))
        .into_request()
        .unwrap();
        assert!(!queued.wait);
    }

    #[test]
    fn the_readiness_tools_take_servers_by_name() {
        let tools = definitions();
        let schema = |name: &str| {
            tools
                .iter()
                .find(|tool| tool.name == name)
                .unwrap_or_else(|| panic!("{name} is not defined"))
                .input_schema
                .clone()
        };
        let check = schema(CHECK_READINESS);
        assert_eq!(check["required"], json!(["servers"]));
        for field in [
            "worker",
            "workflow_url",
            "channel",
            "arguments",
            "reference_server",
            "source_candidates",
        ] {
            assert!(check["properties"][field].is_object(), "{field}");
        }
        let sync = schema(SYNC_WORKER);
        assert_eq!(sync["required"], json!(["worker", "source", "servers"]));
        for field in ["accept_settings_schema_difference", "allow_runner_change"] {
            assert_eq!(sync["properties"][field]["type"], "boolean", "{field}");
        }
        assert!(INSTRUCTIONS.contains(CHECK_READINESS) && INSTRUCTIONS.contains(SYNC_WORKER));
    }

    #[test]
    fn the_plugin_tools_name_no_url_and_no_forced_removal() {
        let tools = definitions();
        let schema = |name: &str| {
            tools
                .iter()
                .find(|tool| tool.name == name)
                .unwrap_or_else(|| panic!("{name} is not defined"))
                .input_schema
                .clone()
        };
        assert_eq!(
            schema(INSTALL_PLUGIN)["required"],
            json!(["plugin", "servers"])
        );
        assert_eq!(
            schema(UNINSTALL_PLUGIN)["required"],
            json!(["plugin", "servers"])
        );
        assert_eq!(schema(CHECK_PLUGIN)["required"], json!([]));
        assert_eq!(
            schema(GET_PLUGIN_OPERATION)["required"],
            json!(["operation_ids"])
        );
        for name in [LIST_PLUGINS, CHECK_PLUGIN, INSTALL_PLUGIN, UNINSTALL_PLUGIN] {
            let properties = schema(name)["properties"].clone();
            assert!(properties.get("url").is_none(), "{name}");
            assert!(properties.get("force").is_none(), "{name}");
        }
        for name in [INSTALL_PLUGIN, UNINSTALL_PLUGIN, GET_PLUGIN_OPERATION] {
            assert!(INSTRUCTIONS.contains(name), "{name}");
        }
    }

    #[test]
    fn unknown_and_missing_arguments_are_rejected() {
        assert!(serde_json::from_value::<ServerArgs>(json!({"server": "a", "x": 1})).is_err());
        assert!(serde_json::from_value::<ServerArgs>(json!({})).is_err());
        assert!(serde_json::from_value::<FunctionArgs>(
            json!({"server": "a", "kind": "plugin", "name": "n"})
        )
        .is_err());
    }

    #[test]
    fn an_execution_id_must_be_a_number_in_a_string() {
        let id = |value: &str| {
            serde_json::from_value::<ExecutionArgs>(json!({"execution_id": value}))
                .unwrap()
                .id()
        };
        assert_eq!(id(" 7532036482370945019 "), Ok(7_532_036_482_370_945_019));
        assert!(id("abc").unwrap_err().contains("'abc' is not an id"));
        assert!(id("").is_err());
    }
}
