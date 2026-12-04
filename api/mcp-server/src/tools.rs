//! The tools of the MCP server: their definitions and their arguments.

use app::app::server_operation::{
    ExecuteRequest, ExecuteTarget, FunctionKind, DEFAULT_WAIT_TIMEOUT_SEC,
};
use rmcp::model::{JsonObject, Tool};
use serde::Deserialize;
use serde_json::{json, Value};

pub const LIST_SERVERS: &str = "list_servers";
pub const GET_SERVER: &str = "get_server";
pub const LIST_FUNCTIONS: &str = "list_functions";
pub const GET_FUNCTION: &str = "get_function";
pub const EXECUTE_FUNCTION: &str = "execute_function";
pub const UPSERT_WORKER: &str = "upsert_worker";
pub const DELETE_WORKER: &str = "delete_worker";
pub const GET_EXECUTION: &str = "get_execution";
pub const CANCEL_EXECUTION: &str = "cancel_execution";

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
             Returns execution_id, state, output and error. The arguments are kept with the \
             execution record, so pass secrets in settings or a registered worker instead.",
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
                    "wait": {
                        "type": "boolean",
                        "description": "false queues the job and returns at once (worker only). \
                                        Default true",
                    },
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
                    "servers": {
                        "type": "array",
                        "items": {"type": "string"},
                        "minItems": 1,
                        "description": "Names of the servers to register the worker on",
                    },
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
        assert_eq!(tools.len(), 9);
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
