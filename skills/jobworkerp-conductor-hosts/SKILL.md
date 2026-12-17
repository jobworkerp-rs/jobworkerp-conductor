---
name: jobworkerp-conductor-hosts
description: Operate hosts that run jobworkerp through the MCP server of jobworkerp-conductor - pick a host, inspect it, run commands or other runners on it, register reusable workers and workflows, follow queued jobs, and install or remove runner plugins. Use when the user asks to check, diagnose, repair or run something on one or more hosts managed by a conductor.
---

# Operating jobworkerp hosts through jobworkerp-conductor

A conductor keeps a list of jobworkerp servers. Each server is one host (a
standalone jobworkerp). The conductor's MCP server lets you pick a server by
name and run functions on it. This skill describes how to work with it.

## Connecting

The conductor serves MCP over Streamable HTTP at `http://<conductor>:<port>/mcp`
(the address is the conductor's `MCP_ADDR`). Register it in Claude Code with:

```bash
claude mcp add --transport http conductor http://<conductor>:<port>/mcp
# when the conductor sets MCP_AUTH_ENABLED=true:
claude mcp add --transport http conductor http://<conductor>:<port>/mcp \
  --header "Authorization: Bearer <token>"
```

If the tools below are not available, the MCP server is not connected: tell the
user and stop, rather than trying to reach the hosts another way.

## Tools

| Tool | Use |
| --- | --- |
| `list_servers` | The hosts, with `enabled`, `reachable`, the number of worker instances, a summary of the hardware (`hosts`: CPU cores, memory, GPUs, labels), and for a host that registered itself `node.alive`. |
| `get_server` | One host: its channels and worker instances, each with `host_info` (OS, CPU, memory, GPUs, disks, run user, labels) and `host_status` (free memory, load, free disk space, running jobs). |
| `list_functions` | Runners and workers of a host, by name. |
| `get_function` | JSON Schema of a function's settings and arguments. |
| `execute_function` | Run a runner or a worker. Waits for the result by default. |
| `upsert_worker` | Register a runner with fixed settings as a named worker on one or more hosts. |
| `delete_worker` | Remove a worker from a host. |
| `get_execution` | State and result of an execution. |
| `cancel_execution` | Stop an execution queued with `wait: false`. |
| `check_readiness` | Per host, whether a worker or a workflow (by URL) can run there: the workers, runners and channels it needs. A missing worker lists the hosts that have it (`available_on`). Changes nothing. |
| `sync_worker` | Copy a worker, with its whole definition, from one host to others. |
| `list_plugins` | The runner plugins of the plugin registry, with their versions and variants. |
| `check_plugin` | With `plugin`: per host, whether it can be installed (`verdict`, `issues`, the `variant` chosen). Without: what each host has installed, what was installed through the conductor (`desired`), where they differ (`drift`) and the last operation. Changes nothing. |
| `install_plugin` | Start installing a plugin on hosts: on all of them or, when one is refused, on none. Returns an operation id per host. |
| `uninstall_plugin` | Start removing a plugin and its runner from hosts. Returns an operation id per host. |
| `get_plugin_operation` | State of plugin operations. |

Two kinds of function exist. A **runner** is a built-in capability (`COMMAND`,
`HTTP_REQUEST`, `DOCKER`, `WORKFLOW`, ...) that you call with settings and
arguments. A **worker** is a runner with fixed settings under a name, kept on
the host for reuse.

## How to work

1. **Choose the host.** Call `list_servers`. Use `hosts` (and the labels the
   operator set) to pick a host that fits the work, such as one with a GPU or
   enough memory; check `get_server` for free memory and disk space before
   heavy work. Do not operate on a host that is not `reachable`, or whose
   `node.alive` is false; report it instead. The conductor cannot reach a host
   whose jobworkerp is down. A `get_server` result with `stale` shows what the
   host last reported, not its current state. A host missing from the list
   has no jobworkerp registered yet: the tools cannot add one, but the
   operator can by running `jobworkerp-host.sh` (attached to each conductor
   release) on it.
2. **Look before you act.** Find out the current state with read-only commands
   first. For example, with the `COMMAND` runner:

   ```json
   {
     "server": "storage-1", "kind": "runner", "name": "COMMAND",
     "arguments": {"command": "df", "args": ["-h"]}
   }
   ```

   The result has `state` (`succeeded`, `failed`, ...) and `output` with the
   exit code, stdout and stderr. A command that exits non-zero still
   `succeeded` as a job unless `treat_nonzero_as_error` is set, so read the
   exit code.
3. **Check the schema when unsure.** Call `get_function` before using a runner
   for the first time or when a call is rejected. When a function lists more
   than one method, pass `method`.
4. **Act, then verify.** After a change, run a read-only command that shows the
   change took effect, and report what you ran and what it returned.

Commands run in the working directory and with the user of the jobworkerp
process on that host. One call is one process: state such as `cd` or exported
variables does not carry over. Put steps that depend on each other in one
`sh -c "..."` or in a workflow.

## Destructive operations

Ask the user and wait for a clear yes before anything that can lose data or
interrupt a service. This includes repairing or formatting a filesystem,
deleting files, stopping or restarting a service or the host, changing
partitions or RAID arrays, overwriting configuration, copying a worker over
another with `sync_worker`, and installing, updating or removing a plugin (a
plugin is code the host runs, and removing one removes its runner). State the
exact command, or the plugin, version and hosts, when you ask. Read-only
inspection needs no confirmation.

Every execution is recorded by the conductor with its host, function and
arguments, and is shown in its admin UI, so do not put secrets in arguments.
Runner settings are not recorded.

## Long-running work

`execute_function` waits for the result, and a waiting call cannot be
cancelled. Without `timeout_sec` the job is stopped after 1200 seconds. For
work that takes long, queue it instead:

1. Register a worker once with `upsert_worker` (only a worker can be queued).
2. Call `execute_function` with `"kind": "worker"` and `"wait": false`. It
   returns an `execution_id` at once.
3. Poll `get_execution` until `state` is `succeeded`, `failed` or `cancelled`;
   the result is in `output`. Use `cancel_execution` to stop it (`cancelling`
   means it is stopping). Stop polling and report to the user when the state is
   `enqueue_failed`, or stays `unavailable` or `unknown` for a minute: the host
   may be down, and polling longer will not change that.

## Plugins

A plugin adds a runner to a host. The conductor fetches it from its plugin
registry, checks it and sends it to the host; you name only the plugin, an
optional version and variant, and the hosts.

1. `list_plugins` to find the plugin, then `check_plugin` with `plugin` and the
   hosts. Read each host's `verdict` and `issues`: `incompatible` and
   `undetermined` hosts cannot take it (for example `install_disabled`: the
   host's jobworkerp does not accept plugins), and `compatible_with_warnings`
   needs `accept_warnings: true`, which you pass only after the user agreed to
   the warnings. `cpu_level_unverified` means the host's jobworkerp (before
   0.28.0) does not report its CPU level: if the CPU is below the level the
   plugin is built for, the plugin crashes the worker process. Say so when you
   ask, and suggest updating jobworkerp on the host.
2. Ask the user (see Destructive operations), then `install_plugin`. If any
   host is refused, nothing starts and the result is an error with the
   judgment.
3. The work goes on in the background. Poll `get_plugin_operation` with the
   operation ids until each `status` is `succeeded`, `failed` or
   `interrupted`. When it failed, report `error_code` and `error`. When it is
   `interrupted` or `outcome_uncertain` is true, the host may have finished it
   anyway: `check_plugin` shows what it has now.
4. After an install, the plugin's runner shows in `list_functions`.

`uninstall_plugin` is refused (`error_code` `IN_USE`) while workers or function
sets on the host use the runner; `error_details` names them. Tell the user and
ask whether to delete them first; never delete them on your own.

## Reusing work

- **The same command on several hosts:** `upsert_worker` with all the hosts in
  `servers`. The result lists success per host; a host that failed does not
  undo the others. Then call the worker by name on each host.
- **A procedure of several steps:** create a workflow as a worker by calling
  the `WORKFLOW` runner with `"method": "create"` (arguments: `name` and
  `workflow_data` with the workflow YAML). Run it later as the worker `name`.
  Check `get_function` for `WORKFLOW` for the exact arguments.

Prefer registering a worker or workflow over repeating long one-off commands
when the user will want the same check again.

## Channels

A host may serve several channels, each with its own concurrency (see
`get_server`). Pass `channel` on a runner call or on `upsert_worker` to use
one; omit it for the default channel. A channel the host does not serve is
rejected.

## Example: diagnosing a storage problem

1. `list_servers`, then `get_server` for the affected host.
2. Inspect, one read-only command at a time: `df -h`, `lsblk -f`,
   `dmesg --level=err,warn | tail -n 50`, `smartctl -H /dev/sdX`,
   `cat /proc/mdstat`.
3. Report what you found and propose the fix with the exact commands.
4. After the user agrees, run the fix (for example `fsck` on an unmounted
   filesystem), then repeat the inspection to confirm.

## Example: the same health check on every host

1. `upsert_worker` with `servers` set to every reachable host,
   `runner_name` `COMMAND`, `name` `disk-usage`.
2. For each host, `execute_function` with `"kind": "worker"`,
   `"name": "disk-usage"` and arguments `{"command": "df", "args": ["-h"]}`.
3. Summarise the results per host, and name the hosts that failed.
