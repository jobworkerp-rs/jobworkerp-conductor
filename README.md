# Jobworkerp Conductor

Jobworkerp Conductor connects operational events to
[jobworkerp](https://github.com/jobworkerp-rs/jobworkerp-rs) executions. It can
run a workflow file or a registered worker when a cron schedule fires, a Slack
event matches configured conditions, or a selected jobworkerp worker completes.

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

Japanese: [README_ja.md](README_ja.md)

## Overview

- **Cron schedules** run workflow or worker executions on a configured schedule.
- **Slack handlers** match Socket Mode events such as messages, app mentions,
  and reactions.
- **Worker result handlers** listen for selected jobworkerp worker results and
  run follow-up work.
- **gRPC admin API** manages jobworkerp servers, handlers, schedulers, and
  execution status.
- **MCP server** (optional) lets an AI agent pick a registered jobworkerp
  server and run functions on it.
- **Plugin installation** installs runner plugins from a plugin registry on
  jobworkerp servers (0.27.0 or later), through the admin API or MCP.
- **Database-backed configuration** uses SQLite for local/single-process setups
  and can be built for MySQL.

## Repository Layout

```text
conductor-main/         Main binary and CLI
jobworkerp-conductor/   Initialization layer and dynamic handler managers
slack-event-handler/    Slack Socket Mode matching and execution
jobworkerp-handler/     Worker result listener
api/app/                Application services
api/infra/              Repository implementations and database setup
api/grpc-admin/         gRPC admin server
api/mcp-server/         MCP server for agent operations on jobworkerp servers
skills/                 Agent skill for operating hosts through the MCP server
proto/                  Protocol Buffers definitions
shared/                 Shared execution, validation, and notification code
modules/                Reusable support crates
```

## Install

Prebuilt binaries are attached to each [GitHub Release](https://github.com/jobworkerp-rs/jobworkerp-conductor/releases).

| Asset | Requirements |
|---|---|
| `conductor-main-x86_64-unknown-linux-musl.tar.gz` | Linux on x86_64. Statically linked; no libc requirement. |
| `conductor-main-aarch64-unknown-linux-musl.tar.gz` | Linux on aarch64. Statically linked; no libc requirement. |
| `conductor-main-aarch64-apple-darwin.tar.gz` | macOS 11 or later on Apple Silicon. |

Each archive contains the `conductor-main` binary, `LICENSE`,
`THIRD-PARTY-LICENSES.txt`, the READMEs, and `dot.env` as a configuration
example. Verify the download with `SHA256SUMS` from the same release, and
optionally verify its build provenance with the GitHub CLI:

```text
sha256sum --ignore-missing -c SHA256SUMS
gh attestation verify conductor-main-<target>.tar.gz --repo jobworkerp-rs/jobworkerp-conductor
tar -xzf conductor-main-<target>.tar.gz
conductor-main-<target>/conductor-main --version
```

On macOS, check the asset you downloaded with `shasum`:

```text
grep ' conductor-main-aarch64-apple-darwin.tar.gz$' SHA256SUMS | shasum -a 256 -c
```

The macOS binary is ad-hoc signed and not notarized. If a browser download is
blocked by Gatekeeper, download it with `curl` or remove the quarantine
attribute with `xattr -d com.apple.quarantine`.

Copy `dot.env` to `.env` next to where you run the binary and adjust it (see
[Configuration](#configuration)). A container image is also published; see
[Docker](#docker).

## Requirements

The following are needed to build from source.


- Rust stable toolchain
- `protoc`
- Linux packages: `pkg-config`, `protobuf-compiler`
- SQLite for the default local setup
- Optional: Redis for cross-process configuration notifications
- Optional: Slack App with Socket Mode enabled

On Ubuntu/Debian:

```bash
sudo apt-get update
sudo apt-get install -y pkg-config protobuf-compiler
```

## Quick Start

Build the workspace:

```bash
cargo build
```

Start the conductor with a local SQLite database and a plaintext gRPC admin API
on `127.0.0.1:9090`:

```bash
export GRPC_ADDR=127.0.0.1:9090
export SQLITE_URL=sqlite://conductor.sqlite3
export SQLITE_MAX_CONNECTIONS=20
export NOTIFICATION_TYPE=channel

cargo run --bin conductor-main
```

The process loads `.env` before parsing CLI arguments, so the same values can be
placed in a local `.env` file.

## CLI

```bash
# Start DB-driven mode. This is the default.
cargo run --bin conductor-main
cargo run --bin conductor-main -- serve

# Start legacy TOML-driven mode.
cargo run --bin conductor-main -- serve \
  --legacy-mode \
  --file-settings-toml ./workflows.toml

# Register/unregister conductor admin workers on a jobworkerp server.
cargo run --bin conductor-main -- register-workers \
  --jobworkerp-url http://localhost:9000 \
  --conductor-grpc-url http://localhost:9090

cargo run --bin conductor-main -- unregister-workers \
  --jobworkerp-url http://localhost:9000

# Register a jobworkerp server on a running conductor and the admin workers on
# that server. Safe to run repeatedly.
cargo run --bin conductor-main -- bootstrap \
  --jobworkerp-url http://localhost:9000 \
  --conductor-grpc-url http://localhost:9090

# Print the version.
cargo run --bin conductor-main -- --version
```

`register-workers` creates a `conductor-admin` FunctionSet and static workers
that call the conductor gRPC admin API through jobworkerp's GRPC runner. The
workers are named `conductor_<service>_<operation>` (for example
`conductor_cron-scheduler_create`). Each worker joins the FunctionSet with the
GRPC runner method that matches its RPC (`streaming` for the FindList RPCs,
`unary` for the rest), so LLM and MCP clients see one tool per worker.
`register-workers` succeeds as long as at least one worker is registered.
Running `register-workers` or `bootstrap` again rewrites the FunctionSet
targets from the current definitions.

`bootstrap` prepares a conductor that runs next to a jobworkerp server:

1. It waits until both the conductor admin API and jobworkerp accept
   connections (`--wait-timeout-sec`, 30 seconds by default, for each; `0`
   tries once). A pending connection attempt may take up to 1 second longer.
2. It creates the JobworkerpServer named `--server-name` (`local` by default)
   for `--jobworkerp-url`, or keeps an existing one:
   - A record that `bootstrap` created earlier is updated when the URL changes.
   - `bootstrap` recognizes its records by their description. A record created
     by other means, or whose description was edited, is left unchanged; if it
     points elsewhere, `bootstrap` prints a warning, reports `exists` and still
     succeeds.
   - A disabled record stays disabled, with a warning.
3. It registers the same workers and FunctionSet as `register-workers`, and
   fails if any worker cannot be registered.

It prints `JobworkerpServer <name>: created|updated|exists (id=<id>)`.
Registered workers keep the conductor URL they were created with; after
changing the conductor address, run `unregister-workers` before `bootstrap`.

`conductor-main` shuts down gracefully on both SIGINT and SIGTERM.

## Configuration

### Core Environment Variables

| Variable | Required | Description |
| --- | --- | --- |
| `GRPC_ADDR` | yes | gRPC admin listen address, for example `127.0.0.1:9090` or `0.0.0.0:9100`. |
| `USE_GRPC_WEB` | no | Enable gRPC-Web support when `true`. Default: `false`. |
| `MAX_FRAME_SIZE` | no | Optional tonic max frame size in bytes. |
| `SQLITE_URL` | SQLite | SQLite URL, for example `sqlite://conductor.sqlite3`. |
| `SQLITE_MAX_CONNECTIONS` | SQLite | SQLite pool size. |
| `MYSQL_URL` | MySQL | MySQL URL, for example `mysql://user:pass@localhost:3306/conductor`. |
| `MYSQL_MAX_CONNECTIONS` | MySQL | MySQL pool size. |
| `NOTIFICATION_TYPE` | no | `channel` for single-process deployments, `redis` for cross-process config notifications. Default: `channel`. |
| `NOTIFICATION_BUFFER_SIZE` | no | Buffer size for `NOTIFICATION_TYPE=channel`. Default: `1000`. |
| `NOTIFICATION_CHANNEL_PREFIX` | no | Redis Pub/Sub channel prefix. Default: `conductor_config`. |
| `REDIS_URL` | only for Redis notifications | Redis URL for `NOTIFICATION_TYPE=redis`. |
| `SLACK_APP_TOKEN` | only for Slack | Slack App-Level Token for Socket Mode, usually starting with `xapp-`. |
| `CONDUCTOR_CRON_TIMEZONE` | no | IANA time zone used to interpret cron schedules. Falls back to `TZ`, then UTC. |
| `JOBWORKERP_URL` | only for worker registration | jobworkerp endpoint used by `register-workers` and `unregister-workers`. |
| `CONDUCTOR_GRPC_URL` | no | Public conductor gRPC URL stored in registered admin workers. Default: `http://localhost:9090`. |
| `MCP_ADDR` | no | Listen address of the MCP server, for example `127.0.0.1:8000`. Unset: the MCP server is not started. See [MCP Server](#mcp-server). |
| `CONDUCTOR_JOIN_TOKEN` / `CONDUCTOR_JOIN_TOKEN_FILE` | no | Join token that jobworkerp nodes register themselves with (the value, or a file holding it; setting both stops the start-up). Unset: no node can register. See [Nodes that register themselves](#nodes-that-register-themselves). |
| `CONDUCTOR_PLUGIN_REGISTRY_URL`, `CONDUCTOR_PLUGIN_FETCH_ALLOW_PRIVATE`, `CONDUCTOR_PLUGIN_MAX_BYTES`, `CONDUCTOR_PLUGIN_WORK_DIR` | no | Plugin installation. See [Installing Plugins](#installing-plugins). |
| `CONDUCTOR_NODE_HEARTBEAT_INTERVAL_SEC` | no | Seconds between the heartbeats nodes are asked to send. 1 to 3600. A node counts as alive for three intervals. Default: `30`. |

### Notification Mode

For a normal single conductor process, use:

```bash
NOTIFICATION_TYPE=channel
```

Redis notifications are useful when the management API process and executor
process are split and configuration changes must cross process boundaries. Use
a single executor process unless your deployment adds its own duplicate
prevention for cron, Slack, and worker-result handling.

## gRPC Admin API

The admin server enables tonic reflection, so `grpcurl` can discover services:

```bash
grpcurl -plaintext 127.0.0.1:9090 list
```

Create a jobworkerp server entry:

```bash
grpcurl -plaintext -d '{
  "name": "local-jobworkerp",
  "host": "127.0.0.1",
  "port": "9000",
  "ssl_enabled": false,
  "description": "Local development server",
  "enabled": true
}' 127.0.0.1:9090 jobworkerp_conductor.service.JobworkerpServerService/Create
```

Create a cron scheduler. `tokio-cron-scheduler` accepts cron expressions with a
seconds field; the example below runs every hour at minute zero on two
jobworkerp servers:

```bash
grpcurl -plaintext -d '{
  "name": "hourly-report",
  "jobworkerp_server_ids": [{"value": 1}, {"value": 2}],
  "crontab": "0 0 * * * *",
  "enabled": true,
  "description": "Run an hourly report workflow",
  "workflow": {
    "workflow_url": "file:///workflows/hourly-report.yaml",
    "channel": "reports"
  },
  "args": "{\"source\":\"cron\"}"
}' 127.0.0.1:9090 jobworkerp_conductor.service.CronSchedulerService/Create
```

A schedule runs on several jobworkerp servers:

- `jobworkerp_server_ids` lists the servers (1 to 32, no duplicates). Each
  firing runs on every listed server at the same time and records one execution
  per server; the records of one firing share `triggered_at`.
- Disabled and deleted servers are skipped at each firing. When none is left,
  the firing only logs a warning. A schedule listing a deleted server can still
  be saved, but a server added to the list must exist.
- Changes to a server (address, enabled) apply from the next firing; no restart
  is needed.
- A `worker` target must exist on every listed server.
- `TargetReadinessService.CheckReadiness` tells, before saving, whether a target
  can run on each server: a missing worker, runner or channel (also those the
  workflow definition uses, when their names do not depend on run-time values),
  and a worker defined differently from the reference server. Differences are
  warnings only, since a host may deliberately set a value of its own. The check
  never blocks a firing; runner settings are not returned, only digests that
  match within one response.
  It also notices args that would replace a workflow fixed in a WORKFLOW
  worker's settings (including the worker the conductor UI keeps for an inline
  definition) without `allow_workflow_source_override`: jobworkerp 0.29.0 and
  later fail such jobs. Older jobworkerp still lets the args replace the
  workflow, so the notice does not apply to them.
- `TargetReadinessService.SyncWorker` registers a server's worker on other
  servers, or aligns theirs with it, matching the runner by name. The runner
  settings are copied whole, so values a host keeps on purpose are overwritten
  too. It refuses a target that lacks the worker's channel, a same-named worker
  on another runner (unless `allow_runner_change`), a runner whose settings
  schema differs (unless `accept_settings_schema_difference`), and periodic
  workers.
- An enqueue must be answered within 5 seconds, so a server that does not answer
  fails alone. A slow server may still queue the job after the limit, while the
  record says the enqueue failed. A firing still waits for its jobs to finish
  (up to the job timeout), and firings do not wait for the previous one, so a
  short interval with a server that stops answering can pile firings up.
- `ExecutionStatusService.TriggerExecution` runs on every enabled server of the
  schedule, or only on `jobworkerp_server_id` when given (one of the schedule's
  servers). `results` holds one result per server; `execution_ref_id` and
  `status` repeat the first. `ReExecute` runs on the server of the original
  record only, and fails with `FAILED_PRECONDITION` when that server is no
  longer one of the schedule's, or is disabled or deleted.
- `FindLatestBySource` returns one record of the latest firing. Read
  `FindListBySource` and group by `triggered_at` for every server's latest.
- The deprecated `jobworkerp_server_id` holds the first server when read, and is
  used on write only when `jobworkerp_server_ids` is empty. A client that only
  knows it turns a multi-server schedule back into a one-server schedule when it
  updates it.
- Stop every conductor of an older version before running a newer one on the
  same database: an older conductor runs each schedule on its first server only.

Create a Slack message handler:

```bash
grpcurl -plaintext -d '{
  "name": "deploy-command",
  "description": "Run deploy workflow from Slack",
  "enabled": true,
  "slack_channel_id": "C123456789",
  "message_pattern": "^deploy (staging|production)$",
  "mention_required": false,
  "jobworkerp_server_id": {"value": 1},
  "workflow": {
    "workflow_url": "file:///workflows/deploy.yaml",
    "channel": "deploy"
  },
  "timeout_sec": 3600,
  "args": "{\"notify\":true}"
}' 127.0.0.1:9090 jobworkerp_conductor.service.SlackEventHandlerService/Create
```

List configured handlers:

```bash
grpcurl -plaintext -d '{"limit": 100, "offset": 0}' \
  127.0.0.1:9090 \
  jobworkerp_conductor.service.CronSchedulerService/FindList

grpcurl -plaintext -d '{"limit": 100, "offset": 0}' \
  127.0.0.1:9090 \
  jobworkerp_conductor.service.SlackEventHandlerService/FindList

grpcurl -plaintext -d '{"limit": 100, "offset": 0}' \
  127.0.0.1:9090 \
  jobworkerp_conductor.service.WorkerResultHandlerService/FindList
```

The main service packages are under `jobworkerp_conductor.service.*`; see
`proto/protobuf/jobworkerp_conductor/` for the complete API.

### Backing up and restoring settings (TOML)

`ConfigManagementService` exports every setting (servers, cron schedulers,
result handlers and Slack event handlers, with their descriptions and enabled
state) as one TOML file, and imports such a file back:

```bash
grpcurl -plaintext -d '{"enabled_only": false}' 127.0.0.1:9090 \
  jobworkerp_conductor.service.ConfigManagementService/ExportToml \
  | jq -r .tomlContent > settings.toml

# Dry run: the import runs and is rolled back, returning the counts per kind
# and every entry that cannot be imported.
grpcurl -plaintext -d "$(jq -n --rawfile t settings.toml \
  '{toml_content: $t, overwrite_existing: true}')" 127.0.0.1:9090 \
  jobworkerp_conductor.service.ConfigManagementService/ValidateConfig
```

- `ImportToml` with `overwrite_existing: true` deletes every setting first and
  then imports. Without it, a server whose name and address match a stored one
  is reused and any other name clash is an error.
- An import writes everything or nothing. When any entry fails, the response
  lists every problem in `validation_errors` and its `imported_*` counts are 0.
  `validate_only: true` (and `ValidateConfig`) run it and roll back. While it
  runs it holds the write lock, so other writes wait briefly.
- Imported settings get new ids, so execution history recorded before the
  import no longer links to them. `ClearAllConfigs` keeps execution history.
- After an import or `ClearAllConfigs`, the running schedulers and handlers are
  notified as for individual changes; no restart is needed.
- `enabled_only: true` exports enabled settings, plus the servers they run on
  even when those are disabled, so the file imports as it is.
- An entry whose server has been deleted cannot be imported again, so the
  export leaves it out and lists it in `left_out`. A scheduler that still has
  other servers is exported without the deleted ones, each listed in `left_out`.
- A scheduler names its servers as one name or an array
  (`jobworkerp = ["main", "spare"]`). Result handlers, and every entry of the
  legacy TOML mode, take one name.
- The legacy TOML mode reads the same file but skips disabled entries and
  ignores `slack_handlers`.

## MCP Server

With `MCP_ADDR` set, `conductor-main` (in its default DB-driven mode) also
serves an [MCP](https://modelcontextprotocol.io/) server over Streamable HTTP
at `http://<MCP_ADDR>/mcp`. An AI agent uses it to pick one of the registered
jobworkerp servers by name and operate on it. `serve --legacy-mode` does not
start it.

| Tool | Description |
| --- | --- |
| `list_servers` | Registered servers with whether each is enabled and reachable, its worker instance count, a summary of its hosts (CPU cores, memory, GPUs, labels), and for a self-registered server whether its node is alive. |
| `get_server` | Channels and worker instances of one server, each with host info (OS, CPU, memory, GPUs, disks, labels) and host status (free memory, load, free disk space, running jobs). When the server does not answer, the instances it last reported, marked `stale`. |
| `list_functions` | Runners and workers of a server. |
| `get_function` | JSON Schema of the settings and arguments of a function. |
| `execute_function` | Run a runner or a worker. Waits for the result (the job timeout is 1200 seconds unless `timeout_sec` is given), or with `wait: false` (workers only) returns an execution id at once. A runner runs once and is not retried when it fails; a worker follows its own retry policy. |
| `upsert_worker` | Register a runner with fixed settings as a worker on one or more servers; reports per server. |
| `delete_worker` | Delete a worker from a server. |
| `get_execution` | State and result of an execution. |
| `cancel_execution` | Cancel an execution queued with `wait: false`. |
| `check_readiness` | Per server, whether a worker or a workflow (by URL) can run there: the workers, runners and channels it needs, including those its tasks use. A missing worker lists the servers that have it. A workflow URL is fetched by conductor, from public addresses only (not loopback, private or link-local ones, and not through a proxy). Args that replace a workflow fixed in a WORKFLOW worker's settings, which jobworkerp 0.29.0 and later refuse, are reported as a notice. Nothing is changed. |
| `sync_worker` | Copy a worker from one server to others with its whole definition (settings included, not shown), creating it or replacing theirs; reports per server, and refuses where the worker's channel or runner is missing or the worker runs periodically. |
| `list_plugins` | The plugins of the plugin registry, with their versions and variants (no URLs). |
| `check_plugin` | With a plugin: per server, whether it can be installed and which variant would be. Without: what each server has installed, what was installed through conductor, and where they differ. Nothing is changed. |
| `install_plugin` | Start installing a plugin on servers (all or none); returns an operation id per server. |
| `uninstall_plugin` | Start removing a plugin from servers; refused on a server where workers use its runner. There is no forced removal through MCP. |
| `get_plugin_operation` | State of plugin operations. |

Every execution is stored as an execution record (source type
`AGENT_OPERATION`, with the server, function, and arguments) and appears in
the execution status API and the admin UI. Runner settings are not kept in the
record, so pass credentials there or in a registered worker, not in
arguments. `get_execution` and
`cancel_execution` reach only executions started through MCP. Operations on a
disabled server are rejected.

| Variable | Description |
| --- | --- |
| `MCP_ADDR` | Listen address. Unset: the MCP server is not started. |
| `MCP_AUTH_ENABLED` | `true` requires `Authorization: Bearer <token>`. Default: `false`. |
| `MCP_AUTH_TOKENS` | Accepted tokens, comma-separated. Used only with `MCP_AUTH_ENABLED=true`; tokens set while `MCP_AUTH_ENABLED` is unset stop the start-up with an error. |
| `MCP_AUTH_TOKEN_FILE` | File with the accepted tokens, one per line. Takes precedence over `MCP_AUTH_TOKENS`. |
| `MCP_ALLOWED_HOSTS` | Accepted `Host` header values, comma-separated (with the port when clients send one). Unset: loopback names only. `*`: any. |

To let other machines connect, bind a reachable address, list the names
clients use, and turn authentication on (`MCP_ALLOWED_HOSTS` only guards
against DNS rebinding; it is not authentication):

```bash
MCP_ADDR=0.0.0.0:8000
MCP_ALLOWED_HOSTS=conductor.lan:8000,192.168.1.10:8000
MCP_AUTH_ENABLED=true
MCP_AUTH_TOKEN_FILE=/etc/conductor/mcp-token
```

Connect Claude Code with:

```bash
claude mcp add --transport http conductor http://conductor.lan:8000/mcp \
  --header "Authorization: Bearer <token>"
```

`skills/jobworkerp-conductor-hosts/` is an agent skill that describes how to
work with these tools; copy it into the agent's skills directory.

**Whoever can reach this endpoint can run arbitrary commands on every
registered host** (through runners such as `COMMAND`). The endpoint is plain
HTTP: a Bearer token is sent unencrypted. Use it only on a trusted network, or
put a TLS-terminating reverse proxy in front of it.

The worker instance list of `get_server` is empty for a standalone jobworkerp
0.25.0 or older, which does not report its own instance; running functions is
not affected. Host info and host status need jobworkerp 0.26.0 or later.

### Nodes that register themselves

A jobworkerp node (0.26.0 or later) registers itself with the conductor when it
is started with `CONDUCTOR_URL` and the same join token, so no server has to be
added by hand:

```bash
# conductor
CONDUCTOR_JOIN_TOKEN_FILE=/etc/conductor/join-token

# each jobworkerp node (all-in-one or grpc-front)
CONDUCTOR_URL=http://conductor.lan:9090
CONDUCTOR_JOIN_TOKEN_FILE=/etc/jobworkerp/join-token
CONDUCTOR_NODE_NAME=gpu-box            # default: the hostname
CONDUCTOR_NODE_URL=http://192.168.1.20:9000   # default: from GRPC_ADDR and the LAN address
```

The node registers on start, sends heartbeats, and unregisters when it stops;
it keeps retrying while the conductor is down. The conductor matches nodes by
name:

- A new name becomes a server. A server added by hand or by `bootstrap` is
  never taken over; a node with that name is refused until the server is
  renamed or removed.
- Several processes may keep one node registered (replicas of a scalable
  node). The node moves to a new address only when no other of them is alive.
- A node with no heartbeat for three intervals shows `node.alive: false` in
  `list_servers`. Its server is kept, as schedules may refer to it.

The registration runs on the plain-text gRPC admin listener (`GRPC_ADDR`).
Whoever knows the join token can register a new node, or point a node that is
not alive at another address. Use it on a trusted network only.

### Starting jobworkerp on a host

`jobworkerp-host.sh`, attached to each conductor release (and in `scripts/`),
installs the jobworkerp all-in-one on a host, writes its settings and starts
it in one run. With `--conductor-url` the node registers itself as above:

```bash
base=https://github.com/jobworkerp-rs/jobworkerp-conductor/releases/latest/download
curl -fsSLO "$base/jobworkerp-host.sh" && curl -fsSLO "$base/SHA256SUMS"
grep ' jobworkerp-host.sh$' SHA256SUMS | sha256sum -c -   # macOS: shasum -a 256 -c -
bash jobworkerp-host.sh --conductor-url http://conductor.lan:9090 \
  --join-token-file /etc/jobworkerp/join-token --label gpu=rtx4090
```

- It fetches the jobworkerp release (`--version`, default latest) and checks it
  against the release's `SHA256SUMS` before extracting anything
  (`--verify-attestation` also checks the build provenance with `gh`). An
  installed version is not fetched again. The default `--prefix` is
  `/opt/jobworkerp` as root and `~/.local/share/jobworkerp` otherwise.
- It writes `<prefix>/jobworkerp.env` (mode 600) from the options (`--env` and
  `--env-file` take any other jobworkerp setting) and starts jobworkerp in the
  foreground with only those settings. `--systemd` installs a unit instead
  (`--user` for a user unit, `--run-as` for the user of a system unit) and
  restarts it when the version or the settings change; `--no-start` only
  installs and configures.
- The env file is rewritten on every run. Keep the settings of one host in
  `<prefix>/jobworkerp.local.env` instead (see
  [Settings of one host](#settings-of-one-host)).
- jobworkerp logs to stdout at INFO (`RUST_LOG=info`), one JSON object per
  line, so that journald and log files keep each event on one line. Set
  `LOG_USE_JSON=false` for the multi-line text format, easier to read in a
  terminal.
- It refuses settings jobworkerp would silently ignore: `--conductor-url`
  without a join token, a token file the `--run-as` user cannot read, or only
  some of `--default-concurrency`, `--channels` and `--channel-concurrencies`.
- Prefer `--join-token-file` to `--join-token`, whose value other local users
  can see in `ps`. jobworkerp reads the token file when it starts: after
  changing the token in it, run the script again with `--systemd` (it restarts
  the service), or restart jobworkerp in the foreground.
- jobworkerp accepts plugins sent over gRPC (`PluginService`, jobworkerp
  0.27.0 or later) and keeps them in `<prefix>/work/installed-plugins`, so
  that conductor can [install plugins](#installing-plugins) on the host.
  `--disable-plugin-install` turns this off. An older `--version` leaves it
  off with a notice; with `--enable-plugin-install` it is refused instead. A
  plugin is code jobworkerp loads with the rights of its user, and anyone who
  reaches the gRPC port can send one, as they can already run any command
  there, so keep the port on a trusted network.
- Supported hosts: Linux x86_64/aarch64 with glibc 2.39 or later (Ubuntu
  24.04, Debian 13) and macOS arm64. Run `bash jobworkerp-host.sh --help` for
  every option.

jobworkerp runs whatever a job asks for with the rights of its user. Running
it as root lets agents maintain the host, and also do anything on it; use
`--run-as` with a dedicated user otherwise.

#### Changing the settings later

Run the script again with every option, the changed ones and the others: the
env file is written from the options of that run only, so an option left out
is dropped. With `--systemd` the service is restarted when the version, the
settings or the unit differ from those of its last (re)start by the script;
in the foreground, stop jobworkerp and run the script again.

- **Another conductor:** change `--conductor-url`, and the join token if the
  new conductor has another one. On the restart jobworkerp unregisters from
  the old conductor and registers with the new one under the same name (a
  server added there by hand under that name refuses it). The old conductor
  keeps the server, shown as not alive (`node.alive` false); delete it there
  if it is no longer needed.
- **No conductor:** leave out `--conductor-url` and the other registration
  options.
- The workers, the SQLite database and the plugins under `<prefix>/work` are
  kept, and so is `<prefix>/jobworkerp.local.env` (see below).

jobworkerp waits for running jobs when it stops, but systemd kills it after
its stop timeout (90 seconds by default), so a restart can end a longer job.

#### Settings of one host

`<prefix>/jobworkerp.local.env` holds settings that the options do not give,
such as values tuned for one host. The script creates it empty (mode 600) on
the first run and never rewrites it, so the settings survive running the
script again, for example to upgrade jobworkerp. Write one `KEY=VALUE` per
line (`#` starts a comment); a value is one line, without quotes or
backslashes, since systemd reads the file too.

```bash
# Debug logs: jobworkerp filters by both (the script writes RUST_LOG=info)
printf 'LOG_LEVEL=debug\nRUST_LOG=debug,h2=info,sqlx=info\n' >>~/.local/share/jobworkerp/jobworkerp.local.env
systemctl --user restart jobworkerp.service   # or run the script again
```

- Its settings override the options, `--env-file` and `--env`; the script
  names each option it overrides. jobworkerp reads it at every start (the
  unit and the launchd agent below read it after `jobworkerp.env`), so a
  restart applies a change. Running the script checks it like the options,
  and with `--systemd` restarts the service when it changed.
- When the script finds `jobworkerp.env` changed, for example edited by hand
  as earlier versions of the script required, it keeps the previous content
  in `jobworkerp.env.bak` (mode 600) before rewriting it. Move the settings
  you need from there to `jobworkerp.local.env`.

#### Starting at login on macOS (launchd)

`--systemd` is for Linux only. On macOS, install and configure with
`--no-start`, then start jobworkerp with a launchd agent that reads the same
env file. launchd cannot wait for the network, so give `--node-url`:

```bash
bash jobworkerp-host.sh --no-start --grpc-addr 0.0.0.0:9000 \
  --conductor-url http://conductor.lan:9090 \
  --join-token-file ~/.config/jobworkerp/join-token \
  --node-url http://<this Mac's address>:9000
```

Write `~/Library/LaunchAgents/io.jobworkerp.host.plist`, with `<user>`
replaced by your user name (launchd does not expand `~`):

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>io.jobworkerp.host</string>
  <key>ProgramArguments</key>
  <array>
    <string>/bin/bash</string>
    <string>-c</string>
    <string>cd "$0/work" || exit 1; for f in "$0/jobworkerp.env" "$0/jobworkerp.local.env"; do [ -f "$f" ] || continue; while IFS= read -r l || [ -n "$l" ]; do case "$l" in ""|\#*) ;; *) export "$l" ;; esac; done &lt; "$f"; done; exec "$0/current/all-in-one"</string>
    <string>/Users/&lt;user&gt;/.local/share/jobworkerp</string>
  </array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict>
  <key>StandardOutPath</key><string>/Users/&lt;user&gt;/.local/share/jobworkerp/work/log/launchd.log</string>
  <key>StandardErrorPath</key><string>/Users/&lt;user&gt;/.local/share/jobworkerp/work/log/launchd.log</string>
</dict>
</plist>
```

The agent exports each line of `jobworkerp.env` and then of
`jobworkerp.local.env` (skipping comments) before starting jobworkerp, so the
settings stay in those two files, as with systemd. It restarts jobworkerp
when it fails, like `Restart=on-failure`.

```bash
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/io.jobworkerp.host.plist  # start, and at every login
launchctl print gui/$(id -u)/io.jobworkerp.host                                    # state
launchctl kickstart -k gui/$(id -u)/io.jobworkerp.host                             # restart
launchctl bootout gui/$(id -u)/io.jobworkerp.host                                  # stop and remove
```

To change the settings, run the script again with `--no-start` and every
option, then restart the agent: unlike `--systemd`, nothing restarts it for
you. An agent starts when the user logs in; to start at boot without a login,
put the plist in `/Library/LaunchDaemons` (owned by root) with a `UserName`
key, and use `sudo launchctl bootstrap system <plist>`.

## Installing Plugins

conductor installs runner plugins listed in a plugin registry (a JSON index;
by default the official one) on jobworkerp servers that accept them: jobworkerp
0.27.0 or later with `PLUGIN_INSTALL_ENABLED=true` and `PLUGIN_INSTALL_DIR`.
`jobworkerp-host.sh` sets these by default (see
[Starting jobworkerp on a host](#starting-jobworkerp-on-a-host)), and so does
`JW_PLUGIN_INSTALL_ENABLED=true` in the [all-in-one image](#all-in-one-image). A plugin is code jobworkerp loads with the rights of its user, and
jobworkerp's gRPC port has no authentication: enable it only where that port
is on a trusted network.

- **Check.** For each server, conductor judges whether the plugin can be
  installed: the plugin ABI, the server's platform and GPU against the
  variants, whether the server accepts plugins and is standalone, the runner
  name, and whether it would be an upgrade or a downgrade. Each server is
  compatible, compatible with warnings, incompatible, or undetermined.
  jobworkerp 0.28.0 and later also report the x86-64 level of the CPU and the
  CUDA libraries they can load: a variant built for a higher level than the CPU
  (which would crash the worker), or one whose CUDA runtime libraries are
  missing, is not chosen. With an older jobworkerp these cannot be checked:
  such a variant is installed only when its warning is accepted.
- **Install.** conductor fetches the plugin file, checks its size and SHA-256,
  decompresses it and sends it to each server. An install covers all the
  servers asked for or none: when one cannot take it, or has warnings that
  were not accepted, nothing starts and the judgment is returned. Each server
  gets one operation, carried out in the background; its progress and result
  are kept in the database.
- **Desired state.** conductor records which version and variant was
  installed on each server, keeps it when an operation fails, and reports
  where a server differs from it (missing, a different version, or not
  loaded).
- **Uninstall.** A server refuses it while workers or function sets use the
  runner, unless forced through the admin API.

The admin API is `jobworkerp_conductor.service.PluginService` (`ListCatalog`,
`CheckCompatibility`, `Install`, `Uninstall`, `FindServerPluginList`,
`FindOperationList`); the MCP tools are listed under [MCP Server](#mcp-server).

| Variable | Description |
| --- | --- |
| `CONDUCTOR_PLUGIN_REGISTRY_URL` | The registry index. Default: the official registry. |
| `CONDUCTOR_PLUGIN_FETCH_ALLOW_PRIVATE` | `true` lets conductor fetch the registry and plugin files over plain HTTP and from loopback, private and link-local addresses, for a mirror on the local network. Default: `false` (HTTPS to public addresses only). This applies to MCP calls as well, because the URLs come from the registry, not from the caller. |
| `CONDUCTOR_PLUGIN_MAX_BYTES` | The largest plugin file conductor fetches, compressed or decompressed. Default: 1 GiB. |
| `CONDUCTOR_PLUGIN_WORK_DIR` | Where plugin files are kept while they are installed. Default: a directory under the system's temporary directory. |

Invalid values stop the start-up. Neither responses nor errors contain the
registry's or the files' URLs, which may carry a token.

## Slack Setup

1. Create a Slack App.
2. Enable Socket Mode.
3. Create an App-Level Token and set it as `SLACK_APP_TOKEN`.
4. Subscribe to the events you need, such as `message.channels`,
   `app_mention`, `reaction_added`, and `reaction_removed`.
5. Add OAuth scopes matching those events, for example `channels:history`,
   `app_mentions:read`, and `reactions:read`.
6. Install the app to your workspace.

If `SLACK_APP_TOKEN` is missing or empty, the conductor starts without the Slack
Socket Mode listener.

### Arguments passed from Slack events

When a Slack event matches a handler, the job receives one JSON object: the
event under `slack_event`, plus the keys of the handler's `args` JSON merged at
the top level. A key in `args` named `slack_event` replaces the event. For a
workflow, this object is the workflow input, so a workflow reads the message
text as `${ $workflow.input.slack_event.text }`.

```json
{
  "slack_event": {
    "type": "message",
    "channel": "C123456789",
    "user": "U123456789",
    "text": "deploy production",
    "ts": "1700000000.123456"
  },
  "notify": true
}
```

`slack_event` is the Slack Events API event as conductor receives it; fields
that Slack leaves out are omitted. The fields used most often are:

| `type` | Fields |
|---|---|
| `message` | `channel`, `user` (or `bot_id` for bot messages), `text`, `ts`, `thread_ts` (replies), `subtype` (edited, deleted and other special messages), `blocks`, `files` |
| `app_mention` | `channel`, `user`, `text`, `ts`, `thread_ts`, `blocks` |
| `reaction_added`, `reaction_removed` | `user`, `reaction` (the emoji name), `item_user`, `event_ts`, and `item` (`{"type": "message", "channel": ..., "ts": ...}` for a reaction on a message) |

## Database Notes

SQLite is the default development and single-process deployment choice. The
SQLite schema is embedded as the migrations in `api/infra/sql/sqlite/`, and
pending ones are applied automatically at startup. An existing database that
needs changes is first copied to `<database file>.pre-migration.bak` (one
generation is kept).

Schema updates for an existing MySQL database are not applied at startup.
Back up the database and follow the
[DB migration procedure](api/infra/sql/migration/README.md).

For MySQL, initialize the schema before starting the conductor:

```bash
mysql -u root -p -e "CREATE DATABASE conductor;"
mysql -u root -p conductor < api/infra/sql/mysql/002_schema.sql
```

Then run a MySQL-enabled build with `MYSQL_URL` and `MYSQL_MAX_CONNECTIONS`.

## Development

```bash
cargo build
cargo test -- --test-threads=1
cargo fmt --check
cargo clippy
```

Target a single package when iterating:

```bash
cargo test -p conductor-main -- --test-threads=1
cargo test -p slack-event-handler -- --test-threads=1
```

Integration tests that require external services use environment variables such
as `TEST_REDIS_URL`, `TEST_MYSQL_URL`, `TEST_JOBWORKERP_HOST`, and
`TEST_WORKFLOW_URL`.

Tests marked `#[ignore]` start real jobworkerp processes. Point
`TEST_JOBWORKERP_ALL_IN_ONE_BIN` at a jobworkerp `all-in-one` binary (with
`protoc` on `PATH`) and run them with `-- --ignored --test-threads=1`.

## Docker

Each release also publishes a multi-platform image (`linux/amd64`,
`linux/arm64`) built from the release binaries:

```bash
docker pull ghcr.io/jobworkerp-rs/jobworkerp-conductor:latest
gh attestation verify oci://ghcr.io/jobworkerp-rs/jobworkerp-conductor:latest \
  --repo jobworkerp-rs/jobworkerp-conductor
```

The image runs `conductor-main` as the user `conductor` in `/home/conductor`.
Pass the configuration as environment variables or mount a `.env` file there.

To build the image locally, `conductor-main/Dockerfile` expects the contents
of a release archive in `dist/linux-<arch>/` (`<arch>` is `amd64` or `arm64`):

```bash
mkdir -p dist/linux-amd64
tar -xzf conductor-main-x86_64-unknown-linux-musl.tar.gz -C dist/linux-amd64 --strip-components=1
docker buildx build --platform linux/amd64 -f conductor-main/Dockerfile -t jobworkerp-conductor .
```

A binary built from source can be used instead: put
`target/x86_64-unknown-linux-musl/release/conductor-main`, `LICENSE`, and a
`THIRD-PARTY-LICENSES.txt` generated by
`scripts/generate-third-party-licenses.sh` in `dist/linux-amd64/`.

### All-in-one image

`ghcr.io/jobworkerp-rs/jobworkerp-conductor-all-in-one` runs conductor and a
[jobworkerp](https://github.com/jobworkerp-rs/jobworkerp-rs) `all-in-one`
server (SQLite, standalone) in one container, for local use and small
deployments. The image above stays the one for Kubernetes and other setups
where jobworkerp runs separately. Each release publishes `vX.Y.Z` and
`latest` for `linux/amd64` and `linux/arm64`; the labels
`io.jobworkerp.all-in-one.jobworkerp-version`, `...tini-version` and
`...protoc-version` name the bundled versions.

```bash
docker pull ghcr.io/jobworkerp-rs/jobworkerp-conductor-all-in-one:latest
gh attestation verify oci://ghcr.io/jobworkerp-rs/jobworkerp-conductor-all-in-one:latest \
  --repo jobworkerp-rs/jobworkerp-conductor
docker run -d --name conductor -p 127.0.0.1:9090:9090 \
  -v conductor-data:/home/conductor --stop-timeout 60 \
  ghcr.io/jobworkerp-rs/jobworkerp-conductor-all-in-one:latest
```

[`conductor-main/all-in-one/compose.yaml`](conductor-main/all-in-one/compose.yaml)
is a Compose example whose published addresses and jobworkerp bind address
are set from variables at startup.

On start, the entrypoint runs jobworkerp, then conductor, then
`conductor-main bootstrap` (registering the jobworkerp server as `local` and
the admin workers). When either server exits, the container stops; leave
restarting to the runtime (`restart: unless-stopped`). On `docker stop` it
stops conductor first and then jobworkerp, waiting up to
`ALL_IN_ONE_STOP_TIMEOUT_SEC` (20 s) for each, so give the container a grace
period of 60 s (`--stop-timeout 60` / `stop_grace_period: 60s`); Docker's
default is 10 s.

Both servers read variables of the same names, so the environment is split:

| Variable | Goes to |
|---|---|
| Unprefixed (`GRPC_ADDR`, `SLACK_APP_TOKEN`, ...) | conductor only |
| `JW_<NAME>` (`JW_OPENAI_API_KEY`, ...) | jobworkerp only, as `<NAME>` |
| `ALL_IN_ONE_*` | the entrypoint |
| `PATH`, `HOME`, `TZ`, `LANG`, `LC_*`, `HTTP(S)_PROXY`, `NO_PROXY` (either case), `SSL_CERT_FILE`, `SSL_CERT_DIR` | both |

Empty variables count as unset. Each server also reads its own `.env`:
`/home/conductor/.env` for conductor and `/home/conductor/jobworkerp/.env` for
jobworkerp. Environment variables take precedence over `.env`, so the defaults
below can be changed only through the environment.

| Server | Defaults |
|---|---|
| conductor | `GRPC_ADDR=0.0.0.0:9090`, `SQLITE_URL=sqlite:///home/conductor/conductor.sqlite3`, `NOTIFICATION_TYPE=channel`, `MEMORY_CACHE_*`, `RUST_LOG=info`, `LOG_USE_STDOUT=true`, `LOG_USE_JSON=false`, `LOG_FILE_DIR=/tmp/conductor-log`; `JOBWORKERP_URL` and `CONDUCTOR_GRPC_URL` follow the two `GRPC_ADDR`s |
| jobworkerp | `STORAGE_TYPE=Standalone`, `GRPC_ADDR=127.0.0.1:9000`, `SQLITE_URL=sqlite:///home/conductor/jobworkerp/jobworkerp.sqlite3`, `PLUGINS_RUNNER_DIR` and `LD_LIBRARY_PATH` = `/home/conductor/plugins`, `PLUGIN_INSTALL_DIR=/home/conductor/installed-plugins`, `RUST_LOG=info`, `LOG_*` as for conductor (`/tmp/jobworkerp-log`) |

| Entrypoint setting | Default | |
|---|---|---|
| `ALL_IN_ONE_BOOTSTRAP` | `true` | run `bootstrap` after both servers are up |
| `ALL_IN_ONE_STARTUP_TIMEOUT_SEC` | `60` | wait for each server's port |
| `ALL_IN_ONE_STOP_TIMEOUT_SEC` | `20` | wait for each server to stop before killing it |
| `ALL_IN_ONE_JOBWORKERP_SERVER_NAME` | `local` | JobworkerpServer name that `bootstrap` manages |

jobworkerp listens on loopback inside the container, so publishing port 9000
alone does not expose it; set `JW_GRPC_ADDR=0.0.0.0:9000` as well. **The
conductor admin API has no authentication, and anyone who can reach it can
make jobworkerp run workflows.** Publish it on `127.0.0.1` as above unless the
network in front of it is restricted.

Other notes:

- `docker run IMAGE CMD...` runs `CMD` with the environment as given, e.g.
  `conductor-main register-workers ...`.
- jobworkerp ignores `JW_WORKER_DEFAULT_CONCURRENCY`, `JW_WORKER_CHANNELS` and
  `JW_WORKER_CHANNEL_CONCURRENCIES` unless all three are set, and likewise
  `JW_JOB_QUEUE_EXPIRE_JOB_RESULT_SECONDS` and `JW_JOB_QUEUE_FETCH_INTERVAL`.
  An `mcp-settings.toml` in `/home/conductor/jobworkerp` makes jobworkerp
  connect to the MCP servers it lists at startup, and a failing one stops it.
- Plugins go in `/home/conductor/plugins` and must be Linux shared objects for
  the image's architecture built against glibc 2.41 or older.
- `JW_PLUGIN_INSTALL_ENABLED=true` lets jobworkerp accept plugins sent over
  gRPC (`PluginService`) into `/home/conductor/installed-plugins`. A plugin is
  code jobworkerp loads, so together with `JW_GRPC_ADDR=0.0.0.0:9000` anyone
  who reaches that port can run code in the container.
- The image contains no tools for jobs such as `uv`, the Docker CLI or Node.js.
  Build on it with `FROM ghcr.io/jobworkerp-rs/jobworkerp-conductor-all-in-one`
  to add them.
- The volume must be writable by uid 100 (as in the conductor-only image, so
  a volume can move between the two). Prefer named volumes.
- On a Mac, Docker Desktop, OrbStack, Colima and Podman run the `linux/arm64`
  image natively on Apple Silicon. Reach services on the host, such as
  Ollama, at `host.docker.internal` (on Linux, add
  `--add-host host.docker.internal:host-gateway`).

To build the image locally, put a conductor release archive's contents in
`dist/all-in-one/linux-<arch>/conductor/` and fetch the pinned third-party
inputs (jobworkerp, tini, protoc) into `.../vendor/`:

```bash
mkdir -p dist/all-in-one/linux-amd64/conductor
tar -xzf conductor-main-x86_64-unknown-linux-musl.tar.gz \
  -C dist/all-in-one/linux-amd64/conductor --strip-components=1
bash scripts/fetch-all-in-one-inputs.sh amd64 dist/all-in-one/linux-amd64/vendor
# The version labels come from build arguments.
docker buildx build --platform linux/amd64 -f conductor-main/Dockerfile.all-in-one \
  $(sed 's/^/--build-arg /' dist/all-in-one/linux-amd64/vendor/versions.env) \
  --build-arg CONDUCTOR_VERSION=X.Y.Z -t jobworkerp-conductor-all-in-one --load .
```

A `conductor-main` built from source works too if it runs on Debian trixie
(glibc 2.41): build the musl target as above, or build inside a
`rust:1-trixie` container.

## License

Apache-2.0. See [LICENSE](LICENSE).

Release binaries and images statically link third-party crates; their
licenses are listed in `THIRD-PARTY-LICENSES.txt`, shipped in each archive and
in the image under `/usr/share/doc/jobworkerp-conductor/`.
The all-in-one image also ships the licenses of the bundled software under
`/usr/share/doc/jobworkerp-rs/` (including its `THIRD-PARTY-LICENSES.txt`),
`/usr/share/doc/tini/` and `/usr/share/doc/protobuf/`.
