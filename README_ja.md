# Jobworkerp Conductor

Jobworkerp Conductor は、運用イベントと
[jobworkerp](https://github.com/jobworkerp-rs/jobworkerp-rs) の実行をつなぐイベントオーケストレーションサービスです。cron スケジュール、Slack イベント、jobworkerp worker の完了結果をきっかけに、workflow file または登録済み worker を実行します。

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

English: [README.md](README.md)

## 概要

- **Cron scheduler**: 設定した schedule に従って workflow / worker を実行します。
- **Slack handler**: Slack Socket Mode の message、app mention、reaction を条件に一致させます。
- **Worker result handler**: 指定した jobworkerp worker の結果を監視し、後続処理を実行します。
- **gRPC admin API**: jobworkerp server、handler、scheduler、実行状態を管理します。
- **MCP server**（任意）: AI agent が登録済みの jobworkerp server を選び、その上で関数を実行できます。
- **プラグインのインストール**: プラグインのレジストリにある runner のプラグインを、管理 API か MCP から jobworkerp server（0.27.0 以降）に入れます。
- **DB backed configuration**: ローカル / 単一プロセス構成では SQLite を使い、MySQL 向け build も利用できます。

## リポジトリ構成

```text
conductor-main/         メインバイナリと CLI
jobworkerp-conductor/   初期化レイヤーと動的ハンドラーマネージャー
slack-event-handler/    Slack Socket Mode のマッチングと実行
jobworkerp-handler/     Worker result listener
api/app/                アプリケーションサービス
api/infra/              リポジトリ実装と DB セットアップ
api/grpc-admin/         gRPC admin server
api/mcp-server/         jobworkerp server を agent が操作するための MCP server
skills/                 MCP server 経由でホストを操作するための agent skill
proto/                  Protocol Buffers 定義
shared/                 実行、バリデーション、通知の共通処理
modules/                再利用ライブラリ crate
```

## インストール

ビルド済みバイナリを各 [GitHub Release](https://github.com/jobworkerp-rs/jobworkerp-conductor/releases) に添付しています。

| Asset | 動作要件 |
|---|---|
| `conductor-main-x86_64-unknown-linux-musl.tar.gz` | x86_64 の Linux。静的リンクのため libc に依存しません。 |
| `conductor-main-aarch64-unknown-linux-musl.tar.gz` | aarch64 の Linux。静的リンクのため libc に依存しません。 |
| `conductor-main-aarch64-apple-darwin.tar.gz` | Apple Silicon の macOS 11 以降。 |

各アーカイブには `conductor-main` バイナリ、`LICENSE`、`THIRD-PARTY-LICENSES.txt`、README、設定例の `dot.env` が入っています。同じリリースの `SHA256SUMS` で検証し、必要に応じて GitHub CLI でビルドの provenance を検証してください。

```text
sha256sum --ignore-missing -c SHA256SUMS
gh attestation verify conductor-main-<target>.tar.gz --repo jobworkerp-rs/jobworkerp-conductor
tar -xzf conductor-main-<target>.tar.gz
conductor-main-<target>/conductor-main --version
```

macOS では、取得した asset を `shasum` で検証します。

```text
grep ' conductor-main-aarch64-apple-darwin.tar.gz$' SHA256SUMS | shasum -a 256 -c
```

macOS のバイナリは ad-hoc 署名のみで公証していません。ブラウザで取得して Gatekeeper に実行を拒否された場合は、`curl` で取得するか、`xattr -d com.apple.quarantine` で quarantine 属性を外してください。

`dot.env` を実行ディレクトリに `.env` としてコピーし、内容を調整してください（[設定](#設定) を参照）。コンテナイメージも公開しています（[Docker](#docker) を参照）。

## 前提条件

ソースからビルドする場合に必要です。


- Rust stable toolchain
- `protoc`
- Linux package: `pkg-config`、`protobuf-compiler`
- デフォルト構成では SQLite
- 任意: プロセス間の設定変更通知に Redis
- 任意: Slack 連携に Socket Mode を有効化した Slack App

Ubuntu/Debian 例:

```bash
sudo apt-get update
sudo apt-get install -y pkg-config protobuf-compiler
```

## クイックスタート

workspace をビルドします。

```bash
cargo build
```

ローカル SQLite DB と `127.0.0.1:9090` の plaintext gRPC admin API で起動します。

```bash
export GRPC_ADDR=127.0.0.1:9090
export SQLITE_URL=sqlite://conductor.sqlite3
export SQLITE_MAX_CONNECTIONS=20
export NOTIFICATION_TYPE=channel

cargo run --bin conductor-main
```

プロセスは CLI parse 前に `.env` を読み込むため、同じ値をローカル `.env` に置くこともできます。

## CLI

```bash
# DB 駆動モードで起動。subcommand なしの場合もこのモードです。
cargo run --bin conductor-main
cargo run --bin conductor-main -- serve

# legacy TOML 駆動モードで起動。
cargo run --bin conductor-main -- serve \
  --legacy-mode \
  --file-settings-toml ./workflows.toml

# conductor admin worker を jobworkerp server に登録 / 登録解除。
cargo run --bin conductor-main -- register-workers \
  --jobworkerp-url http://localhost:9000 \
  --conductor-grpc-url http://localhost:9090

cargo run --bin conductor-main -- unregister-workers \
  --jobworkerp-url http://localhost:9000

# 起動中の conductor に jobworkerp server を登録し、その server に admin worker を登録。
# 何度実行しても同じ結果になります。
cargo run --bin conductor-main -- bootstrap \
  --jobworkerp-url http://localhost:9000 \
  --conductor-grpc-url http://localhost:9090

# バージョンを表示。
cargo run --bin conductor-main -- --version
```

`register-workers` は `conductor-admin` FunctionSet と static worker を作成します。これらの worker は jobworkerp の GRPC runner 経由で conductor の gRPC admin API を呼び出します。worker 名は `conductor_<service>_<operation>` の形式です（例: `conductor_cron-scheduler_create`）。各 worker は、呼び出す RPC に合った GRPC runner の method（FindList は `streaming`、それ以外は `unary`）で FunctionSet に入るので、LLM や MCP のクライアントには worker ごとに 1 つの tool として見えます。`register-workers` は、1 件でも worker を登録できれば成功します。`register-workers` か `bootstrap` を再実行すると、FunctionSet の target は現在の定義で書き直されます。

`bootstrap` は、jobworkerp server と並べて動かす conductor を使える状態にします。

1. conductor の admin API と jobworkerp の両方が接続を受け付けるまで待ちます（それぞれ `--wait-timeout-sec`。既定は 30 秒で、`0` なら 1 回だけ試します）。接続の試行中だった場合は、最大 1 秒長くかかることがあります。
2. `--jobworkerp-url` を指す JobworkerpServer を、`--server-name`（既定は `local`）の名前で作成します。既にある場合は次のように扱います。
   - 以前に `bootstrap` が作成したレコードは、URL が変わると更新します。
   - `bootstrap` は自分が作ったレコードを description で見分けます。それ以外の方法で作成されたレコードや、description を編集したレコードは変更しません。接続先が違う場合は警告を出しますが、結果は `exists` で、`bootstrap` は成功します。
   - 無効化されたレコードは無効のまま残し、警告を出します。
3. `register-workers` と同じ worker と FunctionSet を登録します。1 件でも登録できなければ失敗します。

結果として `JobworkerpServer <name>: created|updated|exists (id=<id>)` を出力します。登録済みの worker は作成時の conductor の URL を使い続けるため、conductor のアドレスを変えた場合は `unregister-workers` を実行してから `bootstrap` を実行してください。

`conductor-main` は SIGINT と SIGTERM のどちらを受けても、正常に終了処理をします。

## 設定

### 主要な環境変数

| 変数 | 必須 | 説明 |
| --- | --- | --- |
| `GRPC_ADDR` | yes | gRPC admin の listen address。例: `127.0.0.1:9090`、`0.0.0.0:9100`。 |
| `USE_GRPC_WEB` | no | `true` の場合 gRPC-Web を有効化します。デフォルト: `false`。 |
| `MAX_FRAME_SIZE` | no | tonic の max frame size を byte で指定します。 |
| `SQLITE_URL` | SQLite | SQLite URL。例: `sqlite://conductor.sqlite3`。 |
| `SQLITE_MAX_CONNECTIONS` | SQLite | SQLite connection pool size。 |
| `MYSQL_URL` | MySQL | MySQL URL。例: `mysql://user:pass@localhost:3306/conductor`。 |
| `MYSQL_MAX_CONNECTIONS` | MySQL | MySQL connection pool size。 |
| `NOTIFICATION_TYPE` | no | 単一プロセスでは `channel`、プロセス間の設定変更通知には `redis`。デフォルト: `channel`。 |
| `NOTIFICATION_BUFFER_SIZE` | no | `NOTIFICATION_TYPE=channel` の buffer size。デフォルト: `1000`。 |
| `NOTIFICATION_CHANNEL_PREFIX` | no | Redis Pub/Sub channel prefix。デフォルト: `conductor_config`。 |
| `REDIS_URL` | Redis 通知使用時 yes | `NOTIFICATION_TYPE=redis` の Redis URL。 |
| `SLACK_APP_TOKEN` | Slack 使用時 yes | Slack Socket Mode 用 App-Level Token。通常は `xapp-` で始まります。 |
| `CONDUCTOR_CRON_TIMEZONE` | no | cron schedule を解釈する IANA time zone。未設定時は `TZ`、次に UTC。 |
| `JOBWORKERP_URL` | worker 登録時 yes | `register-workers` / `unregister-workers` が接続する jobworkerp endpoint。 |
| `CONDUCTOR_GRPC_URL` | no | 登録される admin worker に保存する conductor gRPC URL。デフォルト: `http://localhost:9090`。 |
| `MCP_ADDR` | no | MCP server の待ち受けアドレス（例: `127.0.0.1:8000`）。未設定なら MCP server を起動しません。[MCP Server](#mcp-server) を参照。 |
| `CONDUCTOR_JOIN_TOKEN` / `CONDUCTOR_JOIN_TOKEN_FILE` | no | jobworkerp のノードが自己登録に使う参加用トークン（値か、値を書いたファイル。両方を設定すると起動を止めます）。未設定なら、どのノードも登録できません。[自己登録するノード](#自己登録するノード) を参照。 |
| `CONDUCTOR_PLUGIN_REGISTRY_URL`、`CONDUCTOR_PLUGIN_FETCH_ALLOW_PRIVATE`、`CONDUCTOR_PLUGIN_MAX_BYTES`、`CONDUCTOR_PLUGIN_WORK_DIR` | no | プラグインのインストール。[プラグインのインストール](#プラグインのインストール) を参照。 |
| `CONDUCTOR_NODE_HEARTBEAT_INTERVAL_SEC` | no | ノードに求める生存通知の間隔（秒、1〜3600）。ノードは 3 回分の間、生きているとみなします。デフォルト: `30`。 |

### 設定変更通知

通常の単一 conductor プロセスでは次を使います。

```bash
NOTIFICATION_TYPE=channel
```

Redis 通知は、管理 API プロセスと実行プロセスを分け、設定変更をプロセス間に届けるためのものです。cron、Slack event、worker result の重複処理を避ける仕組みを別途用意しない限り、実行系プロセスは単一構成で運用してください。

## gRPC Admin API

admin server は tonic reflection を有効化しているため、`grpcurl` で service を確認できます。

```bash
grpcurl -plaintext 127.0.0.1:9090 list
```

jobworkerp server を登録します。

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

cron scheduler を作成します。`tokio-cron-scheduler` は秒 field を含む cron expression を受け取れます。次の例は毎時0分に、2 台の jobworkerp サーバーで実行します。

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

cron の `job_timeout_sec` は秒単位です。省略時は1200秒、`0` は無制限です。DB設定をTOMLでバックアップ・復元する場合もこの値が保持されます。この設定はlegacy TOML実行モードには適用されません。

スケジュールは、複数の jobworkerp サーバーで実行できます。

- `jobworkerp_server_ids` に実行先のサーバーを並べます（1〜32 台、重複なし）。発火のたびに、並べたサーバー全部で同時に実行し、サーバーごとに実行記録を 1 件作ります。1 回の発火の記録は、同じ `triggered_at` を持ちます。
- 無効なサーバーと削除したサーバーは、発火のたびに除きます。1 台も残らなければ、警告をログに出すだけです。削除したサーバーを含むスケジュールも保存できますが、一覧に新しく足すサーバーは存在している必要があります。
- サーバーの変更（接続先、有効・無効）は、次の発火から反映されます。再起動は要りません。
- 実行対象が `worker` のときは、その worker が並べたすべてのサーバーに必要です。
- `TargetReadinessService.CheckReadiness` で、保存の前に、実行対象が各サーバーで実行できるかを確かめられます。worker、runner、channel がないこと（ワークフローの定義が使うもので、名前が実行時の値によらないものも含む）と、worker の定義が比較の基準のサーバーと違うことを返します。ホストごとにわざと値を変えることがあるので、違いは警告だけです。この確認で発火が止まることはありません。runner の設定は返さず、1 つの応答の中でだけ比べられる digest を返します。WORKFLOW の worker の settings（画面が定義を保存する管理 worker を含む）に workflow があり、`allow_workflow_source_override` がないのに、引数がその workflow を差し替えようとしていれば、そのことも知らせます。jobworkerp 0.29.0 以降はこのジョブを失敗させます。それより古い jobworkerp は引数の workflow で実行するので、この知らせは当てはまりません。
- `TargetReadinessService.SyncWorker` は、あるサーバーの worker を別のサーバーに登録するか、その定義に合わせます。runner は名前で照合します。runner の設定は丸ごと写るので、ホストごとにわざと変えた値も上書きされます。先のサーバーに worker の channel がないとき、同じ名前の worker が別の runner を使っているとき（`allow_runner_change` がなければ）、runner の設定の schema が違うとき（`accept_settings_schema_difference` がなければ）、周期実行の worker のときは書きません。
- 投入には 5 秒の上限があるので、応答しないサーバーはそのサーバーだけが失敗します。遅いサーバーでは、上限の後にジョブが投入され、記録は投入の失敗になることがあります。ただし、発火した処理はジョブが終わるまで（job の timeout まで）待ち、前の発火を待たずに次の発火が始まります。間隔の短いスケジュールで応答しないサーバーがあると、処理がたまることがあります。
- `ExecutionStatusService.TriggerExecution` は、スケジュールの有効なサーバー全部で実行します。`jobworkerp_server_id` を指定すると、そのサーバー（スケジュールのサーバーの 1 つ）だけで実行します。`results` にサーバーごとの結果が入り、`execution_ref_id` と `status` には先頭の結果が入ります。`ReExecute` は元の記録のサーバーだけで実行します。そのサーバーがスケジュールのサーバーでなくなったとき、無効なとき、削除されたときは `FAILED_PRECONDITION` になります。
- `FindLatestBySource` は、最新の発火のうち 1 台分の記録を返します。サーバーごとの最新は、`FindListBySource` を読んで `triggered_at` でまとめてください。
- 非推奨の `jobworkerp_server_id` は、読むときは先頭のサーバーが入り、書くときは `jobworkerp_server_ids` が空の場合だけ使われます。これしか知らないクライアントで複数台のスケジュールを更新すると、1 台に戻ります。
- 同じ DB で新しい版を動かす前に、古い版の conductor をすべて止めてください。古い版は、各スケジュールを先頭のサーバーだけで実行します。

Slack message handler を作成します。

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

設定済みハンドラーを一覧表示します。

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

主要 service package は `jobworkerp_conductor.service.*` です。完全な API は `proto/protobuf/jobworkerp_conductor/` を参照してください。

### 設定のバックアップと復元（TOML）

`ConfigManagementService` は、全設定（サーバー、スケジュール、ジョブ結果ハンドラー、Slack イベントハンドラー。説明と有効状態を含む）を 1 つの TOML ファイルとして書き出し、取り込めます。

```bash
grpcurl -plaintext -d '{"enabled_only": false}' 127.0.0.1:9090 \
  jobworkerp_conductor.service.ConfigManagementService/ExportToml \
  | jq -r .tomlContent > settings.toml

# 検証だけ: 取り込みを実行してロールバックし、種類ごとの件数と、
# 取り込めない項目をすべて返す。
grpcurl -plaintext -d "$(jq -n --rawfile t settings.toml \
  '{toml_content: $t, overwrite_existing: true}')" 127.0.0.1:9090 \
  jobworkerp_conductor.service.ConfigManagementService/ValidateConfig
```

- `ImportToml` で `overwrite_existing: true` を指定すると、既存の設定をすべて削除してから取り込みます。指定しない場合、名前とアドレスが同じサーバーは既存のものを使い、それ以外の名前の重複はエラーになります。
- 取り込みは全件成功か、何も書き込まないかのどちらかです。取り込めない項目があると、応答の `validation_errors` にすべての問題を返し、`imported_*` の件数は 0 になります。`validate_only: true`（と `ValidateConfig`）は取り込みを実行してロールバックします。実行中は書き込みのロックを取るため、他の書き込みは少し待たされます。
- 取り込んだ設定には新しい ID が付くため、それまでの実行履歴とはつながらなくなります。`ClearAllConfigs` は実行履歴を残します。
- 取り込みや `ClearAllConfigs` の後は、個別の変更と同じく動作中のスケジューラーやハンドラーに通知されます。再起動は不要です。
- `enabled_only: true` は有効な設定と、それらが使うサーバー（無効でも）を書き出します。そのまま取り込めるようにするためです。
- 使うサーバーが削除された設定は取り込み直せないため、書き出しから外し、応答の `left_out` に並べます。ほかのサーバーが残っているスケジュールは、削除されたサーバーを除いて書き出し、除いたサーバーを `left_out` に並べます。
- スケジュールのサーバーは、1 つの名前か名前の配列（`jobworkerp = ["main", "spare"]`）で書きます。ジョブ結果ハンドラーと、レガシーの TOML モードの項目は、1 つの名前だけです。
- レガシーの TOML モードも同じファイルを読みますが、無効の項目は読み飛ばし、`slack_handlers` は扱いません。

## MCP Server

`MCP_ADDR` を設定すると、`conductor-main`（デフォルトの DB 駆動モード）は [MCP](https://modelcontextprotocol.io/) server も起動し、`http://<MCP_ADDR>/mcp` で Streamable HTTP を待ち受けます。AI agent はこれを使い、登録済みの jobworkerp server を名前で選んで操作します。`serve --legacy-mode` では起動しません。

| Tool | 内容 |
| --- | --- |
| `list_servers` | 登録済みの server の一覧。有効かどうか、到達できるか、worker instance の数、ホストの要約（CPU コア、メモリ、GPU、ラベル）、自己登録した server ではノードが生きているか。 |
| `get_server` | 1 つの server の channel と worker instance の一覧。worker instance ごとにホスト情報（OS、CPU、メモリ、GPU、ディスク、ラベル）とホスト状況（空きメモリ、負荷、ディスクの空き容量、実行中のジョブ数）を返します。server が応答しないときは、最後に報告された worker instance を `stale` を付けて返します。 |
| `list_functions` | server の runner と worker の一覧。 |
| `get_function` | 関数の設定と引数の JSON Schema。 |
| `execute_function` | runner または worker を実行します。結果を待つ（`timeout_sec` を指定しなければジョブの timeout は 1200 秒）か、`wait: false`（worker のみ）で実行 ID だけをすぐに返します。runner の実行は 1 回だけで、失敗しても再試行しません。worker は登録された再試行の設定に従います。 |
| `upsert_worker` | 設定を固定した runner を、1 つ以上の server に worker として登録します。server ごとの成否を返します。 |
| `delete_worker` | server から worker を削除します。 |
| `get_execution` | 実行の状態と結果。 |
| `cancel_execution` | `wait: false` で投入した実行を中止します。 |
| `check_readiness` | worker またはワークフロー（URL）を、server ごとに実行できるかを判定します。要る worker、runner、channel（タスクが使うものを含む）がそろっているかを見ます。worker がなければ、それを持つ server を示します。ワークフローの URL は conductor が取得し、取得先は公開のアドレスに限ります（loopback、プライベート、link-local のアドレスには取得しに行かず、proxy も使いません）。WORKFLOW の worker の settings にある workflow を引数が差し替えようとしていれば（jobworkerp 0.29.0 以降は断ります）、そのことも知らせます。何も変えません。 |
| `sync_worker` | worker を、ある server から別の server へ定義ごと写します（runner の設定も写しますが、中身は見せません）。なければ作り、あれば置き換え、server ごとの結果を返します。worker の channel や runner がない場合と、周期実行の worker は断ります。 |
| `list_plugins` | プラグインのレジストリにあるプラグインを、版と variant とともに返します（URL は返しません）。 |
| `check_plugin` | プラグインを指定すると、server ごとに入れられるかと、入る variant を判定します。指定しないと、server ごとに入っているもの、conductor から入れたもの、そのずれを返します。何も変えません。 |
| `install_plugin` | server にプラグインを入れ始めます（全部か無し）。server ごとの操作の ID を返します。 |
| `uninstall_plugin` | server からプラグインを外し始めます。その runner を worker が使っている server では断られます。MCP からは強制できません。 |
| `get_plugin_operation` | プラグインの操作の状態を返します。 |

実行はすべて実行記録（source type `AGENT_OPERATION`。server、関数、引数を含む）として保存され、実行状態の API と管理画面に現れます。runner の設定は記録に残さないので、認証情報は引数ではなく設定か登録済みの worker で渡してください。`get_execution` と `cancel_execution` が扱うのは、MCP から実行したものだけです。無効な server への操作は拒否します。

| 変数 | 内容 |
| --- | --- |
| `MCP_ADDR` | 待ち受けアドレス。未設定なら MCP server を起動しません。 |
| `MCP_AUTH_ENABLED` | `true` で `Authorization: Bearer <token>` を必須にします。デフォルト: `false`。 |
| `MCP_AUTH_TOKENS` | 受け付ける token（カンマ区切り）。`MCP_AUTH_ENABLED=true` のときだけ使います。`MCP_AUTH_ENABLED` を書かずに token だけを設定すると、起動をエラーで止めます。 |
| `MCP_AUTH_TOKEN_FILE` | 受け付ける token を 1 行に 1 つ書いたファイル。`MCP_AUTH_TOKENS` より優先します。 |
| `MCP_ALLOWED_HOSTS` | 受け付ける `Host` ヘッダーの値（カンマ区切り。client が port を付けて送る場合は port も書く）。未設定なら loopback の名前だけ。`*` ですべて。 |

ほかのマシンから接続させる場合は、届くアドレスで待ち受け、client が使う名前を列挙します。loopback 以外で待ち受けるときは、認証も有効にしてください（`MCP_ALLOWED_HOSTS` は DNS rebinding を防ぐだけで、認証ではありません）。

```bash
MCP_ADDR=0.0.0.0:8000
MCP_ALLOWED_HOSTS=conductor.lan:8000,192.168.1.10:8000
MCP_AUTH_ENABLED=true
MCP_AUTH_TOKEN_FILE=/etc/conductor/mcp-token
```

Claude Code からは次のように接続します。

```bash
claude mcp add --transport http conductor http://conductor.lan:8000/mcp \
  --header "Authorization: Bearer <token>"
```

`skills/jobworkerp-conductor-hosts/` は、これらの tool の使い方をまとめた agent skill です。agent の skills ディレクトリにコピーして使います。

**この endpoint に届く相手は、登録済みのすべてのホストで任意のコマンドを実行できます**（`COMMAND` などの runner 経由）。通信は平文の HTTP で、Bearer token も暗号化されずに流れます。信頼できるネットワークの中だけで使うか、TLS を終端する reverse proxy を前に置いてください。

standalone 構成の jobworkerp 0.25.0 以前は自分の worker instance を報告しないため、`get_server` の worker instance の一覧が空になります。関数の実行には影響しません。ホスト情報とホスト状況には jobworkerp 0.26.0 以降が要ります。

### 自己登録するノード

jobworkerp のノード（0.26.0 以降）は、`CONDUCTOR_URL` と同じ参加用トークンを設定して起動すると、conductor に自己登録します。server を手で追加する必要はありません。

```bash
# conductor
CONDUCTOR_JOIN_TOKEN_FILE=/etc/conductor/join-token

# 各 jobworkerp ノード（all-in-one または grpc-front）
CONDUCTOR_URL=http://conductor.lan:9090
CONDUCTOR_JOIN_TOKEN_FILE=/etc/jobworkerp/join-token
CONDUCTOR_NODE_NAME=gpu-box            # 既定: hostname
CONDUCTOR_NODE_URL=http://192.168.1.20:9000   # 既定: GRPC_ADDR と LAN のアドレスから作る
```

ノードは起動時に登録し、生存通知を送り、終了時に登録を解除します。conductor が止まっている間は再試行を続けます。conductor はノードを名前で突き合わせます。

- 新しい名前は server になります。手で追加した server や `bootstrap` で作った server は上書きしません。同じ名前のノードは、その server の名前を変えるか削除するまで拒否します。
- 1 つのノードを複数のプロセスが登録していることがあります（scalable 構成のノードの複製）。ノードのアドレスが変わるのは、ほかのプロセスが生きていないときだけです。
- 生存通知が 3 回分届かないノードは、`list_servers` で `node.alive: false` になります。cron などが参照していることがあるので、server は残します。

登録は平文の gRPC 管理 API（`GRPC_ADDR`）で受け付けます。参加用トークンを知っていれば、新しいノードを登録したり、生きていないノードのアドレスを差し替えたりできます。信頼できるネットワークの中だけで使ってください。

### ホストで jobworkerp を起動する

conductor の各リリースに付く `jobworkerp-host.sh`（`scripts/` にもあります）は、1 回の実行でホストに jobworkerp の all-in-one を導入し、設定を書き、起動します。`--conductor-url` を付けると、上のとおりノードが自己登録します。

```bash
base=https://github.com/jobworkerp-rs/jobworkerp-conductor/releases/latest/download
curl -fsSLO "$base/jobworkerp-host.sh" && curl -fsSLO "$base/SHA256SUMS"
grep ' jobworkerp-host.sh$' SHA256SUMS | sha256sum -c -   # macOS: shasum -a 256 -c -
bash jobworkerp-host.sh --conductor-url http://conductor.lan:9090 \
  --join-token-file /etc/jobworkerp/join-token --label gpu=rtx4090
```

- jobworkerp のリリース（`--version`、既定は latest）を取得し、展開する前にそのリリースの `SHA256SUMS` で検査します（`--verify-attestation` を付けると `gh` で build provenance も検査します）。導入済みの版は取得し直しません。`--prefix` の既定は、root なら `/opt/jobworkerp`、それ以外は `~/.local/share/jobworkerp` です。
- 引数から `<prefix>/jobworkerp.env`（権限 600）を書き（そのほかの jobworkerp の設定は `--env` と `--env-file` で渡します）、その設定だけで jobworkerp を前面で起動します。`--systemd` を付けると代わりに unit を入れ（user unit は `--user`、system unit を動かすユーザーは `--run-as`）、版か設定が変わったときに再起動します。`--no-start` は導入と設定だけを行います。
- env ファイルは実行のたびに書き直します。ホストごとの設定は、代わりに `<prefix>/jobworkerp.local.env` に書いてください（[ホストごとの設定](#ホストごとの設定) を参照）。
- jobworkerp は INFO のログ（`RUST_LOG=info`）を、1 行に 1 つの JSON で標準出力に出します。journald やログファイルで 1 件が 1 行に収まるようにするためです。端末で読みやすい複数行のテキストにするには `LOG_USE_JSON=false` にしてください。
- jobworkerp が黙って無視する設定は拒否します。参加用トークンのない `--conductor-url`、`--run-as` のユーザーが読めないトークンファイル、`--default-concurrency`・`--channels`・`--channel-concurrencies` の一部だけの指定です。
- `--join-token` の値はほかのローカルユーザーが `ps` で見られるので、`--join-token-file` を使ってください。jobworkerp はトークンファイルを起動時に読みます。ファイルのトークンを変えたら、`--systemd` ではスクリプトをもう一度実行してください（サービスを再起動します）。前面で動かしている場合は jobworkerp を起動し直してください。
- jobworkerp が gRPC（`PluginService`、jobworkerp 0.27.0 以降）で送られたプラグインを受け付け、`<prefix>/work/installed-plugins` に置くように設定します。conductor が[プラグインをインストール](#プラグインのインストール)できるようにするためです。`--disable-plugin-install` で無効にできます。古い `--version` では無効のままにして、そのことを表示します（`--enable-plugin-install` を付けた場合は拒否します）。プラグインは jobworkerp がそのユーザーの権限でロードするコードで、gRPC のポートに届く人は誰でも送れます（任意のコマンドを実行できるのと同じです）。ポートは信頼できるネットワークの中に置いてください。
- 対応するホストは、glibc 2.39 以降の Linux x86_64/aarch64（Ubuntu 24.04、Debian 13 以降）と macOS arm64 です。すべての引数は `bash jobworkerp-host.sh --help` で確認できます。

jobworkerp は、ジョブが求めるコマンドをそのユーザーの権限で何でも実行します。root で動かすと agent がホストを保守できる代わりに、何でもできてしまいます。そうしたくない場合は、専用のユーザーを `--run-as` で指定してください。

#### 後から設定を変える

変えたい引数も変えない引数も、すべて付けてスクリプトをもう一度実行してください。env ファイルはその実行の引数だけから書くので、省いた引数の設定は消えます。`--systemd` では、版か設定か unit が、スクリプトが前回サービスを起動・再起動したときと違えば、サービスを再起動します。前面で動かしている場合は、jobworkerp を止めてからスクリプトを実行し直してください。

- **別の conductor に移す:** `--conductor-url` を変えます。新しい conductor の参加用トークンが違えば、トークンも変えます。再起動のとき、jobworkerp は古い conductor から登録を解除し、新しい conductor に同じ名前で登録します（新しい conductor に、同じ名前で手で追加した server があると拒否されます）。古い conductor には server が生きていない状態（`node.alive` が false）で残るので、不要ならそちらで削除してください。
- **conductor に登録しない:** `--conductor-url` とそのほかの登録の引数を外します。
- `<prefix>/work` の worker、SQLite のデータベース、plugin と、`<prefix>/jobworkerp.local.env`（下を参照）は残ります。

jobworkerp は止まるときに実行中のジョブを待ちますが、systemd は止めるときの待ち時間（既定は 90 秒）を過ぎると強制終了します。そのため、それより長いジョブは再起動で中断されることがあります。

#### ホストごとの設定

`<prefix>/jobworkerp.local.env` には、引数では渡さない設定（そのホストに合わせた値など）を書きます。スクリプトは最初の実行で空のファイル（権限 600）を作り、以後は書き換えません。jobworkerp の更新などでスクリプトをもう一度実行しても、設定は残ります。1 行に 1 つ `KEY=VALUE` を書きます（`#` で始まる行はコメント）。systemd も読むので、値は 1 行にし、引用符とバックスラッシュは使えません。

```bash
# debug のログ: jobworkerp は両方で絞る（スクリプトは RUST_LOG=info を書く）
printf 'LOG_LEVEL=debug\nRUST_LOG=debug,h2=info,sqlx=info\n' >>~/.local/share/jobworkerp/jobworkerp.local.env
systemctl --user restart jobworkerp.service   # またはスクリプトをもう一度実行する
```

- ここの設定は、引数・`--env-file`・`--env` より優先します。上書きした設定は、スクリプトが名前を表示します。jobworkerp は起動のたびにこのファイルを読む（unit と下の launchd の agent が `jobworkerp.env` の後に読む）ので、変更は再起動で反映されます。スクリプトを実行すると引数と同じように検査し、`--systemd` では変更があればサービスを再起動します。
- スクリプトは、`jobworkerp.env` が変わっていた（以前の版のスクリプトでは手で編集するしかなかった場合など）ときは、書き直す前に元の内容を `jobworkerp.env.bak`（権限 600）に残します。必要な設定はそこから `jobworkerp.local.env` に移してください。

#### macOS でログイン時に起動する（launchd）

`--systemd` は Linux 専用です。macOS では、`--no-start` で導入と設定だけを行い、同じ env ファイルを読む launchd の agent で jobworkerp を起動します。launchd はネットワークを待てないので、`--node-url` を指定してください。

```bash
bash jobworkerp-host.sh --no-start --grpc-addr 0.0.0.0:9000 \
  --conductor-url http://conductor.lan:9090 \
  --join-token-file ~/.config/jobworkerp/join-token \
  --node-url http://<この Mac のアドレス>:9000
```

`~/Library/LaunchAgents/io.jobworkerp.host.plist` を、`<user>` を自分のユーザー名に置き換えて作ります（launchd は `~` を展開しません）。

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

agent は、`jobworkerp.env`、続けて `jobworkerp.local.env` の各行（コメントを除く）を環境変数にしてから jobworkerp を起動します。systemd と同じく、設定はこの 2 つのファイルにまとまったままです。異常終了したときは、`Restart=on-failure` と同じく起動し直します。

```bash
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/io.jobworkerp.host.plist  # 起動（以後ログインのたびに起動）
launchctl print gui/$(id -u)/io.jobworkerp.host                                    # 状態
launchctl kickstart -k gui/$(id -u)/io.jobworkerp.host                             # 再起動
launchctl bootout gui/$(id -u)/io.jobworkerp.host                                  # 停止と登録の解除
```

設定を変えるときは、`--no-start` とすべての引数を付けてスクリプトを再実行し、agent を再起動してください。`--systemd` と違い、自動では再起動しません。agent はユーザーのログイン時に起動します。ログインなしでマシンの起動時に動かすには、plist を `/Library/LaunchDaemons` に root の所有で置き、`UserName` のキーを足して、`sudo launchctl bootstrap system <plist>` で登録してください。

## プラグインのインストール

conductor は、プラグインのレジストリ（JSON の一覧。既定は公式の一覧）にある runner のプラグインを、受け付ける jobworkerp server に入れます。受け付けるのは、`PLUGIN_INSTALL_ENABLED=true` と `PLUGIN_INSTALL_DIR` を設定した jobworkerp 0.27.0 以降です。`jobworkerp-host.sh` は既定でこれを設定します（[ホストで jobworkerp を起動する](#ホストで-jobworkerp-を起動する) を参照）。[all-in-one イメージ](#all-in-one-イメージ) では `JW_PLUGIN_INSTALL_ENABLED=true` が設定します。プラグインは jobworkerp がその実行ユーザーの権限でロードするコードで、jobworkerp の gRPC のポートには認証がありません。そのポートが信頼できるネットワークの中にある場合だけ有効にしてください。

- **判定**: server ごとに、プラグインを入れられるかを判定します。プラグインの ABI、server のプラットフォームと GPU と variant の要件、プラグインを受け付けるか、standalone か、runner の名前、更新か版を戻すことになるか、を見ます。結果は、互換、警告付きで互換、非互換、判定できない、のいずれかです。jobworkerp 0.28.0 以降は、CPU の x86-64 の level と、ロードできる CUDA のライブラリも報告します。CPU より高い level 向けにビルドした variant（worker が落ちます）と、CUDA の runtime のライブラリが足りない variant は選びません。それより古い jobworkerp ではこれらを確かめられないので、そうした variant は警告を受け入れたときだけ入れます。
- **インストール**: conductor がプラグインのファイルを取得し、大きさと SHA-256 を確かめ、展開して各 server に送ります。指定した server の全部に入れるか、どこにも入れないかのどちらかです。1 台でも入れられないか、受け入れていない警告があれば、何も始めずに判定を返します。server ごとに 1 つの操作を作り、裏で進めます。進み具合と結果は DB に残ります。
- **望む状態**: server ごとに入れた版と variant を記録し、操作が失敗しても残します。server の実際の状態とのずれ（入っていない、版が違う、ロードされていない）を示します。
- **アンインストール**: その runner を worker か FunctionSet が使っている server では断られます。管理 API からは強制できます。

管理 API は `jobworkerp_conductor.service.PluginService`（`ListCatalog`、`CheckCompatibility`、`Install`、`Uninstall`、`FindServerPluginList`、`FindOperationList`）です。MCP のツールは [MCP Server](#mcp-server) の表にあります。

| 変数 | 説明 |
| --- | --- |
| `CONDUCTOR_PLUGIN_REGISTRY_URL` | レジストリの一覧。デフォルト: 公式の一覧。 |
| `CONDUCTOR_PLUGIN_FETCH_ALLOW_PRIVATE` | `true` にすると、レジストリとプラグインのファイルを、平文の HTTP や、ループバック、プライベート、リンクローカルのアドレスからも取得します（ローカルのネットワークのミラー向け）。デフォルト: `false`（公開のアドレスへの HTTPS だけ）。URL は呼び出し元ではなくレジストリが決めるので、MCP からの呼び出しにも適用されます。 |
| `CONDUCTOR_PLUGIN_MAX_BYTES` | conductor が取得するプラグインのファイルの上限（圧縮した状態と展開した状態の両方）。デフォルト: 1 GiB。 |
| `CONDUCTOR_PLUGIN_WORK_DIR` | インストール中のファイルを置く場所。デフォルト: システムの一時ディレクトリの下。 |

不正な値は起動を止めます。応答にもエラーにも、レジストリとファイルの URL は入れません（token が入りうるため）。

## Slack 設定

1. Slack App を作成します。
2. Socket Mode を有効化します。
3. App-Level Token を作成し、`SLACK_APP_TOKEN` に設定します。
4. 必要な event を subscribe します。例: `message.channels`、`app_mention`、`reaction_added`、`reaction_removed`。
5. event に対応する OAuth scope を追加します。例: `channels:history`、`app_mentions:read`、`reactions:read`。
6. App を workspace に install します。

`SLACK_APP_TOKEN` が未設定または空の場合、conductor は Slack Socket Mode listener なしで起動します。

### Slack のイベントから渡る引数

Slack のイベントがハンドラーに一致すると、ジョブには 1 つの JSON オブジェクトが渡ります。イベントは `slack_event` の下に入り、ハンドラーの `args`（JSON）のキーは最上位にマージされます。`args` に `slack_event` というキーがあると、イベントはその値で置き換わります。ワークフローではこのオブジェクトが入力になるので、メッセージの本文は `${ $workflow.input.slack_event.text }` で読めます。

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

`slack_event` は、conductor が受け取った Slack Events API のイベントです。Slack が送らなかったフィールドは含まれません。よく使うフィールドは次のとおりです。

| `type` | フィールド |
|---|---|
| `message` | `channel`、`user`（bot のメッセージでは `bot_id`）、`text`、`ts`、`thread_ts`（スレッドの返信）、`subtype`（編集・削除などの特殊なメッセージ）、`blocks`、`files` |
| `app_mention` | `channel`、`user`、`text`、`ts`、`thread_ts`、`blocks` |
| `reaction_added`、`reaction_removed` | `user`、`reaction`（絵文字の名前）、`item_user`、`event_ts`、`item`（メッセージへのリアクションでは `{"type": "message", "channel": ..., "ts": ...}`） |

## データベース

SQLite は開発用途と単一プロセス運用のデフォルト選択です。SQLite の schema は `api/infra/sql/sqlite/` の migration としてバイナリに埋め込まれ、起動時に未適用分が自動適用されます。適用が必要な既存データベースは、適用前に `<DBファイル>.pre-migration.bak` へ1世代バックアップされます。

MySQL の既存データベースの schema 更新は起動時には適用されません。適用前にバックアップを取り、未適用の migration を確認してから、[DB migration手順](api/infra/sql/migration/README.md)に従ってください。

MySQL を使う場合は、conductor 起動前に schema を初期化します。

```bash
mysql -u root -p -e "CREATE DATABASE conductor;"
mysql -u root -p conductor < api/infra/sql/mysql/002_schema.sql
```

その後、MySQL 対応 build で `MYSQL_URL` と `MYSQL_MAX_CONNECTIONS` を指定して起動します。

## 開発

```bash
cargo build
cargo test -- --test-threads=1
cargo fmt --check
cargo clippy
```

対象 package を絞る場合:

```bash
cargo test -p conductor-main -- --test-threads=1
cargo test -p slack-event-handler -- --test-threads=1
```

外部 service を必要とする integration test は、`TEST_REDIS_URL`、`TEST_MYSQL_URL`、`TEST_JOBWORKERP_HOST`、`TEST_WORKFLOW_URL` などの環境変数を使います。

`#[ignore]` の付いた test は本物の jobworkerp プロセスを起動します。`TEST_JOBWORKERP_ALL_IN_ONE_BIN` に jobworkerp の `all-in-one` バイナリを指定し（`protoc` を `PATH` に置く）、`-- --ignored --test-threads=1` で実行します。

## Docker

各リリースでは、リリースバイナリから作ったマルチプラットフォームイメージ（`linux/amd64`、`linux/arm64`）も公開しています。

```bash
docker pull ghcr.io/jobworkerp-rs/jobworkerp-conductor:latest
gh attestation verify oci://ghcr.io/jobworkerp-rs/jobworkerp-conductor:latest \
  --repo jobworkerp-rs/jobworkerp-conductor
```

イメージは `/home/conductor` でユーザー `conductor` として `conductor-main` を実行します。設定は環境変数で渡すか、`.env` をそこへマウントしてください。

ローカルでイメージを作る場合、`conductor-main/Dockerfile` はリリースアーカイブの中身を `dist/linux-<arch>/`（`<arch>` は `amd64` または `arm64`）に置く前提です。

```bash
mkdir -p dist/linux-amd64
tar -xzf conductor-main-x86_64-unknown-linux-musl.tar.gz -C dist/linux-amd64 --strip-components=1
docker buildx build --platform linux/amd64 -f conductor-main/Dockerfile -t jobworkerp-conductor .
```

ソースからビルドしたバイナリを使う場合は、`target/x86_64-unknown-linux-musl/release/conductor-main`、`LICENSE`、`scripts/generate-third-party-licenses.sh` で生成した `THIRD-PARTY-LICENSES.txt` を `dist/linux-amd64/` に置いてください。

### all-in-one イメージ

`ghcr.io/jobworkerp-rs/jobworkerp-conductor-all-in-one` は、conductor と [jobworkerp](https://github.com/jobworkerp-rs/jobworkerp-rs) の `all-in-one` サーバー（SQLite、standalone）を 1 つのコンテナで動かすイメージです。ローカルでの利用や小規模な運用を想定しています。jobworkerp を別に動かす k8s などの構成では、引き続き上記のイメージを使ってください。各リリースで `linux/amd64` と `linux/arm64` の `vX.Y.Z` と `latest` を公開します。同梱した版は label（`io.jobworkerp.all-in-one.jobworkerp-version`、`...tini-version`、`...protoc-version`）で確認できます。

```bash
docker pull ghcr.io/jobworkerp-rs/jobworkerp-conductor-all-in-one:latest
gh attestation verify oci://ghcr.io/jobworkerp-rs/jobworkerp-conductor-all-in-one:latest \
  --repo jobworkerp-rs/jobworkerp-conductor
docker run -d --name conductor -p 127.0.0.1:9090:9090 \
  -v conductor-data:/home/conductor --stop-timeout 60 \
  ghcr.io/jobworkerp-rs/jobworkerp-conductor-all-in-one:latest
```

[`conductor-main/all-in-one/compose.yaml`](conductor-main/all-in-one/compose.yaml) は Compose の例です。公開するアドレスと jobworkerp の bind 先を、起動時の変数で切り替えられます。

起動時、entrypoint は jobworkerp、conductor の順に起動し、続いて `conductor-main bootstrap` を実行します（jobworkerp server を `local` として登録し、admin worker を登録します）。どちらかのサーバーが終了するとコンテナも終了するので、再起動はコンテナの実行環境に任せてください（`restart: unless-stopped`）。`docker stop` では conductor、jobworkerp の順に止め、それぞれ `ALL_IN_ONE_STOP_TIMEOUT_SEC`（20 秒）まで待ちます。Docker の既定の猶予は 10 秒なので、60 秒にしてください（`--stop-timeout 60` / `stop_grace_period: 60s`）。

2 つのサーバーは同じ名前の環境変数を読むので、次のように分けて渡します。

| 変数 | 渡る先 |
|---|---|
| 接頭辞なし（`GRPC_ADDR`、`SLACK_APP_TOKEN` など） | conductor だけ |
| `JW_<NAME>`（`JW_OPENAI_API_KEY` など） | jobworkerp だけ（`<NAME>` として） |
| `ALL_IN_ONE_*` | entrypoint |
| `PATH`、`HOME`、`TZ`、`LANG`、`LC_*`、`HTTP(S)_PROXY`、`NO_PROXY`（大文字・小文字とも）、`SSL_CERT_FILE`、`SSL_CERT_DIR` | 両方 |

値が空の変数は、未設定として扱います。各サーバーは自分の `.env` も読みます（conductor は `/home/conductor/.env`、jobworkerp は `/home/conductor/jobworkerp/.env`）。環境変数は `.env` より優先されるので、次の既定値は環境変数でしか変えられません。

| サーバー | 既定値 |
|---|---|
| conductor | `GRPC_ADDR=0.0.0.0:9090`、`SQLITE_URL=sqlite:///home/conductor/conductor.sqlite3`、`NOTIFICATION_TYPE=channel`、`MEMORY_CACHE_*`、`RUST_LOG=info`、`LOG_USE_STDOUT=true`、`LOG_USE_JSON=false`、`LOG_FILE_DIR=/tmp/conductor-log`。`JOBWORKERP_URL` と `CONDUCTOR_GRPC_URL` は 2 つの `GRPC_ADDR` から決まります |
| jobworkerp | `STORAGE_TYPE=Standalone`、`GRPC_ADDR=127.0.0.1:9000`、`SQLITE_URL=sqlite:///home/conductor/jobworkerp/jobworkerp.sqlite3`、`PLUGINS_RUNNER_DIR` と `LD_LIBRARY_PATH` は `/home/conductor/plugins`、`PLUGIN_INSTALL_DIR=/home/conductor/installed-plugins`、`RUST_LOG=info`、`LOG_*` は conductor と同様（`/tmp/jobworkerp-log`） |

| entrypoint の設定 | 既定値 | |
|---|---|---|
| `ALL_IN_ONE_BOOTSTRAP` | `true` | 両方のサーバーの起動後に `bootstrap` を実行する |
| `ALL_IN_ONE_STARTUP_TIMEOUT_SEC` | `60` | 各サーバーの port が開くまで待つ秒数 |
| `ALL_IN_ONE_STOP_TIMEOUT_SEC` | `20` | 停止時、各サーバーを強制終了するまで待つ秒数 |
| `ALL_IN_ONE_JOBWORKERP_SERVER_NAME` | `local` | `bootstrap` が管理する JobworkerpServer の名前 |

jobworkerp はコンテナの中のループバックだけで待ち受けるので、port 9000 を公開するだけでは外から届きません。外に出すときは `JW_GRPC_ADDR=0.0.0.0:9000` も指定してください。**conductor の管理 API には認証がなく、到達できれば誰でも jobworkerp にワークフローを実行させられます。** 手前のネットワークで接続元を制限していない限り、上の例のように `127.0.0.1` だけに公開してください。

その他の注意:

- `docker run IMAGE CMD...` は、環境変数を加工せずに `CMD` を実行します（例: `conductor-main register-workers ...`）。
- jobworkerp は、`JW_WORKER_DEFAULT_CONCURRENCY`、`JW_WORKER_CHANNELS`、`JW_WORKER_CHANNEL_CONCURRENCIES` の 3 つがすべて揃っていないと、まとめて無視します。`JW_JOB_QUEUE_EXPIRE_JOB_RESULT_SECONDS` と `JW_JOB_QUEUE_FETCH_INTERVAL` も同様です。`/home/conductor/jobworkerp` に `mcp-settings.toml` を置くと、jobworkerp は起動時にそこに書かれた MCP サーバーに接続し、失敗すると起動しません。
- plugin は `/home/conductor/plugins` に置きます。イメージの arch 向けで、glibc 2.41 以下でビルドした Linux の共有ライブラリが必要です。
- `JW_PLUGIN_INSTALL_ENABLED=true` を設定すると、jobworkerp が gRPC（`PluginService`）で送られたプラグインを受け付け、`/home/conductor/installed-plugins` に置きます。プラグインは jobworkerp がロードするコードなので、`JW_GRPC_ADDR=0.0.0.0:9000` と一緒に使うと、そのポートに届く人は誰でもコンテナの中でコードを実行できます。
- ジョブの実行に使うツール（`uv`、Docker CLI、Node.js など）は入っていません。必要な場合は `FROM ghcr.io/jobworkerp-rs/jobworkerp-conductor-all-in-one` で拡張してください。
- volume には uid 100 が書き込める必要があります（conductor 単体のイメージと同じなので、volume を移し替えられます）。named volume を推奨します。
- Mac では、Docker Desktop・OrbStack・Colima・Podman のいずれでも、Apple Silicon で `linux/arm64` のイメージがネイティブに動きます。ホスト上のサービス（Ollama など）には `host.docker.internal` で接続します（Linux では `--add-host host.docker.internal:host-gateway` を付けます）。

ローカルでイメージを作る場合は、conductor のリリースアーカイブの中身を `dist/all-in-one/linux-<arch>/conductor/` に置き、固定した外部入力（jobworkerp、tini、protoc）を `.../vendor/` に取得します。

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

ソースからビルドした `conductor-main` も使えますが、Debian trixie（glibc 2.41）で動く必要があります。上記の musl ターゲットでビルドするか、`rust:1-trixie` のコンテナの中でビルドしてください。

## ライセンス

Apache-2.0。詳細は [LICENSE](LICENSE) を参照してください。

リリースバイナリとイメージはサードパーティの crate を静的リンクしています。それらのライセンスは `THIRD-PARTY-LICENSES.txt` に一覧があり、各アーカイブと、イメージ内の `/usr/share/doc/jobworkerp-conductor/` に同梱しています。all-in-one イメージは、同梱したソフトウェアのライセンスも `/usr/share/doc/jobworkerp-rs/`（jobworkerp の `THIRD-PARTY-LICENSES.txt` を含む）、`/usr/share/doc/tini/`、`/usr/share/doc/protobuf/` に置いています。
