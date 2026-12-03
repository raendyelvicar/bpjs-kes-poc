# OpenTelemetry error logs to Elasticsearch (ERROR and FATAL only)

OTel apps write their logs to a Kafka topic as OTLP/JSON. This pipeline keeps only the ERROR and FATAL records,
turns each one into a flat document and writes it to Elasticsearch, in one index per service:
`otel-logs-error` + `NAME_SUFFIX` + `-<service>` (e.g. `otel-logs-error_dev-payment-api`), each with its own Kibana data view.

```
OTEL_TOPIC ─┐
            ├─> otel_logs_resource -> otel_logs_scope -> otel_logs_error_records -> otel_logs_error ──> sink ──> index otel-logs-error
OTEL_SAMPLE_TOPIC (optional, for tests) ─┘   1 row per service   1 row per logger   1 row per ERROR/FATAL line   flat document
```

## What you need
- Kafka with **ksqlDB** and **Kafka Connect**. Connect needs the Confluent Elasticsearch sink plugin, in a version that matches your Elasticsearch (16.x for Elasticsearch 9).
- **Elasticsearch 8.3 or newer**. Kibana is optional, for viewing.
- On the machine that runs the scripts: `bash`, `curl`, `jq`, `sed` and `awk`.
  `load-data.sh` also needs `docker`, or your own producer set in `PRODUCER_CMD`. To generate the week file, it also needs `python3`.
- Each Kafka message from OTel must be one OTLP/JSON payload, like the files in `data/`. Protobuf (`otlp_proto`) cannot be read by ksqlDB.

## Install in one go
```bash
cp .env.example .env          # fill in the URLs, logins and topic names
./setup.sh                    # checks the services, then creates everything. Safe to rerun.
./load-data.sh test           # optional: sends 2 test payloads. Expected: 4 documents
./check.sh                    # shows the streams, queries, connector, document counts and rejected documents
```
With `KIBANA_URL` set, `setup.sh` also creates the Kibana data views (see [One index per service](#one-index-per-service)).

Remove everything with `./reset.sh` (or `./reset.sh --yes`). The OTel source topic is kept.

## Environments (local, dev, staging)
Each environment has its own settings file: `.env.local`, `.env.dev`, `.env.staging` (all gitignored; start from `.env.example`).
Add `--env NAME` to any script, or set `OTEL_ENV=NAME` once in the shell. Without either, plain `.env` is used.
```bash
./setup.sh --env dev --dry-run    # plan goes to out/dry-run-dev
./setup.sh --env dev
./load-data.sh --env local test
./check.sh --env staging
./reset.sh --env local --yes
OTEL_ENV=staging ./check.sh
```
Every script prints the environment it loaded first. Give each environment its own `NAME_SUFFIX` (`_local`, `_poc` for dev,
`_staging`), so that two of them on one cluster never touch each other's topics, streams, connector or index.

## Files
```
otel-error-logs/
├── setup.sh check.sh reset.sh load-data.sh sink-config.sh     the commands you run
├── telegram-connector.sh telegram-notify.sh                   (all run from this folder)
├── kibana-data-views.sh kibana-dashboard.sh
├── lib/      helpers the commands load: env.sh, names.sh, kibana.sh (not run on their own)
├── tools/    gen_otel_logs.py
├── ksql/     ksqlDB statements          kibana/   dashboard file
├── data/     sample payloads            docs/     explanations and change documents
├── out/      generated files (gitignored): sink configs, dry-run plans, sent logs, logs
└── .env.example  client.properties.example  (copy to .env.NAME / client.properties)
```

| File | What it is |
|---|---|
| `lib/env.sh` | Loads `.env.NAME` for `--env NAME` / `OTEL_ENV`, or `.env`. Used by every script |
| `lib/names.sh` | Every name the pipeline creates, built from `NAME_SUFFIX` |
| `setup.sh` | Checks ksqlDB, Connect (and the plugin) and Elasticsearch (version). Then it creates the index template, the streams, the optional sample feed and the sink connector |
| `sink-config.sh [--masked]` | The Elasticsearch sink connector config for one environment (`setup.sh` uses it too). Run on its own, writes `out/sink.<env>.json` to review or apply by hand; it holds the password, so it is gitignored (`--masked` writes a shareable copy) |
| `check.sh` | Read-only status: queries running, connector tasks, number of documents by severity and service, rejected documents |
| `load-data.sh real \| test \| week \| aspnet \| python` | Sends sample payloads to `OTEL_SAMPLE_TOPIC` and prints how many documents to expect |
| `reset.sh` | Removes what `setup.sh` created |
| `kibana-data-views.sh [--watch [SEC]]` | Creates the missing Kibana data views: all services, and one per service index |
| `kibana-dashboard.sh pull \| diff \| push` | The "OTel Error Logs Report" dashboard as one file (`kibana/otel-error-logs-report.dashboard.json`), pushed to every environment. Needs Kibana 9 |
| `lib/kibana.sh` | Kibana login and requests (direct, or behind a password-protected proxy). Used by `kibana-data-views.sh` and `reset.sh` |
| `telegram-notify.sh [run \| test \| chat-id]` | Sends the ERROR/FATAL documents to a Telegram chat (see below) |
| `telegram-connector.sh setup \| check \| status \| test \| remove` | Telegram alerts through Kafka Connect (`TELEGRAM_SENDER=connector`): the `ksql/telegram.sql` stream and the Aiven HTTP sink |
| `ksql/otel-logs.sql` | The ksqlDB streams |
| `ksql/telegram.sql` | The ksqlDB stages of the Telegram alerts (see [docs/telegram-sql-flow.md](docs/telegram-sql-flow.md)) |
| `tools/gen_otel_logs.py` | Generates `data/otel-logs-week.jsonl` (see below) |
| `data/container-id.json`, `data/deployment-env.json` | Real payloads: Java and .NET. They contain only INFO records, so they produce 0 documents |
| `data/otel-logs-sample.jsonl` | The same two payloads with ERROR, FATAL, Warning and Critical records added. They produce 4 documents |
| `data/otel-logs-week.jsonl` | Generated week of logs. It is large: delete it before you ship this folder, and `load-data.sh week` makes it again |

## Created on the cluster
Every name gets `NAME_SUFFIX` from `.env` at the end. With `NAME_SUFFIX='_dev'` the names are:

| Kind | Names |
|---|---|
| ksqlDB streams (topics) | `otel_logs_raw_dev` (reads `OTEL_TOPIC`, which gets no suffix), `otel_logs_resource_dev` (`otel-logs-resource_dev`), `otel_logs_scope_dev` (`otel-logs-scope_dev`), `otel_logs_error_records_dev` (`otel-logs-error-records_dev`), `otel_logs_error_dev` (`otel-logs-error_dev`) |
| Sample feed (only if `OTEL_SAMPLE_TOPIC` is set) | stream `otel_logs_sample_raw_dev` (topic `OTEL_SAMPLE_TOPIC` + suffix, e.g. `otlp_logs_sample_dev`) and an `INSERT INTO otel_logs_resource_dev` query |
| Kafka Connect | connector `es-sink-otel-logs-error_dev` (consumer group `connect-es-sink-otel-logs-error_dev`), DLQ topic `otel-logs-error-dlq_dev` (not created when `EXISTING_CONNECTOR` is set, see below) |
| Elasticsearch | index `otel-logs-error_dev` (the sink writes here; it stays empty), one index per service `otel-logs-error_dev-<service>`, ingest pipeline `otel-logs-error-route_dev`, index templates `otel-logs-error_dev` and `otel-logs-error-services_dev` (`otel-logs-error_dev-*`), component template `otel-logs-error-mappings_dev` |
| Kibana (only if `KIBANA_URL` is set) | data view `OTel errors (dev): all services` (id `otel-logs-error_dev`) and one `OTel errors (dev): <service>` per service index (id = index name) |

All names are defined in one place, `lib/names.sh`. `check.sh` and `reset.sh` act only on the names with your suffix,
so other copies on the same cluster are never touched. The suffix may contain only `a-z`, `0-9` and `_`.

### Using a sink connector you already have
Set `EXISTING_CONNECTOR` in `.env` to its name. `setup.sh` then adds the topic `otel-logs-error` + suffix to that connector's
`topics` and changes nothing else; no connector or DLQ topic of its own is created. It stops without changing anything if the
connector cannot read these documents: it must use `JsonConverter` with `value.converter.schemas.enable=false`, and
`key.ignore=true` (or list the topic in `topic.key.ignore`). It also warns if the connector has `transforms` (they may rename the
index, so the template would not apply) or writes to another Elasticsearch than `ES_URL`. If it uses `topics.regex`, the regex must
already match the topic. `reset.sh` only removes the topic from the connector's list; `check.sh` watches the connector's own DLQ.

If the `CONNECT_AUTH` login may not read the connector (HTTP 403), save its config to a file and set `EXISTING_CONNECTOR_CONFIG`
to it. The file can be the plain config (`GET /connectors/<name>/config`), `{"name": ..., "config": {...}}`, or a `.properties` file.
`setup.sh` writes the new config to `out/connector-config.<name>.json` (it holds the password, and `.gitignore` excludes it). If the
login may not change the connector either, setup prints the `curl` command for someone who may.

## One index per service
The sink writes every document to `otel-logs-error` + suffix. That index's default ingest pipeline (`otel-logs-error-route` + suffix)
moves each document on to `otel-logs-error` + suffix + `-<service>`: `service_name` in lower case, every other character than
`a-z 0-9 _ -` replaced by `-` (`Notification.Api` -> `otel-logs-error_dev-notification-api`). A document without `service_name`
goes to `...-unknown`. A new service gets its index with its first document: nothing in Kafka, ksqlDB or Connect changes.
The documents are the same as before, `service_name` still holds the name as the app wrote it.

Kibana does not create data views by itself. `kibana-data-views.sh` creates the missing ones (and never changes existing ones):
- `OTel errors (<env>): all services`: every service together (pattern `otel-logs-error_dev,otel-logs-error_dev-*`).
- `OTel errors (<env>): <service>` per service index. Pick it in Discover and you see that service only, with no filter.

`setup.sh` runs it once. For services that appear later, run it again, from cron or with `--watch`:
```bash
./kibana-data-views.sh --env dev --watch 60      # keeps running, checks every 60 s
*/5 * * * * cd /path/to/otel-error-logs && ./kibana-data-views.sh --env dev >> out/kibana-data-views.log 2>&1   # crontab
```
It needs `KIBANA_URL` and a login with the Data View Management privilege in `KIBANA_AUTH` (empty = `ES_AUTH`).
If a proxy in front of Kibana asks for its own password first (a browser popup before Kibana's login page, e.g. Caddy
`basic_auth`), put that login in `KIBANA_PROXY_AUTH`. The script then sends it to the proxy and logs in to Kibana with
`KIBANA_AUTH` (an Elasticsearch user) separately. One request carries only one Basic login, so both cannot go in as `-u`.
`KIBANA_SPACE` puts the data views in another Kibana space.

### Two ways to split: `SPLIT_BY_SERVICE`
Both give the same indices, documents and data views; only the place where the split happens differs.

| | `pipeline` (default) | `connect` |
|---|---|---|
| Where | Elasticsearch: the ingest pipeline of `otel-logs-error` + suffix moves each document on | Kafka Connect: the sink writes straight to the service's index |
| How | Painless script on `service_name` | ksqlDB adds `es_index` (the index name) to each record; the sink's `ExtractTopic$Value` transform renames the record's topic to it, the sink names the index after the topic, and `ReplaceField$Value` drops `es_index` |
| Needs | nothing extra | Confluent's `connect-transforms` plugin on every Connect worker (`confluent-hub install confluentinc/connect-transforms:latest`, then restart the workers). `setup.sh` checks for it. A connector of its own (not with `EXISTING_CONNECTOR`) |

With `connect`, the ingest pipeline is still set up as a fallback: a record without `es_index` keeps its topic, lands in the base
index and is routed there. `check.sh` shows which way the connector really splits, and its committed offsets: they must keep growing
as documents arrive. With `connect` the sink also gets `flush.synchronously=true`. Without it, every task stops with "Found a topic name ... that
doesn't match assigned partitions. Connector doesn't support topic mutating SMTs" (the default asynchronous offset tracking rejects a
renamed topic). Synchronous flushes allow it, at some cost in throughput.
Switch by changing `SPLIT_BY_SERVICE` and running `./setup.sh` again; nothing has to be reset.

The `es_index` column is the last column of `otel_logs_error` + suffix. On streams from before it existed, `setup.sh` adds it with
`CREATE OR REPLACE` (the only change ksqlDB allows on a running stream; the query keeps its offsets).

When `setup.sh` runs on an index from before the split, it attaches the pipeline and moves the documents already in it to their
service indices (`_reindex`, ids kept; it only removes them from the old index when every one was copied).

## Dashboard
`kibana/otel-error-logs-report.dashboard.json` holds the dashboard "OTel Error Logs Report" (errors over time, by service,
ERROR vs FATAL, top messages, top exception types, FATAL count, and `service_name` / `environment` dropdowns). The data view in
it is the placeholder `__DATA_VIEW__`, so the same file fits every environment.
```bash
./kibana-dashboard.sh --env dev pull    # after changing the dashboard in Kibana: download it into the file
./kibana-dashboard.sh --env staging diff   # what push would change there
./kibana-dashboard.sh --env staging push   # create or update it (the current version goes to kibana/backups/ first)
```
Per environment: `KIBANA_DASHBOARD_ID` (empty = `otel-logs-error-report` + suffix; dev keeps the id of the dashboard made in the UI,
so its links keep working) and `KIBANA_DASHBOARD_ENVIRONMENT` (the preselected value of the environment dropdown; empty = all).
It needs Kibana 9 or newer (the `/api/dashboards` API) and the "all services" data view from `kibana-data-views.sh`.
On Kibana 8 build the dashboard in the UI: a dashboard from Kibana 9 cannot be imported into an older Kibana.

## What each stream does
1. **`otel_logs_raw`** tells ksqlDB how to read the JSON in `OTEL_TOPIC`. It does not copy data. One schema covers Java and .NET.
   Fields a payload does not have arrive as NULL. Attribute values are read as text: `intValue "1"` becomes `"1"`, and arrays become JSON text.
2. **`otel_logs_resource`**: one row per resource, that is, per service instance (`EXPLODE(resourceLogs)`).
3. **`otel_logs_scope`**: one row per scope, that is, per logger. The resource attribute list `[{key, value}]` becomes a map, e.g. `resource_attrs['service.name']`.
4. **`otel_logs_error_records`**: `FILTER` keeps only the error records, then `EXPLODE` gives one row per record.
   The filter uses `severityNumber` because the text differs by language:
   Java writes `ERROR`/`FATAL`, .NET writes `Error`/`Critical`. The numbers are 17-20 = ERROR and 21-24 = FATAL.
   `severityText` is used only when the number is missing.
5. **`otel_logs_error`**: the flat document. The sink writes it to Elasticsearch.

ksqlDB can unpack only one array per step, and cannot filter on what it unpacked in the same step. That is why there are four steps.

## Document fields
`@timestamp` (from `timeUnixNano`, or from `observedTimeUnixNano` when it is 0), `severity` (always `ERROR` or `FATAL`),
`severity_number`, `severity_text` (the original wording), `message`, `service_name`, `service_version`, `service_instance_id`,
`environment` (`deployment.environment.name`, or `deployment.environment` when that is missing), `host_name`, `container_id`, `sdk_language`,
`scope_name`, `trace_id`, `span_id`, `resource{...}` (all resource attributes) and `attributes{...}` (all record attributes, e.g. `exception.type`,
`exception.message`, `exception.stacktrace`).

`resource` and `attributes` are mapped with `"subobjects": false`. Without it, .NET's `deployment.environment` and
`deployment.environment.name` would clash, and Elasticsearch would reject every .NET document.

## Sample data
- `./load-data.sh real` sends the two real payloads. Expected result: 0 documents, because they contain only INFO.
- `./load-data.sh test` sends the test payloads. Expected result: 4 documents (2 ERROR, 2 FATAL).
- `./load-data.sh week` sends a generated week of logs from 6 services (`smartcorpu-be-java`, `payment-api`, `WorkerSDMK.Api`, `Notification.Api`, `ocrhub-konektor-jkndrive`, `ocrhub-gateway-latar`)
  in dev, staging and prod. It contains a prod database outage and a .NET crash loop, plus some unusual records on purpose: no `severityNumber`,
  `timeUnixNano` "0", and lowercase severity text. The script prints the expected count.
  To rebuild the file so it ends now: `python3 tools/gen_otel_logs.py --out data/otel-logs-week.jsonl --days 7`.
  `--end 2026-11-20T07:00:00` sets another end time (UTC). Avoid future dates: Kibana ranges like "Last 7 days" end at now and would hide those logs.

Each load adds documents. Loading the same file twice gives every document twice, because each Kafka message gets a new offset, so a new id.

## Telegram alerts
Two ways, chosen by `TELEGRAM_SENDER` in the env file (never both, so no error is sent twice):
- `connector`: Kafka Connect sends them. `setup.sh` creates the ksqlDB stages of `ksql/telegram.sql` (ending in the stream
  `otel_logs_telegram` + suffix) and the Aiven HTTP sink `otel-logs-telegram` + suffix; `reset.sh` removes both.
  `./telegram-connector.sh --env dev status | check | test | setup | remove`. It starts at the end of the topic (no backlog), puts up to
  3 blocks in one message, and when Telegram refuses (429) Connect retries the batch 30 s later instead of failing the task.
  Similar errors are grouped: per `TELEGRAM_GROUP_SECONDS` window (default 60), errors with the same severity, service,
  environment, exception type and message (ignoring ids, numbers, words with 4+ digits such as SEP numbers or file names, and path segments with digits) become one block with the
  count, first and last time, one sample and the values that differ, e.g. `×9 … 9 different: 10010202, 0090B052, …`.
  When the message has no such values, the request paths are listed instead. Passwords, tokens and keys written as
  `key=value` are masked. A window is sent once the first error after its end arrives (ksqlDB closes windows by stream
  time), so after a lone burst the block waits for the next error. `setup` recreates the stages, losing open windows.
  Works with the Aiven HTTP sink (open source) or the Confluent HTTP sink (`TELEGRAM_CONNECTOR_PLUGIN`, empty = whichever is
  installed). The Confluent one needs a Kafka login for its licence and reporter topics (`CONNECT_KAFKA_*` in the env file),
  runs as a 30-day trial without `CONFLUENT_LICENSE`, and writes Telegram's answer for each record to
  `otel-logs-telegram-result` + suffix (failures to `-error` + suffix). `check` builds the config and lets Connect validate it
  without changing anything. The Telegram topic always has 1 partition, so alerts stay in order and can be batched.
  The bot token is in the connector's URL, visible to whoever may read Connect configs.
  How the ksqlDB stages work, step by step: [docs/telegram-sql-flow.md](docs/telegram-sql-flow.md).
- `script` (default): `telegram-notify.sh`, described below. It refuses to start when `TELEGRAM_SENDER=connector`.

`telegram-notify.sh` reads the topic the sink reads (`otel-logs-error` + suffix) and posts each document to a Telegram chat:
severity, service, environment, time, host, message, exception and trace id. It is a separate consumer (group
`telegram-notify` + suffix), so Elasticsearch gets every document whether it runs or not.
1. In Telegram, ask @BotFather for a bot (`/newbot`) and put the token in `TELEGRAM_BOT_TOKEN`.
   For a group, add the bot to the group and post a message there. For a private chat, send the bot a message.
2. `./telegram-notify.sh --env dev chat-id` lists the chat ids. Put the one you want in `TELEGRAM_CHAT_ID`.
3. `./telegram-notify.sh --env dev test` sends one test message.
4. `./telegram-notify.sh --env dev` forwards until you stop it. Keep it running, e.g. under `nohup`, systemd or `docker run --restart`.
   On its first start it sends only new documents. After that it continues where it stopped.

Documents that arrive within `TELEGRAM_BATCH_SECONDS` (default 10) go into one message. That message shows up to
`TELEGRAM_MAX_PER_MESSAGE` of them and counts the rest, so during an incident Telegram's limit of about 20 messages a minute
per group is not reached. `TELEGRAM_MIN_SEVERITY=FATAL` and `TELEGRAM_ENVIRONMENTS='prod'` cut the volume further.
Every sent message is appended to `out/telegram-sent.<env>.jsonl` (gitignored): the text, Telegram's message id and the text Telegram
delivered, and the partition/offset of each document in it. `./telegram-notify.sh --env dev verify` re-reads exactly those records
from the topic, rebuilds each message and compares it with what was sent and delivered. For a one-to-one test of N messages:
`TELEGRAM_BATCH_SECONDS=0 TELEGRAM_MAX_MESSAGES=N ./telegram-notify.sh --env dev` (one document per message, stops after N).
The consumer runs in a named container that is removed when the script ends (also on Ctrl-C or `pkill`).

If the script stops between reading a document and sending it, that document can be skipped, because the consumer saves its position every few seconds.
Elasticsearch still has it. To get messages for older documents, reset the group's offsets with `kafka-consumer-groups`.

## Troubleshooting
| Symptom | Cause / fix |
|---|---|
| `Topic '...' does not exist` | Should not happen: `setup.sh` creates missing topics. Check that `OTEL_TOPIC` is right |
| `otel_logs_raw... already exists but reads '...'` | `OTEL_TOPIC` changed after an earlier setup. Run `./reset.sh`, then `./setup.sh` |
| You want another suffix | Run `./reset.sh` with the old `NAME_SUFFIX`, change it in `.env`, then run `./setup.sh` |
| HTTP 401 | The login for that service is refused. Fix the matching `*_AUTH` value in `.env` |
| `index_not_found_exception` | No ERROR/FATAL record has arrived yet. That is normal: INFO and WARN never arrive |
| `check.sh` warns that the DLQ has messages | Elasticsearch rejected some documents. Read the reason in the Connect worker log. (The DLQ topic itself is created when the connector starts, so an empty one is normal) |
