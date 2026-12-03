#!/usr/bin/env bash
# Telegram alerts through Kafka Connect (TELEGRAM_SENDER=connector): ksqlDB groups identical or similar ERROR/FATAL
# documents per TELEGRAM_GROUP_SECONDS window (default 60) and writes one formatted block per group (count, first/last time,
# one sample, the values that differ) into topic otel-logs-telegram<suffix> (ksql/telegram.sql); the HTTP sink posts it to
# Telegram's sendMessage. A window is sent when the first error after its end arrives (ksqlDB stream time), so after a lone
# burst the summary waits for the next error.
#
#   ./telegram-connector.sh --env NAME setup    create or update the stream and the connector (setup.sh runs it)
#   ./telegram-connector.sh --env NAME check    build the connector config and let Connect validate it; changes nothing
#   ./telegram-connector.sh --env NAME status   connector state and committed offset
#   ./telegram-connector.sh --env NAME test     send one test message through the connector
#   ./telegram-connector.sh --env NAME remove   delete the connector, the stream and its topic (reset.sh runs it)
#
# Built to avoid what went wrong with the first Telegram connector (1000+ duplicate messages):
#   - consumer.override.auto.offset.reset=latest and the stream starts at the end: no backlog is ever sent;
#   - grouping and batching: one block per group of similar errors, up to 3 blocks per Telegram message, so an incident
#     stays under Telegram's ~20 messages a minute;
#   - kafka.retry.backoff.ms: when Telegram refuses (429 too many requests) after max.retries, Connect retries the
#     batch 30 s later instead of failing the task. A failing task never committed its offsets and resent everything.
# Works with either HTTP sink plugin on the Connect workers (TELEGRAM_CONNECTOR_PLUGIN=aiven|confluent; empty = whichever is installed):
#   aiven      io.aiven.kafka.connect.http.HttpSinkConnector      (open source)
#   confluent  io.confluent.connect.http.HttpSinkConnector        (Confluent licence; without confluent.license it runs as a
#              30-day trial). It also needs a Kafka login for its licence and reporter topics: CONNECT_KAFKA_BOOTSTRAP,
#              CONNECT_KAFKA_SECURITY_PROTOCOL, CONNECT_KAFKA_SASL_MECHANISM, CONNECT_KAFKA_SASL_USERNAME, CONNECT_KAFKA_SASL_PASSWORD
#              (env file), and writes each response to otel-logs-telegram-result<suffix>, each failure to -error<suffix>.
# Note: the bot token is part of http.url, so anyone who may read connector configs in Connect can see it.
set -euo pipefail
cd "$(dirname "$0")"
. ./lib/env.sh
. ./lib/names.sh
CMD="${1:-status}"
case "$CMD" in setup|check|status|test|remove) ;; *) echo "usage: $0 [--env NAME] setup|check|status|test|remove" >&2; exit 2 ;; esac
TG_CONNECTOR="otel-logs-telegram$SFX"; TG_STREAM="otel_logs_telegram$SFX"; TG_TOPIC="otel-logs-telegram$SFX"
# The stages before TG_STREAM (ksql/telegram.sql): filtered errors -> windowed groups table -> that table's topic as a stream.
TG_IN="otel_logs_telegram_in$SFX"; TG_GROUPS="otel_logs_telegram_groups$SFX"; TG_GROUPS_S="otel_logs_telegram_groups_s$SFX"
GROUP_SECONDS="${TELEGRAM_GROUP_SECONDS:-60}"
case "$GROUP_SECONDS" in ''|*[!0-9]*|0) echo "TELEGRAM_GROUP_SECONDS must be a whole number of seconds, at least 1 (got '$GROUP_SECONDS')" >&2; exit 2 ;; esac
PARTITIONS="${PARTITIONS:-3}"; REPLICAS="${REPLICAS:-1}"
TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
req() { local auth="$1"; shift; if [ -n "$auth" ]; then curl -sS -m 60 -u "$auth" "$@"; else curl -sS -m 60 "$@"; fi; }
# ksql STATEMENT [offset-reset]  -> response in $TMP/k.json, 0 = HTTP 200
ksql() {
  jq -n --arg s "$1" --arg r "${2:-latest}" '{ksql: $s, streamsProperties: {"ksql.streams.auto.offset.reset": $r}}' > "$TMP/kq.json"
  local code; code=$(req "${KSQL_AUTH:-}" -o "$TMP/k.json" -w '%{http_code}' -X POST -H 'Content-Type: application/vnd.ksql.v1+json' --data @"$TMP/kq.json" "$KSQL_URL/ksql") || code=000
  [ "$code" = 200 ]
}
# drop_tg [delete]  -> stops the queries of the Telegram stages and drops them, last stage first. With "delete" their topics
# go too; without, the topics stay (setup recreates the stages on them, and the connector keeps its offsets in TG_TOPIC).
# Also drops the single-stage TG_STREAM of earlier versions. TG_GROUPS_S is only a view of TG_GROUPS's topic: never deletes it.
drop_tg() {
  local del=""; [ "${1:-}" = delete ] && del=" DELETE TOPIC"
  if ksql 'SHOW QUERIES;'; then
    local names; names=$(printf '%s\n' "$TG_STREAM" "$TG_GROUPS" "$TG_IN" | tr a-z A-Z | jq -R . | jq -sc .)
    for id in $(jq -r --argjson n "$names" '.[0].queries[]? | select(any(.sinks[]; . as $s | $n | index($s))) | .id' "$TMP/k.json"); do
      ksql "TERMINATE $id;" && echo "  terminated $id" || echo "  could not terminate $id: $(jq -r '.message // .' "$TMP/k.json" | head -c 300)" >&2
    done
  fi
  local stmt
  for stmt in "DROP STREAM IF EXISTS $TG_STREAM$del;" "DROP STREAM IF EXISTS $TG_GROUPS_S;" \
              "DROP TABLE IF EXISTS $TG_GROUPS$del;" "DROP STREAM IF EXISTS $TG_IN$del;"; do
    if ksql "$stmt"; then
      # Not "dropped" = it did not exist (IF EXISTS): fine, nothing to say.
      if jq -e '.[0].commandStatus.message // "" | test("dropped")' "$TMP/k.json" >/dev/null; then echo "  ${stmt%;}"; fi
    else echo "  $stmt failed: $(jq -r '.message // .' "$TMP/k.json" | head -c 300)" >&2; return 1; fi
  done
  return 0
}

case "$CMD" in
setup|check)
  : "${TELEGRAM_BOT_TOKEN:?set TELEGRAM_BOT_TOKEN in $ENV_FILE}" "${TELEGRAM_CHAT_ID:?set TELEGRAM_CHAT_ID in $ENV_FILE}"
  plugins=$(req "${CONNECT_AUTH:-}" "$CONNECT_URL/connector-plugins" | jq -r '.[].class')
  has() { printf '%s\n' "$plugins" | grep -qx "$1"; }
  PLUGIN="${TELEGRAM_CONNECTOR_PLUGIN:-}"
  if [ -z "$PLUGIN" ]; then
    if has io.aiven.kafka.connect.http.HttpSinkConnector; then PLUGIN=aiven
    elif has io.confluent.connect.http.HttpSinkConnector; then PLUGIN=confluent
    else echo "  No HTTP sink plugin (Aiven or Confluent) on $CONNECT_URL: needed for TELEGRAM_SENDER=connector." >&2; exit 1; fi
  fi
  case "$PLUGIN" in
    aiven)     has io.aiven.kafka.connect.http.HttpSinkConnector || { echo "  The Aiven HTTP sink is not installed on $CONNECT_URL." >&2; exit 1; } ;;
    confluent) has io.confluent.connect.http.HttpSinkConnector || { echo "  The Confluent HTTP sink is not installed on $CONNECT_URL." >&2; exit 1; }
               : "${CONNECT_KAFKA_BOOTSTRAP:?set CONNECT_KAFKA_BOOTSTRAP in $ENV_FILE (brokers as the Connect workers reach them; the Confluent HTTP sink needs them)}" ;;
    *) echo "TELEGRAM_CONNECTOR_PLUGIN must be aiven or confluent" >&2; exit 2 ;;
  esac
  ksql "DESCRIBE ${STREAMS%% *};" || { echo "  ${STREAMS%% *} does not exist: run ./setup.sh first." >&2; exit 1; }
  # Filter: TELEGRAM_MIN_SEVERITY and TELEGRAM_ENVIRONMENTS, as for telegram-notify.sh.
  case "${TELEGRAM_MIN_SEVERITY:-ERROR}" in
    ERROR) where="\`severity\` IN ('ERROR', 'FATAL')" ;; FATAL) where="\`severity\` = 'FATAL'" ;;
    *) echo "TELEGRAM_MIN_SEVERITY must be ERROR or FATAL" >&2; exit 2 ;;
  esac
  envs=$(printf '%s' "${TELEGRAM_ENVIRONMENTS:-}" | tr ',' '\n' | sed -e 's/^ *//' -e 's/ *$//' -e '/^$/d' -e "s/'/''/g" -e "s/.*/'&'/" | paste -sd, -)
  [ -n "$envs" ] && where="$where AND \`environment\` IN ($envs)"
  # LC_ALL=C: the file has emoji, which macOS sed refuses ("illegal byte sequence") in a UTF-8 locale.
  # Every stage has 1 partition: alerts stay in order, the connector batches per partition (with 3, records spread out and
  # every error became its own message; seen on staging), and one partition advances the window clock with every error.
  LC_ALL=C sed -e "s/__SFX__/$SFX/g" -e "s/__REPLICAS__/$REPLICAS/g" -e "s/__GROUP_SECONDS__/$GROUP_SECONDS/g" ksql/telegram.sql \
    | LC_ALL=C awk -v w="$where" '{ gsub(/__WHERE__/, w); print }' > "$TMP/tg.sql"
  # latest: the stages start at the end of their input, so they do not copy the errors that are already there.
  if [ "$CMD" = check ]; then
    echo "  [check] would recreate $TG_IN -> $TG_GROUPS (${GROUP_SECONDS}s windows) -> $TG_GROUPS_S -> $TG_STREAM -> topic $TG_TOPIC (filter: $where)"
  else
    # A windowed table cannot be changed with CREATE OR REPLACE, so the stages are dropped (topics kept) and created again.
    # Windows still open at this moment are lost: errors of the last TELEGRAM_GROUP_SECONDS are not sent.
    drop_tg || { echo "  could not drop the old Telegram stages: see above." >&2; exit 1; }
    ksql "$(cat "$TMP/tg.sql")" latest || { echo "  could not create the Telegram stages: $(jq -r '.message // .' "$TMP/k.json" | head -c 600)" >&2; exit 1; }
    echo "  $TG_IN -> $TG_GROUPS (${GROUP_SECONDS}s windows) -> $TG_GROUPS_S -> $TG_STREAM -> topic $TG_TOPIC (filter: $where)"
  fi
  # Both plugins write batch.prefix / separator / suffix into the request as they are (they do NOT turn \n into a newline;
  # tested with Aiven): the separator is the two characters \n twice, an empty line inside the JSON string Telegram receives.
  jq -rn --arg chat "$TELEGRAM_CHAT_ID" --arg thread "${TELEGRAM_THREAD_ID:-}" \
    '{chat_id: $chat, parse_mode: "HTML", disable_web_page_preview: true}
     + (if $thread == "" then {} else {message_thread_id: ($thread | tonumber)} end) | tojson | sub("}$"; "") + ",\"text\":\""' > "$TMP/prefix"
  common=$(jq -n --arg topic "$TG_TOPIC" --rawfile prefix "$TMP/prefix" '{
    "tasks.max": "1",
    "topics": $topic,
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "org.apache.kafka.connect.storage.StringConverter",
    "batch.max.size": "3",
    "batch.prefix": ($prefix | rtrimstr("\n")),
    "batch.separator": "\\n\\n",
    "batch.suffix": "\"}",
    "consumer.override.auto.offset.reset": "latest"
  }')
  URL="${TELEGRAM_API_URL:-https://api.telegram.org}/bot$TELEGRAM_BOT_TOKEN/sendMessage"
  if [ "$PLUGIN" = aiven ]; then
    # kafka.retry.backoff.ms: after max.retries, Connect retries the batch 30 s later instead of failing the task.
    # No errors.tolerance: Aiven refuses it with batching, and StringConverter records cannot fail to convert.
    jq -n --argjson c "$common" --arg url "$URL" '$c + {
      "connector.class": "io.aiven.kafka.connect.http.HttpSinkConnector",
      "http.url": $url, "http.authorization.type": "none", "http.headers.content.type": "application/json", "http.timeout": "30",
      "batching.enabled": "true", "max.retries": "3", "retry.backoff.ms": "5000", "kafka.retry.backoff.ms": "30000"
    }' > "$TMP/conn.json"
  else
    # request.body.format=string: records joined with batch.prefix / separator / suffix (batch.json.as.array is for the json
    # format; setting it to false only allows batch.max.size=1).
    # retry.on.status.codes: retry 429 (too many requests) and server errors, not 400 (a bad message stays bad).
    # behavior.on.error=log: after max.retries the batch goes to the error topic and the task goes on (it does not fail,
    # which is what made the old connector resend everything). Each response is written to the result topic.
    jq -n --argjson c "$common" --arg url "$URL" --arg bs "$CONNECT_KAFKA_BOOTSTRAP" \
          --arg proto "${CONNECT_KAFKA_SECURITY_PROTOCOL:-PLAINTEXT}" --arg mech "${CONNECT_KAFKA_SASL_MECHANISM:-PLAIN}" \
          --arg user "${CONNECT_KAFKA_SASL_USERNAME:-}" --arg pass "${CONNECT_KAFKA_SASL_PASSWORD:-}" \
          --arg rf "$REPLICAS" --arg sfx "$SFX" --arg lic "${CONFLUENT_LICENSE:-}" '
      ("org.apache.kafka.common.security.plain.PlainLoginModule required username=\"" + $user + "\" password=\"" + $pass + "\";") as $jaas
      | (if ($proto | test("SASL")) then {"security.protocol": $proto, "sasl.mechanism": $mech, "sasl.jaas.config": $jaas}
         else {"security.protocol": $proto} end) as $sec
      | $c + {
      "connector.class": "io.confluent.connect.http.HttpSinkConnector",
      "http.api.url": $url, "request.method": "POST", "headers": "Content-Type:application/json", "auth.type": "NONE",
      "request.body.format": "string",
      "max.retries": "10", "retry.backoff.ms": "5000", "retry.on.status.codes": "429,500-",
      "behavior.on.error": "log",
      "reporter.bootstrap.servers": $bs,
      "reporter.result.topic.name": ("otel-logs-telegram-result" + $sfx), "reporter.result.topic.replication.factor": $rf,
      "reporter.error.topic.name": ("otel-logs-telegram-error" + $sfx), "reporter.error.topic.replication.factor": $rf,
      "confluent.topic.bootstrap.servers": $bs, "confluent.topic.replication.factor": $rf
    }
      + ($sec | with_entries(.key = "reporter.admin." + .key)) + ($sec | with_entries(.key = "reporter.producer." + .key))
      + ($sec | with_entries(.key = "confluent.topic." + .key))
      + (if $lic == "" then {} else {"confluent.license": $lic} end)' > "$TMP/conn.json"
  fi
  if [ "$CMD" = check ]; then
    cls=$(jq -r '."connector.class"' "$TMP/conn.json")
    jq --arg n "$TG_CONNECTOR" '. + {name: $n}' "$TMP/conn.json" > "$TMP/val.json"
    req "${CONNECT_AUTH:-}" -X PUT -H 'Content-Type: application/json' --data @"$TMP/val.json" "$CONNECT_URL/connector-plugins/$cls/config/validate" > "$TMP/val.out" || true
    jq -r '"  [check] Connect validation: \(.error_count // .message) error(s)", (.configs[]? | select(.value.errors | length > 0) | "    \(.value.name): \(.value.errors | join("; "))")' "$TMP/val.out"
    echo "  [check] config ($PLUGIN plugin; bot token and passwords hidden):"
    jq 'with_entries(if (.key | test("password|jaas|license"; "i")) then .value = "***" elif (.key | test("url$")) then .value |= sub("bot[^/]+"; "bot***") else . end)' "$TMP/conn.json" | sed 's/^/    /'
    exit 0
  fi
  code=$(req "${CONNECT_AUTH:-}" -o "$TMP/put.json" -w '%{http_code}' -X PUT -H 'Content-Type: application/json' --data @"$TMP/conn.json" "$CONNECT_URL/connectors/$TG_CONNECTOR/config") || code=000
  case "$code" in 2*) echo "  connector $TG_CONNECTOR created or updated ($PLUGIN HTTP sink, batches of up to 3, starts at the end of $TG_TOPIC)" ;;
    *) echo "  FAILED: PUT connector -> HTTP $code $(jq -r '.message // .' "$TMP/put.json" | head -c 600)" >&2; exit 1 ;; esac
  ;;
status)
  s=$(req "${CONNECT_AUTH:-}" "$CONNECT_URL/connectors/$TG_CONNECTOR/status")
  echo "$s" | jq -r '"connector \(.name): \(.connector.state)", (.tasks[] | "  task \(.id): \(.state)\(if .trace then " - " + (.trace | split("\n")[0]) else "" end)")' 2>/dev/null \
    || { echo "connector $TG_CONNECTOR: not found"; exit 1; }
  req "${CONNECT_AUTH:-}" "$CONNECT_URL/connectors/$TG_CONNECTOR/offsets" | jq -r '"  committed offsets: " +
    (if (.offsets | length) == 0 then "none yet (nothing sent since it started)" else ([.offsets[] | "partition \(.partition.kafka_partition)=\(.offset.kafka_offset)"] | join(", ")) end)' 2>/dev/null || true
  ;;
test)
  # A test record into the connector's topic, through ksqlDB (no direct broker access needed). Same shape as the stream's
  # records: an HTML block already escaped for a JSON string.
  msg="✅ Test from the OTel error pipeline (environment <b>${ENV_NAME:-default}</b>), sent through the Kafka Connect connector <code>$TG_CONNECTOR</code>."
  ksql "INSERT INTO $TG_STREAM (\`text\`) VALUES ('${msg//\'/\'\'}');" \
    || { echo "  could not write the test record: $(jq -r '.message // .' "$TMP/k.json" | head -c 400)" >&2; exit 1; }
  echo "Test record written to $TG_TOPIC; the connector sends it within a few seconds."
  ;;
remove)
  code=$(req "${CONNECT_AUTH:-}" -o /dev/null -w '%{http_code}' -X DELETE "$CONNECT_URL/connectors/$TG_CONNECTOR") || code=000
  case "$code" in 2*) echo "  deleted connector $TG_CONNECTOR" ;; 404) ;; *) echo "  could not delete connector $TG_CONNECTOR (HTTP $code)" >&2 ;; esac
  drop_tg delete || true
  ;;
esac
