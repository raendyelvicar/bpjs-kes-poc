#!/usr/bin/env bash
# Telegram alerts through Kafka Connect (TELEGRAM_SENDER=connector): a ksqlDB stream formats each ERROR/FATAL document
# (ksql/telegram.sql) into topic otel-logs-telegram<suffix>, and the Aiven HTTP sink posts it to Telegram's sendMessage.
#
#   ./telegram-connector.sh --env NAME setup    create or update the stream and the connector (setup.sh runs it)
#   ./telegram-connector.sh --env NAME status   connector state and committed offset
#   ./telegram-connector.sh --env NAME test     send one test message through the connector
#   ./telegram-connector.sh --env NAME remove   delete the connector, the stream and its topic (reset.sh runs it)
#
# Built to avoid what went wrong with the first Telegram connector (1000+ duplicate messages):
#   - consumer.override.auto.offset.reset=latest and the stream starts at the end: no backlog is ever sent;
#   - batching: up to 4 errors per Telegram message, so an incident stays under Telegram's ~20 messages a minute;
#   - kafka.retry.backoff.ms: when Telegram refuses (429 too many requests) after max.retries, Connect retries the
#     batch 30 s later instead of failing the task. A failing task never committed its offsets and resent everything.
# Needs the Aiven HTTP sink plugin (io.aiven.kafka.connect.http.HttpSinkConnector) on the Connect workers.
# Note: the bot token is part of http.url, so anyone who may read connector configs in Connect can see it.
set -euo pipefail
cd "$(dirname "$0")"
. ./env.sh
. ./names.sh
CMD="${1:-status}"
case "$CMD" in setup|status|test|remove) ;; *) echo "usage: $0 [--env NAME] setup|status|test|remove" >&2; exit 2 ;; esac
TG_CONNECTOR="otel-logs-telegram$SFX"; TG_STREAM="otel_logs_telegram$SFX"; TG_TOPIC="otel-logs-telegram$SFX"
PARTITIONS="${PARTITIONS:-3}"; REPLICAS="${REPLICAS:-1}"
TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
req() { local auth="$1"; shift; if [ -n "$auth" ]; then curl -sS -m 60 -u "$auth" "$@"; else curl -sS -m 60 "$@"; fi; }
# ksql STATEMENT [offset-reset]  -> response in $TMP/k.json, 0 = HTTP 200
ksql() {
  jq -n --arg s "$1" --arg r "${2:-latest}" '{ksql: $s, streamsProperties: {"ksql.streams.auto.offset.reset": $r}}' > "$TMP/kq.json"
  local code; code=$(req "${KSQL_AUTH:-}" -o "$TMP/k.json" -w '%{http_code}' -X POST -H 'Content-Type: application/vnd.ksql.v1+json' --data @"$TMP/kq.json" "$KSQL_URL/ksql") || code=000
  [ "$code" = 200 ]
}

case "$CMD" in
setup)
  : "${TELEGRAM_BOT_TOKEN:?set TELEGRAM_BOT_TOKEN in $ENV_FILE}" "${TELEGRAM_CHAT_ID:?set TELEGRAM_CHAT_ID in $ENV_FILE}"
  req "${CONNECT_AUTH:-}" "$CONNECT_URL/connector-plugins" | jq -e '.[] | select(.class == "io.aiven.kafka.connect.http.HttpSinkConnector")' >/dev/null \
    || { echo "  The Aiven HTTP sink plugin is not installed on $CONNECT_URL (needed for TELEGRAM_SENDER=connector)." >&2; exit 1; }
  ksql "DESCRIBE ${STREAMS%% *};" || { echo "  ${STREAMS%% *} does not exist: run ./setup.sh first." >&2; exit 1; }
  # Filter: TELEGRAM_MIN_SEVERITY and TELEGRAM_ENVIRONMENTS, as for telegram-notify.sh.
  case "${TELEGRAM_MIN_SEVERITY:-ERROR}" in
    ERROR) where="\`severity\` IN ('ERROR', 'FATAL')" ;; FATAL) where="\`severity\` = 'FATAL'" ;;
    *) echo "TELEGRAM_MIN_SEVERITY must be ERROR or FATAL" >&2; exit 2 ;;
  esac
  envs=$(printf '%s' "${TELEGRAM_ENVIRONMENTS:-}" | tr ',' '\n' | sed -e 's/^ *//' -e 's/ *$//' -e '/^$/d' -e "s/'/''/g" -e "s/.*/'&'/" | paste -sd, -)
  [ -n "$envs" ] && where="$where AND \`environment\` IN ($envs)"
  # LC_ALL=C: the file has emoji, which macOS sed refuses ("illegal byte sequence") in a UTF-8 locale.
  LC_ALL=C sed -e "s/__SFX__/$SFX/g" -e "s/__PARTITIONS__/$PARTITIONS/g" -e "s/__REPLICAS__/$REPLICAS/g" ksql/telegram.sql \
    | LC_ALL=C awk -v w="$where" '{ gsub(/__WHERE__/, w); print }' > "$TMP/tg.sql"
  # latest: the stream starts at the end of the error stream, so it does not copy the errors that are already there.
  ksql "$(cat "$TMP/tg.sql")" latest || { echo "  could not create $TG_STREAM: $(jq -r '.message // .' "$TMP/k.json" | head -c 600)" >&2; exit 1; }
  echo "  stream $TG_STREAM -> topic $TG_TOPIC (filter: $where)"
  # batch.* may contain escape sequences, which the connector unescapes: "\\n" in the setting becomes the two characters \n,
  # which is a newline inside the JSON string Telegram receives.
  jq -n --arg topic "$TG_TOPIC" --arg url "${TELEGRAM_API_URL:-https://api.telegram.org}/bot$TELEGRAM_BOT_TOKEN/sendMessage" \
        --arg chat "$TELEGRAM_CHAT_ID" --arg thread "${TELEGRAM_THREAD_ID:-}" '{
    "connector.class": "io.aiven.kafka.connect.http.HttpSinkConnector",
    "tasks.max": "1",
    "topics": $topic,
    "http.url": $url,
    "http.authorization.type": "none",
    "http.headers.content.type": "application/json",
    "http.timeout": "30",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "org.apache.kafka.connect.storage.StringConverter",
    "batching.enabled": "true",
    "batch.max.size": "4",
    "batch.prefix": ({chat_id: $chat, parse_mode: "HTML", disable_web_page_preview: true}
                     + (if $thread == "" then {} else {message_thread_id: ($thread | tonumber)} end)
                     | tojson | sub("}$"; "") + ",\"text\":\""),
    "batch.separator": "\\\\n\\\\n",
    "batch.suffix": "\"}",
    "max.retries": "3",
    "retry.backoff.ms": "5000",
    "kafka.retry.backoff.ms": "30000",
    "consumer.override.auto.offset.reset": "latest"
  }' > "$TMP/conn.json"
  # No errors.tolerance: the plugin refuses it together with batching ("Cannot use errors.tolerance when batching is
  # enabled"), and the records are plain strings (StringConverter), so there is nothing that could fail to convert.
  code=$(req "${CONNECT_AUTH:-}" -o "$TMP/put.json" -w '%{http_code}' -X PUT -H 'Content-Type: application/json' --data @"$TMP/conn.json" "$CONNECT_URL/connectors/$TG_CONNECTOR/config") || code=000
  case "$code" in 2*) echo "  connector $TG_CONNECTOR created or updated (batches of up to 4, starts at the end of $TG_TOPIC)" ;;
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
  # A test record straight into the connector's topic, in the same shape as the stream's records.
  : "${BOOTSTRAP:?set BOOTSTRAP in $ENV_FILE}"
  KCFG="${KAFKA_CLIENT_CONFIG:-client.properties}"; CFG=(); [ -f "$KCFG" ] && CFG=(--producer.config "/work/$KCFG")
  printf '%s\n' "✅ Test from the OTel error pipeline (environment <b>${ENV_NAME:-default}</b>), sent through the Kafka Connect connector <code>$TG_CONNECTOR</code>." \
    | docker run --rm -i ${DOCKER_ARGS:-} -v "$PWD:/work" confluentinc/cp-kafka:7.6.0 kafka-console-producer --bootstrap-server "$BOOTSTRAP" ${CFG[@]+"${CFG[@]}"} --topic "$TG_TOPIC" 2>&1 | grep -v WARN || true
  echo "Test record written to $TG_TOPIC; the connector sends it within a few seconds."
  ;;
remove)
  code=$(req "${CONNECT_AUTH:-}" -o /dev/null -w '%{http_code}' -X DELETE "$CONNECT_URL/connectors/$TG_CONNECTOR") || code=000
  case "$code" in 2*) echo "  deleted connector $TG_CONNECTOR" ;; 404) ;; *) echo "  could not delete connector $TG_CONNECTOR (HTTP $code)" >&2 ;; esac
  if ksql 'SHOW QUERIES;'; then
    for id in $(jq -r --arg s "$(printf %s "$TG_STREAM" | tr a-z A-Z)" '.[0].queries[]? | select(.sinks | index($s)) | .id' "$TMP/k.json"); do
      ksql "TERMINATE $id;" && echo "  terminated $id"
    done
  fi
  if ksql "DROP STREAM IF EXISTS $TG_STREAM DELETE TOPIC;" && jq -e '.[0].commandStatus.message // "" | test("dropped")' "$TMP/k.json" >/dev/null; then
    echo "  dropped $TG_STREAM and topic $TG_TOPIC"
  fi
  ;;
esac
