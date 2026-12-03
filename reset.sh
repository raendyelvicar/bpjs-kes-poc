#!/usr/bin/env bash
# Removes everything setup.sh created for this NAME_SUFFIX: its ksqlDB queries, streams and their topics, the sample topic,
# the connector, the DLQ topic, the index templates, the ingest pipeline, the Elasticsearch indices (also one per service) and their Kibana data views. Copies with another suffix are not touched.
# The OTel source topic (OTEL_TOPIC) is NOT deleted. Add --yes to skip the question.   ./reset.sh [--env local|dev|staging] [--yes]
set -euo pipefail
cd "$(dirname "$0")"
. ./lib/env.sh
. ./lib/names.sh
if [ "${1:-}" != --yes ]; then
  read -r -p "This deletes the OTel error pipeline in environment '${ENV_NAME:-default}' with suffix '$SFX' (index $INDEX) on $KSQL_URL / $ES_URL. Type yes to continue: " ans
  [ "$ans" = yes ] || { echo "cancelled"; exit 1; }
fi
req() { local auth="$1"; shift; if [ -n "$auth" ]; then curl -sS -u "$auth" "$@"; else curl -sS "$@"; fi; }
ksql() { jq -n --arg s "$1" '{ksql: $s, streamsProperties: {}}' | req "${KSQL_AUTH:-}" -X POST -H 'Content-Type: application/vnd.ksql.v1+json' --data @- "$KSQL_URL/ksql"; }

# The Telegram connector and its stream first: ksqlDB cannot drop the error stream while the Telegram stream reads it.
OTEL_ENV="$ENV_NAME" ./telegram-connector.sh remove 2>/dev/null || true

if [ -n "$SHARED_CONNECTOR" ]; then
  # Not ours: only take OUT_TOPIC out of its topics list (a topics.regex is left alone).
  cfg=$(req "${CONNECT_AUTH:-}" "$CONNECT_URL/connectors/$CONNECTOR/config" || true)
  if echo "$cfg" | jq -e --arg t "$OUT_TOPIC" 'has("topics") and ((.topics | split(",") | map(gsub("^\\s+|\\s+$"; "")) | index($t)) != null)' >/dev/null 2>&1; then
    echo "$cfg" | jq --arg t "$OUT_TOPIC" '.topics = ([.topics | split(",")[] | gsub("^\\s+|\\s+$"; "") | select(. != "" and . != $t)] | join(","))' \
      | req "${CONNECT_AUTH:-}" -X PUT -H 'Content-Type: application/json' --data @- "$CONNECT_URL/connectors/$CONNECTOR/config" >/dev/null \
      && echo "  removed $OUT_TOPIC from the topics of $CONNECTOR (connector kept)"
  else
    echo "  $CONNECTOR does not list $OUT_TOPIC: connector left as it is"
  fi
else
  req "${CONNECT_AUTH:-}" -X DELETE "$CONNECT_URL/connectors/$CONNECTOR" >/dev/null || true
fi
for id in $(ksql 'SHOW QUERIES;' | jq -r --argjson mine "$SINKS_JSON" '.[0].queries[]? | select(any(.sinks[]?; . as $k | $mine | index($k))) | .id'); do
  echo "  terminating $id"; ksql "TERMINATE $id;" >/dev/null
done
sleep 3
for s in $STREAMS $SAMPLE_STREAM; do
  ksql "DROP STREAM IF EXISTS $s DELETE TOPIC;" >/dev/null || true
done
ksql "DROP STREAM IF EXISTS $RAW_STREAM;" >/dev/null || true   # keeps the OTel source topic
# Topics left without a stream (the DLQ, made by Connect, or a pipeline topic the broker auto-created when the sink
# subscribed first): give each a throw-away stream so ksqlDB can delete it.
LEFTOVER="otel-logs-resource$SFX otel-logs-scope$SFX otel-logs-error-records$SFX $OUT_TOPIC"
[ -z "$SHARED_CONNECTOR" ] && LEFTOVER="$LEFTOVER $DLQ_TOPIC"
topics=$(ksql 'SHOW TOPICS;')
for t in $LEFTOVER; do
  echo "$topics" | jq -e --arg t "$t" '.[0].topics[]? | select(.name == $t)' >/dev/null || continue
  tmp="otel_logs_leftover_drop$SFX"
  ksql "CREATE STREAM IF NOT EXISTS $tmp (v VARCHAR) WITH (KAFKA_TOPIC = '$t', VALUE_FORMAT = 'KAFKA');" >/dev/null || true
  ksql "DROP STREAM IF EXISTS $tmp DELETE TOPIC;" >/dev/null || true
  echo "  deleted topic $t"
done
# Per-service indices, one by one: Elasticsearch refuses wildcard deletes by default (action.destructive_requires_name).
SVC_INDICES=$(req "${ES_AUTH:-}" "$ES_URL/_cat/indices/$SERVICE_INDEX_PREFIX*?format=json&h=index&expand_wildcards=all" 2>/dev/null \
  | jq -r 'if type == "array" then .[].index else empty end' 2>/dev/null || true)
if [ -n "${KIBANA_URL:-}" ]; then
  TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
  . ./lib/kibana.sh
  kibana_login || echo "  Kibana data views are kept: delete them in Kibana (Stack Management > Data Views)."
  for id in "$INDEX" $SVC_INDICES; do   # the data view ids kibana-data-views.sh gives them
    code=$(kreq -o /dev/null -w '%{http_code}' -X DELETE "$KBASE/api/data_views/data_view/$id" || true)
    case "$code" in 2*) echo "  deleted Kibana data view $id" ;; 404) ;; *) echo "  could not delete Kibana data view $id (HTTP $code)" ;; esac
  done
fi
for i in $SVC_INDICES; do
  req "${ES_AUTH:-}" -X DELETE "$ES_URL/$i" >/dev/null && echo "  deleted index $i" || true
done
req "${ES_AUTH:-}" -X DELETE "$ES_URL/$INDEX" >/dev/null || true
req "${ES_AUTH:-}" -X DELETE "$ES_URL/_index_template/$INDEX" >/dev/null || true
req "${ES_AUTH:-}" -X DELETE "$ES_URL/_index_template/$SERVICE_TEMPLATE" >/dev/null || true
req "${ES_AUTH:-}" -X DELETE "$ES_URL/_component_template/$MAPPINGS_TEMPLATE" >/dev/null || true
req "${ES_AUTH:-}" -X DELETE "$ES_URL/_ingest/pipeline/$PIPELINE" >/dev/null || true
echo "Reset done for suffix '$SFX'. Run ./setup.sh to start again."
