#!/usr/bin/env bash
# The Elasticsearch sink connector config, built from one environment's settings. One place for it:
#   setup.sh sources this file and sends sink_config to Connect;
#   run on its own, it writes that config to a file, for review or to apply by hand:
#
#   ./sink-config.sh --env NAME            writes out/sink.NAME.json   ({"name": ..., "config": {...}}, the POST /connectors shape)
#   ./sink-config.sh --env NAME --masked   writes out/sink.NAME.masked.json: the same with passwords as "***" (safe to share; not usable as it is)
#
# Apply a file by hand (creates or updates the connector):
#   jq .config out/sink.dev.json | curl -u "$CONNECT_AUTH" -X PUT -H 'Content-Type: application/json' --data @- "$CONNECT_URL/connectors/$(jq -r .name out/sink.dev.json)/config"
# The unmasked files hold the Elasticsearch password: they are written with mode 600 and .gitignore excludes them.

# sink_prepare  -> defaults for the values the config needs (after env.sh). Sets PARTITIONS, REPLICAS, ES_SINK_URL, ES_SINK_TRUSTSTORE.
sink_prepare() {
  PARTITIONS="${PARTITIONS:-3}"; REPLICAS="${REPLICAS:-1}"; ES_SINK_URL="${ES_SINK_URL:-$ES_URL}"
  # A truststore only matters for https. Over http the SSL settings do nothing useful, and with Elasticsearch sink 16.x on
  # Connect 7.7 or older they even break the connector (NoClassDefFoundError: org/apache/kafka/common/network/ConnectionMode).
  case "$ES_SINK_URL" in http://*) if [ -n "${ES_SINK_TRUSTSTORE:-}" ]; then
    echo "NOTE: ES_SINK_URL is http://, so ES_SINK_TRUSTSTORE is ignored (it is only used for https)." >&2; ES_SINK_TRUSTSTORE=""; fi ;; esac
}

# sink_config  -> the connector config map on stdout (after env.sh, names.sh and sink_prepare)
# key.ignore=true: document id = topic+partition+offset, so a replay of the same topic overwrites instead of duplicating.
# ES_SINK_TRUSTSTORE set = connect over SSL with that truststore (a path on the Connect workers, e.g. for a self-signed ES cert).
sink_config() {
  jq -n --arg topic "$OUT_TOPIC" --arg dlq "$DLQ_TOPIC" --arg url "$ES_SINK_URL" --arg user "$ES_SINK_USER" --arg pass "$ES_SINK_PASSWORD" \
    --arg rf "$REPLICAS" --arg tasks "$PARTITIONS" \
    --arg ts "${ES_SINK_TRUSTSTORE:-}" --arg tspass "${ES_SINK_TRUSTSTORE_PASSWORD:-}" --arg tstype "${ES_SINK_TRUSTSTORE_TYPE:-JKS}" \
    --arg mode "$SPLIT_MODE" --arg et "$EXTRACT_TOPIC_CLASS" '{
    "connector.class": "io.confluent.connect.elasticsearch.ElasticsearchSinkConnector",
    "tasks.max": $tasks,
    "topics": $topic,
    "connection.url": $url,
    "connection.username": $user,
    "connection.password": $pass,
    "key.ignore": "true",
    "schema.ignore": "true",
    "key.converter": "org.apache.kafka.connect.storage.StringConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
    "errors.tolerance": "all",
    "errors.log.enable": "true",
    "behavior.on.malformed.documents": "warn",
    "errors.deadletterqueue.topic.name": $dlq,
    "errors.deadletterqueue.topic.replication.factor": $rf,
    "errors.deadletterqueue.context.headers.enable": "true"
  } + (if $ts == "" then {} else {
    "elastic.security.protocol": "SSL",
    "elastic.https.ssl.truststore.location": $ts,
    "elastic.https.ssl.truststore.password": $tspass,
    "elastic.https.ssl.truststore.type": $tstype
  } end) + (if $mode != "connect" then {} else {
    # SPLIT_BY_SERVICE=connect: 1. the record topic becomes its es_index value, and the sink names the index after the topic;
    # a record without es_index keeps its topic, so it lands in the base index, whose pipeline still routes it.
    # 2. es_index is dropped, so the documents look the same as with the pipeline.
    "transforms": "byService,dropIndexField",
    "transforms.byService.type": $et,
    "transforms.byService.field": "es_index",
    "transforms.byService.skip.missing.or.null": "true",
    "transforms.dropIndexField.type": "org.apache.kafka.connect.transforms.ReplaceField$Value",
    "transforms.dropIndexField.exclude": "es_index",
    # Required with a topic-renaming transform: the default asynchronous offset tracking stops every task with
    # "Connector does not support topic mutating SMTs". Synchronous flushes allow them, at some cost in throughput.
    "flush.synchronously": "true"
  } end)'
}

# Run on its own: write out/sink.<env>.json.
if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  set -euo pipefail
  cd "$(dirname "$0")"
  . ./lib/env.sh
  MASK=0
  case "${1:-}" in "") ;; --masked) MASK=1 ;; *) echo "usage: $0 [--env local|dev|staging] [--masked]" >&2; exit 2 ;; esac
  : "${ES_URL:?set ES_URL in $ENV_FILE}" "${ES_SINK_USER:?set ES_SINK_USER in $ENV_FILE}" "${ES_SINK_PASSWORD:?set ES_SINK_PASSWORD in $ENV_FILE}"
  . ./lib/names.sh
  [ -n "$SHARED_CONNECTOR" ] && echo "NOTE: EXISTING_CONNECTOR='$SHARED_CONNECTOR' is set, so setup.sh does not use this config: it only adds the topic to that connector." >&2
  sink_prepare
  OUT="out/sink.${ENV_NAME:-default}.json"; [ "$MASK" = 1 ] && OUT="out/sink.${ENV_NAME:-default}.masked.json"
  umask 077; mkdir -p out
  sink_config | jq --arg name "$CONNECTOR" --argjson mask "$MASK" \
    '{name: $name, config: (if $mask == 1 then with_entries(if (.key | test("password"; "i")) then .value = "***" else . end) else . end)}' > "$OUT"
  echo "written: $OUT (connector $CONNECTOR, split by service: $SPLIT_MODE$( [ "$MASK" = 1 ] && echo ', passwords masked' || echo ', contains the password: do not share or commit'))"
fi
