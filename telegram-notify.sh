#!/usr/bin/env bash
# Sends the ERROR/FATAL documents of the pipeline (topic otel-logs-error + NAME_SUFFIX) to a Telegram chat.
#   ./telegram-notify.sh [--env NAME]            run until stopped (Ctrl-C). Reads new documents only on its first start,
#                                                after that it continues where it stopped (consumer group telegram-notify<suffix>).
#   ./telegram-notify.sh [--env NAME] test       send one test message, to check TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID
#   ./telegram-notify.sh [--env NAME] chat-id    list the chats that wrote to the bot recently, to find TELEGRAM_CHAT_ID
# Documents that arrive within TELEGRAM_BATCH_SECONDS go into one message (at most TELEGRAM_MAX_PER_MESSAGE shown,
# the rest counted), so an incident does not run into Telegram's limit of about 20 messages a minute per group.
# Needs docker (runs the Kafka console consumer), curl and jq. Use your own consumer instead of docker, e.g.:
#   CONSUMER_CMD='kafka-console-consumer --bootstrap-server broker:9092 --topic otel-logs-error_dev --group telegram-notify_dev' ./telegram-notify.sh
set -euo pipefail
cd "$(dirname "$0")"
. ./env.sh
. ./names.sh
: "${TELEGRAM_BOT_TOKEN:?set TELEGRAM_BOT_TOKEN in $ENV_FILE (from @BotFather)}"
MODE="${1:-run}"
MIN="${TELEGRAM_MIN_SEVERITY:-ERROR}"; ENVS="${TELEGRAM_ENVIRONMENTS:-}"
BATCH="${TELEGRAM_BATCH_SECONDS:-10}"; MAX="${TELEGRAM_MAX_PER_MESSAGE:-5}"
case "$MIN" in ERROR|FATAL) ;; *) echo "TELEGRAM_MIN_SEVERITY must be ERROR or FATAL (got '$MIN')" >&2; exit 2 ;; esac
API="${TELEGRAM_API_URL:-https://api.telegram.org}/bot$TELEGRAM_BOT_TOKEN"
GROUP="telegram-notify$SFX"
TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT

# tg METHOD [json-file]  -> HTTP code on stdout, body in $TMP/resp.
# The URL goes to curl through stdin (-K -), so the bot token never shows up in the process list or in an error message.
tg() {
  local data=(); [ -n "${2:-}" ] && data=(-H 'Content-Type: application/json' --data @"$2")
  printf 'url = "%s/%s"\n' "$API" "$1" | curl -sS -m 30 -K - -o "$TMP/resp" -w '%{http_code}' ${data[@]+"${data[@]}"} 2>/dev/null || echo 000
}
# send TEXT  -> one message; waits when Telegram says "too many requests", gives up after 3 other failures
send() {
  jq -cn --arg c "${TELEGRAM_CHAT_ID:?set TELEGRAM_CHAT_ID in $ENV_FILE (./telegram-notify.sh chat-id finds it)}" \
        --arg th "${TELEGRAM_THREAD_ID:-}" --arg t "$1" \
    '{chat_id: $c, text: $t, parse_mode: "HTML", disable_web_page_preview: true}
     + (if $th == "" then {} else {message_thread_id: ($th | tonumber)} end)' > "$TMP/msg.json"
  local fails=0 code
  while :; do
    code=$(tg sendMessage "$TMP/msg.json")
    case "$code" in
      200) return 0 ;;
      429) sleep "$(jq -r '.parameters.retry_after // 5' "$TMP/resp" 2>/dev/null || echo 5)" ;;
      *) fails=$((fails + 1))
         echo "  Telegram refused the message: HTTP $code $(jq -r '.description // empty' "$TMP/resp" 2>/dev/null)" >&2
         [ "$code" = 401 ] && echo "  HTTP 401 = wrong TELEGRAM_BOT_TOKEN." >&2
         [ "$code" = 400 ] && return 1   # wrong chat id or bad text: retrying does not help
         [ $fails -ge 3 ] && return 1; sleep 5 ;;
    esac
  done
}

case "$MODE" in
  test)
    send "✅ Test from the OTel error pipeline (environment <b>${ENV_NAME:-default}</b>). Error logs from <code>$OUT_TOPIC</code> will arrive here."
    echo "Test message sent to chat $TELEGRAM_CHAT_ID."; exit 0 ;;
  chat-id)
    code=$(tg getUpdates)
    [ "$code" = 200 ] || { echo "getUpdates failed: HTTP $code $(jq -r '.description // empty' "$TMP/resp")" >&2; exit 1; }
    out=$(jq -r '[.result[] | (.message // .channel_post // .my_chat_member // .edited_message) | .chat? // empty]
                 | unique_by(.id)[] | "  \(.id)\t\(.type)\t\(.title // .username // .first_name // "")"' "$TMP/resp")
    if [ -n "$out" ]; then echo "Chats that wrote to the bot (put the id in TELEGRAM_CHAT_ID):"; echo "$out"
    else echo "No chats yet. Send the bot a message (or add it to the group and post there), then run this again."; fi
    exit 0 ;;
  run) ;;
  *) echo "usage: $0 [--env NAME] [run|test|chat-id]" >&2; exit 2 ;;
esac
: "${TELEGRAM_CHAT_ID:?set TELEGRAM_CHAT_ID in $ENV_FILE (./telegram-notify.sh chat-id finds it)}"

# One document (one JSON line) -> one HTML block, or nothing if it is filtered out.
# Attribute keys have underscores instead of dots (see ksql/otel-logs.sql): exception.type is attributes.exception_type.
cat > "$TMP/fmt.jq" <<'JQ'
def esc: tostring | gsub("&"; "&amp;") | gsub("<"; "&lt;") | gsub(">"; "&gt;");
def cut($n): tostring | if length > $n then .[0:$n] + "…" else . end;
. as $d
| ($envs | split(",") | map(gsub("^\\s+|\\s+$"; "")) | map(select(. != ""))) as $want
| select($min != "FATAL" or $d.severity == "FATAL")
| select(($want | length) == 0 or (($d.environment // "") as $e | any($want[]; . == $e)))
| ($d.attributes // {}) as $a
| (if $d.severity == "FATAL" then "🟥" else "🟧" end)
  + " <b>" + ($d.severity // "ERROR" | esc) + "</b> · <b>" + ($d.service_name // "unknown service" | esc) + "</b>"
  + (if $d.environment then " · " + ($d.environment | esc) else "" end)
  + "\n<code>" + (if $d["@timestamp"] then ($d["@timestamp"] / 1000 | floor | todate) else "no time" end) + "</code>"
  + (if $d.host_name then " · " + ($d.host_name | esc) else "" end)
  + "\n" + ($d.message // "(no message)" | cut(400) | esc)
  + (if $a.exception_type or $a.exception_message
     then "\n<i>" + ($a.exception_type // "exception" | cut(120) | esc) + "</i>: " + ($a.exception_message // "" | cut(300) | esc)
     else "" end)
  + (if ($d.trace_id // "") != "" then "\ntrace <code>" + ($d.trace_id | esc) + "</code>" else "" end)
JQ

if [ -z "${CONSUMER_CMD:-}" ]; then
  : "${BOOTSTRAP:?set BOOTSTRAP in $ENV_FILE}"
  # Same client settings as load-data.sh (TLS, SASL login). The file and any file it names must be inside this folder.
  KCFG="${KAFKA_CLIENT_CONFIG:-client.properties}"
  CFG=""; [ -f "$KCFG" ] && CFG="--consumer.config /work/$KCFG"
  CONSUMER_CMD="docker run --rm -i ${DOCKER_ARGS:-} -v $PWD:/work confluentinc/cp-kafka:7.6.0 kafka-console-consumer --bootstrap-server $BOOTSTRAP $CFG --topic $OUT_TOPIC --group $GROUP"
fi
echo "Forwarding $OUT_TOPIC to Telegram chat $TELEGRAM_CHAT_ID (severity >= $MIN${ENVS:+, environments $ENVS}, one message per ${BATCH}s at most). Ctrl-C stops."

blocks=(); count=0; fatal=0; start=0
flush() {
  [ "$count" -gt 0 ] || return 0
  local text="" shown=0 i
  [ "$count" -gt 1 ] && text="<b>$count new error logs</b>"$'\n\n'
  for ((i = 0; i < ${#blocks[@]}; i++)); do
    [ $(( ${#text} + ${#blocks[i]} )) -gt 3800 ] && break   # Telegram's limit is 4096 characters
    text+="${blocks[i]}"$'\n\n'; shown=$((shown + 1))
  done
  [ "$count" -gt "$shown" ] && text+="… and $((count - shown)) more ($fatal FATAL in total). All of them are in the index <code>$INDEX</code>."
  if send "$text"; then echo "$(date '+%H:%M:%S') sent $count log(s)"; else echo "$(date '+%H:%M:%S') could not send $count log(s)" >&2; fi
  blocks=(); count=0; fatal=0
}

# The consumer's end is marked by a line of its own: bash 3.2 (macOS) returns the same code for a read timeout and for end of input.
EOF_MARK="__telegram_notify_eof_$$__"
{ eval "$CONSUMER_CMD" || true; echo "$EOF_MARK"; } | while :; do
  if IFS= read -r -t 1 line; then
    [ "$line" = "$EOF_MARK" ] && { flush; echo "The consumer stopped." >&2; exit 1; }
    [ -n "$line" ] || continue
    block=$(printf '%s\n' "$line" | jq -r --arg min "$MIN" --arg envs "$ENVS" -f "$TMP/fmt.jq" 2>/dev/null) \
      || { echo "skipped a message that is not JSON: $(printf '%s' "$line" | head -c 100)" >&2; continue; }
    [ -n "$block" ] || continue
    [ "$count" = 0 ] && start=$SECONDS
    [ "${#blocks[@]}" -lt "$MAX" ] && blocks+=("$block")
    count=$((count + 1)); case "$block" in 🟥*) fatal=$((fatal + 1)) ;; esac
  fi
  [ "$count" -gt 0 ] && [ $((SECONDS - start)) -ge "$BATCH" ] && flush
  true
done
