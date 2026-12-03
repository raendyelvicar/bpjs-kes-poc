#!/usr/bin/env bash
# Sends the ERROR/FATAL documents of the pipeline (topic otel-logs-error + NAME_SUFFIX) to a Telegram chat.
#   ./telegram-notify.sh [--env NAME]            run until stopped (Ctrl-C). Reads new documents only on its first start,
#                                                after that it continues where it stopped (consumer group telegram-notify<suffix>).
#   ./telegram-notify.sh [--env NAME] test       send one test message, to check TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID
#   ./telegram-notify.sh [--env NAME] chat-id    list the chats that wrote to the bot recently, to find TELEGRAM_CHAT_ID
#   ./telegram-notify.sh [--env NAME] verify     check the sent log against the topic: every sent message is rebuilt from the
#                                                exact records (partition/offset) it came from and compared with what was sent
#                                                and with the text Telegram says it delivered
# Every sent message is appended to the sent log (TELEGRAM_SENT_LOG, default out/telegram-sent.<env>.jsonl): the text, Telegram's
# message id and delivered text, and the partition/offset of each document in it. TELEGRAM_MAX_MESSAGES=N stops after N messages
# (0 = never). For a one-to-one test: TELEGRAM_BATCH_SECONDS=0 sends each document as its own message.
# Documents that arrive within TELEGRAM_BATCH_SECONDS go into one message (at most TELEGRAM_MAX_PER_MESSAGE shown,
# the rest counted), so an incident does not run into Telegram's limit of about 20 messages a minute per group.
# Needs docker (runs the Kafka console consumer), curl and jq. Use your own consumer instead of docker, e.g.:
#   CONSUMER_CMD='kafka-console-consumer --bootstrap-server broker:9092 --topic otel-logs-error_dev --group telegram-notify_dev' ./telegram-notify.sh
set -euo pipefail
cd "$(dirname "$0")"
. ./lib/env.sh
. ./lib/names.sh
: "${TELEGRAM_BOT_TOKEN:?set TELEGRAM_BOT_TOKEN in $ENV_FILE (from @BotFather)}"
MODE="${1:-run}"
MIN="${TELEGRAM_MIN_SEVERITY:-ERROR}"; ENVS="${TELEGRAM_ENVIRONMENTS:-}"
BATCH="${TELEGRAM_BATCH_SECONDS:-10}"; MAX="${TELEGRAM_MAX_PER_MESSAGE:-5}"
case "$MIN" in ERROR|FATAL) ;; *) echo "TELEGRAM_MIN_SEVERITY must be ERROR or FATAL (got '$MIN')" >&2; exit 2 ;; esac
LIMIT="${TELEGRAM_MAX_MESSAGES:-0}"; SENT_LOG="${TELEGRAM_SENT_LOG:-out/telegram-sent.${ENV_NAME:-default}.jsonl}"; mkdir -p "$(dirname "$SENT_LOG")"
case "$LIMIT$BATCH" in *[!0-9]*) echo "TELEGRAM_MAX_MESSAGES and TELEGRAM_BATCH_SECONDS must be whole numbers" >&2; exit 2 ;; esac
API="${TELEGRAM_API_URL:-https://api.telegram.org}/bot$TELEGRAM_BOT_TOKEN"
GROUP="telegram-notify$SFX"
# The consumer container gets a name of its own, so it can be removed when this script ends: when the script stops, the
# docker client exits, but the container would keep running (and stay in the consumer group, reading for nobody).
CNAME="telegram-notify${SFX}-$$"
TMP="$(mktemp -d)"
trap 'docker rm -f "$CNAME" >/dev/null 2>&1 || true; rm -rf "$TMP"' EXIT
trap 'exit 143' TERM INT HUP   # so that the EXIT trap also runs on pkill / Ctrl-C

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
  run|verify) ;;
  *) echo "usage: $0 [--env NAME] [run|test|chat-id|verify]" >&2; exit 2 ;;
esac
: "${TELEGRAM_CHAT_ID:?set TELEGRAM_CHAT_ID in $ENV_FILE (./telegram-notify.sh chat-id finds it)}"
if [ "$MODE" = run ] && [ "${TELEGRAM_SENDER:-script}" = connector ]; then
  echo "TELEGRAM_SENDER=connector in $ENV_FILE: the Kafka Connect connector sends the alerts (./telegram-connector.sh)." >&2
  echo "Not starting, so that no error is sent twice. Set TELEGRAM_SENDER=script to use this script instead." >&2; exit 1
fi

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

# compose COUNT FATAL BLOCK...  -> the message text for COUNT documents (the blocks are the first MAX of them)
compose() {
  local count="$1" fatal="$2" text="" shown=0 b; shift 2
  [ "$count" -gt 1 ] && text="<b>$count new error logs</b>"$'\n\n'
  for b in "$@"; do
    [ $(( ${#text} + ${#b} )) -gt 3800 ] && break   # Telegram's limit is 4096 characters
    text+="$b"$'\n\n'; shown=$((shown + 1))
  done
  [ "$count" -gt "$shown" ] && text+="… and $((count - shown)) more ($fatal FATAL in total). All of them are in the index <code>$INDEX</code>."
  printf '%s' "$text"
}
render() { jq -r --arg min "$MIN" --arg envs "$ENVS" -f "$TMP/fmt.jq"; }

# Kafka client settings, as in load-data.sh (TLS, SASL login). The file and any file it names must be inside this folder.
KCFG="${KAFKA_CLIENT_CONFIG:-client.properties}"
CFG=""; [ -f "$KCFG" ] && CFG="--consumer.config /work/$KCFG"
KAFKA_RUN="docker run --rm -i ${DOCKER_ARGS:-} -v $PWD:/work confluentinc/cp-kafka:7.6.0"

if [ "$MODE" = verify ]; then
  [ -s "$SENT_LOG" ] || { echo "No sent log $SENT_LOG yet." >&2; exit 1; }
  : "${BOOTSTRAP:?set BOOTSTRAP in $ENV_FILE}"
  # Read each partition's records once, from the lowest to the highest offset in the log.
  jq -r '.refs[]' "$SENT_LOG" | awk -F: '{ if (!($1 in lo) || $2 < lo[$1]) lo[$1] = $2; if ($2 > hi[$1]) hi[$1] = $2 }
    END { for (p in lo) print p, lo[p], hi[p] }' > "$TMP/ranges"
  : > "$TMP/records.jsonl"
  while read -r p lo hi; do
    echo "reading $OUT_TOPIC partition $p, offsets $lo..$hi"
    eval "$KAFKA_RUN kafka-console-consumer --bootstrap-server $BOOTSTRAP $CFG --topic $OUT_TOPIC --partition $p --offset $lo \
      --max-messages $((hi - lo + 1)) --timeout-ms 30000 --property print.partition=true --property print.offset=true" 2>/dev/null \
      | sed -nE 's/^Partition:([0-9]+)\tOffset:([0-9]+)\t(.*)$/\1:\2\t\3/p' >> "$TMP/records.jsonl"
  done < "$TMP/ranges"
  ok=0; bad=0; n=0
  while IFS= read -r entry; do
    n=$((n + 1)); blocks=(); fatal=0; missing=""
    while IFS= read -r ref; do
      rec=$(awk -F'\t' -v r="$ref" '$1 == r { sub(/^[^\t]*\t/, ""); print; exit }' "$TMP/records.jsonl")
      [ -n "$rec" ] || { missing+=" $ref"; continue; }
      b=$(printf '%s\n' "$rec" | render)
      case "$b" in 🟥*) fatal=$((fatal + 1)) ;; esac
      [ "${#blocks[@]}" -lt "$(jq -r '.max' <<<"$entry")" ] && blocks+=("$b")
    done < <(jq -r '.refs[]' <<<"$entry")
    count=$(jq -r '.refs | length' <<<"$entry")
    want=$(compose "$count" "$fatal" ${blocks[@]+"${blocks[@]}"})
    # What Telegram shows is the text without the HTML tags and entities, trimmed.
    plain() { jq -Rsr 'gsub("<[^>]+>"; "") | gsub("&lt;"; "<") | gsub("&gt;"; ">") | gsub("&amp;"; "&") | sub("\\s+$"; "")'; }
    same_sent=$([ "$want" = "$(jq -r '.text' <<<"$entry")" ] && echo yes || echo NO)
    same_tg=$([ "$(printf '%s' "$want" | plain)" = "$(jq -r '.delivered_text' <<<"$entry" | plain)" ] && echo yes || echo NO)
    line="message $n (telegram id $(jq -r '.message_id' <<<"$entry"), $count document(s): $(jq -r '.refs | join(", ")' <<<"$entry"))"
    if [ -z "$missing" ] && [ "$same_sent" = yes ] && [ "$same_tg" = yes ]; then ok=$((ok + 1)); echo "  ✓ $line"
    else bad=$((bad + 1)); echo "  ✗ $line: rebuilt from topic = sent: $same_sent, = delivered: $same_tg${missing:+, not in topic:$missing}"; fi
  done < "$SENT_LOG"
  echo "$ok of $n message(s) match the topic exactly${bad:+$( [ "$bad" -gt 0 ] && echo ", $bad do not")}."
  [ "$bad" = 0 ]; exit
fi

if [ -z "${CONSUMER_CMD:-}" ]; then
  : "${BOOTSTRAP:?set BOOTSTRAP in $ENV_FILE}"
  # print.partition / print.offset: each line starts with "Partition:P<tab>Offset:O<tab>", so the sent log can name the records.
  CONSUMER_CMD="${KAFKA_RUN/docker run /docker run --name $CNAME } kafka-console-consumer --bootstrap-server $BOOTSTRAP $CFG --topic $OUT_TOPIC --group $GROUP --property print.partition=true --property print.offset=true"
fi
echo "Forwarding $OUT_TOPIC to Telegram chat $TELEGRAM_CHAT_ID (severity >= $MIN${ENVS:+, environments $ENVS}, one message per ${BATCH}s at most$( [ "$LIMIT" -gt 0 ] && echo ", stopping after $LIMIT message(s)")). Ctrl-C stops."

blocks=(); refs=(); count=0; fatal=0; start=0; sent=0
flush() {
  [ "$count" -gt 0 ] || return 0
  local text; text=$(compose "$count" "$fatal" "${blocks[@]}")
  if send "$text"; then
    sent=$((sent + 1)); echo "$(date '+%H:%M:%S') sent $count log(s)"
    jq -cn --arg text "$text" --arg refs "${refs[*]}" --argjson max "$MAX" --slurpfile r "$TMP/resp" \
      '{sent_at: (now | todate), message_id: $r[0].result.message_id, max: $max,
        refs: ($refs | split(" ") | map(select(. != ""))), text: $text, delivered_text: $r[0].result.text}' >> "$SENT_LOG"
  else echo "$(date '+%H:%M:%S') could not send $count log(s)" >&2; fi
  blocks=(); refs=(); count=0; fatal=0
  [ "$LIMIT" -gt 0 ] && [ "$sent" -ge "$LIMIT" ] && { echo "Sent $sent message(s): TELEGRAM_MAX_MESSAGES reached, stopping."; return 1; }
  return 0
}

# The consumer's end is marked by a line of its own: bash 3.2 (macOS) returns the same code for a read timeout and for end of input.
EOF_MARK="__telegram_notify_eof_$$__"
{ eval "$CONSUMER_CMD" || true; echo "$EOF_MARK"; } | while :; do
  if IFS= read -r -t 1 line; then
    [ "$line" = "$EOF_MARK" ] && { flush || true; echo "The consumer stopped." >&2; exit 1; }
    [ -n "$line" ] || continue
    ref="-"
    if [[ "$line" =~ ^Partition:([0-9]+)$'\t'Offset:([0-9]+)$'\t'(.*)$ ]]; then
      ref="${BASH_REMATCH[1]}:${BASH_REMATCH[2]}"; line="${BASH_REMATCH[3]}"
    fi
    block=$(printf '%s\n' "$line" | render 2>/dev/null) \
      || { echo "skipped a message that is not JSON: $(printf '%s' "$line" | head -c 100)" >&2; continue; }
    [ -n "$block" ] || continue
    [ "$count" = 0 ] && start=$SECONDS
    [ "${#blocks[@]}" -lt "$MAX" ] && blocks+=("$block")
    refs+=("$ref"); count=$((count + 1)); case "$block" in 🟥*) fatal=$((fatal + 1)) ;; esac
  fi
  if [ "$count" -gt 0 ] && [ $((SECONDS - start)) -ge "$BATCH" ]; then flush || exit 0; fi
  true
done
