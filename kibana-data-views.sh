#!/usr/bin/env bash
# Creates the Kibana data views for the OTel error logs: one for all services ($INDEX + $INDEX-*) and one per service index
# ($INDEX-<service>). Only missing ones are created; existing ones (also ones you edited) are left as they are. Safe to rerun.
# A new service gets its index with its first document, and its data view the next time this runs.
# Needs: bash, curl, jq. Kibana logins: see lib/kibana.sh (KIBANA_AUTH, and KIBANA_PROXY_AUTH for a password-protected proxy).
#
#   ./kibana-data-views.sh [--env NAME]                  once (setup.sh runs it at the end)
#   ./kibana-data-views.sh [--env NAME] --watch [SEC]    keep going, every SEC seconds (default 60)
#   cron, every 5 minutes:  */5 * * * * cd /path/to/otel-error-logs && ./kibana-data-views.sh --env local >> out/kibana-data-views.log 2>&1
set -euo pipefail
cd "$(dirname "$0")"
. ./lib/env.sh
. ./lib/names.sh
WATCH=0; EVERY=60
case "${1:-}" in
  "") ;;
  --watch) WATCH=1; EVERY="${2:-60}"; case "$EVERY" in ''|*[!0-9]*) echo "--watch takes a number of seconds" >&2; exit 2 ;; esac ;;
  *) echo "usage: $0 [--env local|dev|staging] [--watch [SECONDS]]" >&2; exit 2 ;;
esac
: "${KIBANA_URL:?set KIBANA_URL in $ENV_FILE (e.g. https://kibana.example.com, port 5601 by default)}"
: "${ES_URL:?set ES_URL in $ENV_FILE}"
LABEL="${ENV_NAME:-${SFX#_}}"; LABEL="${LABEL:-default}"   # shown in the data view names, e.g. "OTel errors (local): payment-api"
TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
. ./lib/kibana.sh
req() { local auth="$1"; shift; if [ -n "$auth" ]; then curl -sS -m 20 -u "$auth" "$@"; else curl -sS -m 20 "$@"; fi; }

# ensure ID PATTERN NAME  -> creates the data view unless one with this id exists. 0 = there now, 1 = failed.
ensure() {
  local id="$1" pattern="$2" name="$3" code
  code=$(kreq -o "$TMP/out" -w '%{http_code}' "$KBASE/api/data_views/data_view/$id") || code=000
  case "$code" in
    200) return 0 ;;
    404) ;;
    401) echo "  Kibana refused the login (HTTP 401). Set KIBANA_AUTH='user:password' in $ENV_FILE (empty = ES_AUTH)." >&2
         echo "  If the browser asks for a password before Kibana's own login page, put that one in KIBANA_PROXY_AUTH." >&2; return 1 ;;
    403) echo "  This Kibana login may not manage data views (HTTP 403): it needs the Data View Management privilege." >&2; return 1 ;;
    *)   echo "  FAILED: GET $KBASE/api/data_views/data_view/$id -> HTTP $code $(head -c 300 "$TMP/out" 2>/dev/null)" >&2; return 1 ;;
  esac
  jq -n --arg id "$id" --arg t "$pattern" --arg n "$name" \
    '{data_view: {id: $id, title: $t, name: $n, timeFieldName: "@timestamp"}}' > "$TMP/dv.json"
  code=$(kreq -o "$TMP/out" -w '%{http_code}' -X POST -H 'Content-Type: application/json' \
    --data @"$TMP/dv.json" "$KBASE/api/data_views/data_view") || code=000
  case "$code" in 2*) echo "  created data view '$name' ($pattern)"; return 0 ;; esac
  echo "  FAILED to create data view '$name': HTTP $code $(head -c 300 "$TMP/out" 2>/dev/null)" >&2; return 1
}

sync() {
  local fails=0 idx svc n
  kibana_login || return 1   # each round, so a --watch run outlives an expired session
  # The id of the all-services view is the base index name: no per-service index can have that name.
  ensure "$INDEX" "$INDEX,$SERVICE_INDEX_PREFIX*" "OTel errors ($LABEL): all services" || return 1
  # One bucket per service index, with the service_name as written by the app (the index name is lower case).
  jq -n '{size: 0, aggs: {idx: {terms: {field: "_index", size: 1000}, aggs: {svc: {terms: {field: "service_name", size: 1}}}}}}' > "$TMP/q.json"
  req "${ES_AUTH:-}" -H 'Content-Type: application/json' --data @"$TMP/q.json" \
    "$ES_URL/$SERVICE_INDEX_PREFIX*/_search?ignore_unavailable=true&allow_no_indices=true" > "$TMP/idx.json" || true
  # With no service index yet, Elasticsearch answers with hits but without aggregations: that is 0 indices, not an error.
  jq -e '.hits' "$TMP/idx.json" >/dev/null 2>&1 \
    || { echo "  could not list the service indices: $(head -c 300 "$TMP/idx.json")" >&2; return 1; }
  while IFS=$'\t' read -r idx svc; do
    [ -n "$idx" ] || continue
    ensure "$idx" "$idx" "OTel errors ($LABEL): ${svc:-${idx#"$SERVICE_INDEX_PREFIX"}}" || fails=$((fails + 1))
  done < <(jq -r '(.aggregations.idx.buckets // [])[] | [.key, (.svc.buckets[0].key // "")] | @tsv' "$TMP/idx.json")
  n=$(jq '.aggregations.idx.buckets // [] | length' "$TMP/idx.json")
  if [ "$n" = 0 ]; then echo "  no service index yet: each one is created with its service's first ERROR/FATAL document"
  else echo "  $n service index(es); Kibana: $KBASE"; fi
  [ "$fails" = 0 ]
}

if [ "$WATCH" = 0 ]; then sync; exit; fi
echo "checking for new services every ${EVERY}s (Ctrl-C to stop)"
while :; do sync || true; sleep "$EVERY"; done
