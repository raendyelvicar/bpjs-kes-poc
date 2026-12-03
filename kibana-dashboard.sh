#!/usr/bin/env bash
# The Kibana dashboard "OTel Error Logs Report", kept as one file in this folder and pushed to every environment.
# Needs Kibana 9 or newer (its /api/dashboards API), and bash, curl, jq. Kibana logins: see lib/kibana.sh.
#
#   ./kibana-dashboard.sh --env NAME pull   download the dashboard into kibana/otel-error-logs-report.dashboard.json
#                                           (the environment's data view becomes __DATA_VIEW__, so the file fits every environment)
#   ./kibana-dashboard.sh --env NAME diff   show what push would change on that Kibana
#   ./kibana-dashboard.sh --env NAME push   create or update the dashboard there (the current one is saved in kibana/backups/ first)
#
# Per environment (env file):
#   KIBANA_DASHBOARD_ID           dashboard id; '' = otel-logs-error-report<suffix>. Set it to keep an existing dashboard (and its links).
#   KIBANA_DASHBOARD_ENVIRONMENT  value(s) preselected in the "environment" control, e.g. 'prod' or 'dev,staging'; '' = none (all)
# Typical change: edit in the Kibana UI on one environment, pull there, review the file, push to the others.
set -euo pipefail
cd "$(dirname "$0")"
. ./lib/env.sh
. ./lib/names.sh
CMD="${1:-}"
case "$CMD" in pull|push|diff) ;; *) echo "usage: $0 --env NAME pull|diff|push" >&2; exit 2 ;; esac
: "${KIBANA_URL:?set KIBANA_URL in $ENV_FILE}"
FILE="kibana/otel-error-logs-report.dashboard.json"
DASH_ID="${KIBANA_DASHBOARD_ID:-otel-logs-error-report$SFX}"
DATA_VIEW="$INDEX"   # the "all services" data view kibana-data-views.sh creates has the base index name as its id
H='elastic-api-version: 2023-10-31'
TMP="$(mktemp -d)"; trap 'rm -rf "$TMP"' EXIT
. ./lib/kibana.sh
kibana_login

v=$(kreq "${KIBANA_URL%/}/api/status" | jq -r '.version.number // empty')
[ -n "$v" ] || { echo "Could not read the Kibana version from $KIBANA_URL." >&2; exit 1; }
if [ "${v%%.*}" -lt 9 ]; then
  echo "Kibana $v has no dashboards API (it came with Kibana 9), and Kibana cannot import a dashboard from a newer version." >&2
  echo "On this environment, build the dashboard in the Kibana UI (see README), or upgrade Kibana." >&2; exit 1
fi

# remote -> $TMP/remote.json (the dashboard's data), returns 1 when it does not exist
remote() {
  local code; code=$(kreq -o "$TMP/get.json" -w '%{http_code}' -H "$H" "$KBASE/api/dashboards/$DASH_ID") || code=000
  case "$code" in
    200) jq '.data' "$TMP/get.json" > "$TMP/remote.json" ;;
    404) return 1 ;;
    *) echo "  GET dashboard $DASH_ID -> HTTP $code $(head -c 300 "$TMP/get.json")" >&2; exit 1 ;;
  esac
}
# Env-specific values <-> placeholders. Data view references are ref_id / data_view_id; the environment control is the
# pinned options list on the field "environment".
to_template() {
  jq --arg dv "$DATA_VIEW" 'walk(if type == "object" then
      (if .ref_id == $dv then .ref_id = "__DATA_VIEW__" else . end)
    | (if .data_view_id == $dv then .data_view_id = "__DATA_VIEW__" else . end) else . end)
    | (.pinned_panels[]? | select(.config.field_name == "environment") | .config.selected_options) = []' "$1"
}
from_template() {
  jq --arg dv "$DATA_VIEW" --arg envs "${KIBANA_DASHBOARD_ENVIRONMENT:-}" 'walk(if type == "object" then
      (if .ref_id == "__DATA_VIEW__" then .ref_id = $dv else . end)
    | (if .data_view_id == "__DATA_VIEW__" then .data_view_id = $dv else . end) else . end)
    | (.pinned_panels[]? | select(.config.field_name == "environment") | .config.selected_options)
        = ($envs | split(",") | map(gsub("^\\s+|\\s+$"; "")) | map(select(. != "")))' "$1"
}
url() { echo "${KIBANA_URL%/}${KIBANA_SPACE:+/s/$KIBANA_SPACE}/app/dashboards#/view/$DASH_ID"; }

case "$CMD" in
pull)
  remote || { echo "No dashboard $DASH_ID on $KIBANA_URL (set KIBANA_DASHBOARD_ID in $ENV_FILE, or push first)." >&2; exit 1; }
  mkdir -p kibana; to_template "$TMP/remote.json" > "$TMP/new.json"
  # References to another data view would not fit other environments: say so instead of writing them silently.
  other=$(jq -r '[.. | objects | (.ref_id?, .data_view_id?) | strings | select(. != "__DATA_VIEW__")] | unique | join(", ")' "$TMP/new.json")
  [ -n "$other" ] && echo "  NOTE: panels also use data view(s) $other. Those ids are kept as they are, so they must exist in every environment."
  if [ -f "$FILE" ] && diff -q <(jq -S . "$FILE") <(jq -S . "$TMP/new.json") >/dev/null; then
    echo "  $FILE is already up to date"
  else
    mv "$TMP/new.json" "$FILE"; echo "  written: $FILE (from $DASH_ID on $KIBANA_URL)"
  fi
  ;;
diff|push)
  [ -f "$FILE" ] || { echo "No $FILE yet: run '$0 --env <one that has the dashboard> pull' first." >&2; exit 1; }
  from_template "$FILE" > "$TMP/want.json"
  # The panels need the "all services" data view.
  dvc=$(kreq -o /dev/null -w '%{http_code}' "$KBASE/api/data_views/data_view/$DATA_VIEW") || dvc=000
  [ "$dvc" = 200 ] || { echo "  The data view $DATA_VIEW does not exist on $KIBANA_URL (HTTP $dvc): run ./kibana-data-views.sh${ENV_NAME:+ --env $ENV_NAME} first." >&2; exit 1; }
  if remote; then
    if diff -q <(jq -S . "$TMP/remote.json") <(jq -S . "$TMP/want.json") >/dev/null; then echo "  dashboard $DASH_ID is already up to date: $(url)"; exit 0; fi
    echo "  changes on $KIBANA_URL (- now, + after push):"
    diff -u <(jq -S . "$TMP/remote.json") <(jq -S . "$TMP/want.json") | tail -n +3 | grep '^[-+@]' | head -80 || true
    exists=1
  else
    echo "  dashboard $DASH_ID does not exist on $KIBANA_URL yet: push creates it"; exists=0
  fi
  [ "$CMD" = diff ] && exit 0
  if [ "$exists" = 1 ]; then
    mkdir -p kibana/backups; b="kibana/backups/$DASH_ID.${ENV_NAME:-default}.$(date +%Y%m%d-%H%M%S).json"
    cp "$TMP/remote.json" "$b"; echo "  backup of the current version: $b"
  fi
  code=$(kreq -o "$TMP/put.json" -w '%{http_code}' -X PUT -H 'Content-Type: application/json' -H "$H" \
    --data @"$TMP/want.json" "$KBASE/api/dashboards/$DASH_ID") || code=000
  case "$code" in 2*) ;; *) echo "  FAILED: PUT dashboard -> HTTP $code $(jq -r '.message // .' "$TMP/put.json" 2>/dev/null | head -c 600)" >&2; exit 1 ;; esac
  echo "  dashboard $( [ "$exists" = 1 ] && echo updated || echo created ): $(url)"
  ;;
esac
