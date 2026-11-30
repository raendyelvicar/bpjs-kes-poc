# Kibana requests, for kibana-data-views.sh and reset.sh. Sourced after env.sh and names.sh.
# Two setups work:
#   Kibana reached directly:   KIBANA_AUTH (empty = ES_AUTH) is sent as HTTP Basic on every request.
#   Kibana behind a proxy with its own password (e.g. Caddy basic_auth): KIBANA_PROXY_AUTH is sent as HTTP Basic for the
#   proxy, and KIBANA_AUTH (empty = ES_AUTH) logs in to Kibana itself, which answers with a session cookie.
#   (One request has only one Authorization header, so the two logins cannot both go in as HTTP Basic.)
# Call kibana_login once, then kreq CURL-ARGS... for each request. Needs $TMP.
KBASE="${KIBANA_URL%/}${KIBANA_SPACE:+/s/$KIBANA_SPACE}"     # KIBANA_SPACE empty = the Default space
KAUTH="${KIBANA_AUTH:-${ES_AUTH:-}}"
KJAR=""

kreq() {
  local a=(-sS -m 20 -H 'kbn-xsrf: true' -H 'x-elastic-internal-origin: Kibana')
  if [ -n "${KIBANA_PROXY_AUTH:-}" ]; then a+=(-u "$KIBANA_PROXY_AUTH"); elif [ -n "$KAUTH" ]; then a+=(-u "$KAUTH"); fi
  [ -n "$KJAR" ] && a+=(-b "$KJAR")
  curl "${a[@]}" "$@"
}

# 0 = ready, 1 = login refused (with the reason on stderr)
kibana_login() {
  [ -n "${KIBANA_PROXY_AUTH:-}" ] || return 0
  [ -n "$KAUTH" ] || { echo "  KIBANA_PROXY_AUTH is set, so Kibana needs its own login too: set KIBANA_AUTH or ES_AUTH." >&2; return 1; }
  local code ctype
  KJAR="$TMP/kibana.cookies"; : > "$KJAR"
  jq -n --arg u "${KAUTH%%:*}" --arg p "${KAUTH#*:}" \
    '{providerType: "basic", providerName: "basic", currentURL: "/", params: {username: $u, password: $p}}' > "$TMP/klogin.json"
  code=$(kreq -c "$KJAR" -o "$TMP/klogin.out" -w '%{http_code} %{content_type}' -X POST -H 'Content-Type: application/json' \
    --data @"$TMP/klogin.json" "${KIBANA_URL%/}/internal/security/login") || code=000
  ctype="${code#* }"; code="${code%% *}"
  case "$code" in
    2*) return 0 ;;
    401|403)
      # The proxy answers without a JSON body; Kibana answers with JSON.
      case "$ctype" in
        *json*) echo "  Kibana refused the login '${KAUTH%%:*}' (HTTP $code): KIBANA_AUTH (empty = ES_AUTH) must be an Elasticsearch user." >&2 ;;
        *)      echo "  The proxy in front of Kibana refused KIBANA_PROXY_AUTH (HTTP $code): use the login the browser asks for." >&2 ;;
      esac ;;
    *) echo "  Kibana login failed: HTTP $code $(head -c 300 "$TMP/klogin.out" 2>/dev/null)" >&2 ;;
  esac
  return 1
}
