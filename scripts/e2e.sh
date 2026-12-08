#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8080}"
CONSUMER_URL="${CONSUMER_URL:-http://localhost:9092}"
API_KEY="${API_KEY:-dev-key}"

# The scenario runs against an already healthy compose stack. These bounds
# keep the happy path fast while allowing brief Kafka consumer rebalancing.
HEALTH_ATTEMPTS=10
STATS_ATTEMPTS=20
POLL_INTERVAL=0.5

if ! command -v curl >/dev/null 2>&1; then
  printf '[FAIL] curl is required but was not found in PATH\n' >&2
  exit 1
fi
if ! command -v jq >/dev/null 2>&1; then
  printf '[FAIL] jq is required but was not found in PATH\n' >&2
  printf '       install it with: macOS: brew install jq; Debian/Ubuntu: sudo apt-get install -y jq\n' >&2
  exit 1
fi

if ! TMP_DIR=$(mktemp -d "${TMPDIR:-/tmp}/shortlink-e2e.XXXXXX"); then
  printf '[FAIL] cannot create a temporary directory\n' >&2
  exit 1
fi
trap 'rm -rf "$TMP_DIR"' EXIT

start_seconds=$SECONDS

ok() {
  printf '[ok] %s\n' "$*"
}

print_body() {
  local file=$1
  local label=${2:-response body}
  if [ -s "$file" ]; then
    printf '%s:\n' "$label" >&2
    cat "$file" >&2
    printf '\n' >&2
  fi
}

# http_get URL BODY_FILE [HEADERS_FILE] [MAX_TIME]
# Sets HTTP_STATUS and CURL_ERROR; never lets curl abort the script silently.
http_get() {
  local url=$1
  local body_file=$2
  local headers_file=${3:-}
  local max_time=${4:-5}
  local err_file="$TMP_DIR/curl.err"
  local status

  if [ -n "$headers_file" ]; then
    if ! status=$(curl -sS --max-time "$max_time" -D "$headers_file" -o "$body_file" \
      -w '%{http_code}' "$url" 2>"$err_file"); then
      HTTP_STATUS=000
      CURL_ERROR=$(cat "$err_file" 2>/dev/null || true)
      return 1
    fi
  else
    if ! status=$(curl -sS --max-time "$max_time" -o "$body_file" \
      -w '%{http_code}' "$url" 2>"$err_file"); then
      HTTP_STATUS=000
      CURL_ERROR=$(cat "$err_file" 2>/dev/null || true)
      return 1
    fi
  fi

  HTTP_STATUS=$status
  CURL_ERROR=""
  return 0
}

http_post_link() {
  local url=$1
  local body_file=$2
  local payload=$3
  local err_file="$TMP_DIR/curl.err"
  local status

  if ! status=$(curl -sS --max-time 10 -X POST "$url" \
    -H "X-API-Key: $API_KEY" \
    -H 'Content-Type: application/json' \
    -d "$payload" \
    -o "$body_file" -w '%{http_code}' 2>"$err_file"); then
    HTTP_STATUS=000
    CURL_ERROR=$(cat "$err_file" 2>/dev/null || true)
    return 1
  fi

  HTTP_STATUS=$status
  CURL_ERROR=""
  return 0
}

http_get_stats() {
  local url=$1
  local body_file=$2
  local err_file="$TMP_DIR/curl.err"
  local status

  if ! status=$(curl -sS --max-time 2 -H "X-API-Key: $API_KEY" \
    -o "$body_file" -w '%{http_code}' "$url" 2>"$err_file"); then
    HTTP_STATUS=000
    CURL_ERROR=$(cat "$err_file" 2>/dev/null || true)
    return 1
  fi

  HTTP_STATUS=$status
  CURL_ERROR=""
  return 0
}

# wait_for_url URL NAME
# 10 attempts x 0.5s = at most 5s for healthz/readyz.
wait_for_url() {
  local url=$1
  local name=$2
  local body_file="$TMP_DIR/wait.body"
  local i=1
  local last_status=""
  local last_error=""

  while [ "$i" -le "$HEALTH_ATTEMPTS" ]; do
    if http_get "$url" "$body_file" "" 2; then
      if [ "$HTTP_STATUS" = "200" ]; then
        ok "$name is available"
        return 0
      fi
      last_status=$HTTP_STATUS
      last_error=""
    else
      last_status=000
      last_error=$CURL_ERROR
    fi
    sleep "$POLL_INTERVAL"
    i=$((i + 1))
  done

  if [ -n "$last_error" ]; then
    printf '[FAIL] %s is not available after 5s: %s\n' "$name" "$last_error" >&2
  else
    printf '[FAIL] %s is not available after 5s (last HTTP status: %s)\n' "$name" "$last_status" >&2
  fi
  print_body "$body_file" "last response body"
  exit 1
}

wait_for_url "$BASE_URL/healthz" "api /healthz"
wait_for_url "$BASE_URL/readyz" "api /readyz"

target_url="https://example.com/ci-e2e-$$-$(date +%s)"
create_body="$TMP_DIR/create-link.json"
payload="{\"url\":\"$target_url\"}"

if ! http_post_link "$BASE_URL/api/v1/links" "$create_body" "$payload"; then
  printf '[FAIL] create link: request failed: %s\n' "$CURL_ERROR" >&2
  print_body "$create_body"
  exit 1
fi
if [ "$HTTP_STATUS" != "201" ]; then
  printf '[FAIL] create link: expected HTTP 201, got %s\n' "$HTTP_STATUS" >&2
  print_body "$create_body"
  exit 1
fi
if ! create_code=$(jq -r '.code // empty' "$create_body" 2>/dev/null); then
  printf '[FAIL] create link: response is not valid JSON\n' >&2
  print_body "$create_body"
  exit 1
fi
if ! printf '%s\n' "$create_code" | grep -Eq '^[A-Za-z0-9]{5,10}$'; then
  printf '[FAIL] create link: invalid code "%s" (HTTP %s)\n' "$create_code" "$HTTP_STATUS" >&2
  print_body "$create_body"
  exit 1
fi
ok "link created: code=$create_code"

redirect_headers="$TMP_DIR/redirect.headers"
redirect_body="$TMP_DIR/redirect.body"
if ! http_get "$BASE_URL/r/$create_code" "$redirect_body" "$redirect_headers"; then
  printf '[FAIL] redirect: request failed: %s\n' "$CURL_ERROR" >&2
  print_body "$redirect_headers" "response headers"
  print_body "$redirect_body"
  exit 1
fi
if [ "$HTTP_STATUS" != "302" ]; then
  printf '[FAIL] redirect: expected HTTP 302, got %s\n' "$HTTP_STATUS" >&2
  print_body "$redirect_headers" "response headers"
  print_body "$redirect_body"
  exit 1
fi

location=$(sed -n 's/^[Ll]ocation:[[:space:]]*//p' "$redirect_headers" | tr -d '\r' | tail -n 1 || true)
if [ "$location" != "$target_url" ]; then
  printf '[FAIL] redirect: Location mismatch\n' >&2
  printf '       expected: %s\n' "$target_url" >&2
  printf '       actual:   %s\n' "${location:-<missing>}" >&2
  print_body "$redirect_headers" "response headers"
  print_body "$redirect_body"
  exit 1
fi
ok "redirect returns 302 to $target_url"

stats_body="$TMP_DIR/stats.json"
stats_url="$BASE_URL/api/v1/links/$create_code/stats?group=hour"
stats_ok=false
last_stats_status=""
last_stats_error=""
i=1

# 20 attempts x 0.5s = at most 10s for the asynchronous click to appear.
while [ "$i" -le "$STATS_ATTEMPTS" ]; do
  if http_get_stats "$stats_url" "$stats_body"; then
    last_stats_status=$HTTP_STATUS
    last_stats_error=""
    if [ "$HTTP_STATUS" = "200" ] && jq -e '.total_clicks >= 1' "$stats_body" >/dev/null 2>&1; then
      stats_ok=true
      break
    fi
  else
    last_stats_status=000
    last_stats_error=$CURL_ERROR
  fi
  sleep "$POLL_INTERVAL"
  i=$((i + 1))
done

if [ "$stats_ok" != true ]; then
  if [ -n "$last_stats_error" ]; then
    printf '[FAIL] stats: total_clicks >= 1 not observed after 10s: %s\n' "$last_stats_error" >&2
  else
    printf '[FAIL] stats: total_clicks >= 1 not observed after 10s (last HTTP status: %s)\n' "$last_stats_status" >&2
  fi
  print_body "$stats_body" "last response body"
  exit 1
fi
ok "stats report total_clicks >= 1"

missing_code="e2e-missing-$$-$(date +%s)"
missing_body="$TMP_DIR/missing.json"
if ! http_get "$BASE_URL/r/$missing_code" "$missing_body"; then
  printf '[FAIL] missing link: request failed: %s\n' "$CURL_ERROR" >&2
  print_body "$missing_body"
  exit 1
fi
if [ "$HTTP_STATUS" != "404" ]; then
  printf '[FAIL] missing link: expected HTTP 404, got %s\n' "$HTTP_STATUS" >&2
  print_body "$missing_body"
  exit 1
fi
ok "unknown link returns 404"

consumer_health_body="$TMP_DIR/consumer-health.json"
if ! http_get "$CONSUMER_URL/healthz" "$consumer_health_body"; then
  printf '[FAIL] consumer /healthz: request failed: %s\n' "$CURL_ERROR" >&2
  print_body "$consumer_health_body"
  exit 1
fi
if [ "$HTTP_STATUS" != "200" ]; then
  printf '[FAIL] consumer /healthz: expected HTTP 200, got %s\n' "$HTTP_STATUS" >&2
  print_body "$consumer_health_body"
  exit 1
fi
ok "consumer /healthz is available"

metrics_file="$TMP_DIR/consumer-metrics.txt"
if ! http_get "$CONSUMER_URL/metrics" "$metrics_file"; then
  printf '[FAIL] consumer /metrics: request failed: %s\n' "$CURL_ERROR" >&2
  print_body "$metrics_file"
  exit 1
fi
if [ "$HTTP_STATUS" != "200" ]; then
  printf '[FAIL] consumer /metrics: expected HTTP 200, got %s\n' "$HTTP_STATUS" >&2
  print_body "$metrics_file"
  exit 1
fi
# Grep a downloaded file to avoid curl | grep -q and SIGPIPE under pipefail.
if ! grep -q '^clicks_consumed_total ' "$metrics_file"; then
  printf '[FAIL] consumer /metrics: clicks_consumed_total is missing\n' >&2
  print_body "$metrics_file"
  exit 1
fi
ok "consumer /metrics exposes clicks_consumed_total"

elapsed=$((SECONDS - start_seconds))
ok "e2e checks passed in ${elapsed}s"
printf 'e2e: PASS\n'
