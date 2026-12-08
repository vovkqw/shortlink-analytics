#!/bin/sh
set -eu

ROOT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
cd "$ROOT_DIR"

BASE_URL=${BASE_URL:-http://localhost:8080}
BASE_URL=${BASE_URL%/}
: "${API_KEY:?set API_KEY in the environment or .env}"
COUNT=${SEED_COUNT:-1000}
CODES_FILE=${CODES_FILE:-$ROOT_DIR/scripts/k6/codes.txt}

case "$COUNT" in
  ''|*[!0-9]*|0)
    echo "SEED_COUNT must be a positive integer" >&2
    exit 1
    ;;
esac

TMP_BODY=$(mktemp "${TMPDIR:-/tmp}/shortlink-seed.XXXXXX")
TMP_CODES=$(mktemp "${TMPDIR:-/tmp}/shortlink-codes.XXXXXX")
trap 'rm -f "$TMP_BODY" "$TMP_CODES"' EXIT HUP INT TERM

compose() {
  docker compose --env-file .env -f deploy/docker-compose.yml "$@"
}

# Generate the exact fixture names once. Do not use a broad LIKE 'bench%':
# a user may legitimately own a code such as benchmark or bench12345.
i=1
while [ "$i" -le "$COUNT" ]; do
  printf '%s\n' "$(printf 'bench%05d' "$i")" >> "$TMP_CODES"
  i=$((i + 1))
done

codes_sql=$(sed "s/^/'/; s/$/'/" "$TMP_CODES" | paste -sd, -)
echo "removing old bench links"
compose exec -T postgres psql -U shortlink -d shortlink \
  -c "DELETE FROM links WHERE code IN ($codes_sql);" >/dev/null

cp "$TMP_CODES" "$CODES_FILE"

while IFS= read -r code; do
  status=$(curl -sS -o "$TMP_BODY" -w '%{http_code}' \
    -X POST "$BASE_URL/api/v1/links" \
    -H "X-API-Key: $API_KEY" \
    -H 'Content-Type: application/json' \
    -d "{\"url\":\"https://example.com/bench/$code\",\"custom_code\":\"$code\"}")

  if [ "$status" != "201" ]; then
    echo "seed failed for $code: HTTP $status: $(cat "$TMP_BODY")" >&2
    exit 1
  fi

  sleep 0.03
done < "$TMP_CODES"

echo "created $COUNT bench links; codes: $CODES_FILE"
