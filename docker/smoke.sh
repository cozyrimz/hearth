#!/bin/sh
# Infra check against a running Hearthbeat. Used by `docker compose --profile smoke`.
set -eu
data="${HEARTH_DATA:-/data}"
base="${HEARTH_URL:-http://hearthbeat:9471}"
token=$(cat "$data/token")

curl -fsS "$base/api/v1/health" >/dev/null

code=$(curl -sS -o /dev/null -w '%{http_code}' "$base/api/v1/summary")
if [ "$code" != "401" ]; then
  echo "summary without a token returned $code, expected 401" >&2
  exit 1
fi

curl -fsS -H "Authorization: Bearer $token" "$base/api/v1/summary" >/dev/null

code=$(curl -sS -o /dev/null -w '%{http_code}' \
  -H "Authorization: Bearer $token" \
  -H "Content-Type: application/json" \
  -H "Sec-Fetch-Site: cross-site" \
  -d '{"host":"smoke","service":"smoke","level":"info","message":"blocked"}' \
  "$base/api/v1/ingest")
if [ "$code" != "403" ]; then
  echo "cross-site ingest returned $code, expected 403" >&2
  exit 1
fi

echo smoke-ok
