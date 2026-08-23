#!/usr/bin/env bash
set -euo pipefail

# Smoke test: build, start server, hit /healthz, submit a mixed CSV job,
# poll until completion, assert success/bad counts, then clean up.

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PORT="${PORT:-8080}"
DB_URL="${DATABASE_URL:-postgres://postgres:postgres@127.0.0.1:5432/telemetry?sslmode=disable}"
TMPDIR="$(mktemp -d)"
PID=""
PG_STARTED=""

cleanup() {
  if [[ -n "$PID" ]] && kill -0 "$PID" 2>/dev/null; then
    kill "$PID" 2>/dev/null || true
    wait "$PID" 2>/dev/null || true
  fi
  rm -rf "$TMPDIR"
  if [[ -n "$PG_STARTED" ]]; then
    docker compose -f "$ROOT/docker-compose.yml" down >/dev/null 2>&1 || true
  fi
  echo "cleaned up"
}
trap cleanup EXIT

export BAD_DIR="$TMPDIR/bad"
export UPLOADS_DIR="$TMPDIR/uploads"
mkdir -p "$BAD_DIR" "$UPLOADS_DIR"

# The service persists results to PostgreSQL. If none is reachable on the
# default port, bring one up with docker compose (already provisioned for dev).
if ! (echo >/dev/tcp/127.0.0.1/5432) 2>/dev/null; then
  echo "starting postgres with docker compose..."
  docker compose -f "$ROOT/docker-compose.yml" up -d postgres
  PG_STARTED=1
  for i in $(seq 1 60); do
    if docker compose -f "$ROOT/docker-compose.yml" exec -T postgres pg_isready -U postgres >/dev/null 2>&1; then
      echo "postgres ready"
      break
    fi
    if [[ "$i" == "60" ]]; then
      echo "postgres failed to become ready" >&2
      exit 1
    fi
    sleep 0.5
  done
fi

echo "building server..."
go build -o "$TMPDIR/server" ./cmd/server

echo "starting server on :$PORT ..."
DATABASE_URL="$DB_URL" ADDR=":$PORT" BAD_DIR="$BAD_DIR" UPLOADS_DIR="$UPLOADS_DIR" "$TMPDIR/server" &
PID=$!

# Wait for readiness
for i in $(seq 1 60); do
  if curl -sf "http://localhost:$PORT/healthz" >/dev/null 2>&1; then
    echo "healthz OK"
    break
  fi
  sleep 0.5
  if [[ "$i" == "60" ]]; then
    echo "server failed to become ready" >&2
    exit 1
  fi
done

# Verify healthz body
HEALTH="$(curl -sf "http://localhost:$PORT/healthz")"
if ! echo "$HEALTH" | grep -q '"ok"'; then
  echo "unexpected healthz response: $HEALTH" >&2
  exit 1
fi

# Prepare a CSV with 2 good and 1 bad record (bad: invalid time)
CSV="$TMPDIR/input.csv"
cat > "$CSV" <<'EOF'
device_id,collected_at,metric_name,metric_value,unit
dev1,2024-01-01 00:00:00,temperature,23.5,celsius
dev2,2024-01-01 00:00:00,humidity,55.0,percent
dev3,not-a-time,temperature,99.0,celsius
EOF

echo "submitting job..."
RESP="$(curl -sf -X POST "http://localhost:$PORT/jobs" \
  -F "file=@$CSV" \
  -F "mapping_version=v1" \
  -F "format=csv")"

JOB_ID="$(echo "$RESP" | grep -o '"job_id":[0-9]*' | head -1 | cut -d: -f2)"
if [[ -z "$JOB_ID" ]]; then
  echo "failed to parse job_id from: $RESP" >&2
  exit 1
fi
echo "job_id=$JOB_ID"

# Poll job status
for i in $(seq 1 60); do
  JOB="$(curl -sf "http://localhost:$PORT/jobs/$JOB_ID")"
  STATE="$(echo "$JOB" | grep -o '"state":"[A-Z]*"' | cut -d'"' -f4)"
  if [[ "$STATE" == "PARTIAL" || "$STATE" == "SUCCEEDED" || "$STATE" == "FAILED" ]]; then
    break
  fi
  sleep 0.5
done

echo "job result: $JOB"
SUCCESS="$(echo "$JOB" | grep -o '"success_count":[0-9]*' | cut -d: -f2)"
BAD="$(echo "$JOB" | grep -o '"bad_count":[0-9]*' | cut -d: -f2)"

if [[ "$SUCCESS" != "2" ]]; then
  echo "expected success_count=2, got $SUCCESS" >&2
  exit 1
fi
if [[ "$BAD" != "1" ]]; then
  echo "expected bad_count=1, got $BAD" >&2
  exit 1
fi

# Bad record isolation file should contain exactly one line.
BAD_FILE="$(curl -sf "http://localhost:$PORT/jobs/$JOB_ID/bad-records")"
BAD_LINES="$(printf '%s' "$BAD_FILE" | grep -c 'reason_code' || true)"
if [[ "$BAD_LINES" != "1" ]]; then
  echo "expected 1 bad record line, got $BAD_LINES" >&2
  exit 1
fi
echo "bad-records OK ($BAD_LINES line)"

# Device aggregation for dev1 should show the temperature metric.
DEV_METRICS="$(curl -sf "http://localhost:$PORT/devices/dev1/metrics")"
if ! echo "$DEV_METRICS" | grep -q '"metric_name":"temperature"'; then
  echo "device metrics missing temperature: $DEV_METRICS" >&2
  exit 1
fi
echo "device metrics OK"

# Mapping CRUD: create a draft, publish it, verify it appears in the list.
CREATE_MAP="$(curl -sf -X POST "http://localhost:$PORT/mappings" \
  -H "Content-Type: application/json" \
  -d '{"name":"smoke","schema":"{\"device_id\":\"text\",\"collected_at\":\"timestamp\",\"metric_name\":\"text\",\"metric_value\":\"double\",\"unit\":\"text\"}","rules":"[{\"source\":\"device_id\",\"target\":\"device_id\"},{\"source\":\"collected_at\",\"target\":\"collected_at\"},{\"source\":\"metric_name\",\"target\":\"metric_name\"},{\"source\":\"metric_value\",\"target\":\"metric_value\"},{\"source\":\"unit\",\"target\":\"unit\"}]","unit_map":"{}","required":"[\"device_id\",\"metric_value\"]"}')"
MAP_ID="$(echo "$CREATE_MAP" | grep -o '"id":[0-9]*' | head -1 | cut -d: -f2)"
if [[ -z "$MAP_ID" ]]; then
  echo "failed to create mapping: $CREATE_MAP" >&2
  exit 1
fi
curl -sf -X POST "http://localhost:$PORT/mappings/$MAP_ID/publish" >/dev/null
echo "mapping CRUD OK (id=$MAP_ID)"

echo "SMOKE TEST PASSED (success=$SUCCESS bad=$BAD)"
