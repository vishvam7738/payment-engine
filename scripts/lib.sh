# Shared by the demos. Each one gets its own copy of the engine with a new, empty
# database, so a demo never touches other data. Needs Go, and `make up` or
# `make start`.
set -euo pipefail
cd "$(dirname "$0")/.."

database=payment_engine_demo
export DATABASE_URL="postgres://payment:payment@127.0.0.1:5440/$database?sslmode=disable"
export ADDR=127.0.0.1:8086 BANK_ADDR=127.0.0.1:50062 METRICS_ADDR=127.0.0.1:0
export TASK_QUEUE="demo-$(date +%s)"
url="http://$ADDR"
logs=$(mktemp -d)

psql() { docker compose exec -T postgres psql -U payment -qAt -F ' ' -v ON_ERROR_STOP=1 "$@"; }
sql() { psql "$database" -c "$1"; }
send() { curl -sS --fail-with-body -X "$1" "$url$2" -H "Idempotency-Key: ${4:-none}" -d "$3"; }
get() { curl -sS --fail-with-body "$url$1"; }
field() { sed -E "s/.*\"$1\":\"?([^\",}]+).*/\1/"; } # reads one field from JSON

# start_engine takes the fake bank's options.
start_engine() {
  go build -o bin/ ./cmd/...
  psql payment_engine -c "DROP DATABASE IF EXISTS $database WITH (FORCE)" -c "CREATE DATABASE $database" 2>/dev/null
  ./bin/migrate 2>"$logs/migrate"
  trap 'kill $(jobs -p) 2>/dev/null; wait 2>/dev/null' EXIT
  ./bin/bank -addr "$BANK_ADDR" "$@" 2>"$logs/bank" &
  ./bin/api 2>"$logs/api" &
  start_worker
  for _ in $(seq 100); do curl -sf -o /dev/null "$url/healthz" && break; sleep 0.1; done
  for _ in $(seq 100); do grep -q 'worker started' "$logs/worker" && return; sleep 0.1; done
  echo "the engine did not start, see $logs" >&2
  exit 1
}

start_worker() {
  ./bin/worker 2>>"$logs/worker" &
  worker=$!
}

# wait_until_finished waits until no payment is pending.
wait_until_finished() {
  for _ in $(seq 120); do
    [ "$(sql "SELECT count(*) FROM payments WHERE status = 'pending'")" = 0 ] && return
    sleep 0.5
  done
}
