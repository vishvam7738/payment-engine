#!/usr/bin/env bash
# Kills the worker in the middle of 20 payments, then starts a new one and
# compares our books with the bank's. Needs: make up, make migrate
set -euo pipefail
cd "$(dirname "$0")/.."

export ADDR=127.0.0.1:8086 BANK_ADDR=127.0.0.1:50062 METRICS_ADDR=127.0.0.1:0 TASK_QUEUE="crash-demo-$(date +%s)"
url="http://$ADDR"
logs=$(mktemp -d)

post() { curl -sS --fail-with-body -X POST "$url$1" -H "Idempotency-Key: ${3:-none}" -d "$2"; }
field() { sed -E "s/.*\"$1\":([0-9]+).*/\1/"; }
sql() { docker compose exec -T postgres psql -U payment payment_engine -At -F ' ' -c "$1"; }
statuses() { sql "SELECT count(*), status FROM payments WHERE customer_id = $customer GROUP BY status ORDER BY status" | sed 's/^/  /'; }

go build -o bin/ ./cmd/api ./cmd/worker ./cmd/bank
trap 'kill $(jobs -p) 2>/dev/null; wait 2>/dev/null' EXIT

./bin/bank -addr "$BANK_ADDR" -max-delay 1500ms -refuse 0.1 -lost-reply 0.1 -decline 0.2 2>"$logs/bank" &
./bin/api 2>"$logs/api" &
./bin/worker 2>"$logs/worker" &
worker=$!
for _ in $(seq 50); do curl -sf -o /dev/null "$url/healthz" && break; sleep 0.1; done
until grep -q 'worker started' "$logs/worker"; do sleep 0.1; done

customer=$(post /v1/accounts '{"name":"Asha","opening_balance":1000000}' | field id)
merchant=$(post /v1/accounts '{"name":"Book shop"}' | field id)
echo "Sending 20 payments of 10000 paise to a slow, unreliable bank..."
for i in $(seq 20); do
  post /v1/payments "{\"customer_id\":$customer,\"merchant_id\":$merchant,\"amount\":10000,\"description\":\"Book $i\"}" "$TASK_QUEUE-$i" >/dev/null
done

sleep 0.3
echo "Killing the worker (kill -9)"
kill -9 "$worker"
wait "$worker" 2>/dev/null || true
sleep 2
statuses
echo "  $(sql "SELECT count(*) FROM payments p JOIN bank.transfers b ON b.reference = 'payment-' || p.id WHERE p.customer_id = $customer AND p.status = 'pending'") of the pending ones were already decided by the bank, and nobody heard the answer"

echo "Starting a new worker"
./bin/worker 2>>"$logs/worker" &
for _ in $(seq 60); do
  [ "$(sql "SELECT count(*) FROM payments WHERE customer_id = $customer AND status = 'pending'")" = 0 ] && break
  sleep 1
done
statuses

echo "Checking the books against the bank"
sql "
  SELECT '  bank approved ' || count(*) FILTER (WHERE b.approved) || ', we paid out ' || count(*) FILTER (WHERE p.status = 'succeeded')
  FROM payments p JOIN bank.transfers b ON b.reference = 'payment-' || p.id WHERE p.customer_id = $customer
  UNION ALL
  SELECT '  customer ' || c.balance || ' + merchant ' || m.balance || ' = ' || c.balance + m.balance || ' paise (started with 1000000)'
  FROM accounts c, accounts m WHERE c.id = $customer AND m.id = $merchant"
