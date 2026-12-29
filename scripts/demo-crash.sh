#!/usr/bin/env bash
# Kills the worker in the middle of 20 payments, then starts a new one and
# compares our books with the bank's. With RECORD=file.json, it also saves when
# everything happened.
. "$(dirname "$0")/lib.sh"
start_engine -max-delay 1500ms -refuse 0.1 -lost-reply 0.1 -decline 0.2

statuses() { sql "SELECT count(*), status FROM payments GROUP BY status ORDER BY status" | sed 's/^/  /'; }

customer=$(send POST /v1/accounts '{"name":"Asha","opening_balance":1000000}' | field id)
merchant=$(send POST /v1/accounts '{"name":"Book shop"}' | field id)
echo "Sending 20 payments of 10000 paise to a slow, unreliable bank..."
for i in $(seq 20); do
  send POST /v1/payments "{\"customer_id\":$customer,\"merchant_id\":$merchant,\"amount\":10000,\"description\":\"Book $i\"}" "book-$i" >/dev/null
done

sleep 0.3
echo "Killing the worker (kill -9)"
killed=$(sql "SELECT now()")
kill -9 "$worker"
wait "$worker" 2>/dev/null || true
sleep 2
statuses
echo "  $(sql "SELECT count(*) FROM payments p JOIN bank.transfers b ON b.reference = 'payment-' || p.id WHERE p.status = 'pending'") of the pending ones were already decided by the bank, and nobody heard the answer"

echo "Starting a new worker"
restarted=$(sql "SELECT now()")
start_worker
wait_until_finished
statuses

echo "Checking the books against the bank"
sql "
  SELECT '  bank approved ' || count(*) FILTER (WHERE b.approved) || ', we paid out ' || count(*) FILTER (WHERE p.status = 'succeeded')
  FROM payments p JOIN bank.transfers b ON b.reference = 'payment-' || p.id
  UNION ALL
  SELECT '  customer ' || c.balance || ' + merchant ' || m.balance || ' = ' || c.balance + m.balance || ' paise (started with 1000000)'
  FROM accounts c, accounts m WHERE c.id = $customer AND m.id = $merchant"
./bin/reconcile

[ -z "${RECORD:-}" ] || sql "
  WITH start AS (SELECT min(created_at) AS t FROM payments)
  SELECT jsonb_pretty(jsonb_build_object(
    'recorded_at', (SELECT t FROM start),
    'killed_ms', round(extract(epoch FROM '$killed'::timestamptz - (SELECT t FROM start)) * 1000),
    'restarted_ms', round(extract(epoch FROM '$restarted'::timestamptz - (SELECT t FROM start)) * 1000),
    'payments', jsonb_agg(jsonb_build_object(
      'id', p.id, 'status', p.status,
      'created_ms', round(extract(epoch FROM p.created_at - t) * 1000),
      'bank_decided_ms', round(extract(epoch FROM b.created_at - t) * 1000),
      'finished_ms', round(extract(epoch FROM p.finished_at - t) * 1000)) ORDER BY p.id)))
  FROM start, payments p JOIN bank.transfers b ON b.reference = 'payment-' || p.id" >"$RECORD"
