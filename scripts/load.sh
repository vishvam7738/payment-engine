#!/usr/bin/env bash
# Sends many payments to the running engine, waits until all of them are finished
# and checks the books. load/payments.js lists the options.
set -euo pipefail
cd "$(dirname "$0")/.."

sql() { docker compose exec -T postgres psql -U payment payment_engine -qAt -c "$1"; }

if [ -z "$(docker compose ps -q --status running worker)" ]; then
  echo "The worker is not running. Run: make start" >&2
  exit 1
fi
waiting=$(sql "SELECT count(*) FROM payments WHERE status = 'pending'")
if [ "$waiting" -gt 100 ]; then
  echo "$waiting older payments are still waiting, which would spoil the result. Try again later." >&2
  exit 1
fi
last=$(sql "SELECT coalesce(max(id), 0) FROM payments")

echo "Sending payments..."
docker compose --progress quiet run --rm k6

pending() { sql "SELECT count(*) FROM payments WHERE id > $last AND status = 'pending'"; }
while [ "$(pending)" -gt 0 ]; do sleep 1; done

# The speed counts only what was finished while payments were still coming in.
# If it is lower than the accepted speed, the engine could not keep up.
sql "
  WITH p AS (
    SELECT finished_at, finished_at - created_at AS took, max(created_at) OVER () AS last, min(created_at) OVER () AS first
    FROM payments WHERE id > $last
  )
  SELECT format(E'Finished   %s payments, %s a second\n           half within %s s, 99%% within %s s',
    count(*), round(count(*) FILTER (WHERE finished_at <= last) / extract(epoch FROM max(last) - min(first))),
    round(extract(epoch FROM percentile_cont(0.5) WITHIN GROUP (ORDER BY took))::numeric, 1),
    round(extract(epoch FROM percentile_cont(0.99) WITHIN GROUP (ORDER BY took))::numeric, 1))
  FROM p"
docker compose exec -T worker reconcile
