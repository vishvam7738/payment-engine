#!/usr/bin/env bash
# Plants five mistakes in the books, shows that reconciliation finds exactly
# those, repairs them and checks again. Needs the API running: make run
set -euo pipefail
cd "$(dirname "$0")/.."

url="${API_URL:-http://127.0.0.1:8085}"
key="demo-$(date +%s)-$$"

post() { curl -sS --fail-with-body -X POST "$url$1" -H "Idempotency-Key: ${3:-none}" -d "$2"; }
field() { sed -E "s/.*\"$1\":\"?([^\",}]+).*/\1/"; }
sql() { docker compose exec -T postgres psql -U payment payment_engine -qAt -v ON_ERROR_STOP=1 -c "$1"; }

go build -o bin/ ./cmd/reconcile
customer=$(post /v1/accounts '{"name":"Asha","opening_balance":1000000}' | field id)
merchant=$(post /v1/accounts '{"name":"Book shop"}' | field id)
echo "Making 10 payments..."
for i in $(seq 10); do
  post /v1/payments "{\"customer_id\":$customer,\"merchant_id\":$merchant,\"amount\":10000,\"description\":\"Book $i\"}" "$key-$i" >/dev/null
done
for _ in $(seq 120); do
  [ "$(sql "SELECT count(*) FROM payments WHERE customer_id = $customer AND status = 'pending'")" = 0 ] && break
  sleep 0.5
done
./bin/reconcile || { echo "the books must be clean before the demo" >&2; exit 1; }

read -r a b c <<<"$(sql "SELECT string_agg(id::text, ' ' ORDER BY id) FROM (SELECT id FROM payments WHERE customer_id = $customer AND status = 'succeeded' ORDER BY id LIMIT 3) p")"
repair() {
  trap - EXIT
  sql "BEGIN;
    UPDATE bank.transfers SET created_at = created_at + interval '10 years' WHERE reference = 'payment-$a';
    UPDATE bank.transfers SET approved = TRUE WHERE reference = 'payment-$b';
    UPDATE bank.transfers SET amount = 10000 WHERE reference = 'payment-$c';
    DELETE FROM bank.transfers WHERE reference = '$key';
    UPDATE accounts SET balance = balance - 1 WHERE id = $merchant;
    COMMIT"
}

echo
echo "Planting five mistakes..."
trap repair EXIT
sql "BEGIN;
  UPDATE bank.transfers SET created_at = created_at - interval '10 years' WHERE reference = 'payment-$a'; -- off the statement
  UPDATE bank.transfers SET approved = FALSE WHERE reference = 'payment-$b';
  UPDATE bank.transfers SET amount = 12000 WHERE reference = 'payment-$c';
  INSERT INTO bank.transfers (reference, amount, approved) VALUES ('$key', 50000, TRUE);
  UPDATE accounts SET balance = balance + 1 WHERE id = $merchant;
  COMMIT"
./bin/reconcile || true

echo
echo "Repairing them..."
repair
./bin/reconcile
