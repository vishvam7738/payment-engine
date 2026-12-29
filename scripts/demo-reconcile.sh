#!/usr/bin/env bash
# Plants five mistakes in the books, shows that reconciliation finds exactly
# those, repairs them and checks again.
. "$(dirname "$0")/lib.sh"
start_engine -refuse 0 # an incomplete bank statement would only slow the demo down

customer=$(send POST /v1/accounts '{"name":"Asha","opening_balance":1000000}' | field id)
merchant=$(send POST /v1/accounts '{"name":"Book shop"}' | field id)
echo "Making 10 payments..."
for i in $(seq 10); do
  send POST /v1/payments "{\"customer_id\":$customer,\"merchant_id\":$merchant,\"amount\":10000,\"description\":\"Book $i\"}" "book-$i" >/dev/null
done
wait_until_finished
./bin/reconcile

read -r a b c <<<"$(sql "SELECT string_agg(id::text, ' ' ORDER BY id) FROM (SELECT id FROM payments WHERE status = 'succeeded' ORDER BY id LIMIT 3) p")"
echo
echo "Planting five mistakes..."
sql "BEGIN;
  UPDATE bank.transfers SET created_at = created_at - interval '10 years' WHERE reference = 'payment-$a'; -- off the statement
  UPDATE bank.transfers SET approved = FALSE WHERE reference = 'payment-$b';
  UPDATE bank.transfers SET amount = 12000 WHERE reference = 'payment-$c';
  INSERT INTO bank.transfers (reference, amount, approved) VALUES ('unknown-1', 50000, TRUE);
  UPDATE accounts SET balance = balance + 1 WHERE id = $merchant;
  COMMIT"
./bin/reconcile || true

echo
echo "Repairing them..."
sql "BEGIN;
  UPDATE bank.transfers SET created_at = created_at + interval '10 years' WHERE reference = 'payment-$a';
  UPDATE bank.transfers SET approved = TRUE WHERE reference = 'payment-$b';
  UPDATE bank.transfers SET amount = 10000 WHERE reference = 'payment-$c';
  DELETE FROM bank.transfers WHERE reference = 'unknown-1';
  UPDATE accounts SET balance = balance - 1 WHERE id = $merchant;
  COMMIT"
./bin/reconcile
