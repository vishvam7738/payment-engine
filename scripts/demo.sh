#!/usr/bin/env bash
# Sends one payment 50 times at once and shows that it is charged once.
# Needs the API running: make start
set -euo pipefail

url="${API_URL:-http://127.0.0.1:8085}"
key="demo-$(date +%s)-$$"

post() { curl -sS --fail-with-body -X POST -H 'Content-Type: application/json' "$url$1" -d "$2"; }
field() { sed -E "s/.*\"$1\":([0-9]+).*/\1/"; }
balance() { curl -sS --fail-with-body "$url/v1/accounts/$1" | field balance; }

customer=$(post /v1/accounts '{"name":"Asha","opening_balance":100000}' | field id)
merchant=$(post /v1/accounts '{"name":"Book shop"}' | field id)
echo "Before: customer has $(balance "$customer") paise, merchant has $(balance "$merchant")"

echo "Sending the same payment of 49900 paise 50 times at once..."
body="{\"customer_id\":$customer,\"merchant_id\":$merchant,\"amount\":49900,\"description\":\"One book\"}"
export url key body
seq 50 | xargs -P 25 -I{} sh -c \
  'curl -sS -o /dev/null -w "%{http_code} replayed=%header{idempotent-replayed}\n" -X POST "$url/v1/payments" -H "Idempotency-Key: $key" -d "$body"' \
  | sort | uniq -c

echo "Held:   customer has $(balance "$customer") paise, merchant has $(balance "$merchant")"
echo "Waiting for the bank..."
for _ in $(seq 60); do
  # Asking again with the same key is safe, and shows the latest status.
  payment=$(curl -sS -X POST "$url/v1/payments" -H "Idempotency-Key: $key" -d "$body")
  [[ $payment == *'"status":"pending"'* ]] || break
  sleep 0.5
done
echo "$payment"
echo "After:  customer has $(balance "$customer") paise, merchant has $(balance "$merchant")"
