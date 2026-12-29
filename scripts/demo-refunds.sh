#!/usr/bin/env bash
# Refunds one payment 20 times at once, then shows a shop that was offline
# receiving every signed message. Needs the API running: make run
set -euo pipefail
cd "$(dirname "$0")/.."

url="${API_URL:-http://127.0.0.1:8085}"
shop="127.0.0.1:8087"
key="demo-$(date +%s)-$$"

send() { curl -sS --fail-with-body -X "$1" "$url$2" -H "Idempotency-Key: ${4:-none}" -d "$3"; }
field() { sed -E "s/.*\"$1\":\"?([^\",}]+).*/\1/"; }
get() { curl -sS --fail-with-body "$url$1"; }

go build -o bin/ ./cmd/shop
messages=$(mktemp)
trap 'kill $(jobs -p) 2>/dev/null; wait 2>/dev/null; rm -f "$messages"' EXIT

customer=$(send POST /v1/accounts '{"name":"Asha","opening_balance":1000000}' | field id)
merchant=$(send POST /v1/accounts '{"name":"Book shop"}' | field id)
secret=$(send PUT "/v1/accounts/$merchant/webhook" "{\"url\":\"http://$shop/webhooks\"}" | field secret)

echo "Paying 49900 paise..."
status=failed
for try in $(seq 10); do # the bank says no to one payment in ten
  payment=$(send POST /v1/payments "{\"customer_id\":$customer,\"merchant_id\":$merchant,\"amount\":49900,\"description\":\"Books\"}" "$key-pay-$try" | field id)
  for _ in $(seq 120); do
    status=$(get "/v1/payments/$payment" | field status)
    [ "$status" = pending ] || break
    sleep 0.25
  done
  [ "$status" = failed ] || break
done
[ "$status" = succeeded ] || { echo "the payment is still $status" >&2; exit 1; }

echo "Sending 20 different refunds of 10000 paise at once..."
export url key payment
seq 20 | xargs -P 20 -I{} sh -c \
  'curl -sS -o /dev/null -w "%{http_code}\n" -X POST "$url/v1/payments/$payment/refunds" -H "Idempotency-Key: $key-refund-{}" -d "{\"amount\":10000}"' \
  | sort | uniq -c | sed 's/202/202 allowed/; s/409/409 refused, more than was paid/'

echo "The shop was offline all this time. Starting it..."
WEBHOOK_SECRET=$secret ./bin/shop -addr "$shop" >"$messages" &
for _ in $(seq 120); do # one message for the payment and one for each refund
  [ "$(($(grep -c '^payment.succeeded' "$messages" || true) + $(grep -c '^refund' "$messages" || true)))" -ge 21 ] && break
  sleep 0.5
done
echo "It received these messages, all correctly signed:"
awk '/^(payment|refund)/ { $2 = ""; count[$0]++ } END { for (line in count) print "  " count[line] " x " line }' "$messages" | sort -k3

echo "Sending it a fake message..."
curl -sS -o /dev/null -w "  the shop answered %{http_code}\n" "http://$shop/webhooks" \
  -H 'Webhook-Id: evt_1' -H "Webhook-Timestamp: $(date +%s)" -H 'Webhook-Signature: v1,ZmFrZQ==' \
  -d '{"type":"payment.succeeded","data":{"id":1,"amount":999999}}'

echo "Payment $payment: $(get "/v1/payments/$payment" | field refunded_amount) of 49900 paise refunded"
