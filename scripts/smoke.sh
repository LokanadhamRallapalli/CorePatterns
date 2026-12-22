#!/usr/bin/env bash
# Places an order, proves the idempotent replay, waits for the saga, then reads through GraphQL.
set -euo pipefail
GW=${GATEWAY:-http://localhost:8080}
KEY="smoke-$(date +%s)-$RANDOM"
BODY='{"customerId":"11111111-1111-1111-1111-111111111111","lines":[{"sku":"SKU-001","quantity":2,"unitPrice":9.99}]}'
place() { curl -fsS -X POST "$GW/api/orders" -H "Idempotency-Key: $KEY" -H 'Content-Type: application/json' -d "$BODY"; }
field() { sed -E "s/.*\"$1\":\"([^\"]+)\".*/\1/"; }

id=$(place | field id); again=$(place | field id)
[ "$id" = "$again" ] || { echo "FAIL: replay created a second order"; exit 1; }
echo "order $id (replay returned the same order)"

for _ in $(seq 1 60); do
  status=$(curl -fsS "$GW/api/orders/$id" | field status); echo "status: $status"
  case $status in Completed|Cancelled) break;; esac
  sleep 0.5
done
case $status in Completed|Cancelled) ;; *) echo "FAIL: saga did not finish"; exit 1;; esac
sleep 1
curl -fsS "$GW/graphql" -H 'Content-Type: application/json' \
  -d "{\"query\":\"{ order(id: \\\"$id\\\") { id status total cancelReason lines { sku quantity } } }\"}"; echo
