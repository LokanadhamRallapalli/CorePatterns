#!/usr/bin/env bash
# usage: scripts/load.sh [orders] [parallelism]. Rough check only; use k6 or similar for real numbers.
set -euo pipefail
N=${1:-1000}; P=${2:-20}; export GW=${GATEWAY:-http://localhost:8080} RUN="load-$(date +%s)"
start=$(date +%s)
seq "$N" | xargs -P "$P" -I{} sh -c 'curl -s -o /dev/null -w "%{http_code}\n" -X POST "$GW/api/orders" -H "Idempotency-Key: $RUN-{}" -H "Content-Type: application/json" -d "{\"customerId\":\"11111111-1111-1111-1111-111111111111\",\"lines\":[{\"sku\":\"SKU-002\",\"quantity\":1,\"unitPrice\":5}]}"' | sort | uniq -c
echo "elapsed: $(( $(date +%s) - start ))s"
