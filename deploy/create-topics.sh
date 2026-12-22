#!/bin/bash
set -euo pipefail
create() { /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic "$1" --partitions "$2" --replication-factor 1; }
for t in orders.events inventory.events payments.events inventory.commands payments.commands; do
  create "$t" 12
  create "$t.dlq" 1
done
