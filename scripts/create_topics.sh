#!/usr/bin/env bash
set -e
# nom:partitions:rétention_ms
topics=("cdr-events:6:604800000" "billing-events:3:604800000" "network-alerts:3:2592000000")
for t in "${topics[@]}"; do
  IFS=: read -r name partitions retention <<< "$t"
  docker exec kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor 1 \
    --config "retention.ms=$retention"
done
docker exec kafka kafka-topics --bootstrap-server kafka:29092 --describe
