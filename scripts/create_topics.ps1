$topics = @(
  @{ name = "cdr-events";     partitions = 6; retention = 604800000  },   # 7 jours
  @{ name = "billing-events"; partitions = 3; retention = 604800000  },
  @{ name = "network-alerts"; partitions = 3; retention = 2592000000 }    # 30 jours
)
foreach ($t in $topics) {
  docker exec kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists `
    --topic $t.name --partitions $t.partitions --replication-factor 1 `
    --config "retention.ms=$($t.retention)"
}
docker exec kafka kafka-topics --bootstrap-server kafka:29092 --describe