#!/usr/bin/env sh
set -eu

cd "$(dirname "$0")/.."

COMPOSE="docker compose --env-file .env -f deploy/docker-compose.yml"
KAFKA_TOPICS="/opt/kafka/bin/kafka-topics.sh"
KAFKA_CONFIGS="/opt/kafka/bin/kafka-configs.sh"

$COMPOSE exec -T kafka "$KAFKA_TOPICS" \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic link.clicks \
  --partitions 3 \
  --replication-factor 1 \
  --config retention.ms=604800000

# В Kafka 3.9 изменение конфигурации топика через kafka-topics.sh удалено;
# kafka-configs.sh делает ту же операцию идемпотентно.
$COMPOSE exec -T kafka "$KAFKA_CONFIGS" \
  --bootstrap-server localhost:9092 \
  --alter \
  --entity-type topics \
  --entity-name link.clicks \
  --add-config retention.ms=604800000

$COMPOSE exec -T kafka "$KAFKA_TOPICS" \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic link.clicks
