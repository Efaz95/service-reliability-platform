#!/usr/bin/env bash
set -euo pipefail

source ./.env

BOOTSTRAP_INTERNAL="kafka:29092"

echo "==> Creating topics (idempotent)..."
docker exec -it kafka kafka-topics --bootstrap-server "$BOOTSTRAP_INTERNAL" \
  --create --if-not-exists --topic "$KAFKA_TOPIC_EVENTS" --partitions "$KAFKA_PARTITIONS_EVENTS" --replication-factor 1

docker exec -it kafka kafka-topics --bootstrap-server "$BOOTSTRAP_INTERNAL" \
  --create --if-not-exists --topic "$KAFKA_TOPIC_DEPLOYS" --partitions "$KAFKA_PARTITIONS_DEPLOYS" --replication-factor 1

echo "==> Listing topics..."
docker exec -it kafka kafka-topics --bootstrap-server "$BOOTSTRAP_INTERNAL" --list

echo "==> Describe topics..."
docker exec -it kafka kafka-topics --bootstrap-server "$BOOTSTRAP_INTERNAL" --describe --topic "$KAFKA_TOPIC_EVENTS"
docker exec -it kafka kafka-topics --bootstrap-server "$BOOTSTRAP_INTERNAL" --describe --topic "$KAFKA_TOPIC_DEPLOYS"

TEST_MSG='{"event_id":"test-1","event_time":"2025-12-14T00:00:00Z","service":"api-gateway","region":"us-east-1","event_type":"http_request","endpoint":"/health","method":"GET","status_code":200,"latency_ms":10,"error_message":null,"metadata":{"trace_id":"trace-test"}}'

echo "==> Producing 1 test message into $KAFKA_TOPIC_EVENTS..."
echo "$TEST_MSG" | docker exec -i kafka kafka-console-producer \
  --bootstrap-server "$BOOTSTRAP_INTERNAL" \
  --topic "$KAFKA_TOPIC_EVENTS" >/dev/null

echo "==> Consuming 1 message back (should print exactly one JSON line)..."
docker exec -i kafka kafka-console-consumer \
  --bootstrap-server "$BOOTSTRAP_INTERNAL" \
  --topic "$KAFKA_TOPIC_EVENTS" \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 10000

echo "✅ Kafka verify complete."
