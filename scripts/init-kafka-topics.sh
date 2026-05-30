#!/usr/bin/env bash
# ============================================================
# Init Kafka Topics
# Run this after `docker compose up -d` to create all topics
# ============================================================
set -euo pipefail

BOOTSTRAP="localhost:9092"
REPLICATION=1

echo "⏳ Waiting for Kafka to be ready..."
until docker exec kafka kafka-broker-api-versions --bootstrap-server "$BOOTSTRAP" &>/dev/null; do
  sleep 2
  echo "  still waiting..."
done
echo "✅ Kafka is ready!"

create_topic() {
  local name=$1
  local partitions=$2
  echo "  Creating topic: $name (partitions=$partitions)"
  docker exec kafka kafka-topics \
    --create --if-not-exists \
    --bootstrap-server "$BOOTSTRAP" \
    --replication-factor "$REPLICATION" \
    --partitions "$partitions" \
    --topic "$name"
}

echo ""
echo "📦 Creating Kafka topics..."
create_topic "user-activity"    12
create_topic "user-sessions"     6
create_topic "page-views"        6
create_topic "recommendations"   4
create_topic "error-events"      3

echo ""
echo "📋 Current topics:"
docker exec kafka kafka-topics --list --bootstrap-server "$BOOTSTRAP"
echo ""
echo "✅ All topics created!"
