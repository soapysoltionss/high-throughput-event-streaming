"""
ClickHouse Sink Consumer
Reads events from Kafka and batch-inserts into ClickHouse
for analytical queries (OLAP workloads).
"""
from __future__ import annotations

import json
import logging
import os
import time
from collections import defaultdict
from typing import Any

import clickhouse_connect
from confluent_kafka import Consumer, KafkaError

logger = logging.getLogger(__name__)

KAFKA_BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB", "analytics")
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "clickhouse-sink-group")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "1000"))
FLUSH_INTERVAL_SEC = float(os.getenv("FLUSH_INTERVAL_SEC", "5"))

TOPICS = ["user-activity", "page-views", "user-sessions"]


def create_consumer() -> Consumer:
    return Consumer({
        "bootstrap.servers": KAFKA_BROKERS,
        "group.id": CONSUMER_GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "max.poll.interval.ms": 300000,
        "session.timeout.ms": 45000,
        "fetch.max.bytes": 52428800,  # 50 MB
    })


def create_clickhouse_client():
    return clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        database=CLICKHOUSE_DB,
    )


def flush_to_clickhouse(client, batches: dict[str, list]) -> int:
    """Batch insert accumulated events into ClickHouse."""
    total = 0
    for topic, rows in batches.items():
        if not rows:
            continue
        try:
            # Map topic to ClickHouse table
            table = {
                "user-activity": "user_activity_events",
                "page-views": "page_view_events",
                "user-sessions": "user_session_events",
            }.get(topic, "raw_events")

            # Build column list and values from first row keys
            if rows:
                columns = list(rows[0].keys())
                values = [[row.get(col) for col in columns] for row in rows]
                client.insert(table, values, column_names=columns)
                total += len(rows)
                logger.info(f"Inserted {len(rows)} rows into {table}")
        except Exception as e:
            logger.error(f"ClickHouse insert failed for {topic}: {e}")
    return total


def main():
    logging.basicConfig(level=logging.INFO)
    logger.info("🚀 Starting ClickHouse Sink Consumer...")

    consumer = create_consumer()
    ch_client = create_clickhouse_client()
    consumer.subscribe(TOPICS)

    batches: dict[str, list[dict[str, Any]]] = defaultdict(list)
    last_flush = time.monotonic()
    total_inserted = 0

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                pass
            elif msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error(f"Kafka error: {msg.error()}")
            else:
                try:
                    event = json.loads(msg.value().decode("utf-8"))
                    batches[msg.topic()].append(event)
                except json.JSONDecodeError as e:
                    logger.warning(f"Failed to parse message: {e}")

            # Flush when batch is full OR flush interval elapsed
            total_buffered = sum(len(v) for v in batches.values())
            elapsed = time.monotonic() - last_flush

            if total_buffered >= BATCH_SIZE or elapsed >= FLUSH_INTERVAL_SEC:
                inserted = flush_to_clickhouse(ch_client, batches)
                total_inserted += inserted
                batches = defaultdict(list)
                last_flush = time.monotonic()
                if total_inserted > 0:
                    consumer.commit(asynchronous=False)
                logger.info(f"Total events inserted so far: {total_inserted}")

    except KeyboardInterrupt:
        logger.info("Shutting down ClickHouse sink...")
    finally:
        # Final flush
        flush_to_clickhouse(ch_client, batches)
        consumer.close()


if __name__ == "__main__":
    main()
