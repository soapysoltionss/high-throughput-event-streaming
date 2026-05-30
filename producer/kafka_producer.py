"""
Kafka Producer Wrapper
Thread-safe, high-throughput Kafka producer with batching and metrics.
"""
from __future__ import annotations

import json
import logging
import os
import time
from typing import Any, Callable, Optional

from confluent_kafka import Producer, KafkaError
from prometheus_client import Counter, Histogram

logger = logging.getLogger(__name__)

# ── Prometheus Metrics ────────────────────────────────────────────────────────
EVENTS_PRODUCED = Counter(
    "kafka_events_produced_total",
    "Total events sent to Kafka",
    ["topic", "status"],
)
PRODUCE_LATENCY = Histogram(
    "kafka_produce_latency_seconds",
    "Time to produce a message to Kafka",
    ["topic"],
)


class KafkaEventProducer:
    """
    High-throughput Kafka producer optimized for event streaming.
    Uses confluent-kafka for best performance (librdkafka under the hood).
    """

    def __init__(self, bootstrap_servers: Optional[str] = None):
        self.bootstrap_servers = bootstrap_servers or os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        )
        self._producer = self._create_producer()
        self._delivered = 0
        self._errors = 0

    def _create_producer(self) -> Producer:
        config = {
            "bootstrap.servers": self.bootstrap_servers,
            # High-throughput tuning
            "batch.size": 65536,             # 64 KB batches
            "linger.ms": 5,                   # Wait up to 5ms to batch messages
            "compression.type": "snappy",     # Compress with Snappy
            "acks": "1",                      # Leader ack only (throughput > durability)
            "retries": 3,
            "retry.backoff.ms": 100,
            "queue.buffering.max.messages": 100000,
            "queue.buffering.max.kbytes": 1048576,  # 1 GB buffer
            "statistics.interval.ms": 5000,
        }
        return Producer(config)

    def _delivery_callback(self, err: Optional[KafkaError], msg: Any) -> None:
        if err:
            self._errors += 1
            EVENTS_PRODUCED.labels(topic=msg.topic(), status="error").inc()
            logger.error(f"Delivery failed for {msg.topic()}: {err}")
        else:
            self._delivered += 1
            EVENTS_PRODUCED.labels(topic=msg.topic(), status="success").inc()

    def produce(
        self,
        topic: str,
        value: dict[str, Any],
        key: Optional[str] = None,
        on_delivery: Optional[Callable] = None,
    ) -> None:
        """
        Produce a single event to Kafka (async).
        Messages are batched internally by librdkafka.
        """
        start = time.perf_counter()
        try:
            self._producer.produce(
                topic=topic,
                key=key.encode("utf-8") if key else None,
                value=json.dumps(value, default=str).encode("utf-8"),
                callback=on_delivery or self._delivery_callback,
            )
            # Non-blocking poll to handle delivery callbacks
            self._producer.poll(0)
        except BufferError:
            logger.warning("Kafka producer queue full, flushing...")
            self._producer.flush(timeout=5)
            self.produce(topic, value, key, on_delivery)
        finally:
            PRODUCE_LATENCY.labels(topic=topic).observe(time.perf_counter() - start)

    def flush(self, timeout: float = 30.0) -> int:
        """Flush all pending messages. Returns number of messages still in queue."""
        return self._producer.flush(timeout=timeout)

    def stats(self) -> dict:
        return {"delivered": self._delivered, "errors": self._errors}

    def close(self) -> None:
        self.flush()
        logger.info(f"Kafka producer closed. Delivered: {self._delivered}, Errors: {self._errors}")
