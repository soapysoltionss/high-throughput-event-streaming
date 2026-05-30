"""
Apache Flink Stream Processing Job
Processes user activity events from Kafka in real-time:
  - Aggregates view counts in tumbling windows
  - Detects trending content
  - Routes enriched events downstream
"""
from __future__ import annotations

import json
import logging
import os
from datetime import datetime

from pyflink.common import SimpleStringSchema, WatermarkStrategy, Duration
from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment, RuntimeExecutionMode
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSourceBuilder,
    KafkaSink,
    KafkaRecordSerializationSchema,
    DeliveryGuarantee,
    OffsetsInitializer,
)
from pyflink.datastream.functions import MapFunction, ProcessWindowFunction
from pyflink.datastream.window import TumblingEventTimeWindows, Time

logger = logging.getLogger(__name__)

KAFKA_BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
INPUT_TOPIC = "user-activity"
OUTPUT_TOPIC = "recommendations"


# ── Flink Functions ───────────────────────────────────────────────────────────

class ParseEventFunction(MapFunction):
    """Deserialize JSON event from Kafka."""

    def map(self, value: str) -> dict:
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return {"error": "parse_failed", "raw": value}


class EnrichEventFunction(MapFunction):
    """Enrich events with computed fields."""

    def map(self, event: dict) -> dict:
        if event.get("watch_duration_ms") and event.get("video_duration_ms"):
            event["completion_rate"] = round(
                event["watch_duration_ms"] / event["video_duration_ms"], 4
            )
            event["is_completed"] = event["completion_rate"] >= 0.8
        event["processed_at"] = datetime.utcnow().isoformat()
        return event


class VideoViewAggregator(ProcessWindowFunction):
    """
    Tumbling window aggregation — counts video views per video_id
    in 1-minute windows. Output feeds trending algorithm.
    """

    def process(self, key, context, elements) -> list:
        count = 0
        total_watch_ms = 0
        completion_sum = 0.0

        for e in elements:
            count += 1
            total_watch_ms += e.get("watch_duration_ms", 0)
            completion_sum += e.get("completion_rate", 0.0)

        window_start = context.window().start
        window_end = context.window().end

        return [{
            "video_id": key,
            "window_start": window_start,
            "window_end": window_end,
            "view_count": count,
            "avg_watch_ms": total_watch_ms // count if count > 0 else 0,
            "avg_completion_rate": round(completion_sum / count, 4) if count > 0 else 0,
            "is_trending": count > 50,  # Trending if >50 views in 1 min
            "aggregated_at": datetime.utcnow().isoformat(),
        }]


# ── Main Job ──────────────────────────────────────────────────────────────────

def main():
    """Entry point for the Flink streaming job."""
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.set_parallelism(4)
    env.enable_checkpointing(30000)  # Checkpoint every 30 seconds

    # ── Kafka Source ──────────────────────────────────────────────────────────
    kafka_source = (
        KafkaSourceBuilder()
        .set_bootstrap_servers(KAFKA_BROKERS)
        .set_topics(INPUT_TOPIC)
        .set_group_id("flink-activity-processor")
        .set_starting_offsets(OffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    # ── Kafka Sink ────────────────────────────────────────────────────────────
    kafka_sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(KAFKA_BROKERS)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(OUTPUT_TOPIC)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )

    # ── Pipeline ──────────────────────────────────────────────────────────────
    stream = (
        env.from_source(
            kafka_source,
            WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(5)),
            "Kafka User Activity Source",
        )
        .map(ParseEventFunction(), output_type=Types.MAP(Types.STRING(), Types.STRING()))
        .filter(lambda e: e.get("event_type") == "video_view")
        .map(EnrichEventFunction())
    )

    # Window aggregation: count views per video in 1-min tumbling windows
    aggregated = (
        stream
        .key_by(lambda e: e.get("video_id", "unknown"))
        .window(TumblingEventTimeWindows.of(Time.minutes(1)))
        .process(VideoViewAggregator())
        .filter(lambda agg: agg.get("is_trending", False))
        .map(lambda agg: json.dumps(agg))
        .sink_to(kafka_sink)
    )

    logger.info("🚀 Starting Flink Activity Processor job...")
    env.execute("User Activity Processor")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
