"""
Redis Cache Updater Consumer
Consumes events from Kafka and updates Redis caches:
  - User session data
  - Trending content (sorted sets)
  - Recommendation results
  - Rate limiting counters
"""
from __future__ import annotations

import json
import logging
import os
import time

import redis
from confluent_kafka import Consumer, KafkaError

logger = logging.getLogger(__name__)

KAFKA_BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379")
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "redis-cache-group")

TOPICS = ["user-activity", "recommendations"]


def create_consumer() -> Consumer:
    return Consumer({
        "bootstrap.servers": KAFKA_BROKERS,
        "group.id": CONSUMER_GROUP,
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
        "auto.commit.interval.ms": 5000,
    })


def create_redis_client() -> redis.Redis:
    return redis.from_url(REDIS_URL, decode_responses=True)


def update_user_session(r: redis.Redis, event: dict) -> None:
    """Cache user's latest session data. TTL = 1 hour."""
    user_id = event.get("user_id")
    if not user_id:
        return
    pipe = r.pipeline()
    pipe.hset(f"session:{user_id}", mapping={
        "last_event": event.get("event_type", ""),
        "last_video": event.get("video_id", ""),
        "last_seen": event.get("timestamp", ""),
        "country": event.get("country_code", ""),
        "device": event.get("device_type", ""),
    })
    pipe.expire(f"session:{user_id}", 3600)
    # Track active users leaderboard
    pipe.zincrby("leaderboard:active_users:hourly", 1, user_id)
    pipe.expire("leaderboard:active_users:hourly", 7200)
    pipe.execute()


def update_trending_videos(r: redis.Redis, event: dict) -> None:
    """Maintain trending video sorted set. Higher score = more views."""
    video_id = event.get("video_id")
    if not video_id:
        return

    # Weighted score: completed views count more
    completion = event.get("completion_rate", 0.0)
    score = 1.0 + (completion * 2)  # Range: 1.0 – 3.0

    pipe = r.pipeline()
    pipe.zincrby("trending:videos:realtime", score, video_id)
    pipe.expire("trending:videos:realtime", 3600)
    # Per-country trending
    country = event.get("country_code", "XX")
    pipe.zincrby(f"trending:videos:{country}", score, video_id)
    pipe.expire(f"trending:videos:{country}", 3600)
    pipe.execute()


def cache_recommendation(r: redis.Redis, event: dict) -> None:
    """Cache recommendation results for a user."""
    user_id = event.get("user_id")
    recommendations = event.get("recommendations", [])
    if not user_id or not recommendations:
        return

    key = f"recs:{user_id}"
    r.set(key, json.dumps(recommendations), ex=300)  # 5-min TTL


def main():
    logging.basicConfig(level=logging.INFO)
    logger.info("🚀 Starting Redis Cache Updater Consumer...")

    consumer = create_consumer()
    r = create_redis_client()
    consumer.subscribe(TOPICS)

    processed = 0

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error(f"Kafka error: {msg.error()}")
                continue

            try:
                event = json.loads(msg.value().decode("utf-8"))
                topic = msg.topic()

                if topic == "user-activity":
                    update_user_session(r, event)
                    if event.get("event_type") == "video_view":
                        update_trending_videos(r, event)
                elif topic == "recommendations":
                    cache_recommendation(r, event)

                processed += 1
                if processed % 10000 == 0:
                    logger.info(f"Processed {processed} events")

            except (json.JSONDecodeError, Exception) as e:
                logger.warning(f"Event processing error: {e}")

    except KeyboardInterrupt:
        logger.info("Shutting down Redis cache updater...")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
