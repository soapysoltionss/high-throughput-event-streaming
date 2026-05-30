"""
Event Producer API — FastAPI Application
High-throughput HTTP endpoint for ingesting user activity events.
Produces directly to Apache Kafka topics.
"""
from __future__ import annotations

import logging
import os
import random
import time
import uuid
import json
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any

import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import Counter, Gauge, make_asgi_app
from pydantic import BaseModel

from event_schemas import (
    BaseEvent, EventType, VideoViewEvent,
    VideoEngagementEvent, SearchEvent, DeviceType
)
from kafka_producer import KafkaEventProducer

# ── Logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger(__name__)

# ── Prometheus Metrics ────────────────────────────────────────────────────────
REQUESTS_TOTAL = Counter("http_requests_total", "Total HTTP requests", ["endpoint", "status"])
ACTIVE_CONNECTIONS = Gauge("active_connections", "Active HTTP connections")

# ── App State ─────────────────────────────────────────────────────────────────
kafka_producer: KafkaEventProducer | None = None
redis_client: aioredis.Redis | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Initialize and clean up resources on startup/shutdown."""
    global kafka_producer, redis_client

    logger.info("🚀 Starting Event Producer API...")
    kafka_producer = KafkaEventProducer()
    redis_client = aioredis.from_url(
        os.getenv("REDIS_URL", "redis://localhost:6379"),
        encoding="utf-8",
        decode_responses=True,
    )
    logger.info("✅ Kafka producer and Redis client initialized")

    yield  # App runs here

    logger.info("🛑 Shutting down...")
    if kafka_producer:
        kafka_producer.close()
    if redis_client:
        await redis_client.aclose()


# ── FastAPI App ───────────────────────────────────────────────────────────────
app = FastAPI(
    title="Event Producer API",
    description="High-throughput user activity event ingestion service",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Mount Prometheus metrics endpoint
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)


# ── Request Models ────────────────────────────────────────────────────────────
class VideoViewRequest(BaseModel):
    user_id: str
    video_id: str
    creator_id: str
    watch_duration_ms: int
    video_duration_ms: int
    session_id: str | None = None
    device_type: DeviceType = DeviceType.ANDROID
    country_code: str = "US"
    source: str = "for_you_page"


class BatchEventRequest(BaseModel):
    events: list[dict[str, Any]]


class SimulateLoadRequest(BaseModel):
    num_events: int = 1000
    num_users: int = 100
    num_videos: int = 500


# ── Helper Functions ──────────────────────────────────────────────────────────
def _get_kafka_topic(event_type: EventType) -> str:
    mapping = {
        EventType.VIDEO_VIEW: "user-activity",
        EventType.VIDEO_LIKE: "user-activity",
        EventType.VIDEO_SHARE: "user-activity",
        EventType.VIDEO_COMMENT: "user-activity",
        EventType.VIDEO_SKIP: "user-activity",
        EventType.PROFILE_VISIT: "page-views",
        EventType.SEARCH: "page-views",
        EventType.APP_OPEN: "user-sessions",
        EventType.APP_CLOSE: "user-sessions",
        EventType.FOLLOW: "user-activity",
    }
    return mapping.get(event_type, "user-activity")


async def _update_session_cache(user_id: str, event: dict) -> None:
    """Update Redis with latest user session data."""
    if redis_client:
        key = f"session:{user_id}"
        await redis_client.hset(key, mapping={
            "last_seen": datetime.utcnow().isoformat(),
            "last_event": event.get("event_type", "unknown"),
        })
        await redis_client.expire(key, 3600)  # 1 hour TTL

        # Increment user activity counter (sorted set for leaderboard)
        await redis_client.zincrby("active_users", 1, user_id)


# ── Endpoints ─────────────────────────────────────────────────────────────────
@app.get("/health")
async def health_check():
    return {
        "status": "healthy",
        "kafka": kafka_producer.stats() if kafka_producer else "not initialized",
        "timestamp": datetime.utcnow().isoformat(),
    }


@app.post("/events/video-view", status_code=202)
async def track_video_view(
    request: VideoViewRequest,
    background_tasks: BackgroundTasks,
):
    """Track a video view event — highest volume endpoint."""
    ACTIVE_CONNECTIONS.inc()
    try:
        event = VideoViewEvent(
            user_id=request.user_id,
            video_id=request.video_id,
            creator_id=request.creator_id,
            watch_duration_ms=request.watch_duration_ms,
            video_duration_ms=request.video_duration_ms,
            session_id=request.session_id or str(uuid.uuid4()),
            device_type=request.device_type,
            country_code=request.country_code,
            source=request.source,
        )
        payload = event.model_dump()

        # Partition by user_id for ordered processing per user
        kafka_producer.produce(
            topic="user-activity",
            value=payload,
            key=request.user_id,
        )

        # Async cache update (non-blocking)
        background_tasks.add_task(_update_session_cache, request.user_id, payload)

        REQUESTS_TOTAL.labels(endpoint="video_view", status="success").inc()
        return {"event_id": event.event_id, "status": "accepted"}

    except Exception as e:
        REQUESTS_TOTAL.labels(endpoint="video_view", status="error").inc()
        logger.error(f"Failed to produce video view event: {e}")
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        ACTIVE_CONNECTIONS.dec()


@app.post("/events/batch", status_code=202)
async def track_batch_events(request: BatchEventRequest):
    """Batch event ingestion for bulk uploads (e.g., mobile offline sync)."""
    if len(request.events) > 10000:
        raise HTTPException(status_code=400, detail="Batch size cannot exceed 10,000 events")

    produced = 0
    errors = 0

    for event_data in request.events:
        try:
            event_type_str = event_data.get("event_type", "video_view")
            event_type = EventType(event_type_str)
            topic = _get_kafka_topic(event_type)
            user_id = event_data.get("user_id", "unknown")

            kafka_producer.produce(topic=topic, value=event_data, key=user_id)
            produced += 1
        except Exception as e:
            errors += 1
            logger.warning(f"Skipping malformed event: {e}")

    return {"produced": produced, "errors": errors, "total": len(request.events)}


@app.post("/simulate/load")
async def simulate_load(request: SimulateLoadRequest, background_tasks: BackgroundTasks):
    """
    Simulate high-throughput load — useful for testing.
    Generates realistic TikTok-like activity events.
    """
    event_types = list(EventType)
    devices = list(DeviceType)
    countries = ["US", "BR", "ID", "MX", "PH", "TH", "VN", "TR", "GB", "DE"]

    def _produce_batch():
        for _ in range(request.num_events):
            user_id = f"user_{random.randint(1, request.num_users):08d}"
            video_id = f"video_{random.randint(1, request.num_videos):08d}"
            event_type = random.choice(event_types)
            topic = _get_kafka_topic(event_type)

            payload = {
                "event_id": str(uuid.uuid4()),
                "event_type": event_type.value,
                "user_id": user_id,
                "video_id": video_id,
                "creator_id": f"creator_{random.randint(1, 1000):05d}",
                "session_id": str(uuid.uuid4()),
                "timestamp": datetime.utcnow().isoformat(),
                "device_type": random.choice(devices).value,
                "country_code": random.choice(countries),
                "watch_duration_ms": random.randint(1000, 60000),
                "video_duration_ms": random.randint(15000, 180000),
            }
            kafka_producer.produce(topic=topic, value=payload, key=user_id)

        kafka_producer.flush(timeout=10)

    background_tasks.add_task(_produce_batch)
    return {
        "status": "simulation started",
        "events": request.num_events,
        "users": request.num_users,
    }


@app.get("/stats/active-users")
async def get_active_users(limit: int = 20):
    """Get top active users from Redis leaderboard."""
    if not redis_client:
        raise HTTPException(status_code=503, detail="Redis not available")

    top_users = await redis_client.zrevrange("active_users", 0, limit - 1, withscores=True)
    return {"top_users": [{"user_id": u, "event_count": int(s)} for u, s in top_users]}


@app.get("/stats/pipeline")
async def get_pipeline_stats():
    """
    Aggregated pipeline stats for the dashboard.
    Pulls from Redis (leaderboard, session counts) in real time.
    """
    stats: dict[str, Any] = {
        "kafka_producer": kafka_producer.stats() if kafka_producer else {},
        "timestamp": datetime.utcnow().isoformat(),
        "leaderboard": [],
        "trending_videos": [],
        "active_session_count": 0,
    }

    if redis_client:
        # Top 10 active users
        top_users = await redis_client.zrevrange("leaderboard:active_users:hourly", 0, 9, withscores=True)
        stats["leaderboard"] = [{"user_id": u, "score": int(s)} for u, s in top_users]

        # Trending videos
        trending = await redis_client.zrevrange("trending:videos:realtime", 0, 9, withscores=True)
        stats["trending_videos"] = [{"video_id": v, "score": round(float(s), 2)} for v, s in trending]

        # Count active sessions (keys matching session:*)
        session_keys = await redis_client.keys("session:*")
        stats["active_session_count"] = len(session_keys)

    return stats


@app.get("/stats/clickhouse")
async def get_clickhouse_stats():
    """Query ClickHouse for event breakdown — used by the dashboard charts."""
    import httpx
    ch_url = "http://clickhouse:8123/"

    queries = {
        "event_breakdown": "SELECT event_type, count() as cnt FROM analytics.user_activity_events GROUP BY event_type ORDER BY cnt DESC FORMAT JSONEachRow",
        "events_per_minute": "SELECT toStartOfMinute(timestamp) as minute, count() as cnt FROM analytics.user_activity_events WHERE timestamp >= now() - INTERVAL 30 MINUTE GROUP BY minute ORDER BY minute FORMAT JSONEachRow",
        "total_events": "SELECT count() as total FROM analytics.user_activity_events FORMAT JSONEachRow",
        "country_breakdown": "SELECT country_code, count() as cnt FROM analytics.user_activity_events GROUP BY country_code ORDER BY cnt DESC LIMIT 10 FORMAT JSONEachRow",
    }

    results: dict[str, Any] = {}
    async with httpx.AsyncClient(timeout=5.0) as client:
        for key, query in queries.items():
            try:
                resp = await client.post(ch_url, content=query)
                rows = [json.loads(line) for line in resp.text.strip().splitlines() if line]
                results[key] = rows
            except Exception:
                results[key] = []

    return results


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
