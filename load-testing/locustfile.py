"""
Locust Load Testing Script
Simulates TikTok-scale traffic spikes against the Event Producer API.

Usage:
  # Headless (CI / benchmarking):
  locust -f locustfile.py --host=http://localhost:8000 \
         --users=1000 --spawn-rate=100 --headless -t 2m

  # Web UI:
  locust -f locustfile.py --host=http://localhost:8000

Performance Targets:
  - Throughput: > 5,000 req/sec
  - p99 latency: < 200ms
  - Error rate: < 0.1%
"""
from __future__ import annotations

import random
import uuid
from datetime import datetime

from locust import HttpUser, TaskSet, task, between, events
from locust.env import Environment


# ── Realistic test data ───────────────────────────────────────────────────────
NUM_USERS = 100_000
NUM_VIDEOS = 500_000
NUM_CREATORS = 10_000
COUNTRIES = ["US", "BR", "ID", "MX", "PH", "TH", "VN", "TR", "GB", "DE",
             "FR", "JP", "KR", "IN", "NG", "SA", "EG", "AR", "CO", "UA"]
DEVICES = ["android", "ios", "web"]
SOURCES = ["for_you_page", "following", "search", "profile", "hashtag"]


def random_user_id() -> str:
    return f"user_{random.randint(1, NUM_USERS):08d}"


def random_video_id() -> str:
    return f"video_{random.randint(1, NUM_VIDEOS):08d}"


def random_creator_id() -> str:
    return f"creator_{random.randint(1, NUM_CREATORS):05d}"


# ── Task Sets ─────────────────────────────────────────────────────────────────

class VideoWatchingBehavior(TaskSet):
    """
    Simulates a user scrolling through their For You Page.
    ~80% of activity is video views (highest volume endpoint).
    """

    def on_start(self):
        self.user_id = random_user_id()
        self.session_id = str(uuid.uuid4())

    @task(80)
    def watch_video(self):
        """Primary endpoint — video view tracking."""
        video_duration = random.randint(15_000, 180_000)
        watch_duration = random.randint(1_000, video_duration)

        self.client.post(
            "/events/video-view",
            json={
                "user_id": self.user_id,
                "video_id": random_video_id(),
                "creator_id": random_creator_id(),
                "watch_duration_ms": watch_duration,
                "video_duration_ms": video_duration,
                "session_id": self.session_id,
                "device_type": random.choice(DEVICES),
                "country_code": random.choice(COUNTRIES),
                "source": random.choice(SOURCES),
            },
            name="/events/video-view",
        )

    @task(15)
    def batch_events(self):
        """Simulates offline-sync batch upload from mobile."""
        batch_size = random.randint(10, 100)
        events = []
        for _ in range(batch_size):
            events.append({
                "event_type": random.choice(["video_view", "video_like", "video_share"]),
                "user_id": self.user_id,
                "video_id": random_video_id(),
                "creator_id": random_creator_id(),
                "session_id": self.session_id,
                "timestamp": datetime.utcnow().isoformat(),
                "device_type": random.choice(DEVICES),
                "country_code": random.choice(COUNTRIES),
                "watch_duration_ms": random.randint(1000, 60000),
                "video_duration_ms": random.randint(15000, 180000),
            })
        self.client.post(
            "/events/batch",
            json={"events": events},
            name="/events/batch",
        )

    @task(5)
    def check_health(self):
        self.client.get("/health", name="/health")


class SpikeSimulation(TaskSet):
    """
    Simulates sudden traffic spikes (e.g., viral video, influencer post).
    Higher concentration on single videos to stress test hot partitions.
    """
    HOT_VIDEOS = [random_video_id() for _ in range(10)]  # 10 viral videos

    def on_start(self):
        self.user_id = random_user_id()
        self.session_id = str(uuid.uuid4())

    @task
    def watch_hot_video(self):
        video_id = random.choice(self.HOT_VIDEOS)
        video_duration = 60_000  # 1 minute videos

        self.client.post(
            "/events/video-view",
            json={
                "user_id": self.user_id,
                "video_id": video_id,
                "creator_id": "creator_00001",  # Single viral creator
                "watch_duration_ms": random.randint(30_000, video_duration),
                "video_duration_ms": video_duration,
                "session_id": self.session_id,
                "device_type": "android",
                "country_code": "US",
                "source": "for_you_page",
            },
            name="/events/video-view [spike]",
        )


# ── User Classes ──────────────────────────────────────────────────────────────

class RegularUser(HttpUser):
    """
    Standard user browsing TikTok.
    Wait 0.1–0.5s between requests (realistic mobile behavior).
    """
    tasks = [VideoWatchingBehavior]
    wait_time = between(0.1, 0.5)
    weight = 8  # 80% of load


class PowerUser(HttpUser):
    """
    Heavy user / bot — sends events with minimal delay.
    """
    tasks = [VideoWatchingBehavior]
    wait_time = between(0.01, 0.05)
    weight = 2  # 20% of load


class SpikeUser(HttpUser):
    """
    Viral spike simulation — hammers hot video endpoints.
    Activate separately for spike testing.
    """
    tasks = [SpikeSimulation]
    wait_time = between(0.0, 0.01)
    weight = 0  # Enable manually for spike tests


# ── Event Hooks ───────────────────────────────────────────────────────────────

@events.test_start.add_listener
def on_test_start(environment: Environment, **kwargs):
    print("\n" + "="*60)
    print("🚀 Load Test Starting")
    print(f"   Target: {environment.host}")
    print(f"   Users:  {environment.runner.target_user_count if environment.runner else 'N/A'}")
    print("="*60 + "\n")


@events.test_stop.add_listener
def on_test_stop(environment: Environment, **kwargs):
    stats = environment.runner.stats if environment.runner else None
    if stats:
        total = stats.total
        print("\n" + "="*60)
        print("📊 Load Test Complete")
        print(f"   Total requests:  {total.num_requests:,}")
        print(f"   Failures:        {total.num_failures:,}")
        print(f"   Avg RPS:         {total.current_rps:.1f}")
        print(f"   Median latency:  {total.median_response_time:.0f}ms")
        print(f"   p95 latency:     {total.get_response_time_percentile(0.95):.0f}ms")
        print(f"   p99 latency:     {total.get_response_time_percentile(0.99):.0f}ms")
        print("="*60 + "\n")
