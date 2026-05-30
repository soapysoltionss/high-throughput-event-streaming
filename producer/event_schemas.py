"""
Event Schema Definitions
Pydantic models for all event types flowing through the pipeline.
"""
from __future__ import annotations

import uuid
from datetime import datetime
from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field


class EventType(str, Enum):
    VIDEO_VIEW = "video_view"
    VIDEO_LIKE = "video_like"
    VIDEO_SHARE = "video_share"
    VIDEO_COMMENT = "video_comment"
    VIDEO_SKIP = "video_skip"
    PROFILE_VISIT = "profile_visit"
    SEARCH = "search"
    APP_OPEN = "app_open"
    APP_CLOSE = "app_close"
    FOLLOW = "follow"


class DeviceType(str, Enum):
    IOS = "ios"
    ANDROID = "android"
    WEB = "web"


class BaseEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: EventType
    user_id: str
    session_id: str
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    device_type: DeviceType = DeviceType.ANDROID
    app_version: str = "1.0.0"
    country_code: str = "US"
    metadata: dict[str, Any] = Field(default_factory=dict)


class VideoViewEvent(BaseEvent):
    event_type: EventType = EventType.VIDEO_VIEW
    video_id: str
    creator_id: str
    watch_duration_ms: int  # How long user watched in milliseconds
    video_duration_ms: int  # Total video duration
    is_autoplay: bool = True
    source: str = "for_you_page"  # for_you_page, following, search, profile


class VideoEngagementEvent(BaseEvent):
    video_id: str
    creator_id: str


class SearchEvent(BaseEvent):
    event_type: EventType = EventType.SEARCH
    query: str
    result_count: int = 0


class SessionEvent(BaseEvent):
    """Tracks session start/end for user session analytics."""
    ip_address: Optional[str] = None
    user_agent: Optional[str] = None


# ── Kafka Message Wrapper ─────────────────────────────────────────────────────

class KafkaMessage(BaseModel):
    """Wrapper for Kafka serialization."""
    schema_version: str = "1.0"
    producer_id: str = "event-producer-api"
    data: dict[str, Any]
