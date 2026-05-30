-- ============================================================
-- ClickHouse Analytics Schema
-- High-Throughput Event Streaming Pipeline
-- ============================================================

CREATE DATABASE IF NOT EXISTS analytics;

USE analytics;

-- ──────────────────────────────────────────────────────────────
-- RAW USER ACTIVITY EVENTS
-- Stores all video interactions (views, likes, shares, etc.)
-- MergeTree with user_id ordering for fast user-level queries
-- ──────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS user_activity_events
(
    event_id        String,
    event_type      LowCardinality(String),
    user_id         String,
    video_id        String,
    creator_id      String,
    session_id      String,
    timestamp       DateTime64(3, 'UTC'),
    device_type     LowCardinality(String),
    country_code    FixedString(2),
    watch_duration_ms  UInt32 DEFAULT 0,
    video_duration_ms  UInt32 DEFAULT 0,
    completion_rate Float32 DEFAULT 0.0,
    is_completed    Bool DEFAULT false,
    source          LowCardinality(String) DEFAULT 'unknown',
    app_version     String DEFAULT '1.0.0',
    processed_at    DateTime64(3, 'UTC') DEFAULT now64()
)
ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(timestamp)
ORDER BY (user_id, timestamp, event_type)
TTL toDateTime(timestamp) + INTERVAL 90 DAY
SETTINGS index_granularity = 8192;


-- ──────────────────────────────────────────────────────────────
-- PAGE VIEW EVENTS
-- ──────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS page_view_events
(
    event_id     String,
    event_type   LowCardinality(String),
    user_id      String,
    session_id   String,
    timestamp    DateTime64(3, 'UTC'),
    device_type  LowCardinality(String),
    country_code FixedString(2),
    query        String DEFAULT '',
    result_count UInt32 DEFAULT 0
)
ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(timestamp)
ORDER BY (timestamp, event_type)
TTL toDateTime(timestamp) + INTERVAL 30 DAY
SETTINGS index_granularity = 8192;


-- ──────────────────────────────────────────────────────────────
-- USER SESSION EVENTS
-- ──────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS user_session_events
(
    event_id     String,
    event_type   LowCardinality(String),
    user_id      String,
    session_id   String,
    timestamp    DateTime64(3, 'UTC'),
    device_type  LowCardinality(String),
    country_code FixedString(2)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(timestamp)
ORDER BY (user_id, timestamp)
TTL toDateTime(timestamp) + INTERVAL 90 DAY
SETTINGS index_granularity = 8192;


-- ──────────────────────────────────────────────────────────────
-- MATERIALIZED VIEW: Video Stats (pre-aggregated, updated on insert)
-- ──────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS video_stats_1min
(
    window_start      DateTime,
    video_id          String,
    view_count        UInt64,
    total_watch_ms    UInt64,
    completed_views   UInt64,
    unique_users      UInt64
)
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (window_start, video_id);

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_video_stats_1min
TO video_stats_1min
AS
SELECT
    toStartOfMinute(timestamp)    AS window_start,
    video_id,
    count()                        AS view_count,
    sum(watch_duration_ms)         AS total_watch_ms,
    countIf(is_completed = true)   AS completed_views,
    uniq(user_id)                  AS unique_users
FROM user_activity_events
WHERE event_type = 'video_view'
GROUP BY window_start, video_id;


-- ──────────────────────────────────────────────────────────────
-- MATERIALIZED VIEW: Country-level activity per hour
-- ──────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS country_activity_hourly
(
    hour         DateTime,
    country_code FixedString(2),
    event_type   LowCardinality(String),
    event_count  UInt64,
    unique_users UInt64
)
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(hour)
ORDER BY (hour, country_code, event_type);

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_country_activity_hourly
TO country_activity_hourly
AS
SELECT
    toStartOfHour(timestamp) AS hour,
    country_code,
    event_type,
    count()       AS event_count,
    uniq(user_id) AS unique_users
FROM user_activity_events
GROUP BY hour, country_code, event_type;


-- ──────────────────────────────────────────────────────────────
-- MATERIALIZED VIEW: Creator performance daily
-- ──────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS creator_stats_daily
(
    day           Date,
    creator_id    String,
    video_id      String,
    total_views   UInt64,
    total_likes   UInt64,
    total_shares  UInt64,
    unique_viewers UInt64,
    avg_completion Float32
)
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(day)
ORDER BY (day, creator_id, video_id);

CREATE MATERIALIZED VIEW IF NOT EXISTS mv_creator_stats_daily
TO creator_stats_daily
AS
SELECT
    toDate(timestamp)                    AS day,
    creator_id,
    video_id,
    countIf(event_type = 'video_view')   AS total_views,
    countIf(event_type = 'video_like')   AS total_likes,
    countIf(event_type = 'video_share')  AS total_shares,
    uniqIf(user_id, event_type = 'video_view') AS unique_viewers,
    avgIf(completion_rate, event_type = 'video_view') AS avg_completion
FROM user_activity_events
GROUP BY day, creator_id, video_id;
