-- ============================================================
-- Sample OLAP Queries for ClickHouse
-- Demonstrates the analytical power of the pipeline
-- ============================================================

USE analytics;

-- ── 1. Top trending videos in the last 1 hour ──────────────────
SELECT
    video_id,
    sum(view_count)      AS total_views,
    sum(completed_views) AS completions,
    round(sum(completed_views) / sum(view_count) * 100, 2) AS completion_pct,
    sum(unique_users)    AS unique_viewers
FROM video_stats_1min
WHERE window_start >= now() - INTERVAL 1 HOUR
GROUP BY video_id
ORDER BY total_views DESC
LIMIT 20;


-- ── 2. Real-time events per second (last 5 minutes) ────────────
SELECT
    toStartOfSecond(timestamp) AS second,
    count()                    AS events_per_second,
    uniq(user_id)              AS unique_users
FROM user_activity_events
WHERE timestamp >= now() - INTERVAL 5 MINUTE
GROUP BY second
ORDER BY second;


-- ── 3. Country breakdown for today ─────────────────────────────
SELECT
    country_code,
    sum(event_count)  AS total_events,
    sum(unique_users) AS dau  -- Daily Active Users
FROM country_activity_hourly
WHERE hour >= toStartOfDay(now())
GROUP BY country_code
ORDER BY dau DESC
LIMIT 30;


-- ── 4. Top creators by engagement score (last 7 days) ──────────
SELECT
    creator_id,
    sum(total_views)   AS views,
    sum(total_likes)   AS likes,
    sum(total_shares)  AS shares,
    sum(unique_viewers) AS reach,
    round(avg(avg_completion) * 100, 2) AS avg_completion_pct,
    -- Engagement score formula
    round(
        (sum(total_likes) * 1.5 + sum(total_shares) * 3.0 + sum(total_views) * 0.1)
        / nullIf(sum(unique_viewers), 0) * 100, 4
    ) AS engagement_score
FROM creator_stats_daily
WHERE day >= today() - 7
GROUP BY creator_id
HAVING views > 100
ORDER BY engagement_score DESC
LIMIT 50;


-- ── 5. User retention — did users come back after first session? ──
SELECT
    toDate(first_seen)                           AS cohort_date,
    count(DISTINCT user_id)                      AS cohort_size,
    countDistinctIf(user_id, days_since >= 1)    AS day_1_retained,
    countDistinctIf(user_id, days_since >= 7)    AS day_7_retained,
    countDistinctIf(user_id, days_since >= 30)   AS day_30_retained
FROM (
    SELECT
        user_id,
        min(toDate(timestamp))                              AS first_seen,
        dateDiff('day', min(toDate(timestamp)), max(toDate(timestamp))) AS days_since
    FROM user_activity_events
    WHERE timestamp >= now() - INTERVAL 60 DAY
    GROUP BY user_id
)
GROUP BY cohort_date
ORDER BY cohort_date DESC
LIMIT 30;


-- ── 6. Funnel analysis: view → like → share ────────────────────
SELECT
    video_id,
    uniqIf(user_id, event_type = 'video_view')   AS viewers,
    uniqIf(user_id, event_type = 'video_like')   AS likers,
    uniqIf(user_id, event_type = 'video_share')  AS sharers,
    round(uniqIf(user_id, event_type = 'video_like')  / uniqIf(user_id, event_type = 'video_view') * 100, 2) AS like_rate,
    round(uniqIf(user_id, event_type = 'video_share') / uniqIf(user_id, event_type = 'video_view') * 100, 2) AS share_rate
FROM user_activity_events
WHERE timestamp >= now() - INTERVAL 24 HOUR
GROUP BY video_id
HAVING viewers > 50
ORDER BY viewers DESC
LIMIT 100;
