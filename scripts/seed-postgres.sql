-- ============================================================
-- PostgreSQL Seed Data
-- User profiles and content metadata (Operational DB)
-- ============================================================

-- ── Users table ──────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS users (
    user_id         VARCHAR(50)  PRIMARY KEY,
    username        VARCHAR(100) NOT NULL,
    email           VARCHAR(255) UNIQUE,
    country_code    CHAR(2)      DEFAULT 'US',
    created_at      TIMESTAMPTZ  DEFAULT NOW(),
    is_creator      BOOLEAN      DEFAULT FALSE,
    follower_count  INTEGER      DEFAULT 0,
    following_count INTEGER      DEFAULT 0
);

-- ── Content (Videos) table ────────────────────────────────────
CREATE TABLE IF NOT EXISTS content (
    video_id        VARCHAR(50)  PRIMARY KEY,
    creator_id      VARCHAR(50)  NOT NULL REFERENCES users(user_id),
    title           TEXT,
    description     TEXT,
    duration_ms     INTEGER      NOT NULL,
    tags            TEXT[]       DEFAULT '{}',
    category        VARCHAR(50),
    language        CHAR(2)      DEFAULT 'en',
    created_at      TIMESTAMPTZ  DEFAULT NOW(),
    is_active       BOOLEAN      DEFAULT TRUE
);

-- ── Recommendation results (written by Flink, read by API) ───
CREATE TABLE IF NOT EXISTS recommendation_results (
    user_id         VARCHAR(50)  NOT NULL,
    video_id        VARCHAR(50)  NOT NULL,
    score           FLOAT        NOT NULL,
    algorithm       VARCHAR(50)  DEFAULT 'collaborative',
    generated_at    TIMESTAMPTZ  DEFAULT NOW(),
    PRIMARY KEY (user_id, video_id)
);

CREATE INDEX idx_recs_user_id ON recommendation_results(user_id);
CREATE INDEX idx_recs_score   ON recommendation_results(score DESC);

-- ── Seed sample users ─────────────────────────────────────────
INSERT INTO users (user_id, username, country_code, is_creator, follower_count)
SELECT
    'user_' || LPAD(i::TEXT, 8, '0'),
    'user_' || i,
    (ARRAY['US','BR','ID','MX','PH','TH','VN','TR','GB','DE'])[((i-1) % 10) + 1],
    i <= 1000,  -- first 1000 are creators
    (RANDOM() * 1000000)::INT
FROM generate_series(1, 10000) AS s(i)
ON CONFLICT DO NOTHING;

-- ── Seed sample videos ────────────────────────────────────────
INSERT INTO content (video_id, creator_id, title, duration_ms, category)
SELECT
    'video_' || LPAD(i::TEXT, 8, '0'),
    'user_' || LPAD(((i % 1000) + 1)::TEXT, 8, '0'),
    'Video #' || i,
    (15000 + (RANDOM() * 165000))::INT,
    (ARRAY['comedy','dance','food','travel','sports','music','education','fashion'])[((i-1) % 8) + 1]
FROM generate_series(1, 50000) AS s(i)
ON CONFLICT DO NOTHING;

ANALYZE;
