-- Schema definition for Stage 6: Event Logging
USE ravand;

-- Table to log impression events (when a post is shown to a user).
-- Partition Key: (user_id, day_bucket) to distribute data and prevent large partitions.
-- Clustering Key: shown_at (descending) for efficient time-based queries.
CREATE TABLE IF NOT EXISTS impressions (
    user_id text,
    day_bucket date,
    shown_at timestamp,
    post_id text,
    author_id text,
    PRIMARY KEY ((user_id, day_bucket), shown_at, post_id)
) WITH CLUSTERING ORDER BY (shown_at DESC, post_id DESC)
  AND default_time_to_live = 2592000; --30Days TTL

-- Table to log click events.
-- Mirrors the impressions table structure to ensure high write throughput.
CREATE TABLE IF NOT EXISTS clicks (
    user_id text,
    day_bucket date,
    clicked_at timestamp,
    post_id text,
    author_id text,
    PRIMARY KEY ((user_id, day_bucket), clicked_at, post_id)
) WITH CLUSTERING ORDER BY (clicked_at DESC, post_id DESC)
  AND default_time_to_live = 2592000; -- 30 Days TTL
