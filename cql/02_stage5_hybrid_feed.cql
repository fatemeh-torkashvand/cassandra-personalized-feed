-- Create keyspace
CREATE KEYSPACE IF NOT EXISTS ravand
WITH replication = {
    'class': 'NetworkTopologyStrategy',
    'datacenter1': 3
};

USE ravand;

-- Table for user profiles. The 'is_celebrity' flag determines the feed routing logic.
CREATE TABLE IF NOT EXISTS users (
    user_id text PRIMARY KEY,
    is_celebrity boolean,
    interests set<text>
);

-- Table representing the follow graph (follower -> author).
CREATE TABLE IF NOT EXISTS user_follows (
    follower_id text,
    author_id text,
    author_is_celebrity boolean,
    PRIMARY KEY ((follower_id), author_id)
);

-- Denormalized table for the write path (author -> follower).
-- Required to fetch followers efficiently during publication.
CREATE TABLE IF NOT EXISTS author_followers (
    author_id text,
    follower_id text,
    PRIMARY KEY ((author_id), follower_id)
);

-- Table storing posts by author.
-- Partitioned by day to prevent unbounded partition growth.
CREATE TABLE IF NOT EXISTS posts_by_author (
    author_id text,
    day_bucket date,
    published_at timestamp,
    post_id text,
    content text,
    topic text,
    PRIMARY KEY ((author_id, day_bucket), published_at, post_id)
) WITH CLUSTERING ORDER BY (published_at DESC, post_id DESC);

-- Precomputed feed table for regular users.
-- Records expire after 48 hours (172800 seconds).
CREATE TABLE IF NOT EXISTS user_feed (
    user_id text,
    day_bucket date,
    published_at timestamp,
    post_id text,
    author_id text,
    content text,
    topic text,
    PRIMARY KEY ((user_id, day_bucket), published_at, post_id)
) WITH CLUSTERING ORDER BY (published_at DESC, post_id DESC)
  AND default_time_to_live = 172800;
