# Ravand | Hybrid and Personalized Feeds

Ravand is a social-feed service built with **Python** and **Apache Cassandra**. It precomputes feeds for regular authors, fetches posts from high-fan-out authors at read time, and ranks the combined feed using each reader's interests. It also records impressions and clicks for click-through rate (CTR) analysis.

The design addresses the write cost of publishing to many followers. In the included test fixture, publishing for a regular author with 11 followers requires 12 logical writes. Publishing for an author flagged as a celebrity requires one logical write.

## Architecture

```mermaid
flowchart TD
    Publish[Publish post] --> AuthorPosts[Posts by author]
    Publish -->|Regular author| UserFeed[Precomputed feeds]
    AuthorPosts -->|Live reads for celebrity authors| Merge[Merge and deduplicate]
    UserFeed --> Merge
    Merge --> Rank[Rank by interests and recency]
    Rank --> Impressions[Record impressions]
    Click[Record click] --> Clicks[Click log]
```

### Publishing and retrieval

Every published post is stored in `posts_by_author`. For a regular author, the service looks up followers in `author_followers` and writes to their `user_feed` partitions concurrently. The author's stored `is_celebrity` flag controls whether the service performs this fan-out.

A feed request combines precomputed entries with concurrent reads of followed celebrity authors' posts over the last 48 hours. The service deduplicates by `post_id` and sorts by publication time, newest first. If a celebrity read fails, the hybrid service returns the posts collected so far and sets `is_degraded` in its read metrics.

### Ranking and interaction tracking

The personalized feed retrieves up to 100 candidates from the hybrid feed. A topic that matches the reader's interests earns 10 points. Recency contributes up to 5 more points, declining with age. The service sorts by score and then publication time and returns up to 20 posts by default.

The feed request records impressions for the returned posts. Clicks are recorded through `record_click`. Callers can pass the impression's `day_bucket` to attribute a click to the day of the original display, including clicks that cross midnight.

## Cassandra data model

The `ravand` keyspace stores follow relationships in both directions to support reads by follower and writes by author. Feed and event tables use daily partitions to limit growth over time.

| Table | Partition key | Purpose |
| --- | --- | --- |
| `users` | `user_id` | User interests and celebrity flag |
| `user_follows` | `follower_id` | Followed authors and their denormalized celebrity flags |
| `author_followers` | `author_id` | Follower lookup for fan-out on write |
| `posts_by_author` | `(author_id, day_bucket)` | Recent post lookups by author and day |
| `user_feed` | `(user_id, day_bucket)` | Precomputed feed entries with a 48-hour TTL |
| `impressions` | `(user_id, day_bucket)` | Feed display events with a 30-day TTL |
| `clicks` | `(user_id, day_bucket)` | Click events with a 30-day TTL |

## Run locally

You need Python 3, Docker with Docker Compose, and an available local port `9042`. Run the commands from the directory containing [docker-compose.yml](docker-compose.yml).

### Install the Python driver

On Linux or macOS, create and activate a virtual environment first.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install cassandra-driver
```

Run the following commands in Windows PowerShell.

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install cassandra-driver
```

### Start Cassandra and create the schema

```bash
docker compose up -d
docker compose exec -T cassandra cqlsh -e "DESCRIBE KEYSPACES"
```

Retry the second command once Cassandra is ready if the initial connection fails. The Compose stack starts a single Cassandra 5.0 container. The test scripts connect to `127.0.0.1:9042`.

Apply the feed schema first, followed by the event logging schema.

```bash
docker compose cp cql/02_stage5_hybrid_feed.cql cassandra:/tmp/02_stage5_hybrid_feed.cql
docker compose exec -T cassandra cqlsh -f /tmp/02_stage5_hybrid_feed.cql

docker compose cp cql/03_stage6_logging.cql cassandra:/tmp/03_stage6_logging.cql
docker compose exec -T cassandra cqlsh -f /tmp/03_stage6_logging.cql
```

### Run the integration checks

**Use a disposable local database.** The scripts truncate the relevant tables in the `ravand` keyspace before loading their fixtures.

```bash
python tests/test_stage5.py
python tests/test_stage6.py
```

| Check | Recorded result |
| --- | --- |
| Feed retrieval | Includes posts from both author groups, deduplicates repeated posts, filters out posts older than 48 hours, and preserves reverse chronological order. |
| Personalized ranking | Technology posts rank first for the reader interested in technology. The travel post ranks first for the reader interested in travel. |
| Interaction logging | The technology reader has 3 impressions and 2 clicks on the test day, yielding a CTR of 66.67%. |

View the saved [hybrid feed output](results/stage5_results.txt) and [personalized feed output](results/stage6_results.txt). Stop the stack with `docker compose down`. The named `cassandra_data` volume persists between runs.

## Source and design notes

| Area | Files |
| --- | --- |
| Python services | [Hybrid feed](src/stage5_hybrid_feed.py), [Personalized feed](src/stage6_personalized_feed.py) |
| CQL schemas | [Feed storage](cql/02_stage5_hybrid_feed.cql), [Interaction logging](cql/03_stage6_logging.cql) |
| Integration checks | [Feed retrieval and writes](tests/test_stage5.py), [Ranking and CTR](tests/test_stage6.py) |
| Implementation reports | [Hybrid fan-out](Stage5_Hybrid_Feed.pdf), [Personalization and tracking](Stage6_Personalized_Feed.pdf) |
