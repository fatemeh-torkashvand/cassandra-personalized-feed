import time
from datetime import datetime, timedelta, timezone
from dataclasses import dataclass
from typing import List, Tuple, Dict
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args

# Data structures for posts and publishing events.
@dataclass
class Post:
    post_id: str
    author_id: str
    published_at: datetime
    content: str
    topic: str

@dataclass
class PublishEvent:
    post_id: str
    author_id: str
    published_at: datetime
    content: str
    topic: str

# Data structures for performance metrics.
@dataclass
class PublishMetrics:
    logical_writes: int
    followers_count: int
    is_celebrity: bool

@dataclass
class ReadMetrics:
    feed_db_reads: int
    celeb_db_reads: int
    rows_fetched: int
    total_time_ms: float
    is_degraded: bool = False # Added to track failure scenarios


class Stage5HybridService:
    """Service class implementing the Hybrid Fan-out architecture."""

    def __init__(self, session):
        self.session = session

        # Write path statements.
        self.stmt_insert_author_post = self.session.prepare("""
            INSERT INTO ravand.posts_by_author
            (author_id, day_bucket, published_at, post_id, content, topic)
            VALUES (?, ?, ?, ?, ?, ?)
        """)
        self.stmt_get_user_info = self.session.prepare(
            "SELECT is_celebrity FROM ravand.users WHERE user_id = ?"
        )
        self.stmt_get_followers = self.session.prepare(
            "SELECT follower_id FROM ravand.author_followers WHERE author_id = ?"
        )
        self.stmt_insert_user_feed = self.session.prepare("""
            INSERT INTO ravand.user_feed
            (user_id, day_bucket, published_at, post_id, author_id, content, topic)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """)

        # Read path statements.
        self.stmt_get_follows = self.session.prepare(
            "SELECT author_id, author_is_celebrity FROM ravand.user_follows WHERE follower_id = ?"
        )
        self.stmt_get_precomputed_feed = self.session.prepare("""
            SELECT post_id, author_id, published_at, content, topic
            FROM ravand.user_feed
            WHERE user_id = ? AND day_bucket = ? AND published_at >= ? AND published_at < ?
            LIMIT ?
        """)
        self.stmt_get_celebrity_posts = self.session.prepare("""
            SELECT post_id, author_id, published_at, content, topic
            FROM ravand.posts_by_author
            WHERE author_id = ? AND day_bucket = ? AND published_at >= ? AND published_at < ?
            LIMIT ?
        """)

    @staticmethod
    def _get_day_buckets_desc(start_time: datetime, end_time: datetime) -> List[datetime.date]:
        """Generates daily buckets from the newest date to the oldest."""
        buckets = []
        current_date = end_time.date()
        start_date = start_time.date()
        while current_date >= start_date:
            buckets.append(current_date)
            current_date -= timedelta(days=1)
        return buckets

    @staticmethod
    def calculate_celebrity_score(followers_count: int, posts_per_hour: float, reader_activity_score: float) -> float:
        """
        Implements the Engineering Decision Triangle (Slide 14).
        Evaluates if a user is a celebrity based on:
        1. Follower count (Write amplification risk)
        2. Post publication rate (Queue bottleneck risk)
        3. Reader activity (Read load risk)
        """
        # Weights are simulated to demonstrate the concept.
        weight_followers = 0.5
        weight_rate = 0.3
        weight_activity = 0.2

        # Normalizing factors for rate and activity to match follower scale
        normalized_rate = posts_per_hour * 100
        normalized_activity = reader_activity_score * 0.1

        score = (followers_count * weight_followers) + \
                (normalized_rate * weight_rate) + \
                (normalized_activity * weight_activity)

        return score

    def process_publish_event(self, event: PublishEvent, concurrency: int = 16) -> PublishMetrics:
        """
        Executes the write path.
        Stores the post in the primary table. If the author is a regular user,
        it executes Fan-out on Write to their followers' precomputed feeds.
        """
        if event.published_at.tzinfo is None:
            event.published_at = event.published_at.replace(tzinfo=timezone.utc)
        day_bucket = event.published_at.date()

        # Insert post into the author's partition.
        self.session.execute(
            self.stmt_insert_author_post,
            (event.author_id, day_bucket, event.published_at, event.post_id, event.content, event.topic)
        )
        logical_writes = 1

        # Check user status.
        user_row = self.session.execute(self.stmt_get_user_info, (event.author_id,)).one()
        is_celebrity = user_row.is_celebrity if user_row else False
        followers_count = 0

        # Execute Fan-out on Write only for non-celebrities.
        if not is_celebrity:
            follower_rows = list(self.session.execute(self.stmt_get_followers, (event.author_id,)))
            followers = [r.follower_id for r in follower_rows]
            followers_count = len(followers)

            if followers:
                write_params = [
                    (f_id, day_bucket, event.published_at, event.post_id, event.author_id, event.content, event.topic)
                    for f_id in followers
                ]
                execute_concurrent_with_args(
                    self.session, self.stmt_insert_user_feed, write_params, concurrency=concurrency
                )
                logical_writes += followers_count

        return PublishMetrics(logical_writes, followers_count, is_celebrity)

    def get_hybrid_feed(self, user_id: str, ref_time: datetime, limit: int = 20) -> Tuple[List[Post], ReadMetrics]:
        """
        Executes the read path.
        Combines the precomputed feed (for regular users) with live queries (for celebrities).
        """
        t_start = time.perf_counter()
        if ref_time.tzinfo is None:
            ref_time = ref_time.replace(tzinfo=timezone.utc)
        start_time = ref_time - timedelta(hours=48)

        # Fetch the list of followed authors.
        follow_rows = list(self.session.execute(self.stmt_get_follows, (user_id,)))

        if not follow_rows:
            return [], ReadMetrics(0, 0, 0, (time.perf_counter() - t_start) * 1000)

        # Separate followed authors into regular and celebrity groups based on the denormalized flag.
        normal_authors = set()
        celebrity_authors = set()
        for row in follow_rows:
            if row.author_is_celebrity:
                celebrity_authors.add(row.author_id)
            else:
                normal_authors.add(row.author_id)

        collected_posts: Dict[str, Post] = {}
        feed_reads, celeb_reads, rows_fetched = 0, 0, 0
        is_degraded = False
        day_buckets = self._get_day_buckets_desc(start_time, ref_time)

        # Fetch from precomputed feed.
        if normal_authors:
            for bucket in day_buckets:
                rows = list(self.session.execute(
                    self.stmt_get_precomputed_feed, 
                    (user_id, bucket, start_time, ref_time, limit)
                ))
                feed_reads += 1
                rows_fetched += len(rows)
                for r in rows:
                    if r.post_id not in collected_posts:
                        collected_posts[r.post_id] = Post(r.post_id, r.author_id, r.published_at, r.content, r.topic)

        # Fetch live from celebrity posts.
        if celebrity_authors:
            query_params = [
                (author_id, bucket, start_time, ref_time, limit)
                for author_id in celebrity_authors
                for bucket in day_buckets
            ]
            celeb_reads += len(query_params)

            try:
                results = execute_concurrent_with_args(
                    self.session, self.stmt_get_celebrity_posts, query_params, concurrency=16
                )
                for success, rows in results:
                    if success:
                        row_list = list(rows)
                        rows_fetched += len(row_list)
                        for r in row_list:
                            if r.post_id not in collected_posts:
                                collected_posts[r.post_id] = Post(r.post_id, r.author_id, r.published_at, r.content, r.topic)
                    else:
                        # If one specific query fails
                        is_degraded = True
                        print("[WARNING] Graceful degradation triggered: One celebrity query failed.")
            except Exception as e:
                # If the entire concurrent execution fails (e.g., node down)
                is_degraded = True
                print(f"[WARNING] Graceful degradation triggered: Celebrity fetch failed entirely. {e}")

        # Merge and sort, then apply the limit.
        sorted_posts = sorted(collected_posts.values(), key=lambda p: (p.published_at, p.post_id), reverse=True)
        total_ms = (time.perf_counter() - t_start) * 1000

        return sorted_posts[:limit], ReadMetrics(feed_reads, celeb_reads, rows_fetched, total_ms, is_degraded)
