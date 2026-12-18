import time
from datetime import datetime, timezone
from typing import List, Tuple
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args

# Import the Stage 5 service to reuse the hybrid feed logic.
from stage5_hybrid_feed import Stage5HybridService, Post

class Stage6PersonalizedService:
    """
    Service implementation for Stage 6.
    Handles personalized feed ranking based on user interests and logs interaction events.
    """

    def __init__(self, session):
        self.session = session

        # Composition: Reuse Stage 5 logic for candidate generation.
        self.hybrid_service = Stage5HybridService(session)

        # Prepare statements for logging events to ensure high performance.
        self.stmt_insert_impression = self.session.prepare("""
            INSERT INTO ravand.impressions (user_id, day_bucket, shown_at, post_id, author_id)
            VALUES (?, ?, ?, ?, ?)
        """)

        self.stmt_insert_click = self.session.prepare("""
            INSERT INTO ravand.clicks (user_id, day_bucket, clicked_at, post_id, author_id)
            VALUES (?, ?, ?, ?, ?)
        """)

        # Statement to fetch user interests.
        self.stmt_get_user_interests = self.session.prepare(
            "SELECT interests FROM ravand.users WHERE user_id = ?"
        )

    def _score_and_rank_posts(self, candidates: List[Post], user_interests: set, ref_time: datetime) -> List[Post]:
        """
        Calculates a score for each post based on explicit factors:
        1. Interest Match: +10 points if the post topic is in user interests.
        2. Recency: Up to +5 points based on how recent the post is (decays over 50 hours).
        This creates a clear, explainable ranking model.
        """
        scored_posts = []
        for post in candidates:
            score = 0.0

            # Factor 1: Interest Match (Weight: 10 points)
            if user_interests and post.topic in user_interests:
                score += 10.0

            # Factor 2: Recency (Weight: up to 5 points)
            # Calculate how many hours old the post is relative to reference time.
            post_time = post.published_at
            if post_time.tzinfo is None:
                post_time = post_time.replace(tzinfo=timezone.utc)


            hours_old = (ref_time - post_time).total_seconds() / 3600.0
            # Newer posts get closer to 5 points, older posts decay towards 0.
            recency_score = max(0.0, 5.0 - (hours_old / 10.0))
            score += recency_score

            # Store score, published_at, and post object for sorting.
            scored_posts.append((score, post.published_at, post))

        # Sort descending by score, then descending by published_at.
        scored_posts.sort(key=lambda x: (x[0], x[1]), reverse=True)

        # Extract the Post objects from the sorted tuples.
        return [item[2] for item in scored_posts]

    def get_personalized_feed(self, user_id: str, ref_time: datetime, limit: int = 20) -> Tuple[List[Post], float]:
        """
        Retrieves the personalized feed:
        1. Fetches user interests.
        2. Fetches up to 100 candidates from the Stage 5 hybrid feed.
        3. Ranks and selects the top 20 posts.
        4. Concurrently logs impression events to Cassandra.
        """
        t_start = time.perf_counter()
        if ref_time.tzinfo is None:
            ref_time = ref_time.replace(tzinfo=timezone.utc)

        # Fetch user interests.
        user_row = self.session.execute(self.stmt_get_user_interests, (user_id,)).one()
        user_interests = user_row.interests if user_row and user_row.interests else set()

        # Fetch 100 candidates from the Stage 5 service.
        candidates, _ = self.hybrid_service.get_hybrid_feed(user_id, ref_time, limit=100)

        if not candidates:
            return [], (time.perf_counter() - t_start) * 1000

        # Rank candidates and select the top posts.
        ranked_posts = self._score_and_rank_posts(candidates, user_interests, ref_time)
        final_feed = ranked_posts[:limit]

        # Log impression events to Cassandra.
        day_bucket = ref_time.date()
        write_params = [
            (user_id, day_bucket, ref_time, post.post_id, post.author_id)
            for post in final_feed
        ]

        # Use concurrent execution to minimize network latency during logging.
        results = execute_concurrent_with_args(
            self.session,
            self.stmt_insert_impression,
            write_params,
            concurrency=20
        )
        #Check for failures in concurrent writes
        for success, _ in results:
            if not success:
               print("[WARNING] Failed to log an impression to Cassandra.")

        total_time = (time.perf_counter() - t_start) * 1000
        return final_feed, total_time

    def record_click(self, user_id: str, post_id: str, author_id: str, click_time: datetime, day_bucket: datetime.date = None):
        """
        Logs a click event to the database.
        """
        if click_time.tzinfo is None:
            click_time = click_time.replace(tzinfo=timezone.utc)

        if day_bucket is None:
            day_bucket = click_time.date()


        self.session.execute(
            self.stmt_insert_click,
            (user_id, day_bucket,  click_time, post_id, author_id)
        )
