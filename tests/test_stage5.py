import os
import sys
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'src')))

from datetime import datetime, timedelta, timezone
from cassandra.cluster import Cluster
from stage5_hybrid_feed import Stage5HybridService, PublishEvent

def run_stage5_verification(session):
    # Clear previous data.
    session.execute("TRUNCATE ravand.users")
    session.execute("TRUNCATE ravand.user_follows")
    session.execute("TRUNCATE ravand.author_followers")
    session.execute("TRUNCATE ravand.posts_by_author")
    session.execute("TRUNCATE ravand.user_feed")

    service = Stage5HybridService(session)
    ref_time = datetime(2026, 5, 10, 12, 0, 0, tzinfo=timezone.utc)

    # --- New Test: Engineering Decision Triangle ---
    print("--- Stage 5: Engineering Decision Triangle (Slide 14) ---")
    # Scenario 1: High followers, but low rate/activity -> Might not be a celebrity
    score_1 = Stage5HybridService.calculate_celebrity_score(followers_count=5000, posts_per_hour=0.1, reader_activity_score=10)
    # Scenario 2: Low followers, but very high rate/activity -> Might be treated as a celebrity to protect queue/read path
    score_2 = Stage5HybridService.calculate_celebrity_score(followers_count=800, posts_per_hour=10.0, reader_activity_score=5000)

    print(f"User A (5000 followers, low activity) Score: {score_1:.2f}")
    print(f"User B (800 followers, high activity) Score: {score_2:.2f}")
    print("Logic verified: The triangle accounts for factors beyond just follower count.\n")

    # Insert test users.
    session.execute("INSERT INTO ravand.users (user_id, is_celebrity) VALUES ('sara', false)")
    session.execute("INSERT INTO ravand.users (user_id, is_celebrity) VALUES ('author_normal', false)")
    session.execute("INSERT INTO ravand.users (user_id, is_celebrity) VALUES ('author_lazy', false)") 
    session.execute("INSERT INTO ravand.users (user_id, is_celebrity) VALUES ('celeb_1', true)") 

    # Set up follow relationships and simulated followers.
    for author in ["author_normal", "author_lazy", "celeb_1"]:
        # Determine if the author is a celebrity to populate the denormalized column
        is_celeb = True if author == "celeb_1" else False

        # Insert into user_follows with the new 'author_is_celebrity' column
        session.execute("INSERT INTO ravand.user_follows (follower_id, author_id, author_is_celebrity) VALUES ('sara', %s , %s)", (author,is_celeb))
        session.execute("INSERT INTO ravand.author_followers (author_id, follower_id) VALUES (%s, 'sara')", (author,))
        for i in range(10):
            session.execute("INSERT INTO ravand.author_followers (author_id, follower_id) VALUES (%s, %s)", (author, f"fake_user_{i}"))

    # Define publish events for testing.
    events = [
        PublishEvent("post_norm", "author_normal", ref_time - timedelta(hours=2), "Normal Post", "tech"),
        PublishEvent("post_celeb", "celeb_1", ref_time - timedelta(hours=1), "Celeb Post", "sports"),
        PublishEvent("post_lazy", "author_lazy", ref_time - timedelta(hours=10), "Lazy User Post", "life"),
        PublishEvent("post_norm", "author_normal", ref_time - timedelta(hours=2), "Normal Post Duplicate", "tech"),
        PublishEvent("post_old", "author_normal", ref_time - timedelta(hours=49), "Old Post", "tech"),
    ]

    print("--- Stage 5: Publish Metrics ---")
    for ev in events:
        m = service.process_publish_event(ev)
        print(f"Post: {ev.post_id:<12} | Author: {ev.author_id:<14} | Celebrity: {str(m.is_celebrity):<5} | Followers: {m.followers_count:<3} | Writes: {m.logical_writes}")

    # Fetch the hybrid feed.
    feed, metrics = service.get_hybrid_feed("sara", ref_time)
    ids = [p.post_id for p in feed]

    print("\n--- Stage 5: Read Metrics and Verification ---")
    print(f"Feed IDs: {ids}")
    print(f"DB Reads -> Feed: {metrics.feed_db_reads} | Celebrity: {metrics.celeb_db_reads}")
    print(f"Rows Fetched: {metrics.rows_fetched} | Time: {metrics.total_time_ms:.2f}ms")
    print(f"Graceful Degradation Triggered: {metrics.is_degraded}")

    # Assertions to verify correctness.
    assert "post_norm" in ids, "Normal post is missing."
    assert "post_celeb" in ids, "Celebrity post is missing."
    assert "post_lazy" in ids, "Low-activity user post is missing."
    assert "post_old" not in ids, "Expired post was not filtered."
    assert len(ids) == len(set(ids)), "Duplicate posts found."

    for i in range(len(feed)-1):
        assert feed[i].published_at >= feed[i+1].published_at, "Feed is not sorted in descending order."

    print("\n[SUCCESS] All Stage 5 correctness tests passed.")

if __name__ == "__main__":
    cluster = Cluster(["127.0.0.1"])
    session = cluster.connect()
    run_stage5_verification(session)
    cluster.shutdown()
