import sys
import os
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'src')))

from datetime import datetime, timedelta, timezone
from cassandra.cluster import Cluster
from stage5_hybrid_feed import PublishEvent
from stage6_personalized_feed import Stage6PersonalizedService

def run_stage6_verification(session):
    # Truncate tables to ensure a clean state for testing.
    session.execute("TRUNCATE ravand.users")
    session.execute("TRUNCATE ravand.user_follows")
    session.execute("TRUNCATE ravand.author_followers")
    session.execute("TRUNCATE ravand.posts_by_author")
    session.execute("TRUNCATE ravand.user_feed")
    session.execute("TRUNCATE ravand.impressions")
    session.execute("TRUNCATE ravand.clicks")

    service = Stage6PersonalizedService(session)
    ref_time = datetime(2026, 5, 10, 12, 0, 0, tzinfo=timezone.utc)

    print("--- Stage 6: Personalized Feed Verification ---")

    # Create test users with different interests.
    # Sara is interested in 'tech', Reza is interested in 'travel'.
    session.execute("INSERT INTO ravand.users (user_id, is_celebrity, interests) VALUES ('sara', false, {'tech', 'ai'})")
    session.execute("INSERT INTO ravand.users (user_id, is_celebrity, interests) VALUES ('reza', false, {'travel', 'nature'})")

    session.execute("INSERT INTO ravand.users (user_id, is_celebrity) VALUES ('author_tech', false)")
    session.execute("INSERT INTO ravand.users (user_id, is_celebrity) VALUES ('author_travel', false)")

    # Set up follow relationships for both users.
    for user in ["sara", "reza"]:
        for author in ["author_tech", "author_travel"]:
            session.execute("INSERT INTO ravand.user_follows (follower_id, author_id, author_is_celebrity) VALUES (%s, %s, false)", (user, author))
            session.execute("INSERT INTO ravand.author_followers (author_id, follower_id) VALUES (%s, %s)", (author, user))

    # Publish sample posts (mix of tech and travel topics).
    events = [
        PublishEvent("post_tech_1", "author_tech", ref_time - timedelta(hours=2), "AI news", "tech"),
        PublishEvent("post_travel_1", "author_travel", ref_time - timedelta(hours=1), "Paris trip", "travel"),
        PublishEvent("post_tech_2", "author_tech", ref_time - timedelta(hours=5), "Python release", "tech"),
    ]
    for ev in events:
        service.hybrid_service.process_publish_event(ev)

    # Retrieve and verify the personalized feed for user 'sara' (Tech).
    print("\n--- Fetching feed for Sara (Tech Enthusiast) ---")
    sara_feed, _ = service.get_personalized_feed("sara", ref_time, limit=20)
    sara_ids = [p.post_id for p in sara_feed]
    print(f"Sara's Feed: {sara_ids}")

    # Sara should see Tech posts first.
    assert sara_ids[0] == "post_tech_1", "Ranking Error for Sara: Tech post should be first."
    assert sara_ids[1] == "post_tech_2", "Ranking Error for Sara: Tech post should be second."

    # Retrieve and verify the personalized feed for user 'reza' (Travel).
    print("\n--- Fetching feed for Reza (Travel Enthusiast) ---")
    reza_feed, _ = service.get_personalized_feed("reza", ref_time, limit=20)
    reza_ids = [p.post_id for p in reza_feed]
    print(f"Reza's Feed: {reza_ids}")

    # Reza should see the Travel post first, despite it being older than post_tech_1, because of the interest weight.
    assert reza_ids[0] == "post_travel_1", "Ranking Error for Reza: Travel post should be first."

    print("\n[SUCCESS] Two-user verification passed. Feed rankings are distinct and correct.")

    # Simulate user clicking on the top two posts (Sara).
    service.record_click("sara", "post_tech_1", "author_tech", ref_time + timedelta(minutes=1), day_bucket=ref_time.date())
    service.record_click("sara", "post_tech_2", "author_tech", ref_time + timedelta(minutes=2), day_bucket=ref_time.date())
    print("Simulated 2 clicks for Sara on the recommended tech posts.")

    # Calculate Click-Through Rate (CTR) by querying Cassandra.
    day_bucket = ref_time.date()

    # For Sara
    imp_count_sara = session.execute(
        "SELECT COUNT(*) FROM ravand.impressions WHERE user_id='sara' AND day_bucket=%s", 
        (day_bucket,)
    ).one().count

    click_count_sara = session.execute(
        "SELECT COUNT(*) FROM ravand.clicks WHERE user_id='sara' AND day_bucket=%s", 
        (day_bucket,)
    ).one().count

    ctr_sara = (click_count_sara / imp_count_sara * 100) if imp_count_sara > 0 else 0.0

    print("\n--- Stage 6: CTR Analytics (OLTP Simulation) ---")
    print(f"Sara's Impressions Logged: {imp_count_sara}")
    print(f"Sara's Clicks Logged: {click_count_sara}")
    print(f"Sara's CTR: {ctr_sara:.2f}%")

    # Verify event logging and CTR calculation.
    assert imp_count_sara == 3, "Impression logging failed."
    assert click_count_sara == 2, "Click logging failed."
    assert round(ctr_sara, 2) == 66.67, "CTR calculation is incorrect."

    print("\n[SUCCESS] All Stage 6 correctness tests and Analytics passed.")


if __name__ == "__main__":
    cluster = Cluster(["127.0.0.1"])
    session = cluster.connect()
    run_stage6_verification(session)
    cluster.shutdown()
