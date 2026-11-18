"""End-to-end integration tests for PostgreSQL warehouse, Cold->Warm serving, and Flume->HDFS bridge."""
from __future__ import annotations

import json
import os
import sys
import time
import unittest
import uuid
from pathlib import Path

from fastapi.testclient import TestClient

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from apps.api.main import app, db_pool  # noqa: E402
from apps.api.recommender import CATEGORIES  # noqa: E402


class DemoSystemTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.client_cm = TestClient(app)
        cls.client = cls.client_cm.__enter__()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.client_cm.__exit__(None, None, None)

    def test_01_health_and_warehouse_counts(self) -> None:
        resp = self.client.get("/api/health")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertTrue(data["db_ok"])
        counts = data["warehouse_counts"]
        self.assertEqual(counts["items"], 584763)
        self.assertGreaterEqual(counts["users"], 900)
        self.assertGreaterEqual(counts["reviews"], 20000)
        for cat in CATEGORIES:
            self.assertTrue(data["serving_ready"][cat], f"Serving artifacts missing for {cat}")

    def test_02_catalog_search_and_detail(self) -> None:
        resp = self.client.get("/api/items", params={"category": "All_Beauty", "page": 1, "page_size": 5})
        self.assertEqual(resp.status_code, 200)
        payload = resp.json()
        self.assertEqual(payload["total"], 102003)
        self.assertEqual(len(payload["items"]), 5)
        asin = payload["items"][0]["parent_asin"]

        det = self.client.get(f"/api/items/All_Beauty/{asin}")
        self.assertEqual(det.status_code, 200)
        self.assertEqual(det.json()["item"]["parent_asin"], asin)

    def test_03_cold_to_warm_transition_and_negative_rating_policy(self) -> None:
        test_cat = "All_Beauty"
        created = self.client.post(
            "/api/users/create",
            json={"category": test_cat, "persona_label": "UnitTest Cold User"},
        )
        self.assertEqual(created.status_code, 200)
        c_data = created.json()
        uid = c_data["user"]["user_id"]
        try:
            self.assertEqual(c_data["user"]["user_type"], "cold")
            self.assertEqual(c_data["serving_mode"], "cold_popularity_fallback")
            self.assertTrue(all(r["is_fallback"] for r in c_data["recommendations"]))

            # Pick 2 distinct items from catalog
            items = self.client.get("/api/items", params={"category": test_cat, "page_size": 5}).json()["items"]
            low_asin = items[0]["parent_asin"]
            high_asin = items[1]["parent_asin"]

            # Low rating (1 star) must NOT turn Cold user into Warm or be counted as positive preference
            low_resp = self.client.post(
                "/api/interactions",
                json={
                    "category": test_cat,
                    "user_id": uid,
                    "parent_asin": low_asin,
                    "event_type": "rate",
                    "rating": 1.0,
                    "auto_flush_flume": False,
                },
            )
            self.assertEqual(low_resp.status_code, 200)
            low_json = low_resp.json()
            self.assertEqual(low_json["user"]["user_type"], "cold")
            self.assertFalse(low_json["transitioned_cold_to_warm"])
            rec_asins_after_low = [r["parent_asin"] for r in low_json["recommendations"]]
            self.assertNotIn(low_asin, rec_asins_after_low)

            # Positive rating (5 stars) transitions Cold -> Warm immediately
            high_resp = self.client.post(
                "/api/interactions",
                json={
                    "category": test_cat,
                    "user_id": uid,
                    "parent_asin": high_asin,
                    "event_type": "rate",
                    "rating": 5.0,
                    "review_title": "Test positive review",
                    "review_text": "Works really well for integration check.",
                    "auto_flush_flume": False,
                },
            )
            self.assertEqual(high_resp.status_code, 200)
            high_json = high_resp.json()
            self.assertTrue(high_json["transitioned_cold_to_warm"])
            self.assertEqual(high_json["user"]["user_type"], "warm")
            self.assertEqual(high_json["serving_mode"], "warm_personalized")
            self.assertFalse(any(r["is_fallback"] for r in high_json["recommendations"]))
            self.assertNotIn(high_asin, [r["parent_asin"] for r in high_json["recommendations"]])
            self.assertNotIn(low_asin, [r["parent_asin"] for r in high_json["recommendations"]])
        finally:
            with db_pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM recommendations WHERE category = %s AND user_id = %s", (test_cat, uid))
                    cur.execute("DELETE FROM reviews WHERE category = %s AND user_id = %s", (test_cat, uid))
                    cur.execute("DELETE FROM users WHERE category = %s AND user_id = %s", (test_cat, uid))
                conn.commit()

    def test_03b_session_reset_and_champion_metadata(self) -> None:
        health = self.client.get("/api/health").json()
        self.assertEqual(health["champions"]["All_Beauty"]["model_key"], "content")
        self.assertEqual(health["champions"]["Video_Games"]["model_key"], "tt2")
        self.assertEqual(health["champions"]["Industrial_and_Scientific"]["model_key"], "als")

        # Create temp app user and reset All_Beauty session
        created = self.client.post("/api/users/create", json={"category": "All_Beauty", "persona_label": "ResetTemp"})
        self.assertEqual(created.status_code, 200)
        reset_resp = self.client.post("/api/session/reset", json={"category": "All_Beauty"})
        self.assertEqual(reset_resp.status_code, 200)
        self.assertEqual(reset_resp.json()["status"], "ok")
        users = self.client.get("/api/users", params={"category": "All_Beauty"}).json()
        self.assertFalse(any(u["persona_label"] == "ResetTemp" for u in users))

    def test_04_benchmark_endpoints(self) -> None:
        ov = self.client.get("/api/benchmark/overview")
        self.assertEqual(ov.status_code, 200)
        ov_data = ov.json()
        self.assertEqual(ov_data["silver_summary"]["silver_reviews_clean"], 10395239)
        self.assertEqual(len(ov_data["blair_comparison"]), 3)

        for cat in CATEGORIES:
            cat_resp = self.client.get(f"/api/benchmark/{cat}")
            self.assertEqual(cat_resp.status_code, 200)
            self.assertGreaterEqual(len(cat_resp.json()["warm_leaderboard"]), 9)

    def test_05_flume_flush_and_hdfs_ingestion(self) -> None:
        if os.environ.get("RUN_FLUME_LIVE_TEST") != "1":
            self.skipTest("Set RUN_FLUME_LIVE_TEST=1 to flush a live test event to Flume & HDFS.")
        test_cat = "All_Beauty"
        uid = f"app_flume_test_{uuid.uuid4().hex[:6]}"
        items = self.client.get("/api/items", params={"category": test_cat, "page_size": 2}).json()["items"]
        asin = items[0]["parent_asin"]

        created = self.client.post("/api/users/create", json={"category": test_cat, "persona_label": uid})
        created_uid = created.json()["user"]["user_id"]
        try:
            inter = self.client.post(
                "/api/interactions",
                json={
                    "category": test_cat,
                    "user_id": created_uid,
                    "parent_asin": asin,
                    "event_type": "buy_sim",
                    "rating": 5.0,
                    "auto_flush_flume": False,
                },
            )
            self.assertEqual(inter.status_code, 200)
            ev_id = inter.json()["event_id"]

            flush = self.client.post("/api/flume/flush")
            self.assertEqual(flush.status_code, 200)
            f_res = flush.json()["flush_result"]
            self.assertTrue(f_res["flushed"])
            filename = f_res["filename"]
            spool_path = Path(f_res["spool_path"])

            # Wait up to 25s for Flume spooldir to ingest (.COMPLETED) and HDFS sink to roll/idle-close
            completed_path = spool_path.with_name(filename + ".COMPLETED")
            deadline = time.monotonic() + 25.0
            while time.monotonic() < deadline:
                if completed_path.is_file():
                    break
                time.sleep(0.5)
            self.assertTrue(completed_path.is_file(), f"Flume did not mark {filename} as .COMPLETED in time")

            # Verify WebHDFS directory created under /project/raw/web_events/v1
            st_deadline = time.monotonic() + 20.0
            found_finalized = False
            while time.monotonic() < st_deadline:
                st = self.client.get("/api/flume/status").json()
                batches = st.get("hdfs", {}).get("batches", [])
                for b in batches:
                    if any(f["state"] == "FINALIZED" for f in b.get("files", [])):
                        found_finalized = True
                        break
                if found_finalized:
                    break
                time.sleep(1.5)
            self.assertTrue(found_finalized, "HDFS Sink did not finalize events-*.jsonl within timeout")

            # Verify event_id appears in PostgreSQL as synced
            with db_pool.connection() as conn:
                row = conn.execute("SELECT flume_synced FROM reviews WHERE event_id = %s", (ev_id,)).fetchone()
                self.assertTrue(row["flume_synced"])
        finally:
            with db_pool.connection() as conn:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM recommendations WHERE category = %s AND user_id = %s", (test_cat, created_uid))
                    cur.execute("DELETE FROM reviews WHERE category = %s AND user_id = %s", (test_cat, created_uid))
                    cur.execute("DELETE FROM users WHERE category = %s AND user_id = %s", (test_cat, created_uid))
                conn.commit()


if __name__ == "__main__":
    unittest.main()
