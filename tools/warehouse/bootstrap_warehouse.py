"""Bootstrap PostgreSQL Serving Warehouse (Method 1) and lightweight sparse serving indices."""
from __future__ import annotations

import argparse
import hashlib
import heapq
import html
import json
import math
import os
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import psycopg
import pyarrow.parquet as pq
from scipy import sparse
from sklearn.feature_extraction.text import TfidfVectorizer

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from apps.api.recommender import (  # noqa: E402
    CATEGORIES,
    AnchorSignal,
    CategoryServingIndex,
    compute_interaction_weight,
)

DEFAULT_GOLD_EXPORT = (
    PROJECT_ROOT
    / "outputs"
    / "processing"
    / "gold_training"
    / "gold_training_export_v1_566ed959afa207d6"
)
DEFAULT_STAGING = PROJECT_ROOT / "data" / "staging" / "amazon-reviews-2023"
DEFAULT_SERVING = PROJECT_ROOT / "artifacts" / "serving"
SCHEMA_PATH = Path(__file__).resolve().with_name("schema.sql")
DEFAULT_DSN = os.environ.get(
    "WAREHOUSE_DSN",
    "postgresql://bigdata:bigdata_rcm@127.0.0.1:5432/rcm_warehouse",
)

TEST_START_MS = 1640995200000  # 2022-01-01T00:00:00Z
TEST_END_MS = 1656633600000    # 2022-07-01T00:00:00Z
PRICE_RE = re.compile(r"^\s*\$?\s*([0-9]+(?:,[0-9]{3})*(?:\.[0-9]+)?)\s*$")
TAG_RE = re.compile(r"<[^>]+>")


def _clean_text_snippet(parts: list[str], limit: int = 2000) -> str | None:
    seen: set[str] = set()
    cleaned: list[str] = []
    for raw in parts:
        if not isinstance(raw, str):
            continue
        text = TAG_RE.sub(" ", html.unescape(raw))
        text = " ".join(text.split())
        if text and text not in seen:
            seen.add(text)
            cleaned.append(text)
    if not cleaned:
        return None
    joined = "\n".join(cleaned)
    return joined[:limit]


def _parse_price(raw_price: Any) -> tuple[float | None, str]:
    if isinstance(raw_price, bool) or raw_price is None:
        return None, "missing"
    if isinstance(raw_price, (int, float)):
        val = float(raw_price)
        return (val, "present") if math.isfinite(val) and val >= 0 else (None, "invalid")
    if isinstance(raw_price, str):
        m = PRICE_RE.match(raw_price)
        if m:
            val = float(m.group(1).replace(",", ""))
            if math.isfinite(val) and val >= 0:
                return val, "present"
    return None, "missing"


def _pick_image_url(images: Any) -> str | None:
    if not isinstance(images, list) or not images:
        return None
    main_first = sorted(
        (img for img in images if isinstance(img, dict)),
        key=lambda x: 0 if x.get("variant") == "MAIN" else 1,
    )
    for img in main_first:
        for key in ("large", "hi_res", "thumb"):
            url = img.get(key)
            if isinstance(url, str) and url.startswith("http"):
                return url
    return None


def _stable_event_id(category: str, user_id: str, parent_asin: str, ts_ms: int, split: str) -> str:
    raw = f"{category}|{split}|{user_id}|{parent_asin}|{ts_ms}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:40]


def _load_parquet_dir(directory: Path, columns: list[str] | None = None) -> pd.DataFrame:
    files = sorted(directory.glob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"No parquet files found under {directory}")
    table = pq.read_table(files, columns=columns)
    return table.to_pandas()


def _stream_item_metadata(
    meta_path: Path,
    candidate_asins: dict[str, int],
) -> dict[str, dict[str, Any]]:
    records: dict[str, dict[str, Any]] = {}
    with meta_path.open("r", encoding="utf-8") as stream:
        for line in stream:
            if not line.strip():
                continue
            obj = json.loads(line)
            asin = obj.get("parent_asin")
            if asin not in candidate_asins:
                continue
            price, price_status = _parse_price(obj.get("price"))
            avg_raw = obj.get("average_rating")
            avg_rating = (
                float(avg_raw)
                if isinstance(avg_raw, (int, float)) and not isinstance(avg_raw, bool) and math.isfinite(avg_raw)
                else None
            )
            rnum_raw = obj.get("rating_number")
            rating_number = (
                int(rnum_raw)
                if isinstance(rnum_raw, (int, float)) and not isinstance(rnum_raw, bool) and rnum_raw >= 0
                else 0
            )
            desc_parts: list[str] = []
            if isinstance(obj.get("features"), list):
                desc_parts.extend(str(x) for x in obj["features"])
            if isinstance(obj.get("description"), list):
                desc_parts.extend(str(x) for x in obj["description"])
            elif isinstance(obj.get("description"), str):
                desc_parts.append(obj["description"])
            title_raw = obj.get("title")
            title = " ".join(str(title_raw).split()) if title_raw else str(asin)
            if not title:
                title = str(asin)
            records[asin] = {
                "parent_asin": asin,
                "item_idx": candidate_asins[asin],
                "title": title[:512],
                "main_category": str(obj.get("main_category"))[:128] if obj.get("main_category") else None,
                "store": str(obj.get("store"))[:256] if obj.get("store") else None,
                "price": price,
                "price_status": price_status,
                "average_rating": avg_rating,
                "rating_number": rating_number,
                "image_url": _pick_image_url(obj.get("images")),
                "description": _clean_text_snippet(desc_parts, limit=1800),
            }
    return records


def _build_serving_index(
    category: str,
    gold_cat_dir: Path,
    serving_cat_dir: Path,
    meta_records: dict[str, dict[str, Any]],
) -> tuple[np.ndarray, dict[str, int], np.ndarray]:
    serving_cat_dir.mkdir(parents=True, exist_ok=True)
    items_df = _load_parquet_dir(gold_cat_dir / "test" / "items", ["parent_asin", "item_idx"])
    items_df = items_df.sort_values("item_idx").reset_index(drop=True)
    item_asins = np.asarray([str(x) for x in items_df["parent_asin"].tolist()], dtype=np.str_)
    n_items = len(item_asins)
    asin_to_idx = {str(asin): idx for idx, asin in enumerate(item_asins)}

    users_df = _load_parquet_dir(gold_cat_dir / "test" / "users", ["user_idx"])
    n_users = int(len(users_df))
    del users_df

    pairs_df = _load_parquet_dir(gold_cat_dir / "test" / "train_pairs", ["user_idx", "item_idx"])
    rows = pairs_df["user_idx"].to_numpy(np.int32)
    cols = pairs_df["item_idx"].to_numpy(np.int32)
    del pairs_df

    raw_mat = sparse.csr_matrix(
        (np.ones(len(rows), dtype=np.float32), (rows, cols)),
        shape=(n_users, n_items),
        dtype=np.float32,
    )
    raw_mat.sum_duplicates()

    item_counts = np.asarray(raw_mat.sum(axis=0)).ravel().astype(np.float32)
    user_counts = np.asarray(raw_mat.sum(axis=1)).ravel().astype(np.float32)

    popularity_order = np.lexsort((np.arange(n_items), -item_counts)).astype(np.int32)
    max_pop = float(item_counts.max()) if item_counts.size and item_counts.max() > 0 else 1.0
    popularity_scores = (np.log1p(item_counts) / math.log1p(max_pop)).astype(np.float32)

    popularity_rank = np.empty(n_items, dtype=np.int32)
    popularity_rank[popularity_order] = np.arange(1, n_items + 1, dtype=np.int32)

    # Row/col shrinkage normalization for fast sparse Item-Item CF fold-in
    row_scale = 1.0 / np.sqrt(user_counts + 1.0)
    col_scale = 1.0 / np.sqrt(item_counts + 15.0)
    r_scaled = sparse.diags(row_scale.astype(np.float32)) @ raw_mat @ sparse.diags(col_scale.astype(np.float32))
    r_csc = r_scaled.tocsc()
    del raw_mat, r_scaled

    corpus_texts: list[str] = []
    for asin in item_asins:
        rec = meta_records.get(str(asin))
        if rec:
            snippet = " ".join(
                part
                for part in (
                    rec.get("title") or "",
                    rec.get("main_category") or "",
                    rec.get("store") or "",
                    (rec.get("description") or "")[:400],
                )
                if part
            )
            corpus_texts.append(snippet or str(asin))
        else:
            corpus_texts.append(str(asin))

    vectorizer = TfidfVectorizer(
        max_features=25000,
        stop_words="english",
        ngram_range=(1, 2),
        sublinear_tf=True,
        dtype=np.float32,
    )
    tfidf_mat = vectorizer.fit_transform(corpus_texts).tocsr()

    np.save(serving_cat_dir / "item_asins.npy", item_asins, allow_pickle=False)
    np.save(serving_cat_dir / "popularity_order.npy", popularity_order, allow_pickle=False)
    np.save(serving_cat_dir / "popularity_scores.npy", popularity_scores, allow_pickle=False)
    sparse.save_npz(serving_cat_dir / "train_csc.npz", r_csc, compressed=False)
    sparse.save_npz(serving_cat_dir / "tfidf.npz", tfidf_mat, compressed=False)
    (serving_cat_dir / "serving_meta.json").write_text(
        json.dumps(
            {
                "category": category,
                "n_users": n_users,
                "n_items": n_items,
                "train_pairs": int(r_csc.nnz),
                "tfidf_features": int(tfidf_mat.shape[1]),
                "built_at_utc": datetime.now(timezone.utc).isoformat(),
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    return item_asins, asin_to_idx, popularity_rank


def _select_showcase_users(
    gold_cat_dir: Path,
    n_cold: int,
    n_warm: int,
    seed: int = 42,
) -> tuple[pd.DataFrame, dict[str, set[str]]]:
    cohorts = _load_parquet_dir(
        gold_cat_dir / "test" / "cohorts",
        ["query_id", "user_id", "user_idx", "history_items", "unknown_user", "warm_full", "targets_in", "repeat_targets"],
    )
    labels = _load_parquet_dir(
        gold_cat_dir / "test" / "labels",
        ["query_id", "parent_asin", "in_candidates"],
    )
    rng = np.random.default_rng(seed)

    # Cold users (history == 0), prefer ones with future targets inside candidate catalog
    cold_pool = cohorts[(cohorts["history_items"] == 0) & (cohorts["unknown_user"] == True)].copy()
    cold_with_target = cold_pool[cold_pool["targets_in"] > 0]
    cold_no_target = cold_pool[cold_pool["targets_in"] == 0]
    take_cold_t = min(int(n_cold * 0.75), len(cold_with_target))
    take_cold_n = min(n_cold - take_cold_t, len(cold_no_target))
    cold_parts = []
    if take_cold_t > 0:
        cold_parts.append(cold_with_target.sample(n=take_cold_t, random_state=int(rng.integers(0, 100000))))
    if take_cold_n > 0:
        cold_parts.append(cold_no_target.sample(n=take_cold_n, random_state=int(rng.integers(0, 100000))))
    cold_selected = pd.concat(cold_parts, ignore_index=True) if cold_parts else cold_pool.head(0)

    # Warm users (history >= 1 & warm_full), stratified across history depths so demos cover 1..5+
    warm_pool = cohorts[(cohorts["history_items"] >= 1) & (cohorts["warm_full"] == True)].copy()
    buckets = [
        warm_pool[warm_pool["history_items"] == 1],
        warm_pool[warm_pool["history_items"] == 2],
        warm_pool[(warm_pool["history_items"] >= 3) & (warm_pool["history_items"] <= 4)],
        warm_pool[warm_pool["history_items"] >= 5],
    ]
    per_bucket = max(1, n_warm // len(buckets))
    warm_parts = []
    for idx, bdf in enumerate(buckets):
        take = min(per_bucket, len(bdf))
        if take > 0:
            warm_parts.append(bdf.sample(n=take, random_state=seed + idx + 1))
    warm_selected = pd.concat(warm_parts, ignore_index=True) if warm_parts else warm_pool.head(0)
    if len(warm_selected) < n_warm:
        used_ids = set(warm_selected["query_id"])
        rem = warm_pool[~warm_pool["query_id"].isin(used_ids)]
        extra = min(n_warm - len(warm_selected), len(rem))
        if extra > 0:
            warm_selected = pd.concat(
                [warm_selected, rem.sample(n=extra, random_state=seed + 99)],
                ignore_index=True,
            )

    selected = pd.concat([cold_selected, warm_selected], ignore_index=True).drop_duplicates("user_id")
    q_to_user = dict(zip(selected["query_id"], selected["user_id"]))
    labels_sel = labels[labels["query_id"].isin(q_to_user) & (labels["in_candidates"] == True)]
    target_map: dict[str, set[str]] = {}
    for row in labels_sel.itertuples(index=False):
        uid = q_to_user[row.query_id]
        target_map.setdefault(uid, set()).add(str(row.parent_asin))
    return selected, target_map


def _stream_showcase_reviews(
    reviews_path: Path,
    category: str,
    candidate_asins: set[str],
    showcase_users: set[str],
    popular_asins: set[str],
    max_per_popular_item: int = 6,
) -> tuple[list[tuple[Any, ...]], dict[str, list[dict[str, Any]]]]:
    """Single streaming pass over raw JSONL to gather showcase user histories/targets and popular product reviews."""
    user_rows: list[tuple[Any, ...]] = []
    user_history_map: dict[str, list[dict[str, Any]]] = {}
    seen_event_ids: set[str] = set()
    # Min-heap per popular item keyed by (has_text, helpful_vote, text_len, counter)
    item_heaps: dict[str, list[tuple[tuple[int, int, int, int], tuple[Any, ...]]]] = {}
    counter = 0

    with reviews_path.open("r", encoding="utf-8") as stream:
        for line in stream:
            if not line.strip():
                continue
            obj = json.loads(line)
            asin = obj.get("parent_asin")
            if asin not in candidate_asins:
                continue
            uid = obj.get("user_id")
            is_showcase = uid in showcase_users
            is_popular = asin in popular_asins
            if not is_showcase and not is_popular:
                continue

            ts_raw = obj.get("timestamp")
            if not isinstance(ts_raw, (int, float)) or isinstance(ts_raw, bool):
                continue
            ts_ms = int(ts_raw)
            if ts_ms >= TEST_END_MS:
                continue

            rating_raw = obj.get("rating")
            rating = (
                float(rating_raw)
                if isinstance(rating_raw, (int, float)) and not isinstance(rating_raw, bool) and math.isfinite(rating_raw)
                else None
            )
            r_title = str(obj.get("title") or "").strip()[:512] or None
            r_text = str(obj.get("text") or "").strip()[:2000] or None
            verified = bool(obj.get("verified_purchase")) if obj.get("verified_purchase") is not None else False
            helpful = int(obj.get("helpful_vote") or 0) if isinstance(obj.get("helpful_vote"), (int, float)) else 0
            event_dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)

            if is_showcase:
                split = "train_history" if ts_ms < TEST_START_MS else "test_target"
                eid = _stable_event_id(category, str(uid), str(asin), ts_ms, split)
                if eid not in seen_event_ids:
                    seen_event_ids.add(eid)
                    row_tuple = (
                        eid,
                        str(uid),
                        str(asin),
                        category,
                        "review",
                        rating,
                        r_title,
                        r_text,
                        verified,
                        helpful,
                        event_dt,
                        split,
                        True,
                        None,
                    )
                    user_rows.append(row_tuple)
                    if split == "train_history":
                        user_history_map.setdefault(str(uid), []).append(
                            {
                                "parent_asin": str(asin),
                                "rating": rating,
                                "event_type": "review",
                            }
                        )

            if is_popular and ts_ms < TEST_START_MS:
                counter += 1
                score_key = (
                    1 if (r_text and len(r_text) >= 15) else 0,
                    helpful,
                    len(r_text or ""),
                    counter,
                )
                eid = _stable_event_id(category, str(uid), str(asin), ts_ms, "catalog_sample")
                row_tuple = (
                    eid,
                    str(uid),
                    str(asin),
                    category,
                    "review",
                    rating,
                    r_title,
                    r_text,
                    verified,
                    helpful,
                    event_dt,
                    "catalog_sample",
                    True,
                    None,
                )
                heap = item_heaps.setdefault(str(asin), [])
                if len(heap) < max_per_popular_item:
                    heapq.heappush(heap, (score_key, row_tuple))
                elif score_key > heap[0][0]:
                    heapq.heapreplace(heap, (score_key, row_tuple))

    merged_rows = list(user_rows)
    for heap in item_heaps.values():
        for _, row_tuple in heap:
            if row_tuple[0] not in seen_event_ids:
                seen_event_ids.add(row_tuple[0])
                merged_rows.append(row_tuple)
    return merged_rows, user_history_map


def _copy_items(conn: psycopg.Connection, category: str, item_asins: np.ndarray, popularity_rank: np.ndarray, meta_records: dict[str, dict[str, Any]]) -> int:
    cols = (
        "parent_asin",
        "category",
        "item_idx",
        "title",
        "main_category",
        "store",
        "price",
        "price_status",
        "average_rating",
        "rating_number",
        "image_url",
        "description",
        "popularity_rank",
    )
    copy_sql = f"COPY items ({', '.join(cols)}) FROM STDIN"
    inserted = 0
    with conn.cursor() as cur:
        with cur.copy(copy_sql) as copy:
            for item_idx, asin_np in enumerate(item_asins):
                asin = str(asin_np)
                rec = meta_records.get(asin, {})
                copy.write_row(
                    (
                        asin,
                        category,
                        item_idx,
                        rec.get("title") or asin,
                        rec.get("main_category"),
                        rec.get("store"),
                        rec.get("price"),
                        rec.get("price_status") or "missing",
                        rec.get("average_rating"),
                        rec.get("rating_number") or 0,
                        rec.get("image_url"),
                        rec.get("description"),
                        int(popularity_rank[item_idx]),
                    )
                )
                inserted += 1
    return inserted


def _copy_reviews(conn: psycopg.Connection, rows: list[tuple[Any, ...]]) -> int:
    if not rows:
        return 0
    cols = (
        "event_id",
        "user_id",
        "parent_asin",
        "category",
        "event_type",
        "rating",
        "review_title",
        "review_text",
        "verified_purchase",
        "helpful_vote",
        "event_time",
        "data_split",
        "flume_synced",
        "flume_batch_id",
    )
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TEMP TABLE tmp_reviews_stage (
                event_id VARCHAR(128),
                user_id VARCHAR(128),
                parent_asin VARCHAR(32),
                category VARCHAR(64),
                event_type VARCHAR(32),
                rating DOUBLE PRECISION,
                review_title TEXT,
                review_text TEXT,
                verified_purchase BOOLEAN,
                helpful_vote INTEGER,
                event_time TIMESTAMPTZ,
                data_split VARCHAR(32),
                flume_synced BOOLEAN,
                flume_batch_id VARCHAR(128)
            ) ON COMMIT DROP
            """
        )
        with cur.copy(f"COPY tmp_reviews_stage ({', '.join(cols)}) FROM STDIN") as copy:
            for row in rows:
                copy.write_row(row)
        cur.execute(
            f"""
            INSERT INTO reviews ({', '.join(cols)})
            SELECT {', '.join(cols)} FROM tmp_reviews_stage
            ON CONFLICT (event_id) DO NOTHING
            """
        )
    return len(rows)


def bootstrap_category(
    conn: psycopg.Connection,
    category: str,
    gold_root: Path,
    staging_root: Path,
    serving_root: Path,
    n_cold: int,
    n_warm: int,
    popular_review_items: int,
    reset_all: bool,
) -> dict[str, Any]:
    t0 = time.monotonic()
    print(f"\n=== Bootstrapping {category} ===", flush=True)
    gold_cat_dir = gold_root / category
    meta_path = staging_root / f"meta_{category}.jsonl"
    reviews_path = staging_root / f"{category}.jsonl"

    items_df = _load_parquet_dir(gold_cat_dir / "test" / "items", ["parent_asin", "item_idx"])
    candidate_asins = {str(r.parent_asin): int(r.item_idx) for r in items_df.itertuples(index=False)}
    del items_df

    t1 = time.monotonic()
    meta_records = _stream_item_metadata(meta_path, candidate_asins)
    print(f"  [1/5] Metadata streamed: {len(meta_records):,}/{len(candidate_asins):,} items ({time.monotonic()-t1:.1f}s)", flush=True)

    t2 = time.monotonic()
    item_asins, asin_to_idx, popularity_rank = _build_serving_index(
        category, gold_cat_dir, serving_root / category, meta_records
    )
    print(f"  [2/5] Serving index built in {serving_root / category} ({time.monotonic()-t2:.1f}s)", flush=True)

    serving_idx = CategoryServingIndex(category, serving_root / category)
    pop_asins = {str(item_asins[int(i)]) for i in serving_idx.popularity_order[:popular_review_items]}

    selected_users_df, target_map = _select_showcase_users(gold_cat_dir, n_cold=n_cold, n_warm=n_warm)
    showcase_uid_set = set(selected_users_df["user_id"].astype(str))

    t3 = time.monotonic()
    review_rows, user_history_map = _stream_showcase_reviews(
        reviews_path=reviews_path,
        category=category,
        candidate_asins=set(candidate_asins.keys()),
        showcase_users=showcase_uid_set,
        popular_asins=pop_asins,
        max_per_popular_item=6,
    )
    print(f"  [3/5] Reviews streamed: {len(review_rows):,} rows ({time.monotonic()-t3:.1f}s)", flush=True)

    t4 = time.monotonic()
    with conn.cursor() as cur:
        cur.execute("DELETE FROM items WHERE category = %s", (category,))
        if reset_all:
            cur.execute("DELETE FROM recommendations WHERE category = %s", (category,))
            cur.execute("DELETE FROM reviews WHERE category = %s", (category,))
            cur.execute("DELETE FROM users WHERE category = %s", (category,))
        else:
            cur.execute("DELETE FROM recommendations WHERE category = %s AND user_id NOT LIKE 'app_%%'", (category,))
            cur.execute("DELETE FROM reviews WHERE category = %s AND data_split <> 'web_live'", (category,))
            cur.execute("DELETE FROM users WHERE category = %s AND is_app_user = FALSE", (category,))

    items_inserted = _copy_items(conn, category, item_asins, popularity_rank, meta_records)
    reviews_inserted = _copy_reviews(conn, review_rows)

    # Prepare users + precomputed Top-20 recommendations
    user_tuples: list[tuple[Any, ...]] = []
    rec_tuples: list[tuple[Any, ...]] = []

    cold_top20 = serving_idx.recommend_cold(k=20)
    for row in selected_users_df.itertuples(index=False):
        uid = str(row.user_id)
        hist_events = user_history_map.get(uid, [])
        distinct_hist = len({h["parent_asin"] for h in hist_events})
        user_type = "warm" if distinct_hist >= 1 else "cold"
        targets = target_map.get(uid, set())

        pop_with_hits = [dict(r, is_hit=(r["parent_asin"] in targets)) for r in cold_top20]
        rec_tuples.append((uid, category, "popularity", json.dumps(pop_with_hits, ensure_ascii=False)))

        if user_type == "warm":
            anchors = [
                AnchorSignal(
                    parent_asin=h["parent_asin"],
                    weight=compute_interaction_weight(h["event_type"], h["rating"]),
                    title=(meta_records.get(h["parent_asin"]) or {}).get("title"),
                    event_type=h["event_type"],
                    rating=h["rating"],
                )
                for h in hist_events
            ]
            warm_top20 = serving_idx.recommend_warm(anchors, k=20)
            warm_hits = sum(1 for r in warm_top20[:10] if r["parent_asin"] in targets)
            warm_with_hits = [dict(r, is_hit=(r["parent_asin"] in targets)) for r in warm_top20]
            rec_tuples.append((uid, category, "unified_warm", json.dumps(warm_with_hits, ensure_ascii=False)))
            hit_tag = f" • Đoán trúng {warm_hits} SP năm 2022" if warm_hits > 0 else ""
            label = f"Khách quen Amazon (Đã mua {distinct_hist} SP{hit_tag})"
        else:
            label = "Khách mới Amazon (Chưa có tương tác trước 2022)"

        user_tuples.append(
            (
                uid,
                category,
                int(row.user_idx) if pd.notna(row.user_idx) else None,
                user_type,
                distinct_hist,
                False,
                label,
            )
        )

    # Ensure a ready-to-use live Cold-Start Web user exists per category
    demo_cold_id = f"demo_cold_{category.lower()}"
    user_tuples.append(
        (
            demo_cold_id,
            category,
            None,
            "cold",
            0,
            True,
            "Khách hàng mới trên Web (Chưa có tương tác)",
        )
    )
    rec_tuples.append(
        (
            demo_cold_id,
            category,
            "popularity",
            json.dumps([dict(r, is_hit=False) for r in cold_top20], ensure_ascii=False),
        )
    )

    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO users (user_id, category, user_idx, user_type, history_count, is_app_user, persona_label)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (category, user_id) DO UPDATE SET
                user_type = EXCLUDED.user_type,
                history_count = EXCLUDED.history_count,
                persona_label = EXCLUDED.persona_label
            """,
            user_tuples,
        )
        cur.executemany(
            """
            INSERT INTO recommendations (user_id, category, model_name, top_items, updated_at)
            VALUES (%s, %s, %s, %s::jsonb, NOW())
            ON CONFLICT (category, user_id, model_name) DO UPDATE SET
                top_items = EXCLUDED.top_items,
                updated_at = NOW()
            """,
            rec_tuples,
        )
    conn.commit()
    elapsed = time.monotonic() - t0
    print(f"  [4/5] PostgreSQL loaded: {items_inserted:,} items, {len(user_tuples):,} users, {reviews_inserted:,} reviews ({time.monotonic()-t4:.1f}s)", flush=True)
    print(f"  [5/5] {category} completed in {elapsed:.1f}s", flush=True)
    return {
        "category": category,
        "items": items_inserted,
        "users": len(user_tuples),
        "reviews": reviews_inserted,
        "seconds": round(elapsed, 2),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dsn", default=DEFAULT_DSN)
    parser.add_argument("--gold-root", type=Path, default=DEFAULT_GOLD_EXPORT)
    parser.add_argument("--staging-root", type=Path, default=DEFAULT_STAGING)
    parser.add_argument("--serving-root", type=Path, default=DEFAULT_SERVING)
    parser.add_argument("--categories", nargs="+", default=list(CATEGORIES), choices=list(CATEGORIES))
    parser.add_argument("--showcase-cold", type=int, default=80)
    parser.add_argument("--showcase-warm", type=int, default=240)
    parser.add_argument("--popular-review-items", type=int, default=1200)
    parser.add_argument("--reset-all", action="store_true", help="Also clear live web users/events.")
    args = parser.parse_args()

    schema_sql = SCHEMA_PATH.read_text(encoding="utf-8")
    summaries = []
    with psycopg.connect(args.dsn) as conn:
        conn.execute(schema_sql)
        conn.commit()
        for cat in args.categories:
            summaries.append(
                bootstrap_category(
                    conn=conn,
                    category=cat,
                    gold_root=args.gold_root,
                    staging_root=args.staging_root,
                    serving_root=args.serving_root,
                    n_cold=args.showcase_cold,
                    n_warm=args.showcase_warm,
                    popular_review_items=args.popular_review_items,
                    reset_all=args.reset_all,
                )
            )
    print("\nBootstrap Summary:", json.dumps(summaries, indent=2), flush=True)


if __name__ == "__main__":
    main()
