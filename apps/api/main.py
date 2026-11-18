"""FastAPI backend for the Big Data Recommendation Demo, PostgreSQL Warehouse & Flume Bridge."""
from __future__ import annotations

import json
import os
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from apps.api.benchmark_reader import BenchmarkReader
from apps.api.db import DatabasePool
from apps.api.flume_bridge import FlumeBridge
from apps.api.recommender import (
    CATEGORIES,
    CATEGORY_CHAMPIONS,
    CATEGORY_DISPLAY,
    AnchorSignal,
    ServingRegistry,
    compute_interaction_weight,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SERVING_ROOT = Path(os.environ.get("SERVING_ROOT", PROJECT_ROOT / "artifacts" / "serving"))
BENCHMARK_ROOT = Path(os.environ.get("BENCHMARK_ROOT", PROJECT_ROOT / "outputs" / "benchmark" / "kaggle_pull"))
SPOOL_DIR = Path(os.environ.get("FLUME_SPOOL_DIR", PROJECT_ROOT / "data" / "spool"))
WEBHDFS_BASE = os.environ.get("WEBHDFS_BASE", "http://127.0.0.1:9870/webhdfs/v1")

db_pool = DatabasePool()
serving_registry = ServingRegistry(SERVING_ROOT)
flume_bridge = FlumeBridge(spool_dir=SPOOL_DIR, webhdfs_base=WEBHDFS_BASE)
benchmark_reader = BenchmarkReader(BENCHMARK_ROOT)


@asynccontextmanager
async def lifespan(_: FastAPI):
    db_pool.open()
    yield
    db_pool.close()


app = FastAPI(
    title="Hệ thống Gợi ý Amazon Reviews 2023 & Kho dữ liệu Big Data",
    version="1.1.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:5173",
        "http://127.0.0.1:5173",
        "http://localhost:4173",
        "http://127.0.0.1:4173",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class CreateUserRequest(BaseModel):
    category: str = Field(..., description="One of All_Beauty, Video_Games, Industrial_and_Scientific")
    persona_label: str | None = Field(default=None, max_length=120)


class ResetSessionRequest(BaseModel):
    category: str | None = Field(default=None, description="Optional category to reset, or all if omitted")


class InteractionRequest(BaseModel):
    category: str
    user_id: str
    parent_asin: str
    event_type: Literal["view", "click", "rate", "review", "buy_sim"] = "click"
    rating: float | None = Field(default=None, ge=1.0, le=5.0)
    review_title: str | None = Field(default=None, max_length=256)
    review_text: str | None = Field(default=None, max_length=2000)
    auto_flush_flume: bool = False


def _validate_category(category: str) -> str:
    if category not in CATEGORIES:
        raise HTTPException(status_code=400, detail=f"Ngành hàng không hợp lệ: {category}")
    return category


def _enrich_recommendations(
    conn: Any,
    category: str,
    raw_recs: list[dict[str, Any]],
    target_asins: set[str],
) -> list[dict[str, Any]]:
    if not raw_recs:
        return []
    asins = [r["parent_asin"] for r in raw_recs]
    rows = conn.execute(
        """
        SELECT parent_asin, title, main_category, store, price, price_status,
               average_rating, rating_number, image_url, popularity_rank
        FROM items
        WHERE category = %s AND parent_asin = ANY(%s)
        """,
        (category, asins),
    ).fetchall()
    by_asin = {r["parent_asin"]: r for r in rows}
    enriched: list[dict[str, Any]] = []
    for rec in raw_recs:
        asin = rec["parent_asin"]
        item = by_asin.get(asin, {"parent_asin": asin, "title": asin})
        enriched.append(
            {
                **item,
                "rank": rec["rank"],
                "score": rec["score"],
                "is_fallback": bool(rec.get("is_fallback")),
                "reason": rec.get("reason"),
                "is_hit": asin in target_asins or bool(rec.get("is_hit")),
            }
        )
    return enriched


def _compute_and_persist_recommendations(
    conn: Any,
    category: str,
    user_id: str,
    k: int = 12,
) -> dict[str, Any]:
    started = time.perf_counter()
    user = conn.execute(
        """
        SELECT user_id, category, user_type, history_count, is_app_user, persona_label
        FROM users
        WHERE category = %s AND user_id = %s
        """,
        (category, user_id),
    ).fetchone()
    if not user:
        raise HTTPException(status_code=404, detail=f"Không tìm thấy khách hàng {user_id} trong ngành {category}")

    history_rows = conn.execute(
        """
        SELECT r.event_id, r.parent_asin, r.event_type, r.rating, r.review_title,
               r.review_text, r.event_time, r.data_split, r.flume_synced,
               i.title AS item_title, i.image_url, i.main_category, i.store, i.price, i.average_rating
        FROM reviews r
        LEFT JOIN items i
          ON i.category = r.category AND i.parent_asin = r.parent_asin
        WHERE r.category = %s AND r.user_id = %s AND r.data_split IN ('train_history', 'web_live')
        ORDER BY r.event_time DESC, r.id DESC
        LIMIT 50
        """,
        (category, user_id),
    ).fetchall()

    target_rows = conn.execute(
        """
        SELECT r.parent_asin, r.rating, r.review_title, r.event_time,
               i.title AS item_title, i.image_url, i.main_category, i.store, i.price, i.average_rating
        FROM reviews r
        LEFT JOIN items i
          ON i.category = r.category AND i.parent_asin = r.parent_asin
        WHERE r.category = %s AND r.user_id = %s AND r.data_split = 'test_target'
        ORDER BY r.event_time ASC
        """,
        (category, user_id),
    ).fetchall()
    target_asins = {r["parent_asin"] for r in target_rows}

    distinct_items = {r["parent_asin"] for r in history_rows}
    has_live_events = any(r["data_split"] == "web_live" for r in history_rows)

    positive_anchors: list[AnchorSignal] = []
    all_anchors: list[AnchorSignal] = []
    for h in history_rows:
        w = compute_interaction_weight(h["event_type"], h["rating"])
        sig = AnchorSignal(
            parent_asin=h["parent_asin"],
            weight=w,
            title=h["item_title"],
            event_type=h["event_type"],
            rating=h["rating"],
        )
        all_anchors.append(sig)
        if w > 0:
            positive_anchors.append(sig)

    effective_type = "warm" if len(positive_anchors) >= 1 else "cold"
    effective_count = len(distinct_items)

    if effective_type != user["user_type"] or effective_count != user["history_count"]:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE users SET user_type = %s, history_count = %s
                WHERE category = %s AND user_id = %s
                """,
                (effective_type, effective_count, category, user_id),
            )
        conn.commit()
        user["user_type"] = effective_type
        user["history_count"] = effective_count

    index = serving_registry.get(category)
    champion = CATEGORY_CHAMPIONS[category]
    pop_raw = index.recommend_cold(k=k)

    if effective_type == "cold":
        active_raw = index.recommend_cold(k=k, exclude_asins=distinct_items)
        serving_mode = "cold_popularity_fallback"
        algorithm_label = "Đề xuất phổ biến toàn ngành (Chưa có dữ liệu cá nhân)"
        model_key = "popularity"
    elif (not user["is_app_user"]) and (not has_live_events) and index.has_champion_predictions(user_id):
        # Exact Kaggle Champion Model Top-K predictions for showcase Amazon personas
        active_raw = index.get_champion_predictions(user_id, k=k)
        serving_mode = "warm_personalized"
        algorithm_label = champion["label"]
        model_key = champion["model_key"]
    else:
        # Live Web interaction fold-in using the Champion Model's representations
        active_raw = index.recommend_warm(all_anchors, k=k)
        serving_mode = "warm_personalized"
        algorithm_label = f"{champion['label']} · Cập nhật theo phiên"
        model_key = champion["model_key"]

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO recommendations (user_id, category, model_name, top_items, updated_at)
            VALUES (%s, %s, %s, %s::jsonb, NOW())
            ON CONFLICT (category, user_id, model_name) DO UPDATE SET
                top_items = EXCLUDED.top_items,
                updated_at = NOW()
            """,
            (user_id, category, model_key, json.dumps(active_raw, ensure_ascii=False)),
        )
    conn.commit()

    latency_ms = round((time.perf_counter() - started) * 1000.0, 2)
    active_recs = _enrich_recommendations(conn, category, active_raw, target_asins)
    popularity_recs = _enrich_recommendations(conn, category, pop_raw, target_asins)

    return {
        "user": user,
        "serving_mode": serving_mode,
        "champion_model": champion,
        "algorithm_label": algorithm_label,
        "latency_ms": latency_ms,
        "history": history_rows,
        "test_targets": target_rows,
        "recommendations": active_recs,
        "popularity_baseline": popularity_recs,
        "hits_in_top10": sum(1 for r in active_recs[:10] if r["is_hit"]),
    }


@app.get("/api/health")
def health_check() -> dict[str, Any]:
    db_ok = False
    counts: dict[str, int] = {}
    try:
        with db_pool.connection() as conn:
            row = conn.execute(
                """
                SELECT
                    (SELECT COUNT(*) FROM items) AS items,
                    (SELECT COUNT(*) FROM users) AS users,
                    (SELECT COUNT(*) FROM reviews) AS reviews,
                    (SELECT COUNT(*) FROM recommendations) AS recommendations
                """
            ).fetchone()
            db_ok = True
            counts = {k: int(v) for k, v in (row or {}).items()}
    except Exception as exc:
        return {"status": "degraded", "db_ok": False, "error": str(exc)}

    serving_status = {cat: serving_registry.is_ready(cat) for cat in CATEGORIES}
    return {
        "status": "ok" if db_ok else "degraded",
        "db_ok": db_ok,
        "warehouse_counts": counts,
        "serving_ready": serving_status,
        "champions": CATEGORY_CHAMPIONS,
        "spool_dir": str(SPOOL_DIR),
    }


@app.get("/api/categories")
def list_categories() -> list[dict[str, Any]]:
    with db_pool.connection() as conn:
        rows = conn.execute(
            """
            SELECT
                i.category,
                COUNT(*) AS item_count,
                COUNT(*) FILTER (WHERE i.image_url IS NOT NULL) AS items_with_image,
                (SELECT COUNT(*) FROM users u WHERE u.category = i.category AND u.user_type = 'cold') AS cold_users,
                (SELECT COUNT(*) FROM users u WHERE u.category = i.category AND u.user_type = 'warm') AS warm_users,
                (SELECT COUNT(*) FROM reviews r WHERE r.category = i.category) AS review_count
            FROM items i
            GROUP BY i.category
            """
        ).fetchall()
    by_cat = {r["category"]: r for r in rows}
    return [
        {
            "key": cat,
            "label": CATEGORY_DISPLAY[cat],
            "serving_ready": serving_registry.is_ready(cat),
            "strategy": CATEGORY_CHAMPIONS[cat]["label"],
            "champion_model": CATEGORY_CHAMPIONS[cat],
            **(
                by_cat.get(
                    cat,
                    {
                        "item_count": 0,
                        "items_with_image": 0,
                        "cold_users": 0,
                        "warm_users": 0,
                        "review_count": 0,
                    },
                )
            ),
        }
        for cat in CATEGORIES
    ]


@app.get("/api/items")
def list_items(
    category: str = Query(..., description="Category key"),
    q: str = Query("", description="Search title/store/asin"),
    main_category: str = Query("", description="Optional sub-category filter"),
    sort: Literal["popular", "rating", "reviews"] = "popular",
    page: int = Query(1, ge=1),
    page_size: int = Query(18, ge=1, le=60),
) -> dict[str, Any]:
    _validate_category(category)
    where = ["category = %s"]
    params: list[Any] = [category]
    if q.strip():
        like = f"%{q.strip()}%"
        where.append("(title ILIKE %s OR store ILIKE %s OR parent_asin ILIKE %s)")
        params.extend([like, like, like])
    if main_category.strip():
        where.append("main_category = %s")
        params.append(main_category.strip())

    order_sql = {
        "popular": "popularity_rank ASC NULLS LAST, rating_number DESC",
        "rating": "average_rating DESC NULLS LAST, rating_number DESC",
        "reviews": "rating_number DESC NULLS LAST, popularity_rank ASC NULLS LAST",
    }[sort]

    where_clause = " AND ".join(where)
    offset = (page - 1) * page_size

    with db_pool.connection() as conn:
        total_row = conn.execute(
            f"SELECT COUNT(*) AS cnt FROM items WHERE {where_clause}",
            params,
        ).fetchone()
        items = conn.execute(
            f"""
            SELECT parent_asin, category, title, main_category, store, price, price_status,
                   average_rating, rating_number, image_url, popularity_rank
            FROM items
            WHERE {where_clause}
            ORDER BY {order_sql}
            LIMIT %s OFFSET %s
            """,
            [*params, page_size, offset],
        ).fetchall()
        subcats = conn.execute(
            """
            SELECT main_category, COUNT(*) AS cnt
            FROM items
            WHERE category = %s AND main_category IS NOT NULL
            GROUP BY main_category
            ORDER BY cnt DESC
            LIMIT 12
            """,
            (category,),
        ).fetchall()

    return {
        "total": int(total_row["cnt"]) if total_row else 0,
        "page": page,
        "page_size": page_size,
        "items": items,
        "subcategories": subcats,
    }


@app.get("/api/items/{category}/{parent_asin}")
def get_item_detail(category: str, parent_asin: str) -> dict[str, Any]:
    _validate_category(category)
    with db_pool.connection() as conn:
        item = conn.execute(
            """
            SELECT parent_asin, category, item_idx, title, main_category, store,
                   price, price_status, average_rating, rating_number, image_url,
                   description, popularity_rank
            FROM items
            WHERE category = %s AND parent_asin = %s
            """,
            (category, parent_asin),
        ).fetchone()
        if not item:
            raise HTTPException(status_code=404, detail="Không tìm thấy sản phẩm")

        reviews = conn.execute(
            """
            SELECT event_id, user_id, event_type, rating, review_title, review_text,
                   verified_purchase, helpful_vote, event_time, data_split
            FROM reviews
            WHERE category = %s AND parent_asin = %s
              AND (review_text IS NOT NULL OR review_title IS NOT NULL OR rating IS NOT NULL)
            ORDER BY (data_split = 'web_live') DESC, helpful_vote DESC, event_time DESC
            LIMIT 20
            """,
            (category, parent_asin),
        ).fetchall()

        similar_items: list[dict[str, Any]] = []
        if serving_registry.is_ready(category):
            idx = serving_registry.get(category)
            sim_raw = idx.recommend_warm(
                [AnchorSignal(parent_asin=parent_asin, weight=1.0, title=item["title"])],
                k=6,
            )
            similar_items = _enrich_recommendations(conn, category, sim_raw, set())

    return {
        "item": item,
        "reviews": reviews,
        "similar_items": similar_items,
    }


@app.get("/api/users")
def list_users(
    category: str = Query(...),
    user_type: Literal["all", "cold", "warm"] = "all",
    limit: int = Query(120, ge=1, le=200),
) -> list[dict[str, Any]]:
    _validate_category(category)
    where = ["category = %s"]
    params: list[Any] = [category]
    if user_type != "all":
        where.append("user_type = %s")
        params.append(user_type)
    where_sql = " AND ".join(where)
    with db_pool.connection() as conn:
        rows = conn.execute(
            f"""
            SELECT user_id, category, user_type, history_count, is_app_user, persona_label
            FROM users
            WHERE {where_sql}
            ORDER BY (CASE WHEN user_id LIKE 'demo_cold_%%' THEN 0 WHEN is_app_user THEN 1 ELSE 2 END),
                     (CASE WHEN persona_label LIKE '%%Đoán trúng%%' THEN 0 ELSE 1 END),
                     history_count DESC,
                     user_id ASC
            LIMIT %s
            """,
            [*params, limit],
        ).fetchall()
    return rows


@app.post("/api/users/create")
def create_app_user(payload: CreateUserRequest) -> dict[str, Any]:
    category = _validate_category(payload.category)
    user_id = f"app_user_{uuid.uuid4().hex[:8]}"
    label = (payload.persona_label or "").strip() or f"Khách mới trên Web ({user_id[-4:]})"
    with db_pool.connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO users (user_id, category, user_idx, user_type, history_count, is_app_user, persona_label)
                VALUES (%s, %s, NULL, 'cold', 0, TRUE, %s)
                """,
                (user_id, category, label),
            )
        conn.commit()
        return _compute_and_persist_recommendations(conn, category, user_id)


@app.post("/api/session/reset")
def reset_demo_session(payload: ResetSessionRequest | None = None) -> dict[str, Any]:
    """Reset web_live interactions and restore default Cold-Start demo accounts without touching HDFS/catalog."""
    target_category = _validate_category(payload.category) if (payload and payload.category) else None
    with db_pool.connection() as conn:
        with conn.cursor() as cur:
            if target_category:
                cur.execute(
                    "DELETE FROM reviews WHERE category = %s AND data_split = 'web_live'",
                    (target_category,),
                )
                cur.execute(
                    "DELETE FROM recommendations WHERE category = %s AND (user_id LIKE 'app_user_%%' OR user_id LIKE 'demo_cold_%%')",
                    (target_category,),
                )
                cur.execute(
                    "DELETE FROM users WHERE category = %s AND is_app_user = TRUE AND user_id NOT LIKE 'demo_cold_%%'",
                    (target_category,),
                )
                cur.execute(
                    """
                    UPDATE users
                    SET user_type = 'cold', history_count = 0
                    WHERE category = %s AND user_id LIKE 'demo_cold_%%'
                    """,
                    (target_category,),
                )
            else:
                cur.execute("DELETE FROM reviews WHERE data_split = 'web_live'")
                cur.execute(
                    "DELETE FROM recommendations WHERE user_id LIKE 'app_user_%%' OR user_id LIKE 'demo_cold_%%'"
                )
                cur.execute("DELETE FROM users WHERE is_app_user = TRUE AND user_id NOT LIKE 'demo_cold_%%'")
                cur.execute(
                    "UPDATE users SET user_type = 'cold', history_count = 0 WHERE user_id LIKE 'demo_cold_%%'"
                )
        conn.commit()

    return {
        "status": "ok",
        "reset_category": target_category or "ALL",
        "message": "Đã đặt lại dữ liệu phiên thử nghiệm về trạng thái ban đầu (Khách hàng mới · chưa có tương tác).",
    }


@app.get("/api/recommendations/{category}/{user_id}")
def get_user_recommendations(
    category: str,
    user_id: str,
    k: int = Query(12, ge=1, le=20),
) -> dict[str, Any]:
    _validate_category(category)
    with db_pool.connection() as conn:
        return _compute_and_persist_recommendations(conn, category, user_id, k=k)


@app.post("/api/interactions")
def record_interaction(payload: InteractionRequest) -> dict[str, Any]:
    category = _validate_category(payload.category)
    event_id = f"web_{uuid.uuid4().hex}"
    now = datetime.now(timezone.utc)

    with db_pool.connection() as conn:
        item = conn.execute(
            "SELECT parent_asin, title FROM items WHERE category = %s AND parent_asin = %s",
            (category, payload.parent_asin),
        ).fetchone()
        if not item:
            raise HTTPException(status_code=404, detail="Sản phẩm không tồn tại trong ngành hàng này")

        before_user = conn.execute(
            "SELECT user_type, history_count FROM users WHERE category = %s AND user_id = %s",
            (category, payload.user_id),
        ).fetchone()
        if not before_user:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO users (user_id, category, user_idx, user_type, history_count, is_app_user, persona_label)
                    VALUES (%s, %s, NULL, 'cold', 0, TRUE, %s)
                    """,
                    (payload.user_id, category, f"Khách trên Web ({payload.user_id})"),
                )
            prev_type = "cold"
        else:
            prev_type = before_user["user_type"]

        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO reviews (
                    event_id, user_id, parent_asin, category, event_type,
                    rating, review_title, review_text, verified_purchase,
                    helpful_vote, event_time, ingestion_time, data_split, flume_synced
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 0, %s, %s, 'web_live', FALSE)
                """,
                (
                    event_id,
                    payload.user_id,
                    payload.parent_asin,
                    category,
                    payload.event_type,
                    payload.rating,
                    payload.review_title,
                    payload.review_text,
                    payload.event_type == "buy_sim",
                    now,
                    now,
                ),
            )
        conn.commit()

        rec_state = _compute_and_persist_recommendations(conn, category, payload.user_id)
        flume_result = flume_bridge.flush_unsynced_events(conn) if payload.auto_flush_flume else None

    return {
        "event_id": event_id,
        "transitioned_cold_to_warm": prev_type == "cold" and rec_state["user"]["user_type"] == "warm",
        "previous_user_type": prev_type,
        "flume_flush": flume_result,
        **rec_state,
    }


@app.post("/api/flume/flush")
def flush_to_flume() -> dict[str, Any]:
    with db_pool.connection() as conn:
        result = flume_bridge.flush_unsynced_events(conn)
        status = flume_bridge.inspect_status(conn)
    return {"flush_result": result, "pipeline_status": status}


@app.get("/api/flume/status")
def flume_status() -> dict[str, Any]:
    with db_pool.connection() as conn:
        return flume_bridge.inspect_status(conn)


@app.get("/api/benchmark/overview")
def benchmark_overview() -> dict[str, Any]:
    return benchmark_reader.get_overview()


@app.get("/api/benchmark/{category}")
def benchmark_category(category: str) -> dict[str, Any]:
    _validate_category(category)
    return benchmark_reader.get_category_detail(category)
