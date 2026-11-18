"""Download winning Kaggle Champion model artifacts per category and load exact Top-20 + serving vectors."""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import kagglehub
import numpy as np
import psycopg
import pyarrow.parquet as pq

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from processing.gold_kaggle import configure_auth  # noqa: E402

DEFAULT_GOLD_EXPORT = (
    PROJECT_ROOT
    / "outputs"
    / "processing"
    / "gold_training"
    / "gold_training_export_v1_566ed959afa207d6"
)
DEFAULT_SERVING = PROJECT_ROOT / "artifacts" / "serving"
DEFAULT_DSN = os.environ.get(
    "WAREHOUSE_DSN",
    "postgresql://bigdata:bigdata_rcm@127.0.0.1:5432/rcm_warehouse",
)

CHAMPION_SPECS: dict[str, dict[str, Any]] = {
    "All_Beauty": {
        "model_key": "content",
        "handle": "thoandanh/gold-content-results-all-beauty-v1",
        "run_name": "content_All_Beauty_148f65095c7b3ea2",
        "top20_rel": "test/evaluation/content_popularity_top20.parquet",
        "light_artifacts": {},
        "heavy_artifacts": {
            "champion_item_vectors.npy": "test/item_vectors.npy",
        },
        "display_algo": "Content-Based (MiniLM-L6-v2, 384 chiều)",
    },
    "Video_Games": {
        "model_key": "tt2",
        "handle": "thoandanh/gold-tt2-results-video-games",
        "run_name": "tt2_Video_Games_13205030bec625bb",
        "top20_rel": "test/evaluation/tt2_popularity_top20.parquet",
        "light_artifacts": {
            "champion_tower_items.npy": "test/item_output_vectors.npy",
        },
        "heavy_artifacts": {},
        "display_algo": "Two-Tower TT2 (Văn bản & Lịch sử)",
    },
    "Industrial_and_Scientific": {
        "model_key": "als",
        "handle": "thoandanh/gold-als-results-industrial-and-scientific-v1",
        "run_name": "als_Industrial_and_Scientific_f2486352c61b61de",
        "top20_rel": "test/evaluation/als_popularity_top20.parquet",
        "light_artifacts": {
            "als_best_config.json": "best_config.json",
        },
        "heavy_artifacts": {
            "champion_als_item_factors.npy": "test/model/item_factors.npy",
        },
        "display_algo": "Implicit ALS (128 nhân tử tiềm ẩn)",
    },
}


def _download_bundle_file(handle: str, run_name: str, rel_path: str) -> Path:
    bundle_rel = f"recommendation_results/{run_name}/{rel_path}"
    downloaded = Path(kagglehub.dataset_download(handle, path=bundle_rel))
    if not downloaded.is_file():
        raise FileNotFoundError(f"Failed to download {bundle_rel} from {handle}")
    return downloaded


def _l2_normalize_rows(matrix: np.ndarray) -> np.ndarray:
    arr = np.asarray(matrix, dtype=np.float32).copy()
    norms = np.linalg.norm(arr, axis=1, keepdims=True)
    valid = norms > 1e-12
    arr[valid[:, 0]] /= norms[valid[:, 0]]
    arr[~valid[:, 0]] = 0.0
    return arr


def _download_category_files(
    category: str,
    serving_root: Path,
    include_heavy: bool,
) -> Path:
    spec = CHAMPION_SPECS[category]
    cat_serving = serving_root / category
    cat_serving.mkdir(parents=True, exist_ok=True)

    print(f"[DOWNLOAD] {category} ({spec['model_key']}) ...", flush=True)
    top20_src = _download_bundle_file(spec["handle"], spec["run_name"], spec["top20_rel"])
    top20_dst = cat_serving / "champion_top20.parquet"
    shutil.copyfile(top20_src, top20_dst)

    artifacts_to_fetch = dict(spec["light_artifacts"])
    if include_heavy:
        artifacts_to_fetch.update(spec["heavy_artifacts"])

    for dst_name, rel_path in artifacts_to_fetch.items():
        src = _download_bundle_file(spec["handle"], spec["run_name"], rel_path)
        dst = cat_serving / dst_name
        shutil.copyfile(src, dst)
        print(f"  [{category}] Saved {dst_name} ({dst.stat().st_size / (1024**2):.2f} MB)", flush=True)

    if category == "Video_Games" and (cat_serving / "champion_tower_items.npy").is_file():
        tower = np.load(cat_serving / "champion_tower_items.npy", allow_pickle=False)
        np.save(cat_serving / "champion_tower_items_norm.npy", _l2_normalize_rows(tower), allow_pickle=False)

    if category == "Industrial_and_Scientific" and (cat_serving / "champion_als_item_factors.npy").is_file():
        item_factors = np.load(cat_serving / "champion_als_item_factors.npy", mmap_mode="r")
        cfg = json.loads((cat_serving / "als_best_config.json").read_text(encoding="utf-8"))
        reg = float(cfg.get("best", {}).get("parameters", {}).get("regularization", 0.1))
        alpha = float(cfg.get("best", {}).get("parameters", {}).get("confidence_alpha", 40.0))
        y_mat = np.asarray(item_factors, dtype=np.float32)
        gram = (y_mat.T @ y_mat).astype(np.float64) + reg * np.eye(y_mat.shape[1], dtype=np.float64)
        np.save(cat_serving / "als_gram.npy", gram, allow_pickle=False)
        (cat_serving / "als_foldin_params.json").write_text(
            json.dumps({"regularization": reg, "confidence_alpha": alpha, "factors": int(y_mat.shape[1])}, indent=2),
            encoding="utf-8",
        )
        print(f"  [{category}] Precomputed ALS Gram matrix ({gram.shape}, reg={reg}, alpha={alpha})", flush=True)

    return top20_dst


def update_database_with_champion(
    conn: psycopg.Connection,
    category: str,
    gold_root: Path,
    serving_root: Path,
) -> dict[str, Any]:
    spec = CHAMPION_SPECS[category]
    cat_serving = serving_root / category
    top20_dst = cat_serving / "champion_top20.parquet"
    item_asins = np.load(cat_serving / "item_asins.npy", allow_pickle=False)

    users_rows = conn.execute(
        """
        SELECT user_id, user_type, history_count
        FROM users
        WHERE category = %s AND is_app_user = FALSE
        """,
        (category,),
    ).fetchall()
    showcase_uids = {r[0] for r in users_rows}

    target_rows = conn.execute(
        """
        SELECT user_id, parent_asin
        FROM reviews
        WHERE category = %s AND data_split = 'test_target'
        """,
        (category,),
    ).fetchall()
    targets_by_user: dict[str, set[str]] = {}
    for uid, asin in target_rows:
        targets_by_user.setdefault(uid, set()).add(asin)

    q_files = sorted((gold_root / category / "test" / "queries").glob("*.parquet"))
    q_df = pq.read_table(q_files, columns=["query_id", "user_id"]).to_pandas()
    q_df = q_df[q_df["user_id"].isin(showcase_uids)]
    qid_to_uid = dict(zip(q_df["query_id"], q_df["user_id"]))

    top20_df = pq.read_table(top20_dst, columns=["query_id", "item_indices", "fallback"]).to_pandas()
    top20_df = top20_df[top20_df["query_id"].isin(qid_to_uid)]

    showcase_cache: dict[str, list[dict[str, Any]]] = {}
    rec_updates: list[tuple[Any, ...]] = []
    user_label_updates: list[tuple[Any, ...]] = []
    model_key = spec["model_key"]

    user_meta = {r[0]: (r[1], int(r[2])) for r in users_rows}
    for row in top20_df.itertuples(index=False):
        uid = qid_to_uid[row.query_id]
        u_type, hist_cnt = user_meta[uid]
        targets = targets_by_user.get(uid, set())
        indices = [int(i) for i in row.item_indices if int(i) >= 0]
        recs: list[dict[str, Any]] = []
        for rank_pos, idx in enumerate(indices, start=1):
            asin = str(item_asins[idx])
            recs.append(
                {
                    "parent_asin": asin,
                    "rank": rank_pos,
                    "score": round(1.0 / (rank_pos + 1.0), 6),
                    "is_fallback": bool(row.fallback) or u_type == "cold",
                    "reason": (
                        "Đề xuất theo mức độ phổ biến toàn ngành (Khách hàng chưa có tương tác)"
                        if (bool(row.fallback) or u_type == "cold")
                        else f"Dự đoán trực tiếp từ mô hình {spec['display_algo']}"
                    ),
                    "is_hit": asin in targets,
                }
            )
        showcase_cache[uid] = recs
        if u_type == "warm":
            rec_updates.append((uid, category, model_key, json.dumps(recs, ensure_ascii=False)))
            hits10 = sum(1 for r in recs[:10] if r["is_hit"])
            hit_note = f" • Đoán trúng {hits10} SP năm 2022" if hits10 > 0 else ""
            label = f"Khách quen Amazon (Đã mua {hist_cnt} SP{hit_note})"
        else:
            label = "Khách mới Amazon (Chưa có tương tác trước 2022)"
        user_label_updates.append((label, category, uid))

    (cat_serving / "champion_showcase_top20.json").write_text(
        json.dumps(showcase_cache, ensure_ascii=False),
        encoding="utf-8",
    )

    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO recommendations (user_id, category, model_name, top_items, updated_at)
            VALUES (%s, %s, %s, %s::jsonb, NOW())
            ON CONFLICT (category, user_id, model_name) DO UPDATE SET
                top_items = EXCLUDED.top_items,
                updated_at = NOW()
            """,
            rec_updates,
        )
        cur.executemany(
            """
            UPDATE users SET persona_label = %s
            WHERE category = %s AND user_id = %s
            """,
            user_label_updates,
        )
        cur.execute(
            """
            UPDATE users
            SET persona_label = 'Khách hàng mới trên Web (Chưa có tương tác)'
            WHERE category = %s AND user_id LIKE 'demo_cold_%%'
            """,
            (category,),
        )
    conn.commit()
    print(f"[DB] {category}: updated {len(rec_updates)} warm predictions & {len(user_label_updates)} user labels.", flush=True)
    return {
        "category": category,
        "champion_model": model_key,
        "showcase_cached": len(showcase_cache),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dsn", default=DEFAULT_DSN)
    parser.add_argument("--gold-root", type=Path, default=DEFAULT_GOLD_EXPORT)
    parser.add_argument("--serving-root", type=Path, default=DEFAULT_SERVING)
    parser.add_argument("--categories", nargs="+", default=list(CHAMPION_SPECS.keys()))
    parser.add_argument(
        "--skip-heavy-vectors",
        action="store_true",
        help="Fetch exact Champion Top-20 + light TT2 vectors first without large >140MB files.",
    )
    args = parser.parse_args()

    configure_auth()
    include_heavy = not args.skip_heavy_vectors
    with ThreadPoolExecutor(max_workers=len(args.categories)) as pool:
        futures = [
            pool.submit(_download_category_files, cat, args.serving_root, include_heavy)
            for cat in args.categories
        ]
        for fut in futures:
            fut.result()

    results = []
    with psycopg.connect(args.dsn) as conn:
        for cat in args.categories:
            results.append(update_database_with_champion(conn, cat, args.gold_root, args.serving_root))
    print("\nChampion Models Summary:", json.dumps(results, indent=2, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
