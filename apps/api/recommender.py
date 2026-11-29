"""Unified Cold/Warm serving scorer backed by Kaggle Champion models, sparse CF, and content vectors."""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
from scipy import sparse

CATEGORIES = ("All_Beauty", "Video_Games", "Industrial_and_Scientific")

CATEGORY_DISPLAY = {
    "All_Beauty": "Mỹ phẩm & Làm đẹp (All Beauty)",
    "Video_Games": "Trò chơi điện tử (Video Games)",
    "Industrial_and_Scientific": "Công nghiệp & Khoa học (Industrial)",
}

CATEGORY_CHAMPIONS = {
    "All_Beauty": {
        "model_key": "content",
        "label": "Content-Based (MiniLM-L6-v2, 384 chiều)",
        "short_name": "Content-Based (MiniLM)",
    },
    "Video_Games": {
        "model_key": "tt2",
        "label": "Two-Tower TT2 (Văn bản & Lịch sử)",
        "short_name": "Two-Tower TT2",
    },
    "Industrial_and_Scientific": {
        "model_key": "als",
        "label": "Implicit ALS (128 nhân tử tiềm ẩn)",
        "short_name": "Implicit ALS (128-d)",
    },
}


def compute_interaction_weight(event_type: str, rating: float | None) -> float:
    """Convert an interaction signal into a signed preference weight without turning low ratings positive."""
    if rating is not None:
        if rating >= 4.5:
            return 1.0
        if rating >= 3.5:
            return 0.75
        if rating >= 2.5:
            return 0.25
        return -0.65
    event_lower = (event_type or "view").lower()
    if event_lower in ("buy_sim", "purchase"):
        return 1.0
    if event_lower in ("click", "add_to_cart"):
        return 0.55
    return 0.35


def _safe_minmax_unit(scores: np.ndarray) -> np.ndarray:
    if scores.size == 0:
        return scores
    max_val = float(np.max(scores))
    if max_val <= 1e-12:
        return np.zeros_like(scores, dtype=np.float32)
    return np.clip(scores, 0.0, None).astype(np.float32) / max_val


@dataclass
class AnchorSignal:
    parent_asin: str
    weight: float
    title: str | None = None
    event_type: str = "review"
    rating: float | None = None


class CategoryServingIndex:
    """In-memory index serving Popularity (Cold) and category Champion Models (Warm)."""

    def __init__(self, category: str, artifact_dir: Path) -> None:
        self.category = category
        self.artifact_dir = Path(artifact_dir)
        self.item_asins: np.ndarray = np.load(self.artifact_dir / "item_asins.npy", allow_pickle=False)
        self.asin_to_idx: dict[str, int] = {str(asin): idx for idx, asin in enumerate(self.item_asins)}
        self.popularity_order: np.ndarray = np.load(self.artifact_dir / "popularity_order.npy", allow_pickle=False)
        self.popularity_scores: np.ndarray = np.load(self.artifact_dir / "popularity_scores.npy", allow_pickle=False)
        self.r_csc: sparse.csc_matrix = sparse.load_npz(self.artifact_dir / "train_csc.npz").tocsc()
        self.r_csr: sparse.csr_matrix = self.r_csc.tocsr()
        self.tfidf: sparse.csr_matrix = sparse.load_npz(self.artifact_dir / "tfidf.npz").tocsr()
        self.n_items = len(self.item_asins)

        meta_path = self.artifact_dir / "serving_meta.json"
        self.meta: dict[str, Any] = json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.is_file() else {}

        # Optional Kaggle Champion artifacts
        showcase_path = self.artifact_dir / "champion_showcase_top20.json"
        self.champion_showcase: dict[str, list[dict[str, Any]]] = (
            json.loads(showcase_path.read_text(encoding="utf-8")) if showcase_path.is_file() else {}
        )

        minilm_path = self.artifact_dir / "champion_item_vectors.npy"
        self.minilm_vectors: np.ndarray | None = (
            np.load(minilm_path, mmap_mode="r") if minilm_path.is_file() else None
        )

        tower_path = self.artifact_dir / "champion_tower_items_norm.npy"
        self.tower_norm_vectors: np.ndarray | None = (
            np.load(tower_path, mmap_mode="r") if tower_path.is_file() else None
        )

        als_path = self.artifact_dir / "champion_als_item_factors.npy"
        gram_path = self.artifact_dir / "als_gram.npy"
        if als_path.is_file() and gram_path.is_file():
            self.als_items: np.ndarray | None = np.load(als_path, mmap_mode="r")
            self.als_gram: np.ndarray | None = np.load(gram_path, allow_pickle=False)
            params_path = self.artifact_dir / "als_foldin_params.json"
            als_params = json.loads(params_path.read_text(encoding="utf-8")) if params_path.is_file() else {}
            self.als_alpha = float(als_params.get("confidence_alpha", 40.0))
        else:
            self.als_items = None
            self.als_gram = None
            self.als_alpha = 40.0

    def has_champion_predictions(self, user_id: str) -> bool:
        return user_id in self.champion_showcase

    def get_champion_predictions(self, user_id: str, k: int = 12) -> list[dict[str, Any]]:
        return [dict(r) for r in self.champion_showcase.get(user_id, [])[:k]]

    def recommend_cold(self, k: int = 12, exclude_asins: set[str] | None = None) -> list[dict[str, Any]]:
        """Return Top-K Popularity recommendations for Cold-Start (0 positive history) users."""
        excluded = exclude_asins or set()
        results: list[dict[str, Any]] = []
        for idx in self.popularity_order:
            asin = str(self.item_asins[int(idx)])
            if asin in excluded:
                continue
            results.append(
                {
                    "parent_asin": asin,
                    "rank": len(results) + 1,
                    "score": round(float(self.popularity_scores[int(idx)]), 6),
                    "is_fallback": True,
                    "reason": "Đề xuất theo mức độ phổ biến toàn ngành (Khách hàng chưa có lịch sử)",
                }
            )
            if len(results) >= k:
                break
        return results

    def recommend_warm(
        self,
        anchors: list[AnchorSignal],
        k: int = 12,
        exclude_asins: set[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Compute personalized Top-K using the category's winning Champion Model representation."""
        pos_items: list[tuple[int, AnchorSignal]] = []
        neg_items: list[tuple[int, AnchorSignal]] = []
        excluded_idx: set[int] = set()

        for asin in exclude_asins or set():
            idx = self.asin_to_idx.get(asin)
            if idx is not None:
                excluded_idx.add(idx)

        for anchor in anchors:
            idx = self.asin_to_idx.get(anchor.parent_asin)
            if idx is None:
                continue
            excluded_idx.add(idx)
            if anchor.weight > 0:
                pos_items.append((idx, anchor))
            elif anchor.weight < 0:
                neg_items.append((idx, anchor))

        if not pos_items:
            return self.recommend_cold(k=k, exclude_asins={self.item_asins[i] for i in excluded_idx})

        if self.category == "All_Beauty" and self.minilm_vectors is not None:
            blended = self._score_minilm_content(pos_items, neg_items)
        elif self.category == "Video_Games" and self.tower_norm_vectors is not None:
            blended = self._score_two_tower_hybrid(pos_items, neg_items)
        elif self.category == "Industrial_and_Scientific" and self.als_items is not None:
            blended = self._score_als_foldin(pos_items, neg_items)
        else:
            cf_scores = self._compute_cf_scores(pos_items, neg_items)
            tfidf_scores = self._compute_tfidf_scores(pos_items, neg_items)
            blended = (
                0.55 * _safe_minmax_unit(cf_scores)
                + 0.42 * _safe_minmax_unit(tfidf_scores)
                + 0.03 * self.popularity_scores
            ).astype(np.float32)

        if excluded_idx:
            blended[list(excluded_idx)] = -np.inf

        top_k = min(k, self.n_items)
        if top_k <= 0:
            return []
        cand_indices = np.argpartition(-blended, kth=top_k - 1)[:top_k]
        cand_indices = cand_indices[np.argsort(-blended[cand_indices], kind="mergesort")]

        top_indices = [int(i) for i in cand_indices if np.isfinite(blended[int(i)])]
        explanations = self._explain_recommendations(top_indices, pos_items)

        results: list[dict[str, Any]] = []
        for rank_idx, item_idx in enumerate(top_indices, start=1):
            asin = str(self.item_asins[item_idx])
            results.append(
                {
                    "parent_asin": asin,
                    "rank": rank_idx,
                    "score": round(float(blended[item_idx]), 6),
                    "is_fallback": False,
                    "reason": explanations.get(item_idx, "Đề xuất dựa trên lịch sử tương tác của bạn"),
                }
            )
        return results

    def _dense_profile_scores(
        self,
        matrix: np.ndarray,
        pos_items: list[tuple[int, AnchorSignal]],
        neg_items: list[tuple[int, AnchorSignal]],
    ) -> np.ndarray:
        pos_idx = [idx for idx, _ in pos_items]
        pos_w = np.array([a.weight for _, a in pos_items], dtype=np.float32)
        pos_vecs = np.asarray(matrix[pos_idx], dtype=np.float32)
        profile = (pos_w[:, None] * pos_vecs).sum(axis=0)
        if neg_items:
            neg_idx = [idx for idx, _ in neg_items]
            neg_w = np.array([a.weight for _, a in neg_items], dtype=np.float32)
            neg_vecs = np.asarray(matrix[neg_idx], dtype=np.float32)
            profile = profile + 0.5 * (neg_w[:, None] * neg_vecs).sum(axis=0)
        norm = float(np.linalg.norm(profile))
        if norm <= 1e-12:
            return np.zeros(self.n_items, dtype=np.float32)
        profile = (profile / norm).astype(np.float32)
        # Chunked matmul keeps peak scratch memory tiny even for 364k rows
        out = np.empty(self.n_items, dtype=np.float32)
        for start in range(0, self.n_items, 65536):
            stop = min(self.n_items, start + 65536)
            out[start:stop] = np.asarray(matrix[start:stop], dtype=np.float32) @ profile
        return out

    def _score_minilm_content(
        self,
        pos_items: list[tuple[int, AnchorSignal]],
        neg_items: list[tuple[int, AnchorSignal]],
    ) -> np.ndarray:
        assert self.minilm_vectors is not None
        minilm_scores = self._dense_profile_scores(self.minilm_vectors, pos_items, neg_items)
        # Fallback tiny tie-breaker from popularity if vectors are missing (all-zero)
        return (0.98 * _safe_minmax_unit(minilm_scores) + 0.02 * self.popularity_scores).astype(np.float32)

    def _score_two_tower_hybrid(
        self,
        pos_items: list[tuple[int, AnchorSignal]],
        neg_items: list[tuple[int, AnchorSignal]],
    ) -> np.ndarray:
        assert self.tower_norm_vectors is not None
        tower_scores = self._dense_profile_scores(self.tower_norm_vectors, pos_items, neg_items)
        cf_scores = self._compute_cf_scores(pos_items, neg_items)
        if self.minilm_vectors is not None:
            text_scores = self._dense_profile_scores(self.minilm_vectors, pos_items, neg_items)
        else:
            text_scores = self._compute_tfidf_scores(pos_items, neg_items)
        return (
            0.48 * _safe_minmax_unit(tower_scores)
            + 0.30 * _safe_minmax_unit(cf_scores)
            + 0.20 * _safe_minmax_unit(text_scores)
            + 0.02 * self.popularity_scores
        ).astype(np.float32)

    def _score_als_foldin(
        self,
        pos_items: list[tuple[int, AnchorSignal]],
        neg_items: list[tuple[int, AnchorSignal]],
    ) -> np.ndarray:
        assert self.als_items is not None and self.als_gram is not None
        a_mat = self.als_gram.copy()
        b_vec = np.zeros(a_mat.shape[0], dtype=np.float64)
        for idx, anchor in pos_items:
            y_i = np.asarray(self.als_items[idx], dtype=np.float64)
            conf = self.als_alpha * max(0.1, float(anchor.weight))
            a_mat += conf * np.outer(y_i, y_i)
            b_vec += (1.0 + conf) * y_i
        user_factor = np.linalg.solve(a_mat, b_vec).astype(np.float32)

        als_scores = np.empty(self.n_items, dtype=np.float32)
        for start in range(0, self.n_items, 65536):
            stop = min(self.n_items, start + 65536)
            als_scores[start:stop] = np.asarray(self.als_items[start:stop], dtype=np.float32) @ user_factor

        if neg_items:
            neg_scores = self._dense_profile_scores(self.als_items, neg_items, [])
            als_scores = als_scores - 0.35 * np.clip(neg_scores, 0.0, None)

        tfidf_scores = self._compute_tfidf_scores(pos_items, neg_items)
        return (
            0.88 * _safe_minmax_unit(als_scores)
            + 0.10 * _safe_minmax_unit(tfidf_scores)
            + 0.02 * self.popularity_scores
        ).astype(np.float32)

    def _compute_cf_scores(
        self,
        pos_items: list[tuple[int, AnchorSignal]],
        neg_items: list[tuple[int, AnchorSignal]],
    ) -> np.ndarray:
        if self.r_csc.nnz == 0:
            return np.zeros(self.n_items, dtype=np.float32)
        col_idx = [idx for idx, _ in pos_items] + [idx for idx, _ in neg_items]
        col_w = np.array(
            [a.weight for _, a in pos_items] + [a.weight for _, a in neg_items],
            dtype=np.float32,
        )
        user_vec = np.asarray(self.r_csc[:, col_idx] @ col_w).ravel()
        nz_users = np.flatnonzero(np.abs(user_vec) > 1e-8)
        if nz_users.size == 0:
            return np.zeros(self.n_items, dtype=np.float32)
        if nz_users.size > 4000:
            top_u = np.argpartition(-np.abs(user_vec[nz_users]), 3999)[:4000]
            nz_users = nz_users[top_u]
        scores = np.asarray(user_vec[nz_users] @ self.r_csr[nz_users, :]).ravel()
        return scores.astype(np.float32)

    def _compute_tfidf_scores(
        self,
        pos_items: list[tuple[int, AnchorSignal]],
        neg_items: list[tuple[int, AnchorSignal]],
    ) -> np.ndarray:
        if self.tfidf.nnz == 0:
            return np.zeros(self.n_items, dtype=np.float32)
        pos_idx = [idx for idx, _ in pos_items]
        pos_w = np.array([a.weight for _, a in pos_items], dtype=np.float32)
        profile = np.asarray(pos_w @ self.tfidf[pos_idx, :]).ravel()
        if neg_items:
            neg_idx = [idx for idx, _ in neg_items]
            neg_w = np.array([a.weight for _, a in neg_items], dtype=np.float32)
            profile = profile + 0.5 * np.asarray(neg_w @ self.tfidf[neg_idx, :]).ravel()
        norm = float(np.linalg.norm(profile))
        if norm <= 1e-12:
            return np.zeros(self.n_items, dtype=np.float32)
        profile = (profile / norm).astype(np.float32)
        return np.asarray(self.tfidf @ profile).ravel().astype(np.float32)

    def _explain_recommendations(
        self,
        top_indices: list[int],
        pos_items: list[tuple[int, AnchorSignal]],
    ) -> dict[int, str]:
        if not top_indices or not pos_items:
            return {}
        anchor_indices = [idx for idx, _ in pos_items]
        if self.minilm_vectors is not None:
            rec_vecs = np.asarray(self.minilm_vectors[top_indices], dtype=np.float32)
            anc_vecs = np.asarray(self.minilm_vectors[anchor_indices], dtype=np.float32)
            sim_matrix = rec_vecs @ anc_vecs.T
        elif self.als_items is not None:
            rec_vecs = np.asarray(self.als_items[top_indices], dtype=np.float32)
            anc_vecs = np.asarray(self.als_items[anchor_indices], dtype=np.float32)
            sim_matrix = rec_vecs @ anc_vecs.T
        else:
            rec_vecs = self.tfidf[top_indices, :]
            anc_vecs = self.tfidf[anchor_indices, :]
            sim_matrix = (rec_vecs @ anc_vecs.T).toarray()
        explanations: dict[int, str] = {}
        for row_i, item_idx in enumerate(top_indices):
            best_col = int(np.argmax(sim_matrix[row_i]))
            _, anchor = pos_items[best_col]
            title_short = (anchor.title or anchor.parent_asin)[:42]
            if len((anchor.title or "")) > 42:
                title_short += "..."
            explanations[item_idx] = f'Gợi ý vì bạn đã xem/thích "{title_short}"'
        return explanations


class ServingRegistry:
    """Lazy-cached loader for all category serving indices."""

    def __init__(self, serving_root: Path) -> None:
        self.serving_root = Path(serving_root)
        self._indices: dict[str, CategoryServingIndex] = {}

    def get(self, category: str) -> CategoryServingIndex:
        if category not in CATEGORIES:
            raise ValueError(f"Ngành hàng không được hỗ trợ: {category}")
        if category not in self._indices:
            cat_dir = self.serving_root / category
            if not (cat_dir / "item_asins.npy").is_file():
                raise FileNotFoundError(
                    f"Thiếu dữ liệu phục vụ cho ngành {category} tại {cat_dir}."
                )
            self._indices[category] = CategoryServingIndex(category, cat_dir)
        return self._indices[category]

    def is_ready(self, category: str) -> bool:
        return (self.serving_root / category / "item_asins.npy").is_file()
