"""MinHash 48h wire-dedup, BGE-M3 72h cross-lingual clustering, and 30d threading."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Protocol
from uuid import UUID

import numpy as np
from datasketch import MinHash, MinHashLSH
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db.models import NewsArticle, NewsCluster, Outlet
from app.pipeline.ingest import minhash_from_bytes

WIRE_DEDUP_WINDOW_HOURS = 48
WIRE_DEDUP_JACCARD_THRESHOLD = 0.75
WIRE_DEDUP_NUM_PERM = 128

CLUSTER_LOOKBACK_HOURS = 72
CLUSTER_LOOKAHEAD_HOURS = 12
CLUSTER_MAX_COSINE_DISTANCE = 0.18  # cosine similarity >= 0.82
CLUSTER_CANDIDATE_LIMIT = 10

PARENT_CLUSTER_LOOKBACK_DAYS = 30
PARENT_MAX_COSINE_DISTANCE = 0.22  # cosine similarity >= 0.78


_VALID_EMBEDDER_BACKENDS = frozenset({"auto", "onnx_int8", "pytorch"})
ONNX_INT8_MODEL_FILENAME = "model_int8.onnx"


class EmbedderProtocol(Protocol):
    """Protocol for dense text embedders so tests can inject lightweight fakes."""

    def encode(self, texts: list[str]) -> list[list[float]]:
        """Encode normalized texts into L2-normalized embedding vectors."""
        ...


class BgeM3Embedder:
    """Lazy-loaded BAAI/bge-m3 embedder (max_seq_length=512, L2-normalized)."""

    def __init__(
        self,
        model_name: str = "BAAI/bge-m3",
        max_seq_length: int = 512,
        device: str = "cpu",
        backend: str | None = None,
        onnx_dir: Path | str | None = None,
    ) -> None:
        resolved_backend = (
            settings.EMBEDDER_BACKEND if backend is None else backend
        ).strip().lower()
        if resolved_backend not in _VALID_EMBEDDER_BACKENDS:
            raise ValueError(
                f"Unsupported embedder backend {resolved_backend!r}; "
                f"expected one of {sorted(_VALID_EMBEDDER_BACKENDS)}"
            )
        self.model_name = model_name
        self.max_seq_length = max_seq_length
        self.device = device
        self.backend = resolved_backend
        self.onnx_dir = Path(
            settings.EMBEDDER_ONNX_DIR if onnx_dir is None else onnx_dir
        ).expanduser()
        self._model: Any = None
        self._tokenizer: Any = None
        self._active_backend: str | None = None

    @property
    def onnx_model_path(self) -> Path:
        """Return expected path to the quantized INT8 ONNX model file."""
        return self.onnx_dir / ONNX_INT8_MODEL_FILENAME

    @property
    def active_backend(self) -> str:
        """Return resolved backend ('onnx_int8' or 'pytorch') without loading weights."""
        if self._active_backend is not None:
            return self._active_backend
        if self.backend == "pytorch":
            return "pytorch"
        if self.backend == "onnx_int8":
            return "onnx_int8"
        return "onnx_int8" if self.onnx_model_path.is_file() else "pytorch"

    def _ensure_model(self) -> Any:
        """Lazy-import ML/ONNX runtime and load weights only on first encode call."""
        if self._model is not None:
            return self._model

        use_onnx = self.backend == "onnx_int8" or (
            self.backend == "auto" and self.onnx_model_path.is_file()
        )
        if use_onnx:
            if not self.onnx_model_path.is_file():
                raise FileNotFoundError(
                    f"ONNX INT8 model not found at {self.onnx_model_path}"
                )
            import onnxruntime as ort
            from transformers import AutoTokenizer

            self._tokenizer = AutoTokenizer.from_pretrained(
                str(self.onnx_dir),
                local_files_only=True,
            )
            sess_options = ort.SessionOptions()
            self._model = ort.InferenceSession(
                str(self.onnx_model_path),
                sess_options=sess_options,
                providers=["CPUExecutionProvider"],
            )
            self._active_backend = "onnx_int8"
            return self._model

        from sentence_transformers import SentenceTransformer

        model = SentenceTransformer(self.model_name, device=self.device)
        model.max_seq_length = self.max_seq_length
        self._model = model
        self._tokenizer = None
        self._active_backend = "pytorch"
        return self._model

    def _encode_onnx(
        self,
        session: Any,
        texts: list[str],
        batch_size: int = 16,
    ) -> list[list[float]]:
        """Run tokenized inputs through the ONNX INT8 session in bounded batches."""
        assert self._tokenizer is not None
        input_names = {inp.name for inp in session.get_inputs()}
        indexed = sorted(enumerate(texts), key=lambda item: len(item[1]))
        results: list[list[float] | None] = [None] * len(texts)

        for start in range(0, len(indexed), batch_size):
            chunk = indexed[start : start + batch_size]
            chunk_texts = [text for _, text in chunk]
            encoded = self._tokenizer(
                chunk_texts,
                padding=True,
                truncation=True,
                max_length=self.max_seq_length,
                return_tensors="np",
            )
            ort_inputs = {
                name: np.asarray(encoded[name], dtype=np.int64)
                for name in input_names
                if name in encoded
            }
            outputs = session.run(None, ort_inputs)
            vecs = np.asarray(outputs[0], dtype=np.float32)
            if vecs.ndim == 3:
                vecs = vecs[:, 0, :]
            norms = np.linalg.norm(vecs, axis=-1, keepdims=True)
            norms = np.where(norms > 0.0, norms, 1.0)
            vecs = vecs / norms
            for (orig_idx, _), vec in zip(chunk, vecs, strict=True):
                results[orig_idx] = vec.tolist()

        return [vec for vec in results if vec is not None]

    def encode(self, texts: list[str]) -> list[list[float]]:
        """Encode texts into 1024-dim L2-normalized float vectors."""
        if not texts:
            return []
        model = self._ensure_model()
        if self._active_backend == "onnx_int8":
            return self._encode_onnx(model, texts)
        vectors = model.encode(
            texts,
            normalize_embeddings=True,
            show_progress_bar=False,
        )
        return [np.asarray(vec, dtype=np.float32).tolist() for vec in vectors]


def build_embedding_text(title_norm: str, body_norm: str) -> str:
    """Build canonical embedding input per News_Spec.md §6.3 #2."""
    return f"{title_norm}\n{body_norm[:1200]}"


class WireDedupIndex:
    """In-memory MinHashLSH index for fast 48h wire-duplicate lookups."""

    def __init__(
        self,
        *,
        threshold: float = WIRE_DEDUP_JACCARD_THRESHOLD,
        num_perm: int = WIRE_DEDUP_NUM_PERM,
    ) -> None:
        self.threshold = threshold
        self.num_perm = num_perm
        self._lsh = MinHashLSH(threshold=threshold, num_perm=num_perm)
        self._entries: dict[UUID, tuple[MinHash, datetime, int]] = {}

    def __len__(self) -> int:
        return len(self._entries)

    def add_article(
        self,
        article_id: UUID,
        minhash_sig: bytes,
        published_time: datetime,
        tier: int,
    ) -> None:
        """Insert a non-duplicate article into the LSH index (idempotent by article_id)."""
        if article_id in self._entries or not minhash_sig:
            return
        cand_mh = minhash_from_bytes(minhash_sig)
        self._lsh.insert(article_id, cand_mh)
        self._entries[article_id] = (cand_mh, published_time, int(tier))

    async def load_recent(self, session: AsyncSession, cutoff: datetime) -> int:
        """Load non-duplicate articles published at or after cutoff into the LSH index."""
        stmt = (
            select(
                NewsArticle.id,
                NewsArticle.minhash_sig,
                NewsArticle.published_time,
                Outlet.tier,
            )
            .join(Outlet, NewsArticle.outlet_id == Outlet.id)
            .where(
                NewsArticle.is_wire_duplicate.is_(False),
                NewsArticle.published_time >= cutoff,
            )
            .order_by(NewsArticle.published_time.asc(), Outlet.tier.asc())
        )
        rows = (await session.execute(stmt)).all()
        loaded = 0
        for cand_id, cand_sig, cand_pub, cand_tier in rows:
            if cand_id not in self._entries:
                self.add_article(cand_id, cand_sig, cand_pub, int(cand_tier))
                loaded += 1
        return loaded

    def query(self, article: NewsArticle) -> UUID | None:
        """Return best wire-duplicate match using LSH candidates + exact Jaccard check."""
        if not self._entries or not article.minhash_sig:
            return None

        target_mh = minhash_from_bytes(article.minhash_sig)
        candidate_ids = self._lsh.query(target_mh)
        if not candidate_ids:
            return None

        cutoff = article.published_time - timedelta(hours=WIRE_DEDUP_WINDOW_HOURS)
        best_match: tuple[datetime, int, float, UUID] | None = None

        for cand_id in candidate_ids:
            if cand_id == article.id:
                continue
            entry = self._entries.get(cand_id)
            if entry is None:
                continue
            cand_mh, cand_pub, cand_tier = entry
            if cand_pub < cutoff:
                continue
            sim = float(target_mh.jaccard(cand_mh))
            if sim >= self.threshold:
                candidate_key = (cand_pub, cand_tier, -sim, cand_id)
                if best_match is None or candidate_key < best_match:
                    best_match = candidate_key

        return best_match[3] if best_match is not None else None


async def check_wire_duplicate(
    session: AsyncSession,
    article: NewsArticle,
    *,
    lsh_index: WireDedupIndex | None = None,
) -> UUID | None:
    """Return matched original article ID if Jaccard >= 0.75 over prior 48h."""
    if lsh_index is not None:
        return lsh_index.query(article)

    cutoff = article.published_time - timedelta(hours=WIRE_DEDUP_WINDOW_HOURS)
    stmt = (
        select(
            NewsArticle.id,
            NewsArticle.minhash_sig,
            NewsArticle.published_time,
            Outlet.tier,
        )
        .join(Outlet, NewsArticle.outlet_id == Outlet.id)
        .where(
            NewsArticle.is_wire_duplicate.is_(False),
            NewsArticle.published_time >= cutoff,
            NewsArticle.id != article.id,
        )
        .order_by(NewsArticle.published_time.asc(), Outlet.tier.asc())
    )
    rows = (await session.execute(stmt)).all()
    if not rows:
        return None

    target_mh = minhash_from_bytes(article.minhash_sig)
    best_match: tuple[datetime, int, float, UUID] | None = None

    for cand_id, cand_sig, cand_pub, cand_tier in rows:
        cand_mh = minhash_from_bytes(cand_sig)
        sim = float(target_mh.jaccard(cand_mh))
        if sim >= WIRE_DEDUP_JACCARD_THRESHOLD:
            candidate_key = (cand_pub, cand_tier, -sim, cand_id)
            if best_match is None or candidate_key < best_match:
                best_match = candidate_key

    return best_match[3] if best_match is not None else None


async def find_matching_cluster(
    session: AsyncSession,
    embedding: list[float],
    published_time: datetime,
    primary_district_id: str | None,
    primary_upazila_id: str | None,
    extracted_district_ids: list[str],
) -> NewsCluster | None:
    """Find closest compatible non-mock cluster in [-72h, +12h] with conflict guard."""
    window_start = published_time - timedelta(hours=CLUSTER_LOOKBACK_HOURS)
    window_end = published_time + timedelta(hours=CLUSTER_LOOKAHEAD_HOURS)
    distance_expr = NewsCluster.centroid_embedding.cosine_distance(embedding)

    last_article_col = getattr(NewsCluster, "last_article_time", None)
    cluster_time_expr = (
        func.coalesce(last_article_col, NewsCluster.published_time)
        if last_article_col is not None
        else NewsCluster.published_time
    )

    stmt = (
        select(NewsCluster)
        .where(
            NewsCluster.is_seeded_mock.is_(False),
            NewsCluster.centroid_embedding.is_not(None),
            cluster_time_expr >= window_start,
            cluster_time_expr <= window_end,
            distance_expr <= CLUSTER_MAX_COSINE_DISTANCE,
        )
        .order_by(distance_expr.asc())
        .limit(CLUSTER_CANDIDATE_LIMIT)
    )
    candidates = (await session.execute(stmt)).scalars().all()
    is_multi_district = len(set(extracted_district_ids)) >= 3

    for cluster in candidates:
        if (
            primary_upazila_id is not None
            and cluster.upazila_id is not None
            and primary_upazila_id != cluster.upazila_id
        ):
            continue

        if (
            not is_multi_district
            and primary_district_id is not None
            and cluster.district_id is not None
            and primary_district_id != cluster.district_id
        ):
            continue

        return cluster

    return None


async def find_parent_cluster(
    session: AsyncSession,
    embedding: list[float],
    published_time: datetime,
    district_id: str | None,
) -> UUID | None:
    """Find closest non-mock cluster within prior 30d matching district (or National)."""
    cutoff = published_time - timedelta(days=PARENT_CLUSTER_LOOKBACK_DAYS)
    distance_expr = NewsCluster.centroid_embedding.cosine_distance(embedding)

    district_filter = (
        NewsCluster.district_id.is_(None)
        if district_id is None
        else NewsCluster.district_id == district_id
    )

    stmt = (
        select(NewsCluster.id)
        .where(
            NewsCluster.is_seeded_mock.is_(False),
            NewsCluster.centroid_embedding.is_not(None),
            NewsCluster.published_time >= cutoff,
            district_filter,
            distance_expr <= PARENT_MAX_COSINE_DISTANCE,
        )
        .order_by(distance_expr.asc())
        .limit(1)
    )
    return (await session.execute(stmt)).scalar_one_or_none()


def update_centroid(
    existing: Sequence[float] | np.ndarray | None,
    new_vec: Sequence[float] | np.ndarray,
    count: int,
) -> list[float]:
    """Compute L2-normalized running mean given existing centroid of `count` vectors."""
    vec = np.asarray(new_vec, dtype=np.float64)
    if existing is None or count <= 0:
        norm = float(np.linalg.norm(vec))
        return (vec / norm).tolist() if norm > 0.0 else vec.tolist()

    prev = np.asarray(existing, dtype=np.float64)
    mean = (prev * float(count) + vec) / float(count + 1)
    norm = float(np.linalg.norm(mean))
    return (mean / norm).tolist() if norm > 0.0 else mean.tolist()
