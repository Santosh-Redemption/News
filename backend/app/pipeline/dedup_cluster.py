"""MinHash 48h outlet-aware wire-dedup, BGE-M3 72h dual-vector clustering, and 30d threading."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, Protocol, overload
from urllib.parse import urlparse
from uuid import UUID

import numpy as np
from datasketch import MinHash, MinHashLSH, MinHashLSHEnsemble
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db.models import NewsArticle, NewsCluster, NewsClusterVector
from app.pipeline.ingest import minhash_from_bytes
from app.pipeline.normalize import clean_headline_for_matching
from app.pipeline.pair_verifier import (
    ClusterPairVerifierProtocol,
    PairContext,
    PairDecision,
    build_pair_verifier,
    compute_anchor_delta,
    detect_stage_shift,
    extract_entity_tokens,
    extract_significant_numbers,
    has_referral_cue,
)

WIRE_DEDUP_WINDOW_HOURS = 48
WIRE_DEDUP_WINDOW_SECONDS = WIRE_DEDUP_WINDOW_HOURS * 3600
WIRE_DEDUP_JACCARD_THRESHOLD = 0.75
WIRE_DEDUP_SAME_OUTLET_JACCARD_THRESHOLD = 0.90
WIRE_DEDUP_SNIPPET_TITLE_JACCARD_THRESHOLD = 0.80
WIRE_DEDUP_SNIPPET_CONTAINMENT_THRESHOLD = 0.85
WIRE_DEDUP_SNIPPET_MIN_WORDS = 8
WIRE_DEDUP_NUM_PERM = 128
WIRE_DEDUP_ENSEMBLE_NUM_PART = 32
_WIRE_ENSEMBLE_REBUILD_MIN_PENDING = 64

CLUSTER_LOOKBACK_HOURS = 72
CLUSTER_LOOKAHEAD_HOURS = 12
CLUSTER_MAX_COSINE_DISTANCE = 0.18  # legacy single-vector cosine similarity >= 0.82
CLUSTER_CANDIDATE_LIMIT = 10  # preserved for legacy single-vector contract & tests
CLUSTER_DUAL_CANDIDATE_LIMIT = 20
CLUSTER_DUAL_MAX_COSINE_DISTANCE = 0.32  # cosine similarity >= 0.68

CLUSTER_AUTO_MERGE_MONO = 0.80
CLUSTER_AUTO_MERGE_CROSS = 0.74
CLUSTER_GREY_ZONE_MONO = 0.74
CLUSTER_GREY_ZONE_CROSS = 0.68

PARENT_CLUSTER_LOOKBACK_DAYS = 30
PARENT_MAX_COSINE_DISTANCE = 0.22  # legacy single-vector cosine similarity >= 0.78
PARENT_DUAL_MAX_COSINE_DISTANCE = 0.32
PARENT_CANDIDATE_LIMIT = 20
PARENT_MIN_SCORE_SAME_GEO_MONO = 0.74
PARENT_MIN_SCORE_SAME_GEO_CROSS = 0.68
PARENT_MIN_SCORE_CROSS_GEO_MONO = 0.77
PARENT_MIN_SCORE_CROSS_GEO_CROSS = 0.71
DHAKA_DISTRICT_ID = "BD3026"

_VALID_EMBEDDER_BACKENDS = frozenset({"auto", "onnx_int8", "pytorch"})
ONNX_INT8_MODEL_FILENAME = "model_int8.onnx"
_WORD_TOKEN_RE = re.compile(r"[A-Za-z0-9]+|[\u0980-\u09FF]+", re.UNICODE)
_VECTOR_INDEX_CACHE_VERSION = 2
_SYNC_FETCH_CHUNK_SIZE = 200

logger = logging.getLogger(__name__)


class EmbedderProtocol(Protocol):
    """Protocol for dense text embedders so tests can inject lightweight fakes."""

    def encode(self, texts: list[str]) -> list[list[float]]:
        """Encode normalized texts into L2-normalized embedding vectors."""
        ...


@dataclass(slots=True)
class ClusterMatchResult:
    """Detailed result from dual-vector cluster matching and grey-zone verification."""

    cluster: NewsCluster | None
    decision: PairDecision
    verified_parent_id: UUID | None = None
    score: float = 0.0
    cos_title: float = 0.0
    cos_body: float = 0.0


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
            graph_opt = getattr(ort, "GraphOptimizationLevel", None)
            if graph_opt is not None and hasattr(graph_opt, "ORT_ENABLE_ALL"):
                sess_options.graph_optimization_level = graph_opt.ORT_ENABLE_ALL
            sess_options.intra_op_num_threads = min(4, max(1, os.cpu_count() or 1))
            sess_options.inter_op_num_threads = 1
            self._model = ort.InferenceSession(
                str(self.onnx_model_path),
                sess_options=sess_options,
                providers=["CPUExecutionProvider"],
            )
            self._active_backend = "onnx_int8"
            return self._model

        from sentence_transformers import SentenceTransformer

        try:
            model = SentenceTransformer(
                self.model_name,
                device=self.device,
                local_files_only=True,
            )
        except (OSError, TypeError):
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
        batch_size: int = 8,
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
            vecs = np.where(np.isfinite(vecs), vecs, 0.0)
            norms = np.linalg.norm(vecs, axis=-1, keepdims=True)
            norms = np.where(np.isfinite(norms) & (norms > 0.0), norms, 1.0)
            vecs = vecs / norms
            vecs = np.where(np.isfinite(vecs), vecs, 0.0)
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


def cosine_similarity(
    vec_a: Sequence[float] | np.ndarray,
    vec_b: Sequence[float] | np.ndarray,
) -> float:
    """Compute cosine similarity between two dense embedding vectors."""
    a = np.asarray(vec_a, dtype=np.float64)
    b = np.asarray(vec_b, dtype=np.float64)
    if a.size == 0 or b.size == 0 or a.shape != b.shape:
        return 0.0
    if not np.all(np.isfinite(a)) or not np.all(np.isfinite(b)):
        return 0.0
    denom = float(np.linalg.norm(a) * np.linalg.norm(b))
    if not np.isfinite(denom) or denom <= 0.0:
        return 0.0
    dot = float(np.dot(a, b))
    if not np.isfinite(dot):
        return 0.0
    return float(np.clip(dot / denom, -1.0, 1.0))


def compute_semantic_score(
    *,
    cos_body: float,
    cos_title: float,
    body_quality: str = "full",
    body_len: int = 1000,
) -> float:
    """Compute snippet-aware dual-vector semantic similarity score."""
    if body_quality == "snippet" or body_len < 240:
        return max(cos_title, 0.75 * cos_title + 0.25 * cos_body)
    return max(0.55 * cos_body + 0.45 * cos_title, cos_body, 0.96 * cos_title)


def is_cross_lingual_pair(
    article_language: str | None,
    cluster_languages: Sequence[str] | None,
) -> bool:
    """Return True when article language is absent from a populated cluster language set."""
    if not article_language or not cluster_languages:
        return False
    return article_language not in cluster_languages


def _tokenize_words(text: str) -> list[str]:
    """Tokenize normalized text into lowercase ASCII/Bangla words."""
    if not text:
        return []
    return [tok.lower() for tok in _WORD_TOKEN_RE.findall(text)]


def _word_4grams(words: Sequence[str]) -> frozenset[tuple[str, ...]]:
    """Build 4-word shingle set for snippet-vs-full containment checks."""
    if len(words) < 4:
        return frozenset()
    return frozenset(tuple(words[i : i + 4]) for i in range(len(words) - 3))


@dataclass(slots=True)
class WireDedupMatch:
    """Result from wire-duplicate or canonical snippet-promotion lookup."""

    original_article_id: UUID
    cluster_id: UUID | None = None
    promote_incoming_over_snippet: bool = False


def _estimate_minhash_shingle_count(
    title_clean_norm: str,
    body_norm: str,
    mh: MinHash,
) -> int:
    """Return unique shingle count matching compute_minhash_bytes (or MinHash estimate)."""
    words = _tokenize_words(f"{title_clean_norm}\n{body_norm}")
    if len(words) >= 4:
        return max(1, len({tuple(words[i : i + 3]) for i in range(len(words) - 2)}))
    if words:
        cleaned = " ".join(words)
        if len(cleaned) <= 5:
            return 1
        return max(1, len({cleaned[i : i + 5] for i in range(len(cleaned) - 4)}))
    return max(1, int(round(mh.count())))


def _within_wire_dedup_window(entry_ts: datetime, art_ts: datetime) -> bool:
    """Enforce symmetric +-48h wire-dedup time window."""
    return (
        abs((_to_utc_dt(entry_ts) - _to_utc_dt(art_ts)).total_seconds())
        <= WIRE_DEDUP_WINDOW_SECONDS
    )


def _snippet_vs_full_containment_score(
    *,
    title_clean_a: str = "",
    title_tokens_a: frozenset[str] | None = None,
    body_words_a: Sequence[str],
    fourgrams_a: frozenset[tuple[str, ...]] | None = None,
    body_quality_a: str,
    title_clean_b: str = "",
    title_tokens_b: frozenset[str] | None = None,
    body_words_b: Sequence[str],
    fourgrams_b: frozenset[tuple[str, ...]] | None = None,
    body_quality_b: str,
) -> float | None:
    """Return directional containment score (>= 0.85) for incoming a vs earlier b.

    Directional: an incoming ``full`` article is never treated as a copy of an
    earlier ``snippet`` article (returns ``0.0``).
    """
    if body_quality_a == "full" and body_quality_b == "snippet":
        return 0.0
    if body_quality_a != "snippet" and body_quality_b != "snippet":
        return None

    toks_a = (
        title_tokens_a
        if title_tokens_a is not None
        else frozenset(_tokenize_words(title_clean_a))
    )
    toks_b = (
        title_tokens_b
        if title_tokens_b is not None
        else frozenset(_tokenize_words(title_clean_b))
    )
    if not toks_a or not toks_b:
        return None
    title_union = toks_a | toks_b
    if not title_union:
        return None
    title_jaccard = len(toks_a & toks_b) / len(title_union)
    if title_jaccard < WIRE_DEDUP_SNIPPET_TITLE_JACCARD_THRESHOLD:
        return None

    if body_quality_a != "snippet":
        return 0.0
    if body_quality_b == "snippet" and len(body_words_a) > len(body_words_b):
        return 0.0

    fg_a = fourgrams_a if fourgrams_a is not None else _word_4grams(body_words_a)
    fg_b = fourgrams_b if fourgrams_b is not None else _word_4grams(body_words_b)
    if len(body_words_a) < WIRE_DEDUP_SNIPPET_MIN_WORDS or not fg_a or not fg_b:
        return None
    containment = len(fg_a & fg_b) / len(fg_a)
    if containment >= WIRE_DEDUP_SNIPPET_CONTAINMENT_THRESHOLD:
        return containment
    return None


def _eval_containment_or_promote(
    *,
    art_title_tokens: frozenset[str],
    art_body_words: Sequence[str],
    art_4g: frozenset[tuple[str, ...]],
    art_quality: str,
    cand_title_tokens: frozenset[str],
    cand_body_words: Sequence[str],
    cand_4g: frozenset[tuple[str, ...]] | None,
    cand_quality: str,
) -> tuple[bool, float] | None:
    """Return (promote_incoming_over_snippet, score) if cross-outlet containment >= 0.85."""
    if art_quality == "snippet":
        score = _snippet_vs_full_containment_score(
            title_tokens_a=art_title_tokens,
            body_words_a=art_body_words,
            fourgrams_a=art_4g,
            body_quality_a=art_quality,
            title_tokens_b=cand_title_tokens,
            body_words_b=cand_body_words,
            fourgrams_b=cand_4g,
            body_quality_b=cand_quality,
        )
        if score is not None and score >= WIRE_DEDUP_SNIPPET_CONTAINMENT_THRESHOLD:
            return False, score
        return None
    if art_quality == "full" and cand_quality == "snippet":
        rev_score = _snippet_vs_full_containment_score(
            title_tokens_a=cand_title_tokens,
            body_words_a=cand_body_words,
            fourgrams_a=cand_4g,
            body_quality_a=cand_quality,
            title_tokens_b=art_title_tokens,
            body_words_b=art_body_words,
            fourgrams_b=art_4g,
            body_quality_b=art_quality,
        )
        if rev_score is not None and rev_score >= WIRE_DEDUP_SNIPPET_CONTAINMENT_THRESHOLD:
            return True, rev_score
    return None


@dataclass(slots=True)
class _WireEntry:
    """Cached metadata for one non-duplicate article in WireDedupIndex."""

    minhash: MinHash
    published_time: datetime
    outlet_id: str | None
    title_clean_norm: str
    body_quality: str
    title_tokens: frozenset[str]
    body_words: tuple[str, ...]
    fourgrams: frozenset[tuple[str, ...]]
    shingle_count: int
    cluster_id: UUID | None = None


class WireDedupIndex:
    """In-memory outlet-aware MinHashLSH + LSH Ensemble containment index for +-48h wire-dedup."""

    def __init__(
        self,
        *,
        threshold: float = WIRE_DEDUP_JACCARD_THRESHOLD,
        same_outlet_threshold: float = WIRE_DEDUP_SAME_OUTLET_JACCARD_THRESHOLD,
        num_perm: int = WIRE_DEDUP_NUM_PERM,
    ) -> None:
        self.threshold = threshold
        self.same_outlet_threshold = same_outlet_threshold
        self.num_perm = num_perm
        self._lsh = MinHashLSH(threshold=threshold, num_perm=num_perm)
        self._lsh_ensemble: MinHashLSHEnsemble | None = None
        self._pending_ensemble_ids: list[UUID] = []
        self._entries: dict[UUID, _WireEntry] = {}
        self._title_token_index: dict[str, set[UUID]] = {}

    def __len__(self) -> int:
        return len(self._entries)

    def _ensure_ensemble_indexed(self) -> None:
        """Build or refresh MinHashLSHEnsemble lazily in batches to avoid O(N^2) rebuilds."""
        if not self._entries:
            self._lsh_ensemble = None
            self._pending_ensemble_ids.clear()
            return
        if (
            self._lsh_ensemble is not None
            and len(self._pending_ensemble_ids) < _WIRE_ENSEMBLE_REBUILD_MIN_PENDING
        ):
            return
        ens = MinHashLSHEnsemble(
            threshold=WIRE_DEDUP_SNIPPET_CONTAINMENT_THRESHOLD,
            num_perm=self.num_perm,
            num_part=WIRE_DEDUP_ENSEMBLE_NUM_PART,
        )
        ens.index(
            [
                (cid, entry.minhash, entry.shingle_count)
                for cid, entry in self._entries.items()
            ]
        )
        self._lsh_ensemble = ens
        self._pending_ensemble_ids.clear()

    def add_article(
        self,
        article_id: UUID,
        minhash_sig: bytes,
        published_time: datetime,
        outlet_id: str | None = None,
        title_clean_norm: str = "",
        body_quality: str = "full",
        body_norm: str = "",
        cluster_id: UUID | None = None,
    ) -> None:
        """Insert a non-duplicate article into the LSH, Ensemble, and title indexes (idempotent)."""
        if article_id in self._entries or not minhash_sig:
            return
        cand_mh = minhash_from_bytes(minhash_sig)
        self._lsh.insert(article_id, cand_mh)

        title_tokens = frozenset(_tokenize_words(title_clean_norm))
        body_words = tuple(_tokenize_words(body_norm))
        fourgrams = _word_4grams(body_words)
        shingle_count = _estimate_minhash_shingle_count(
            title_clean_norm, body_norm, cand_mh
        )

        self._entries[article_id] = _WireEntry(
            minhash=cand_mh,
            published_time=published_time,
            outlet_id=outlet_id,
            title_clean_norm=title_clean_norm,
            body_quality=body_quality or "full",
            title_tokens=title_tokens,
            body_words=body_words,
            fourgrams=fourgrams,
            shingle_count=shingle_count,
            cluster_id=cluster_id,
        )
        for tok in title_tokens:
            self._title_token_index.setdefault(tok, set()).add(article_id)
        self._pending_ensemble_ids.append(article_id)

    def demote_snippet(self, article_id: UUID) -> None:
        """Remove a promoted-over snippet from active wire-dedup lookups."""
        entry = self._entries.pop(article_id, None)
        if entry is None:
            return
        for tok in entry.title_tokens:
            bucket = self._title_token_index.get(tok)
            if bucket is not None:
                bucket.discard(article_id)
                if not bucket:
                    del self._title_token_index[tok]

    async def load_recent(self, session: AsyncSession, cutoff: datetime) -> int:
        """Load non-duplicate news articles published at or after cutoff into the LSH index."""
        stmt = (
            select(
                NewsArticle.id,
                NewsArticle.minhash_sig,
                NewsArticle.published_time,
                NewsArticle.outlet_id,
                NewsArticle.title_clean_norm,
                NewsArticle.title_norm,
                NewsArticle.body_quality,
                NewsArticle.body_norm,
                NewsArticle.cluster_id,
            )
            .where(
                NewsArticle.is_wire_duplicate.is_(False),
                NewsArticle.content_type == "news",
                NewsArticle.minhash_sig != b"",
                NewsArticle.published_time >= cutoff,
            )
            .order_by(NewsArticle.published_time.asc(), NewsArticle.id.asc())
        )
        rows = (await session.execute(stmt)).all()
        loaded = 0
        for row in rows:
            if len(row) == 3:
                cand_id, cand_sig, cand_pub = row
                cand_outlet: str | None = None
                cand_title_clean = ""
                cand_quality = "full"
                cand_body = ""
                cand_cluster_id: UUID | None = None
            else:
                (
                    cand_id,
                    cand_sig,
                    cand_pub,
                    cand_outlet,
                    title_clean_norm,
                    title_norm,
                    cand_quality,
                    cand_body,
                ) = row[:8]
                cand_cluster_id = row[8] if len(row) > 8 else None
                cand_title_clean = (
                    title_clean_norm
                    or clean_headline_for_matching(title_norm or "")
                    or ""
                )
            if cand_id not in self._entries:
                self.add_article(
                    cand_id,
                    cand_sig,
                    cand_pub,
                    outlet_id=cand_outlet,
                    title_clean_norm=cand_title_clean,
                    body_quality=cand_quality or "full",
                    body_norm=cand_body or "",
                    cluster_id=cand_cluster_id,
                )
                loaded += 1
        return loaded

    def query_detailed(self, article: NewsArticle) -> WireDedupMatch | None:
        """Return detailed wire-duplicate or canonical snippet-promotion match."""
        if not self._entries or not article.minhash_sig:
            return None

        self._ensure_ensemble_indexed()

        target_mh = minhash_from_bytes(article.minhash_sig)
        art_quality = getattr(article, "body_quality", "full") or "full"
        art_title_clean = (
            getattr(article, "title_clean_norm", None)
            or clean_headline_for_matching(article.title or article.title_norm or "")
            or ""
        )
        art_title_tokens = frozenset(_tokenize_words(art_title_clean))
        art_body_words = tuple(_tokenize_words(article.body_norm or ""))
        art_4g = _word_4grams(art_body_words)
        art_shingle_count = _estimate_minhash_shingle_count(
            art_title_clean, article.body_norm or "", target_mh
        )

        best_dup_match: tuple[datetime, float, UUID] | None = None
        best_promote_match: tuple[datetime, float, UUID] | None = None

        # 1. MinHash LSH candidate check with outlet-aware thresholds.
        for cand_id in self._lsh.query(target_mh):
            if cand_id == article.id:
                continue
            entry = self._entries.get(cand_id)
            if entry is None or not _within_wire_dedup_window(
                entry.published_time, article.published_time
            ):
                continue
            sim = float(target_mh.jaccard(entry.minhash))
            is_same_outlet = bool(
                entry.outlet_id
                and article.outlet_id
                and entry.outlet_id == article.outlet_id
            )
            min_sim = self.same_outlet_threshold if is_same_outlet else self.threshold
            if sim >= min_sim:
                if (
                    not is_same_outlet
                    and art_quality == "full"
                    and entry.body_quality == "snippet"
                ):
                    rev_cont = _snippet_vs_full_containment_score(
                        title_tokens_a=entry.title_tokens,
                        body_words_a=entry.body_words,
                        fourgrams_a=entry.fourgrams,
                        body_quality_a=entry.body_quality,
                        title_tokens_b=art_title_tokens,
                        body_words_b=art_body_words,
                        fourgrams_b=art_4g,
                        body_quality_b=art_quality,
                    )
                    if (
                        rev_cont is not None
                        and rev_cont >= WIRE_DEDUP_SNIPPET_CONTAINMENT_THRESHOLD
                    ):
                        prom_key = (entry.published_time, -rev_cont, cand_id)
                        if best_promote_match is None or prom_key < best_promote_match:
                            best_promote_match = prom_key
                    continue
                candidate_key = (entry.published_time, -sim, cand_id)
                if best_dup_match is None or candidate_key < best_dup_match:
                    best_dup_match = candidate_key

        # 2. Cross-outlet directional containment via MinHashLSHEnsemble + title token index.
        containment_candidates: set[UUID] = set()
        if self._lsh_ensemble is not None and art_quality == "snippet":
            for cid in self._lsh_ensemble.query(target_mh, art_shingle_count):
                if cid != article.id:
                    containment_candidates.add(cid)

        if len(art_title_tokens) >= 2 and self._title_token_index:
            hit_counts: dict[UUID, int] = {}
            for tok in art_title_tokens:
                for cid in self._title_token_index.get(tok, ()):
                    if cid != article.id:
                        hit_counts[cid] = hit_counts.get(cid, 0) + 1
            for cid, hits in hit_counts.items():
                if hits >= 2:
                    containment_candidates.add(cid)

        for cid in self._pending_ensemble_ids:
            if cid != article.id:
                containment_candidates.add(cid)

        for cand_id in containment_candidates:
            entry = self._entries.get(cand_id)
            if entry is None or not _within_wire_dedup_window(
                entry.published_time, article.published_time
            ):
                continue
            # Snippet-vs-full syndication applies only across distinct outlets.
            if (
                entry.outlet_id is not None
                and article.outlet_id is not None
                and entry.outlet_id == article.outlet_id
            ):
                continue
            if art_quality == "snippet" or (
                art_quality == "full" and entry.body_quality == "snippet"
            ):
                res = _eval_containment_or_promote(
                    art_title_tokens=art_title_tokens,
                    art_body_words=art_body_words,
                    art_4g=art_4g,
                    art_quality=art_quality,
                    cand_title_tokens=entry.title_tokens,
                    cand_body_words=entry.body_words,
                    cand_4g=entry.fourgrams,
                    cand_quality=entry.body_quality,
                )
                if res is not None:
                    is_promote, score = res
                    cand_key = (entry.published_time, -score, cand_id)
                    if is_promote:
                        if best_promote_match is None or cand_key < best_promote_match:
                            best_promote_match = cand_key
                    elif best_dup_match is None or cand_key < best_dup_match:
                        best_dup_match = cand_key

        if best_dup_match is not None:
            matched_id = best_dup_match[2]
            return WireDedupMatch(
                original_article_id=matched_id,
                cluster_id=self._entries[matched_id].cluster_id,
                promote_incoming_over_snippet=False,
            )
        if best_promote_match is not None:
            matched_id = best_promote_match[2]
            return WireDedupMatch(
                original_article_id=matched_id,
                cluster_id=self._entries[matched_id].cluster_id,
                promote_incoming_over_snippet=True,
            )
        return None

    def query(self, article: NewsArticle) -> UUID | None:
        """Return best wire-duplicate match ID (excluding snippet-promotion hits)."""
        match = self.query_detailed(article)
        if match is None or match.promote_incoming_over_snippet:
            return None
        return match.original_article_id


@overload
async def check_wire_duplicate(
    session: AsyncSession,
    article: NewsArticle,
    *,
    lsh_index: WireDedupIndex | None = None,
    detailed: Literal[False] = False,
) -> UUID | None: ...


@overload
async def check_wire_duplicate(
    session: AsyncSession,
    article: NewsArticle,
    *,
    lsh_index: WireDedupIndex | None = None,
    detailed: Literal[True],
) -> WireDedupMatch | None: ...


async def check_wire_duplicate(
    session: AsyncSession,
    article: NewsArticle,
    *,
    lsh_index: WireDedupIndex | None = None,
    detailed: bool = False,
) -> UUID | WireDedupMatch | None:
    """Return matched original article ID or detailed WireDedupMatch for +-48h wire-dedup."""
    if lsh_index is not None:
        match = lsh_index.query_detailed(article)
        if detailed:
            return match
        if match is None or match.promote_incoming_over_snippet:
            return None
        return match.original_article_id

    cutoff = article.published_time - timedelta(hours=WIRE_DEDUP_WINDOW_HOURS)
    upper_cutoff = article.published_time + timedelta(hours=WIRE_DEDUP_WINDOW_HOURS)
    stmt = (
        select(
            NewsArticle.id,
            NewsArticle.minhash_sig,
            NewsArticle.published_time,
            NewsArticle.outlet_id,
            NewsArticle.title_clean_norm,
            NewsArticle.title_norm,
            NewsArticle.body_quality,
            NewsArticle.body_norm,
            NewsArticle.cluster_id,
        )
        .where(
            NewsArticle.is_wire_duplicate.is_(False),
            NewsArticle.content_type == "news",
            NewsArticle.minhash_sig != b"",
            NewsArticle.published_time >= cutoff,
            NewsArticle.published_time <= upper_cutoff,
            NewsArticle.id != article.id,
        )
        .order_by(NewsArticle.published_time.asc(), NewsArticle.id.asc())
    )
    rows = (await session.execute(stmt)).all()
    if not rows or not article.minhash_sig:
        return None

    target_mh = minhash_from_bytes(article.minhash_sig)
    art_title_clean = (
        getattr(article, "title_clean_norm", None)
        or clean_headline_for_matching(article.title or article.title_norm or "")
        or ""
    )
    art_title_tokens = frozenset(_tokenize_words(art_title_clean))
    art_body_words = tuple(_tokenize_words(article.body_norm or ""))
    art_4g = _word_4grams(art_body_words)
    art_quality = getattr(article, "body_quality", "full") or "full"

    best_dup_match: tuple[datetime, float, UUID, UUID | None] | None = None
    best_promote_match: tuple[datetime, float, UUID, UUID | None] | None = None

    for row in rows:
        if len(row) == 3:
            cand_id, cand_sig, cand_pub = row
            cand_outlet: str | None = None
            cand_title_clean = ""
            cand_quality = "full"
            cand_body = ""
            cand_cluster_id: UUID | None = None
        else:
            (
                cand_id,
                cand_sig,
                cand_pub,
                cand_outlet,
                title_clean_norm,
                title_norm,
                cand_quality,
                cand_body,
            ) = row[:8]
            cand_cluster_id = row[8] if len(row) > 8 else None
            cand_title_clean = (
                title_clean_norm
                or clean_headline_for_matching(title_norm or "")
                or ""
            )

        if not cand_sig or not _within_wire_dedup_window(
            cand_pub, article.published_time
        ):
            continue
        cand_quality_resolved = cand_quality or "full"
        cand_mh = minhash_from_bytes(cand_sig)
        sim = float(target_mh.jaccard(cand_mh))
        is_same_outlet = bool(
            cand_outlet and article.outlet_id and cand_outlet == article.outlet_id
        )
        min_sim = (
            WIRE_DEDUP_SAME_OUTLET_JACCARD_THRESHOLD
            if is_same_outlet
            else WIRE_DEDUP_JACCARD_THRESHOLD
        )

        if sim >= min_sim:
            if (
                not is_same_outlet
                and art_quality == "full"
                and cand_quality_resolved == "snippet"
            ):
                cand_title_tokens = frozenset(_tokenize_words(cand_title_clean))
                cand_body_words = tuple(_tokenize_words(cand_body or ""))
                rev_score = _snippet_vs_full_containment_score(
                    title_tokens_a=cand_title_tokens,
                    body_words_a=cand_body_words,
                    body_quality_a=cand_quality_resolved,
                    title_tokens_b=art_title_tokens,
                    body_words_b=art_body_words,
                    fourgrams_b=art_4g,
                    body_quality_b=art_quality,
                )
                if (
                    rev_score is not None
                    and rev_score >= WIRE_DEDUP_SNIPPET_CONTAINMENT_THRESHOLD
                ):
                    prom_key = (cand_pub, -rev_score, cand_id, cand_cluster_id)
                    if best_promote_match is None or prom_key < best_promote_match:
                        best_promote_match = prom_key
                continue
            dup_key = (cand_pub, -sim, cand_id, cand_cluster_id)
            if best_dup_match is None or dup_key < best_dup_match:
                best_dup_match = dup_key
            continue

        if not is_same_outlet and (
            art_quality == "snippet" or cand_quality_resolved == "snippet"
        ):
            cand_title_tokens = frozenset(_tokenize_words(cand_title_clean))
            cand_body_words = tuple(_tokenize_words(cand_body or ""))
            res = _eval_containment_or_promote(
                art_title_tokens=art_title_tokens,
                art_body_words=art_body_words,
                art_4g=art_4g,
                art_quality=art_quality,
                cand_title_tokens=cand_title_tokens,
                cand_body_words=cand_body_words,
                cand_4g=None,
                cand_quality=cand_quality_resolved,
            )
            if res is not None:
                is_promote, score = res
                cand_key = (cand_pub, -score, cand_id, cand_cluster_id)
                if is_promote:
                    if best_promote_match is None or cand_key < best_promote_match:
                        best_promote_match = cand_key
                elif best_dup_match is None or cand_key < best_dup_match:
                    best_dup_match = cand_key

    resolved_match: WireDedupMatch | None = None
    if best_dup_match is not None:
        resolved_match = WireDedupMatch(
            original_article_id=best_dup_match[2],
            cluster_id=best_dup_match[3],
            promote_incoming_over_snippet=False,
        )
    elif best_promote_match is not None:
        resolved_match = WireDedupMatch(
            original_article_id=best_promote_match[2],
            cluster_id=best_promote_match[3],
            promote_incoming_over_snippet=True,
        )

    if detailed:
        return resolved_match
    if resolved_match is None or resolved_match.promote_incoming_over_snippet:
        return None
    return resolved_match.original_article_id


def _to_utc_dt(dt: datetime) -> datetime:
    """Normalize naive or tz-aware datetime to UTC."""
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def _as_utc(dt: datetime | None) -> datetime | None:
    """Normalize optional naive or tz-aware datetime to UTC."""
    return None if dt is None else _to_utc_dt(dt)


def vector_index_cache_path(pg_dsn: str, cache_dir: Path | None = None) -> Path:
    """Derive a per-database cache stem from PG_DSN while ignoring credentials."""
    parsed = urlparse(pg_dsn)
    key = f"{parsed.hostname or ''}:{parsed.port or 5432}/{parsed.path.lstrip('/')}"
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]
    base_dir = (cache_dir or settings.VECTOR_INDEX_CACHE_DIR).expanduser()
    return base_dir / f"clusters_{digest}"


def _to_unit_f32(vec: Sequence[float] | np.ndarray | object) -> np.ndarray:
    """Convert dense vector to 1D L2-normalized float32 numpy array."""
    arr = np.asarray(vec, dtype=np.float32)
    if not np.all(np.isfinite(arr)):
        return np.zeros_like(arr)
    norm = float(np.linalg.norm(arr))
    if not np.isfinite(norm) or norm <= 0.0:
        return np.zeros_like(arr)
    return (arr / norm).astype(np.float32, copy=False)


_CLUSTER_INDEX_PROJECTION = (
    NewsCluster.id,
    NewsCluster.published_time,
    NewsCluster.last_article_time,
    NewsCluster.created_at,
    NewsCluster.updated_at,
    NewsCluster.current_revision_no,
    NewsCluster.district_id,
    NewsCluster.upazila_id,
    NewsCluster.location_precision,
    NewsCluster.mentioned_district_ids,
    NewsCluster.cluster_languages,
    NewsCluster.headline_en,
    NewsCluster.headline_bn,
    NewsCluster.summary_en,
    NewsCluster.summary_bn,
    NewsClusterVector.centroid_embedding,
    NewsClusterVector.title_centroid_embedding,
)


def _compute_lang_subcentroids(
    articles: Sequence[Any],
) -> tuple[
    np.ndarray | None,
    np.ndarray | None,
    int,
    np.ndarray | None,
    np.ndarray | None,
    int,
]:
    """Compute L2-normalized bn/en body & title sub-centroids and article counts."""
    bn_body: list[np.ndarray] = []
    bn_title: list[np.ndarray] = []
    en_body: list[np.ndarray] = []
    en_title: list[np.ndarray] = []

    for item in articles:
        art = item[0] if isinstance(item, tuple) and len(item) == 2 else item
        if getattr(art, "is_wire_duplicate", False):
            continue
        lang = getattr(art, "language", None)
        if lang not in ("bn", "en"):
            continue
        b_raw = getattr(art, "dense_embedding", None)
        if b_raw is None:
            continue
        b_arr = np.asarray(b_raw, dtype=np.float64)
        if b_arr.size == 0 or not np.all(np.isfinite(b_arr)):
            continue
        t_raw = getattr(art, "title_embedding", None)
        t_arr = np.asarray(t_raw if t_raw is not None else b_raw, dtype=np.float64)
        if t_arr.shape != b_arr.shape or not np.all(np.isfinite(t_arr)):
            t_arr = b_arr
        if lang == "bn":
            bn_body.append(b_arr)
            bn_title.append(t_arr)
        else:
            en_body.append(b_arr)
            en_title.append(t_arr)

    c_bn = _to_unit_f32(np.mean(np.stack(bn_body, axis=0), axis=0)) if bn_body else None
    t_bn = _to_unit_f32(np.mean(np.stack(bn_title, axis=0), axis=0)) if bn_title else None
    c_en = _to_unit_f32(np.mean(np.stack(en_body, axis=0), axis=0)) if en_body else None
    t_en = _to_unit_f32(np.mean(np.stack(en_title, axis=0), axis=0)) if en_title else None
    return c_bn, t_bn, len(bn_body), c_en, t_en, len(en_body)


def _cache_npz_path(cache_stem: Path) -> Path:
    """Resolve the single-file .npz cache path from a cache stem or .npz path."""
    return cache_stem if cache_stem.suffix == ".npz" else Path(f"{cache_stem}.npz")


def _compute_vectors_sha256(
    arrays: Sequence[tuple[str, np.ndarray]],
) -> str:
    """Compute a deterministic SHA-256 hex digest over named float32 matrices."""
    hasher = hashlib.sha256()
    for name, arr in arrays:
        contig = np.ascontiguousarray(arr, dtype=np.float32)
        hasher.update(name.encode("utf-8"))
        hasher.update(b"\x00")
        hasher.update(str(contig.shape).encode("ascii"))
        hasher.update(b"\x00")
        hasher.update(contig.tobytes())
    return hasher.hexdigest()


def _text_md5(value: str | None) -> str:
    """Return hex MD5 digest matching Postgres md5(coalesce(col, ''))."""
    return hashlib.md5((value or "").encode("utf-8")).hexdigest()


@dataclass(slots=True)
class _ClusterIndexEntry:
    """In-memory vector & metadata snapshot for one active NewsCluster.

    ``body_vec`` and ``title_vec`` (and non-None sub-centroids) are zero-copy views
    into the owning ``ClusterVectorIndex`` backing buffers.
    """

    id: UUID
    published_time: datetime
    last_article_time: datetime | None
    created_at: datetime | None
    district_id: str | None
    upazila_id: str | None
    location_precision: str
    mentioned_district_ids: list[str]
    cluster_languages: list[str]
    headline_en: str
    headline_bn: str
    summary_en: str
    summary_bn: str
    body_vec: np.ndarray
    title_vec: np.ndarray
    has_title_vec: bool
    updated_at: datetime | None = None
    current_revision_no: int = 1
    centroid_bn: np.ndarray | None = None
    centroid_en: np.ndarray | None = None
    title_centroid_bn: np.ndarray | None = None
    title_centroid_en: np.ndarray | None = None
    count_bn: int = 0
    count_en: int = 0
    row_idx: int = -1


_INITIAL_MATRIX_CAPACITY = 16


class ClusterVectorIndex:
    """In-memory exact NumPy dual-vector index for 30d cluster, parent, and merge lookup."""

    def __init__(self) -> None:
        self._entries: dict[UUID, _ClusterIndexEntry] = {}
        self._id_to_row: dict[UUID, int] = {}
        self._ids: list[UUID] = []
        self._count: int = 0
        self._capacity: int = 0
        self._dim: int = 0
        self._generation: int = 0
        self._saved_generation: int | None = None
        self._saved_cache_stem: Path | None = None

        self._body_buf: np.ndarray = np.empty((0, 0), dtype=np.float32)
        self._title_buf: np.ndarray = np.empty((0, 0), dtype=np.float32)
        self._has_title_buf: np.ndarray = np.empty((0,), dtype=bool)
        self._bn_body_buf: np.ndarray = np.empty((0, 0), dtype=np.float32)
        self._bn_title_buf: np.ndarray = np.empty((0, 0), dtype=np.float32)
        self._has_bn_buf: np.ndarray = np.empty((0,), dtype=bool)
        self._en_body_buf: np.ndarray = np.empty((0, 0), dtype=np.float32)
        self._en_title_buf: np.ndarray = np.empty((0, 0), dtype=np.float32)
        self._has_en_buf: np.ndarray = np.empty((0,), dtype=bool)

        self._body_mat: np.ndarray = np.empty((0, 0), dtype=np.float32)
        self._title_mat: np.ndarray = np.empty((0, 0), dtype=np.float32)
        self._has_title_mask: np.ndarray = np.empty((0,), dtype=bool)
        self._bn_body_mat: np.ndarray = np.empty((0, 0), dtype=np.float32)
        self._bn_title_mat: np.ndarray = np.empty((0, 0), dtype=np.float32)
        self._has_bn_mask: np.ndarray = np.empty((0,), dtype=bool)
        self._en_body_mat: np.ndarray = np.empty((0, 0), dtype=np.float32)
        self._en_title_mat: np.ndarray = np.empty((0, 0), dtype=np.float32)
        self._has_en_mask: np.ndarray = np.empty((0,), dtype=bool)
        self._dirty: bool = False

    def __len__(self) -> int:
        return len(self._entries)

    @property
    def generation(self) -> int:
        """Monotonic counter incremented whenever index contents mutate."""
        return self._generation

    def is_cache_dirty(self, cache_stem: Path) -> bool:
        """Return True if index changed since last save/load or cache file is missing."""
        npz_path = _cache_npz_path(cache_stem)
        return (
            self._saved_generation != self._generation
            or self._saved_cache_stem != npz_path
            or not npz_path.is_file()
        )

    def clear(self) -> None:
        """Remove all entries and reset backing matrix row count."""
        had_data = bool(self._entries) or self._count > 0
        self._entries.clear()
        self._id_to_row.clear()
        self._ids.clear()
        self._count = 0
        self._sync_views()
        self._dirty = True
        if had_data:
            self._generation += 1

    def get_entry(self, cluster_id: UUID) -> _ClusterIndexEntry | None:
        """Return cached cluster entry by UUID, if present."""
        return self._entries.get(cluster_id)

    def _rebind_entry_views(self, entry: _ClusterIndexEntry, row_idx: int) -> None:
        """Bind an entry's vector attributes to zero-copy views at ``row_idx``."""
        entry.row_idx = row_idx
        entry.body_vec = self._body_buf[row_idx]
        entry.title_vec = self._title_buf[row_idx]
        if self._has_bn_buf[row_idx]:
            entry.centroid_bn = self._bn_body_buf[row_idx]
            entry.title_centroid_bn = self._bn_title_buf[row_idx]
        else:
            entry.centroid_bn = None
            entry.title_centroid_bn = None
        if self._has_en_buf[row_idx]:
            entry.centroid_en = self._en_body_buf[row_idx]
            entry.title_centroid_en = self._en_title_buf[row_idx]
        else:
            entry.centroid_en = None
            entry.title_centroid_en = None

    def _sync_views(self) -> None:
        """Expose zero-copy ``[:_count]`` matrix views without stacking or copying."""
        n = self._count
        if n == 0 or self._dim == 0:
            self._body_mat = np.empty((0, 0), dtype=np.float32)
            self._title_mat = np.empty((0, 0), dtype=np.float32)
            self._has_title_mask = np.empty((0,), dtype=bool)
            self._bn_body_mat = np.empty((0, 0), dtype=np.float32)
            self._bn_title_mat = np.empty((0, 0), dtype=np.float32)
            self._has_bn_mask = np.empty((0,), dtype=bool)
            self._en_body_mat = np.empty((0, 0), dtype=np.float32)
            self._en_title_mat = np.empty((0, 0), dtype=np.float32)
            self._has_en_mask = np.empty((0,), dtype=bool)
            return
        self._body_mat = self._body_buf[:n]
        self._title_mat = self._title_buf[:n]
        self._has_title_mask = self._has_title_buf[:n]
        self._bn_body_mat = self._bn_body_buf[:n]
        self._bn_title_mat = self._bn_title_buf[:n]
        self._has_bn_mask = self._has_bn_buf[:n]
        self._en_body_mat = self._en_body_buf[:n]
        self._en_title_mat = self._en_title_buf[:n]
        self._has_en_mask = self._has_en_buf[:n]

    def _ensure_capacity(self, min_cap: int, dim: int) -> None:
        """Grow backing buffers by 2x when needed and rebind existing entry views."""
        if dim <= 0:
            raise ValueError(f"Vector dimension must be positive, got {dim}")
        if self._dim != 0 and self._dim != dim:
            if self._count == 0:
                self._capacity = 0
                self._dim = dim
            else:
                raise ValueError(
                    f"Vector dimension mismatch: expected {self._dim}, got {dim}"
                )
        if self._dim == 0:
            self._dim = dim
        if self._capacity >= min_cap:
            return
        new_cap = max(_INITIAL_MATRIX_CAPACITY, self._capacity * 2, min_cap)
        new_body = np.zeros((new_cap, dim), dtype=np.float32)
        new_title = np.zeros((new_cap, dim), dtype=np.float32)
        new_has_title = np.zeros((new_cap,), dtype=bool)
        new_bn_body = np.zeros((new_cap, dim), dtype=np.float32)
        new_bn_title = np.zeros((new_cap, dim), dtype=np.float32)
        new_has_bn = np.zeros((new_cap,), dtype=bool)
        new_en_body = np.zeros((new_cap, dim), dtype=np.float32)
        new_en_title = np.zeros((new_cap, dim), dtype=np.float32)
        new_has_en = np.zeros((new_cap,), dtype=bool)
        if self._count > 0:
            n = self._count
            new_body[:n] = self._body_buf[:n]
            new_title[:n] = self._title_buf[:n]
            new_has_title[:n] = self._has_title_buf[:n]
            new_bn_body[:n] = self._bn_body_buf[:n]
            new_bn_title[:n] = self._bn_title_buf[:n]
            new_has_bn[:n] = self._has_bn_buf[:n]
            new_en_body[:n] = self._en_body_buf[:n]
            new_en_title[:n] = self._en_title_buf[:n]
            new_has_en[:n] = self._has_en_buf[:n]
        self._body_buf = new_body
        self._title_buf = new_title
        self._has_title_buf = new_has_title
        self._bn_body_buf = new_bn_body
        self._bn_title_buf = new_bn_title
        self._has_bn_buf = new_has_bn
        self._en_body_buf = new_en_body
        self._en_title_buf = new_en_title
        self._has_en_buf = new_has_en
        self._capacity = new_cap
        for r, cid in enumerate(self._ids):
            entry = self._entries.get(cid)
            if entry is not None:
                self._rebind_entry_views(entry, r)

    def _allocate_or_get_row(self, cid: UUID, dim: int) -> int:
        row_idx = self._id_to_row.get(cid)
        if row_idx is not None:
            self._ensure_capacity(self._count, dim)
            return row_idx
        row_idx = self._count
        self._ensure_capacity(row_idx + 1, dim)
        self._id_to_row[cid] = row_idx
        self._ids.append(cid)
        self._count += 1
        return row_idx

    def _write_subcentroid_row(
        self,
        row_idx: int,
        *,
        c_bn: np.ndarray | None,
        t_bn: np.ndarray | None,
        c_en: np.ndarray | None,
        t_en: np.ndarray | None,
    ) -> None:
        dim = self._dim
        if c_bn is not None and c_bn.shape == (dim,):
            self._bn_body_buf[row_idx] = c_bn
            self._bn_title_buf[row_idx] = (
                t_bn if (t_bn is not None and t_bn.shape == (dim,)) else c_bn
            )
            self._has_bn_buf[row_idx] = True
        else:
            self._bn_body_buf[row_idx].fill(0.0)
            self._bn_title_buf[row_idx].fill(0.0)
            self._has_bn_buf[row_idx] = False

        if c_en is not None and c_en.shape == (dim,):
            self._en_body_buf[row_idx] = c_en
            self._en_title_buf[row_idx] = (
                t_en if (t_en is not None and t_en.shape == (dim,)) else c_en
            )
            self._has_en_buf[row_idx] = True
        else:
            self._en_body_buf[row_idx].fill(0.0)
            self._en_title_buf[row_idx].fill(0.0)
            self._has_en_buf[row_idx] = False

    def upsert(
        self,
        cluster: Any,
        *,
        originals: Sequence[Any] | None = None,
        body_embedding: Any | None = None,
        title_embedding: Any | None = None,
        preserve_existing_vectors: bool = False,
    ) -> None:
        """Insert or refresh one cluster in the index (or remove if ineligible)."""
        cid = getattr(cluster, "id", None)
        if cid is None:
            return
        prev = self._entries.get(cid)
        if (
            getattr(cluster, "is_seeded_mock", False)
            or getattr(cluster, "content_type", "news") != "news"
        ):
            self.remove(cid)
            return

        body_emb = (
            body_embedding
            if body_embedding is not None
            else getattr(cluster, "centroid_embedding", None)
        )
        title_emb = (
            title_embedding
            if title_embedding is not None
            else getattr(cluster, "title_centroid_embedding", None)
        )
        if body_emb is None:
            if preserve_existing_vectors and prev is not None:
                body_vec = prev.body_vec.copy()
                title_vec = prev.title_vec.copy()
                has_title_vec = prev.has_title_vec
            else:
                self.remove(cid)
                return
        else:
            body_vec = _to_unit_f32(body_emb)
            has_title_vec = title_emb is not None
            title_vec = _to_unit_f32(title_emb) if has_title_vec else body_vec
        langs = list(getattr(cluster, "cluster_languages", None) or [])

        c_bn: np.ndarray | None = None
        t_bn: np.ndarray | None = None
        cnt_bn = 0
        c_en: np.ndarray | None = None
        t_en: np.ndarray | None = None
        cnt_en = 0

        if originals is not None:
            c_bn, t_bn, cnt_bn, c_en, t_en, cnt_en = _compute_lang_subcentroids(originals)
        elif set(langs) == {"bn"}:
            c_bn, t_bn = body_vec, title_vec
            cnt_bn = (
                prev.count_bn
                if (
                    prev is not None
                    and prev.count_bn > 0
                    and prev.body_vec.shape == body_vec.shape
                    and np.allclose(prev.body_vec, body_vec, atol=1e-6)
                )
                else 1
            )
        elif set(langs) == {"en"}:
            c_en, t_en = body_vec, title_vec
            cnt_en = (
                prev.count_en
                if (
                    prev is not None
                    and prev.count_en > 0
                    and prev.body_vec.shape == body_vec.shape
                    and np.allclose(prev.body_vec, body_vec, atol=1e-6)
                )
                else 1
            )
        elif (
            prev is not None
            and prev.body_vec.shape == body_vec.shape
            and np.allclose(prev.body_vec, body_vec, atol=1e-6)
        ):
            c_bn = prev.centroid_bn.copy() if prev.centroid_bn is not None else None
            t_bn = prev.title_centroid_bn.copy() if prev.title_centroid_bn is not None else None
            cnt_bn = prev.count_bn
            c_en = prev.centroid_en.copy() if prev.centroid_en is not None else None
            t_en = prev.title_centroid_en.copy() if prev.title_centroid_en is not None else None
            cnt_en = prev.count_en

        row_idx = self._allocate_or_get_row(cid, int(body_vec.shape[0]))
        self._body_buf[row_idx] = body_vec
        self._title_buf[row_idx] = title_vec
        self._has_title_buf[row_idx] = has_title_vec
        self._write_subcentroid_row(row_idx, c_bn=c_bn, t_bn=t_bn, c_en=c_en, t_en=t_en)

        entry = _ClusterIndexEntry(
            id=cid,
            published_time=cluster.published_time,
            last_article_time=getattr(cluster, "last_article_time", None),
            created_at=getattr(cluster, "created_at", None),
            district_id=getattr(cluster, "district_id", None),
            upazila_id=getattr(cluster, "upazila_id", None),
            location_precision=str(
                getattr(cluster, "location_precision", "National") or "National"
            ),
            mentioned_district_ids=list(getattr(cluster, "mentioned_district_ids", None) or []),
            cluster_languages=langs,
            headline_en=str(getattr(cluster, "headline_en", "") or ""),
            headline_bn=str(getattr(cluster, "headline_bn", "") or ""),
            summary_en=str(getattr(cluster, "summary_en", "") or ""),
            summary_bn=str(getattr(cluster, "summary_bn", "") or ""),
            body_vec=self._body_buf[row_idx],
            title_vec=self._title_buf[row_idx],
            has_title_vec=has_title_vec,
            updated_at=getattr(cluster, "updated_at", None),
            current_revision_no=int(getattr(cluster, "current_revision_no", 1) or 1),
            count_bn=cnt_bn,
            count_en=cnt_en,
            row_idx=row_idx,
        )
        self._rebind_entry_views(entry, row_idx)
        self._entries[cid] = entry
        self._dirty = True
        self._generation += 1

    def update_subcentroids(self, cluster_id: UUID, originals: Sequence[Any]) -> None:
        """Recompute bn/en sub-centroids on an existing entry from cluster articles."""
        entry = self._entries.get(cluster_id)
        if entry is None:
            return
        c_bn, t_bn, cnt_bn, c_en, t_en, cnt_en = _compute_lang_subcentroids(originals)
        row_idx = self._id_to_row.get(cluster_id, -1)
        if row_idx < 0:
            return

        def _same_vec(a: np.ndarray | None, b: np.ndarray | None) -> bool:
            if a is None and b is None:
                return True
            if a is None or b is None or a.shape != b.shape:
                return False
            return bool(np.allclose(a, b, atol=1e-6))

        changed = (
            entry.count_bn != cnt_bn
            or entry.count_en != cnt_en
            or not _same_vec(entry.centroid_bn, c_bn)
            or not _same_vec(entry.title_centroid_bn, t_bn)
            or not _same_vec(entry.centroid_en, c_en)
            or not _same_vec(entry.title_centroid_en, t_en)
        )
        if not changed:
            return

        self._write_subcentroid_row(row_idx, c_bn=c_bn, t_bn=t_bn, c_en=c_en, t_en=t_en)
        entry.count_bn = cnt_bn
        entry.count_en = cnt_en
        self._rebind_entry_views(entry, row_idx)
        self._dirty = True
        self._generation += 1

    def record_article_join(
        self,
        cluster_id: UUID,
        *,
        language: str | None,
        body_embedding: Sequence[float] | np.ndarray,
        title_embedding: Sequence[float] | np.ndarray | None = None,
    ) -> None:
        """Incrementally update pooled & per-language sub-centroids when an article joins."""
        entry = self._entries.get(cluster_id)
        if entry is None:
            return
        row_idx = self._id_to_row.get(cluster_id, -1)
        if row_idx < 0:
            return
        b_vec = _to_unit_f32(body_embedding)
        t_vec = _to_unit_f32(title_embedding) if title_embedding is not None else b_vec
        total_before = max(1, entry.count_bn + entry.count_en)
        self._body_buf[row_idx] = _to_unit_f32(
            update_centroid(self._body_buf[row_idx], b_vec, total_before)
        )
        self._title_buf[row_idx] = _to_unit_f32(
            update_centroid(self._title_buf[row_idx], t_vec, total_before)
        )
        if title_embedding is not None:
            entry.has_title_vec = True
            self._has_title_buf[row_idx] = True
        if language == "bn":
            prev_c = self._bn_body_buf[row_idx] if self._has_bn_buf[row_idx] else None
            prev_t = self._bn_title_buf[row_idx] if self._has_bn_buf[row_idx] else None
            self._bn_body_buf[row_idx] = _to_unit_f32(
                update_centroid(prev_c, b_vec, entry.count_bn)
            )
            self._bn_title_buf[row_idx] = _to_unit_f32(
                update_centroid(prev_t, t_vec, entry.count_bn)
            )
            self._has_bn_buf[row_idx] = True
            entry.count_bn += 1
        elif language == "en":
            prev_c = self._en_body_buf[row_idx] if self._has_en_buf[row_idx] else None
            prev_t = self._en_title_buf[row_idx] if self._has_en_buf[row_idx] else None
            self._en_body_buf[row_idx] = _to_unit_f32(
                update_centroid(prev_c, b_vec, entry.count_en)
            )
            self._en_title_buf[row_idx] = _to_unit_f32(
                update_centroid(prev_t, t_vec, entry.count_en)
            )
            self._has_en_buf[row_idx] = True
            entry.count_en += 1
        if language and language not in entry.cluster_languages:
            entry.cluster_languages = sorted([*entry.cluster_languages, language])
        self._rebind_entry_views(entry, row_idx)
        self._dirty = True
        self._generation += 1

    def remove(self, cluster_id: UUID) -> None:
        """Remove a cluster in O(1) via swap-with-last in backing buffers."""
        if cluster_id not in self._entries:
            return
        row_idx = self._id_to_row.pop(cluster_id, None)
        self._entries.pop(cluster_id, None)
        if row_idx is not None and self._count > 0:
            last_idx = self._count - 1
            if row_idx != last_idx:
                last_cid = self._ids[last_idx]
                self._body_buf[row_idx] = self._body_buf[last_idx]
                self._title_buf[row_idx] = self._title_buf[last_idx]
                self._has_title_buf[row_idx] = self._has_title_buf[last_idx]
                self._bn_body_buf[row_idx] = self._bn_body_buf[last_idx]
                self._bn_title_buf[row_idx] = self._bn_title_buf[last_idx]
                self._has_bn_buf[row_idx] = self._has_bn_buf[last_idx]
                self._en_body_buf[row_idx] = self._en_body_buf[last_idx]
                self._en_title_buf[row_idx] = self._en_title_buf[last_idx]
                self._has_en_buf[row_idx] = self._has_en_buf[last_idx]
                self._ids[row_idx] = last_cid
                self._id_to_row[last_cid] = row_idx
                swapped_entry = self._entries.get(last_cid)
                if swapped_entry is not None:
                    self._rebind_entry_views(swapped_entry, row_idx)
            self._ids.pop()
            self._count -= 1
        self._dirty = True
        self._generation += 1

    def _ensure_matrices(self) -> None:
        """Sync zero-copy matrix slice views over capacity-doubling buffers (never np.stack)."""
        if not self._dirty:
            return
        if not self._entries and self._count > 0:
            self._id_to_row.clear()
            self._ids.clear()
            self._count = 0
        self._sync_views()
        self._dirty = False

    def _ingest_projected_rows(self, rows: Sequence[Any]) -> None:
        """Populate or refresh entries from 17-column NewsCluster projection rows."""
        for (
            cid,
            pub_ts,
            last_ts,
            created_ts,
            updated_ts,
            rev_no,
            dist_id,
            upz_id,
            loc_prec,
            ment_dists,
            langs,
            hl_en,
            hl_bn,
            sum_en,
            sum_bn,
            body_emb,
            title_emb,
        ) in rows:
            if body_emb is None:
                self.remove(cid)
                continue
            b_vec = _to_unit_f32(body_emb)
            has_title_vec = title_emb is not None
            t_vec = _to_unit_f32(title_emb) if has_title_vec else b_vec
            lang_list = list(langs or [])
            c_bn = b_vec if set(lang_list) == {"bn"} else None
            t_bn = t_vec if set(lang_list) == {"bn"} else None
            c_en = b_vec if set(lang_list) == {"en"} else None
            t_en = t_vec if set(lang_list) == {"en"} else None

            row_idx = self._allocate_or_get_row(cid, int(b_vec.shape[0]))
            self._body_buf[row_idx] = b_vec
            self._title_buf[row_idx] = t_vec
            self._has_title_buf[row_idx] = has_title_vec
            self._write_subcentroid_row(row_idx, c_bn=c_bn, t_bn=t_bn, c_en=c_en, t_en=t_en)

            entry = _ClusterIndexEntry(
                id=cid,
                published_time=pub_ts,
                last_article_time=last_ts,
                created_at=created_ts,
                district_id=dist_id,
                upazila_id=upz_id,
                location_precision=str(loc_prec or "National"),
                mentioned_district_ids=list(ment_dists or []),
                cluster_languages=lang_list,
                headline_en=str(hl_en or ""),
                headline_bn=str(hl_bn or ""),
                summary_en=str(sum_en or ""),
                summary_bn=str(sum_bn or ""),
                body_vec=self._body_buf[row_idx],
                title_vec=self._title_buf[row_idx],
                has_title_vec=has_title_vec,
                updated_at=updated_ts,
                current_revision_no=int(rev_no or 1),
                count_bn=1 if c_bn is not None else 0,
                count_en=1 if c_en is not None else 0,
                row_idx=row_idx,
            )
            self._rebind_entry_views(entry, row_idx)
            self._entries[cid] = entry
            self._dirty = True
            self._generation += 1

    async def _populate_subcentroids_from_db(
        self,
        session: AsyncSession,
        cluster_ids: Sequence[UUID],
    ) -> None:
        """Compute bn/en sub-centroids from NewsArticle rows for mixed-language clusters."""
        mixed_ids = [
            cid
            for cid in cluster_ids
            if (entry := self._entries.get(cid)) is not None
            and len({"bn", "en"} & set(entry.cluster_languages)) >= 2
        ]
        if not mixed_ids:
            return
        for start in range(0, len(mixed_ids), _SYNC_FETCH_CHUNK_SIZE):
            chunk = mixed_ids[start : start + _SYNC_FETCH_CHUNK_SIZE]
            stmt = select(
                NewsArticle.cluster_id,
                NewsArticle.language,
                NewsArticle.dense_embedding,
                NewsArticle.title_embedding,
            ).where(
                NewsArticle.cluster_id.in_(chunk),
                NewsArticle.is_wire_duplicate.is_(False),
                NewsArticle.dense_embedding.is_not(None),
            )
            art_rows = (await session.execute(stmt)).all()
            grouped: dict[UUID, list[Any]] = {cid: [] for cid in chunk}
            for cid, lang, d_emb, t_emb in art_rows:
                if cid in grouped:
                    grouped[cid].append(
                        type(
                            "_SubCentArt",
                            (),
                            {
                                "language": lang,
                                "dense_embedding": d_emb,
                                "title_embedding": t_emb,
                                "is_wire_duplicate": False,
                            },
                        )()
                    )
            for cid, arts in grouped.items():
                if arts:
                    self.update_subcentroids(cid, arts)

    def save_cache(self, cache_stem: Path) -> None:
        """Atomically persist index matrices, metadata manifest, and SHA-256 in one .npz file."""
        self._ensure_matrices()
        npz_path = _cache_npz_path(cache_stem)
        if not self.is_cache_dirty(npz_path):
            return
        npz_path.parent.mkdir(parents=True, exist_ok=True)

        body_mat = np.ascontiguousarray(self._body_mat, dtype=np.float32)
        title_mat = np.ascontiguousarray(self._title_mat, dtype=np.float32)
        bn_body_mat = np.ascontiguousarray(self._bn_body_mat, dtype=np.float32)
        bn_title_mat = np.ascontiguousarray(self._bn_title_mat, dtype=np.float32)
        en_body_mat = np.ascontiguousarray(self._en_body_mat, dtype=np.float32)
        en_title_mat = np.ascontiguousarray(self._en_title_mat, dtype=np.float32)

        vectors_sha256 = _compute_vectors_sha256(
            [
                ("body_mat", body_mat),
                ("title_mat", title_mat),
                ("bn_body_mat", bn_body_mat),
                ("bn_title_mat", bn_title_mat),
                ("en_body_mat", en_body_mat),
                ("en_title_mat", en_title_mat),
            ]
        )

        entries_payload: list[dict[str, Any]] = []
        for cid in self._ids:
            entry = self._entries[cid]
            entries_payload.append(
                {
                    "id": str(entry.id),
                    "published_time": entry.published_time.isoformat(),
                    "last_article_time": (
                        entry.last_article_time.isoformat()
                        if entry.last_article_time is not None
                        else None
                    ),
                    "created_at": (
                        entry.created_at.isoformat() if entry.created_at is not None else None
                    ),
                    "updated_at": (
                        entry.updated_at.isoformat() if entry.updated_at is not None else None
                    ),
                    "current_revision_no": int(entry.current_revision_no),
                    "district_id": entry.district_id,
                    "upazila_id": entry.upazila_id,
                    "location_precision": entry.location_precision,
                    "mentioned_district_ids": list(entry.mentioned_district_ids),
                    "cluster_languages": list(entry.cluster_languages),
                    "headline_en": entry.headline_en,
                    "headline_bn": entry.headline_bn,
                    "summary_en": entry.summary_en,
                    "summary_bn": entry.summary_bn,
                    "has_title_vec": bool(entry.has_title_vec),
                    "has_bn": entry.centroid_bn is not None,
                    "has_en": entry.centroid_en is not None,
                    "count_bn": int(entry.count_bn),
                    "count_en": int(entry.count_en),
                }
            )

        meta_payload = {"version": _VECTOR_INDEX_CACHE_VERSION, "entries": entries_payload}
        meta_bytes = json.dumps(meta_payload, separators=(",", ":")).encode("utf-8")

        fd_npz, tmp_npz = tempfile.mkstemp(
            dir=npz_path.parent,
            prefix=f".{npz_path.name}.",
            suffix=".tmp",
        )
        try:
            with os.fdopen(fd_npz, "wb") as f:
                np.savez(
                    f,
                    body_mat=body_mat,
                    title_mat=title_mat,
                    bn_body_mat=bn_body_mat,
                    bn_title_mat=bn_title_mat,
                    en_body_mat=en_body_mat,
                    en_title_mat=en_title_mat,
                    meta_json=np.frombuffer(meta_bytes, dtype=np.uint8),
                    vectors_sha256=np.frombuffer(
                        vectors_sha256.encode("ascii"), dtype=np.uint8
                    ),
                )
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_npz, npz_path)
            self._saved_generation = self._generation
            self._saved_cache_stem = npz_path
        except BaseException:
            try:
                os.unlink(tmp_npz)
            except OSError:
                pass
            raise

    @classmethod
    def load_cache(cls, cache_stem: Path) -> ClusterVectorIndex | None:
        """Load cached ClusterVectorIndex from single .npz, returning None if missing/corrupt."""
        npz_path = _cache_npz_path(cache_stem)
        if not npz_path.is_file():
            logger.warning("ClusterVectorIndex cache missing at %s", npz_path)
            return None

        required_keys = (
            "body_mat",
            "title_mat",
            "bn_body_mat",
            "bn_title_mat",
            "en_body_mat",
            "en_title_mat",
            "meta_json",
            "vectors_sha256",
        )
        try:
            with np.load(npz_path, allow_pickle=False) as data:
                missing = [k for k in required_keys if k not in data]
                if missing:
                    logger.warning(
                        "ClusterVectorIndex npz missing keys %s at %s",
                        missing,
                        npz_path,
                    )
                    return None
                body_mat = np.asarray(data["body_mat"], dtype=np.float32)
                title_mat = np.asarray(data["title_mat"], dtype=np.float32)
                bn_body_mat = np.asarray(data["bn_body_mat"], dtype=np.float32)
                bn_title_mat = np.asarray(data["bn_title_mat"], dtype=np.float32)
                en_body_mat = np.asarray(data["en_body_mat"], dtype=np.float32)
                en_title_mat = np.asarray(data["en_title_mat"], dtype=np.float32)
                meta_bytes = np.asarray(data["meta_json"], dtype=np.uint8).tobytes()
                stored_sha = (
                    np.asarray(data["vectors_sha256"], dtype=np.uint8)
                    .tobytes()
                    .decode("ascii")
                )
            payload = json.loads(meta_bytes.decode("utf-8"))
        except Exception as exc:
            logger.warning("Failed reading ClusterVectorIndex cache at %s: %s", npz_path, exc)
            return None

        if (
            not isinstance(payload, dict)
            or payload.get("version") != _VECTOR_INDEX_CACHE_VERSION
        ):
            logger.warning("ClusterVectorIndex cache version mismatch at %s", npz_path)
            return None
        entries_raw = payload.get("entries")
        if not isinstance(entries_raw, list):
            logger.warning("ClusterVectorIndex cache entries malformed at %s", npz_path)
            return None

        computed_sha = _compute_vectors_sha256(
            [
                ("body_mat", body_mat),
                ("title_mat", title_mat),
                ("bn_body_mat", bn_body_mat),
                ("bn_title_mat", bn_title_mat),
                ("en_body_mat", en_body_mat),
                ("en_title_mat", en_title_mat),
            ]
        )
        if not stored_sha or stored_sha != computed_sha:
            logger.warning("ClusterVectorIndex cache SHA-256 mismatch at %s", npz_path)
            return None

        if body_mat.ndim != 2 or title_mat.ndim != 2:
            logger.warning("ClusterVectorIndex cache matrix ndim invalid at %s", npz_path)
            return None
        n_entries = len(entries_raw)
        if body_mat.shape[0] != n_entries or title_mat.shape[0] != n_entries:
            logger.warning(
                "ClusterVectorIndex cache row mismatch at %s (meta=%d body=%d title=%d)",
                npz_path,
                n_entries,
                body_mat.shape[0],
                title_mat.shape[0],
            )
            return None
        if n_entries > 0 and (
            body_mat.shape[1] == 0
            or body_mat.shape[1] != title_mat.shape[1]
            or not np.all(np.isfinite(body_mat))
            or not np.all(np.isfinite(title_mat))
        ):
            logger.warning("ClusterVectorIndex cache matrix shape/values invalid at %s", npz_path)
            return None
        for sub_mat in (bn_body_mat, bn_title_mat, en_body_mat, en_title_mat):
            if sub_mat.shape != body_mat.shape or not np.all(np.isfinite(sub_mat)):
                logger.warning("ClusterVectorIndex sub-centroid cache invalid at %s", npz_path)
                return None

        index = cls()
        try:
            if n_entries > 0:
                dim = int(body_mat.shape[1])
                index._ensure_capacity(n_entries, dim)
                index._body_buf[:n_entries] = body_mat
                index._title_buf[:n_entries] = title_mat
                index._bn_body_buf[:n_entries] = bn_body_mat
                index._bn_title_buf[:n_entries] = bn_title_mat
                index._en_body_buf[:n_entries] = en_body_mat
                index._en_title_buf[:n_entries] = en_title_mat
                index._count = n_entries

            for row_idx, item in enumerate(entries_raw):
                if not isinstance(item, dict):
                    raise TypeError("Cache entry is not a dict")
                cid = UUID(item["id"])
                has_title_vec = bool(item.get("has_title_vec", False))
                has_bn = bool(item.get("has_bn", False))
                has_en = bool(item.get("has_en", False))
                index._has_title_buf[row_idx] = has_title_vec
                index._has_bn_buf[row_idx] = has_bn
                index._has_en_buf[row_idx] = has_en
                index._ids.append(cid)
                index._id_to_row[cid] = row_idx
                entry = _ClusterIndexEntry(
                    id=cid,
                    published_time=datetime.fromisoformat(item["published_time"]),
                    last_article_time=(
                        datetime.fromisoformat(item["last_article_time"])
                        if item.get("last_article_time")
                        else None
                    ),
                    created_at=(
                        datetime.fromisoformat(item["created_at"])
                        if item.get("created_at")
                        else None
                    ),
                    district_id=item.get("district_id"),
                    upazila_id=item.get("upazila_id"),
                    location_precision=str(item.get("location_precision") or "National"),
                    mentioned_district_ids=list(item.get("mentioned_district_ids") or []),
                    cluster_languages=list(item.get("cluster_languages") or []),
                    headline_en=str(item.get("headline_en") or ""),
                    headline_bn=str(item.get("headline_bn") or ""),
                    summary_en=str(item.get("summary_en") or ""),
                    summary_bn=str(item.get("summary_bn") or ""),
                    body_vec=index._body_buf[row_idx],
                    title_vec=index._title_buf[row_idx],
                    has_title_vec=has_title_vec,
                    updated_at=(
                        datetime.fromisoformat(item["updated_at"])
                        if item.get("updated_at")
                        else None
                    ),
                    current_revision_no=int(item.get("current_revision_no", 1) or 1),
                    count_bn=int(item.get("count_bn", 0) or 0),
                    count_en=int(item.get("count_en", 0) or 0),
                    row_idx=row_idx,
                )
                index._rebind_entry_views(entry, row_idx)
                index._entries[cid] = entry
        except Exception as exc:
            logger.warning("Corrupt ClusterVectorIndex cache entry at %s: %s", npz_path, exc)
            return None

        index._dirty = bool(index._entries)
        index._saved_generation = index._generation
        index._saved_cache_stem = npz_path
        return index

    @classmethod
    async def load_recent(
        cls,
        session: AsyncSession,
        *,
        cutoff: datetime,
    ) -> ClusterVectorIndex:
        """Load active non-mock news clusters within cutoff using column projection."""
        stmt = (
            select(*_CLUSTER_INDEX_PROJECTION)
            .join(NewsClusterVector, NewsClusterVector.cluster_id == NewsCluster.id)
            .where(
                NewsCluster.is_seeded_mock.is_(False),
                NewsCluster.content_type == "news",
                NewsClusterVector.centroid_embedding.is_not(None),
                or_(
                    NewsCluster.published_time >= cutoff,
                    NewsCluster.last_article_time >= cutoff,
                ),
            )
        )
        rows = (await session.execute(stmt)).all()
        index = cls()
        index._ingest_projected_rows(rows)
        await index._populate_subcentroids_from_db(session, list(index._entries))
        index._dirty = bool(index._entries)
        return index

    @classmethod
    async def sync_recent(
        cls,
        session: AsyncSession,
        *,
        cutoff: datetime,
        existing: ClusterVectorIndex | None = None,
        cache_stem: Path | None = None,
    ) -> tuple[ClusterVectorIndex, dict[str, int]]:
        """Incrementally sync eligible clusters from DB against existing/cached index."""
        if existing is not None:
            index = existing
            if not index._entries and cache_stem is not None:
                cached = cls.load_cache(cache_stem)
                if cached is not None:
                    index._entries = cached._entries
                    index._id_to_row = cached._id_to_row
                    index._ids = cached._ids
                    index._count = cached._count
                    index._capacity = cached._capacity
                    index._dim = cached._dim
                    index._body_buf = cached._body_buf
                    index._title_buf = cached._title_buf
                    index._has_title_buf = cached._has_title_buf
                    index._bn_body_buf = cached._bn_body_buf
                    index._bn_title_buf = cached._bn_title_buf
                    index._has_bn_buf = cached._has_bn_buf
                    index._en_body_buf = cached._en_body_buf
                    index._en_title_buf = cached._en_title_buf
                    index._has_en_buf = cached._has_en_buf
                    index._dirty = bool(index._entries)
                    index._saved_generation = index._generation
                    index._saved_cache_stem = cached._saved_cache_stem
        elif cache_stem is not None:
            index = cls.load_cache(cache_stem) or cls()
        else:
            index = cls()

        manifest_stmt = (
            select(
                NewsCluster.id,
                NewsCluster.updated_at,
                NewsCluster.published_time,
                NewsCluster.last_article_time,
                NewsCluster.current_revision_no,
                NewsCluster.district_id,
                NewsCluster.upazila_id,
                NewsCluster.location_precision,
                NewsCluster.mentioned_district_ids,
                NewsCluster.cluster_languages,
                NewsCluster.headline_en,
                NewsCluster.headline_bn,
                func.md5(func.coalesce(NewsCluster.summary_en, "")),
                func.md5(func.coalesce(NewsCluster.summary_bn, "")),
                NewsClusterVector.title_centroid_embedding.is_not(None),
            )
            .join(NewsClusterVector, NewsClusterVector.cluster_id == NewsCluster.id)
            .where(
                NewsCluster.is_seeded_mock.is_(False),
                NewsCluster.content_type == "news",
                NewsClusterVector.centroid_embedding.is_not(None),
                or_(
                    NewsCluster.published_time >= cutoff,
                    NewsCluster.last_article_time >= cutoff,
                ),
            )
        )
        manifest_rows = (await session.execute(manifest_stmt)).all()
        manifest_ids = {row[0] for row in manifest_rows}

        stale_ids = [cid for cid in list(index._entries) if cid not in manifest_ids]
        for cid in stale_ids:
            index.remove(cid)
        removed_count = len(stale_ids)

        ids_to_fetch: list[UUID] = []
        for (
            cid,
            updated_at,
            published_time,
            last_article_time,
            current_revision_no,
            district_id,
            upazila_id,
            location_precision,
            mentioned_district_ids,
            cluster_languages,
            headline_en,
            headline_bn,
            summary_en_md5,
            summary_bn_md5,
            has_title_vec,
        ) in manifest_rows:
            entry = index._entries.get(cid)
            if entry is None:
                ids_to_fetch.append(cid)
                continue
            matches = (
                _as_utc(entry.updated_at) == _as_utc(updated_at)
                and _as_utc(entry.published_time) == _as_utc(published_time)
                and _as_utc(entry.last_article_time) == _as_utc(last_article_time)
                and int(entry.current_revision_no or 1) == int(current_revision_no or 1)
                and entry.district_id == district_id
                and entry.upazila_id == upazila_id
                and entry.location_precision == str(location_precision or "National")
                and entry.mentioned_district_ids == list(mentioned_district_ids or [])
                and entry.cluster_languages == list(cluster_languages or [])
                and entry.headline_en == str(headline_en or "")
                and entry.headline_bn == str(headline_bn or "")
                and _text_md5(entry.summary_en) == str(summary_en_md5 or "")
                and _text_md5(entry.summary_bn) == str(summary_bn_md5 or "")
                and bool(entry.has_title_vec) == bool(has_title_vec)
            )
            if not matches:
                ids_to_fetch.append(cid)

        for start in range(0, len(ids_to_fetch), _SYNC_FETCH_CHUNK_SIZE):
            chunk = ids_to_fetch[start : start + _SYNC_FETCH_CHUNK_SIZE]
            chunk_stmt = (
                select(*_CLUSTER_INDEX_PROJECTION)
                .join(NewsClusterVector, NewsClusterVector.cluster_id == NewsCluster.id)
                .where(NewsCluster.id.in_(chunk))
            )
            chunk_rows = (await session.execute(chunk_stmt)).all()
            index._ingest_projected_rows(chunk_rows)

        subcentroid_check_ids = list(ids_to_fetch)
        for cid, entry in index._entries.items():
            if (
                cid not in subcentroid_check_ids
                and len({"bn", "en"} & set(entry.cluster_languages)) >= 2
                and (entry.centroid_bn is None or entry.centroid_en is None)
            ):
                subcentroid_check_ids.append(cid)
        if subcentroid_check_ids:
            await index._populate_subcentroids_from_db(session, subcentroid_check_ids)

        sync_stats = {
            "total": len(index),
            "fetched": len(ids_to_fetch),
            "reused": len(manifest_rows) - len(ids_to_fetch),
            "removed": removed_count,
        }
        return index, sync_stats

    def _compute_dual_scores(
        self,
        embedding: Sequence[float],
        title_embedding: Sequence[float] | None,
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """Compute clipped body/title cosine similarities and SQL-equivalent min dual distance."""
        q_body = _to_unit_f32(embedding)
        cos_body = np.clip(self._body_mat @ q_body, -1.0, 1.0)
        body_dists = 1.0 - cos_body
        if title_embedding is not None:
            q_title = _to_unit_f32(title_embedding)
            raw_cos_title = np.clip(self._title_mat @ q_title, -1.0, 1.0)
            cos_title = np.where(self._has_title_mask, raw_cos_title, cos_body)
            eff_title_dists = np.where(self._has_title_mask, 1.0 - raw_cos_title, 1.0)
            min_dist = np.minimum(body_dists, eff_title_dists)
        else:
            cos_title = cos_body
            min_dist = body_dists
        return cos_body, cos_title, min_dist

    def _compute_subcentroid_min_dist(
        self,
        embedding: Sequence[float],
        title_embedding: Sequence[float] | None,
        body_mat: np.ndarray,
        title_mat: np.ndarray,
        has_mask: np.ndarray,
    ) -> np.ndarray:
        """Compute min dual cosine distance against bn/en sub-centroid matrix."""
        if not np.any(has_mask):
            return np.full(len(self._ids), np.inf, dtype=np.float32)
        q_body = _to_unit_f32(embedding)
        sub_body_cos = np.clip(body_mat @ q_body, -1.0, 1.0)
        sub_dists = 1.0 - sub_body_cos
        if title_embedding is not None:
            q_title = _to_unit_f32(title_embedding)
            sub_title_cos = np.clip(title_mat @ q_title, -1.0, 1.0)
            eff_title_dists = np.where(self._has_title_mask, 1.0 - sub_title_cos, 1.0)
            sub_dists = np.minimum(sub_dists, eff_title_dists)
        return np.where(has_mask, sub_dists, np.inf)

    def search_matching_candidates(
        self,
        embedding: Sequence[float],
        title_embedding: Sequence[float] | None,
        window_start: datetime,
        window_end: datetime,
        *,
        max_dist: float = CLUSTER_DUAL_MAX_COSINE_DISTANCE,
        limit: int = CLUSTER_DUAL_CANDIDATE_LIMIT,
    ) -> list[tuple[_ClusterIndexEntry, float, float]]:
        """Return top-K clusters in [window_start, window_end] within min dual cosine distance."""
        self._ensure_matrices()
        if not self._ids:
            return []

        cos_body, cos_title, min_dist = self._compute_dual_scores(embedding, title_embedding)
        bn_dist = self._compute_subcentroid_min_dist(
            embedding, title_embedding, self._bn_body_mat, self._bn_title_mat, self._has_bn_mask
        )
        en_dist = self._compute_subcentroid_min_dist(
            embedding, title_embedding, self._en_body_mat, self._en_title_mat, self._has_en_mask
        )
        eff_min_dist = np.minimum(min_dist, np.minimum(bn_dist, en_dist))

        w_start = _to_utc_dt(window_start)
        w_end = _to_utc_dt(window_end)
        cand_indices = np.flatnonzero(eff_min_dist <= (max_dist + 1e-6))
        if cand_indices.size == 0:
            return []

        matched: list[tuple[float, int]] = []
        for idx in cand_indices.tolist():
            entry = self._entries[self._ids[idx]]
            eff_ts = _to_utc_dt(entry.last_article_time or entry.published_time)
            if w_start <= eff_ts <= w_end:
                matched.append((float(eff_min_dist[idx]), idx))

        matched.sort(key=lambda item: item[0])
        out: list[tuple[_ClusterIndexEntry, float, float]] = []
        for _, idx in matched[:limit]:
            entry = self._entries[self._ids[idx]]
            out.append((entry, float(cos_body[idx]), float(cos_title[idx])))
        return out

    def search_parent_candidates(
        self,
        embedding: Sequence[float],
        title_embedding: Sequence[float] | None,
        cutoff: datetime,
        published_time: datetime,
        *,
        exclude_cluster_id: UUID | None = None,
        max_dist: float = PARENT_DUAL_MAX_COSINE_DISTANCE,
        limit: int = PARENT_CANDIDATE_LIMIT,
    ) -> list[tuple[_ClusterIndexEntry, float, float]]:
        """Return top-K causal parent clusters in [cutoff, published_time] within dual distance."""
        self._ensure_matrices()
        if not self._ids:
            return []

        cos_body, cos_title, min_dist = self._compute_dual_scores(embedding, title_embedding)
        bn_dist = self._compute_subcentroid_min_dist(
            embedding, title_embedding, self._bn_body_mat, self._bn_title_mat, self._has_bn_mask
        )
        en_dist = self._compute_subcentroid_min_dist(
            embedding, title_embedding, self._en_body_mat, self._en_title_mat, self._has_en_mask
        )
        eff_min_dist = np.minimum(min_dist, np.minimum(bn_dist, en_dist))

        c_start = _to_utc_dt(cutoff)
        c_end = _to_utc_dt(published_time)
        cand_indices = np.flatnonzero(eff_min_dist <= (max_dist + 1e-6))
        if cand_indices.size == 0:
            return []

        matched: list[tuple[float, int]] = []
        for idx in cand_indices.tolist():
            cid = self._ids[idx]
            if exclude_cluster_id is not None and cid == exclude_cluster_id:
                continue
            entry = self._entries[cid]
            pub_utc = _to_utc_dt(entry.published_time)
            if c_start <= pub_utc <= c_end:
                matched.append((float(eff_min_dist[idx]), idx))

        matched.sort(key=lambda item: item[0])
        out: list[tuple[_ClusterIndexEntry, float, float]] = []
        for _, idx in matched[:limit]:
            entry = self._entries[self._ids[idx]]
            out.append((entry, float(cos_body[idx]), float(cos_title[idx])))
        return out

    def find_consolidation_candidate_ids(
        self,
        anchor_ids: set[UUID],
        *,
        min_ts: datetime,
        max_ts: datetime,
        lookback_hours: int = 48,
        min_cos: float = 0.65,
    ) -> set[UUID]:
        """Return cluster IDs in window participating in any >= min_cos pair with an anchor."""
        self._ensure_matrices()
        if not self._ids or not anchor_ids:
            return set()

        win_start = _to_utc_dt(min_ts) - timedelta(hours=lookback_hours)
        win_end = _to_utc_dt(max_ts) + timedelta(hours=lookback_hours)
        max_delta_s = float(lookback_hours * 3600)

        window_indices: list[int] = []
        anchor_indices: list[int] = []
        for idx, cid in enumerate(self._ids):
            entry = self._entries[cid]
            eff_ts = _to_utc_dt(entry.last_article_time or entry.published_time)
            if win_start <= eff_ts <= win_end:
                window_indices.append(idx)
                if cid in anchor_ids:
                    anchor_indices.append(idx)

        if not anchor_indices or len(window_indices) < 2:
            return set()

        win_idx_arr = np.asarray(window_indices, dtype=np.int64)
        anc_idx_arr = np.asarray(anchor_indices, dtype=np.int64)
        body_sims = np.clip(
            self._body_mat[anc_idx_arr] @ self._body_mat[win_idx_arr].T, -1.0, 1.0
        )
        title_sims = np.clip(
            self._title_mat[anc_idx_arr] @ self._title_mat[win_idx_arr].T, -1.0, 1.0
        )
        best_sims = np.maximum(body_sims, title_sims)

        candidate_ids: set[UUID] = set()
        rows, cols = np.where(best_sims >= (min_cos - 1e-6))
        for r, c in zip(rows.tolist(), cols.tolist(), strict=True):
            a_idx = anchor_indices[r]
            w_idx = window_indices[c]
            if a_idx == w_idx:
                continue
            a_entry = self._entries[self._ids[a_idx]]
            w_entry = self._entries[self._ids[w_idx]]
            dt_sec = abs(
                (
                    _to_utc_dt(w_entry.published_time) - _to_utc_dt(a_entry.published_time)
                ).total_seconds()
            )
            if dt_sec <= max_delta_s:
                candidate_ids.add(a_entry.id)
                candidate_ids.add(w_entry.id)
        return candidate_ids


def _cluster_representative_text(
    cluster: NewsCluster,
    article_language: str | None = None,
) -> tuple[str, str, str]:
    """Return representative (title, body, language) from a cluster for lexical verification."""
    langs = list(getattr(cluster, "cluster_languages", None) or [])
    hl_en = getattr(cluster, "headline_en", "") or ""
    hl_bn = getattr(cluster, "headline_bn", "") or ""
    sum_en = getattr(cluster, "summary_en", "") or ""
    sum_bn = getattr(cluster, "summary_bn", "") or ""

    if article_language == "bn" and "bn" in langs:
        return (hl_bn or hl_en, sum_bn or sum_en, "bn")
    if article_language == "en" and "en" in langs:
        return (hl_en or hl_bn, sum_en or sum_bn, "en")
    if "bn" in langs and "en" not in langs:
        return (hl_bn or hl_en, sum_bn or sum_en, "bn")
    if "en" in langs and "bn" not in langs:
        return (hl_en or hl_bn, sum_en or sum_bn, "en")
    title = hl_bn if (article_language == "bn" and hl_bn) else (hl_en or hl_bn)
    body = sum_bn if (article_language == "bn" and sum_bn) else (sum_en or sum_bn)
    rep_lang = langs[0] if langs else ""
    return (title, body, rep_lang)


def _passes_geo_guard(
    *,
    primary_district_id: str | None,
    primary_upazila_id: str | None,
    extracted_district_ids: Sequence[str],
    article_title: str,
    article_body: str,
    cluster: NewsCluster | _ClusterIndexEntry,
    cluster_title: str,
    cluster_body: str,
    cos_title: float,
    adj_score: float,
) -> bool:
    """Return True if article & cluster pass upazila/district conflict & referral guards."""
    cluster_mentioned = getattr(cluster, "mentioned_district_ids", None) or ()
    is_multi_district = (
        len(set(extracted_district_ids)) >= 3 or len(set(cluster_mentioned)) >= 3
    )
    upazila_conflict = (
        primary_upazila_id is not None
        and cluster.upazila_id is not None
        and primary_upazila_id != cluster.upazila_id
    )
    district_conflict = (
        not is_multi_district
        and primary_district_id is not None
        and cluster.district_id is not None
        and primary_district_id != cluster.district_id
    )
    if not upazila_conflict and not district_conflict:
        return True

    mentioned_b = set(cluster_mentioned)
    if cluster.district_id:
        mentioned_b.add(cluster.district_id)
    ext_a = set(extracted_district_ids)
    if primary_district_id:
        ext_a.add(primary_district_id)
    shares_mentioned_district = bool(ext_a & mentioned_b)

    has_ref = has_referral_cue(article_title, article_body) or has_referral_cue(
        cluster_title, cluster_body
    )
    referral_relaxed = shares_mentioned_district and cos_title >= 0.83 and has_ref
    if referral_relaxed:
        return True

    if upazila_conflict:
        return adj_score >= 0.88 and not district_conflict and has_ref

    return False


def _score_entry_languages(
    *,
    cluster: Any,
    cos_body: float,
    cos_title: float,
    embedding: Sequence[float],
    title_embedding: Sequence[float] | None,
    article_language: str | None,
    body_quality: str,
    body_len: int,
    anchor_delta: float = 0.0,
) -> tuple[float, float, float, float, float | None, float | None]:
    """Score article against pooled and bn/en sub-centroids without cross-lingual dilution."""
    pooled_sem = compute_semantic_score(
        cos_body=cos_body,
        cos_title=cos_title,
        body_quality=body_quality,
        body_len=body_len,
    )
    pooled_adj = pooled_sem + anchor_delta
    is_cross = is_cross_lingual_pair(
        article_language, getattr(cluster, "cluster_languages", None)
    )

    if not isinstance(cluster, _ClusterIndexEntry) or article_language not in ("bn", "en"):
        if is_cross:
            return pooled_adj, pooled_sem, cos_title, cos_body, None, pooled_adj
        return pooled_adj, pooled_sem, cos_title, cos_body, pooled_adj, None

    same_body = cluster.centroid_bn if article_language == "bn" else cluster.centroid_en
    same_title = (
        cluster.title_centroid_bn if article_language == "bn" else cluster.title_centroid_en
    )
    opp_body = cluster.centroid_en if article_language == "bn" else cluster.centroid_bn
    opp_title = (
        cluster.title_centroid_en if article_language == "bn" else cluster.title_centroid_bn
    )

    def _sub_score(sub_b: np.ndarray, sub_t: np.ndarray | None) -> tuple[float, float, float]:
        cb = cosine_similarity(sub_b, embedding)
        ct = (
            cosine_similarity(sub_t, title_embedding)
            if (title_embedding is not None and sub_t is not None and cluster.has_title_vec)
            else cb
        )
        sem = compute_semantic_score(
            cos_body=cb,
            cos_title=ct,
            body_quality=body_quality,
            body_len=body_len,
        )
        return sem, ct, cb

    same_lang_adj: float | None = None
    same_tuple: tuple[float, float, float] | None = None
    if same_body is not None:
        s_sem, s_ct, s_cb = _sub_score(same_body, same_title)
        same_lang_adj = s_sem + anchor_delta
        same_tuple = (s_sem, s_ct, s_cb)

    cross_lang_adj: float | None = None
    cross_tuple: tuple[float, float, float] | None = None
    if opp_body is not None:
        o_sem, o_ct, o_cb = _sub_score(opp_body, opp_title)
        if o_sem >= pooled_sem:
            cross_lang_adj = o_sem + anchor_delta
            cross_tuple = (o_sem, o_ct, o_cb)
        else:
            cross_lang_adj = pooled_adj
            cross_tuple = (pooled_sem, cos_title, cos_body)
    elif is_cross:
        cross_lang_adj = pooled_adj
        cross_tuple = (pooled_sem, cos_title, cos_body)

    if same_lang_adj is not None and cross_lang_adj is not None:
        if same_lang_adj >= cross_lang_adj:
            assert same_tuple is not None
            return (same_lang_adj, *same_tuple, same_lang_adj, cross_lang_adj)
        assert cross_tuple is not None
        return (cross_lang_adj, *cross_tuple, same_lang_adj, cross_lang_adj)
    if same_lang_adj is not None:
        assert same_tuple is not None
        return (same_lang_adj, *same_tuple, same_lang_adj, None)
    if cross_lang_adj is not None:
        assert cross_tuple is not None
        return (cross_lang_adj, *cross_tuple, None, cross_lang_adj)
    return pooled_adj, pooled_sem, cos_title, cos_body, pooled_adj, None


async def _resolve_live_cluster(
    session: AsyncSession,
    candidate: Any,
    cluster_index: ClusterVectorIndex | None,
) -> NewsCluster | None:
    """Resolve candidate to an existing DB NewsCluster, evicting stale index entries."""
    cid = getattr(candidate, "id", None)
    if cid is None:
        return None
    resolved = await session.get(NewsCluster, cid)
    if (
        resolved is None
        and cluster_index is not None
        and isinstance(candidate, _ClusterIndexEntry)
    ):
        cluster_index.remove(cid)
    return resolved


async def find_matching_cluster_detailed(
    session: AsyncSession,
    embedding: list[float],
    published_time: datetime,
    primary_district_id: str | None,
    primary_upazila_id: str | None,
    extracted_district_ids: Sequence[str],
    *,
    title_embedding: list[float] | None = None,
    article_title: str = "",
    article_body: str = "",
    article_language: str | None = None,
    body_quality: str = "full",
    verifier: ClusterPairVerifierProtocol | None = None,
    cluster_index: ClusterVectorIndex | None = None,
) -> ClusterMatchResult:
    """Dual-vector, snippet- & language-aware cluster matcher with 3-way grey-zone verifier."""
    window_start = published_time - timedelta(hours=CLUSTER_LOOKBACK_HOURS)
    window_end = published_time + timedelta(hours=CLUSTER_LOOKAHEAD_HOURS)

    scored_candidates: list[tuple[Any, float, float]] = []
    if cluster_index is not None:
        scored_candidates = cluster_index.search_matching_candidates(
            embedding,
            title_embedding,
            window_start,
            window_end,
            max_dist=CLUSTER_DUAL_MAX_COSINE_DISTANCE,
            limit=CLUSTER_DUAL_CANDIDATE_LIMIT,
        )
    else:
        body_dist = NewsClusterVector.centroid_embedding.cosine_distance(embedding)
        title_col = NewsClusterVector.title_centroid_embedding
        if title_embedding is not None:
            title_dist = func.coalesce(title_col.cosine_distance(title_embedding), 1.0)
            min_dist = func.least(body_dist, title_dist)
        else:
            min_dist = body_dist

        last_article_col = getattr(NewsCluster, "last_article_time", None)
        cluster_time_expr = (
            func.coalesce(last_article_col, NewsCluster.published_time)
            if last_article_col is not None
            else NewsCluster.published_time
        )

        stmt = (
            select(
                NewsCluster,
                NewsClusterVector.centroid_embedding,
                NewsClusterVector.title_centroid_embedding,
            )
            .join(NewsClusterVector, NewsClusterVector.cluster_id == NewsCluster.id)
            .where(
                NewsCluster.is_seeded_mock.is_(False),
                NewsCluster.content_type == "news",
                NewsClusterVector.centroid_embedding.is_not(None),
                cluster_time_expr >= window_start,
                cluster_time_expr <= window_end,
                min_dist <= CLUSTER_DUAL_MAX_COSINE_DISTANCE,
            )
            .order_by(min_dist.asc())
            .limit(CLUSTER_DUAL_CANDIDATE_LIMIT)
        )
        candidates = (await session.execute(stmt)).all()
        for cluster, c_body_vec, c_title_vec in candidates:
            cos_body = (
                cosine_similarity(c_body_vec, embedding)
                if c_body_vec is not None
                else 1.0
            )
            if title_embedding is not None and c_title_vec is not None:
                cos_title = cosine_similarity(c_title_vec, title_embedding)
            else:
                cos_title = cos_body
            scored_candidates.append((cluster, cos_body, cos_title))

    if not scored_candidates:
        return ClusterMatchResult(cluster=None, decision="different")

    auto_candidates: list[tuple[float, float, float, Any]] = []
    followup_candidates: list[tuple[float, float, float, Any]] = []
    grey_candidates: list[
        tuple[float, float, float, float, Any, str, str, str]
    ] = []

    for cluster, cos_body, cos_title in scored_candidates:
        cluster_title, cluster_body, cluster_lang = _cluster_representative_text(
            cluster, article_language
        )
        mentioned_b = list(getattr(cluster, "mentioned_district_ids", None) or [])

        anchor_delta, reaction_mismatch = compute_anchor_delta(
            title_a=article_title,
            body_a=article_body,
            district_a=primary_district_id,
            extracted_districts_a=extracted_district_ids,
            title_b=cluster_title,
            body_b=cluster_body,
            district_b=cluster.district_id,
            mentioned_districts_b=mentioned_b,
        )
        adj_score, sem_score, eff_cos_title, eff_cos_body, same_adj, cross_adj = (
            _score_entry_languages(
                cluster=cluster,
                cos_body=cos_body,
                cos_title=cos_title,
                embedding=embedding,
                title_embedding=title_embedding,
                article_language=article_language,
                body_quality=body_quality,
                body_len=len(article_body),
                anchor_delta=anchor_delta,
            )
        )

        auto_ok = (
            same_adj is not None and same_adj >= CLUSTER_AUTO_MERGE_MONO
        ) or (cross_adj is not None and cross_adj >= CLUSTER_AUTO_MERGE_CROSS)
        grey_ok = (
            same_adj is not None and same_adj >= CLUSTER_GREY_ZONE_MONO
        ) or (cross_adj is not None and cross_adj >= CLUSTER_GREY_ZONE_CROSS)
        eff_grey_thresh = (
            CLUSTER_GREY_ZONE_CROSS
            if (cross_adj is not None and (same_adj is None or cross_adj >= same_adj))
            else CLUSTER_GREY_ZONE_MONO
        )

        geo_ok = _passes_geo_guard(
            primary_district_id=primary_district_id,
            primary_upazila_id=primary_upazila_id,
            extracted_district_ids=extracted_district_ids,
            article_title=article_title,
            article_body=article_body,
            cluster=cluster,
            cluster_title=cluster_title,
            cluster_body=cluster_body,
            cos_title=eff_cos_title,
            adj_score=adj_score,
        )

        # Reaction/protest veto: NEVER merge into an incident pin; link as follow-up if causal.
        if reaction_mismatch:
            cluster_pub = getattr(cluster, "published_time", None)
            followup_geo_ok = geo_ok or (
                primary_district_id in (None, DHAKA_DISTRICT_ID)
                and cluster.district_id is not None
                and bool(
                    anchor_delta > 0
                    or (
                        extract_entity_tokens(article_title, article_body)
                        & extract_entity_tokens(cluster_title, cluster_body)
                    )
                    or (
                        extract_significant_numbers(article_title)
                        & extract_significant_numbers(cluster_title)
                    )
                )
            )
            if (
                followup_geo_ok
                and adj_score >= max(0.65, eff_grey_thresh - 0.03)
                and (cluster_pub is None or _to_utc_dt(cluster_pub) <= _to_utc_dt(published_time))
            ):
                followup_candidates.append(
                    (adj_score, eff_cos_title, eff_cos_body, cluster)
                )
            continue

        if not geo_ok:
            continue

        # Clear stage shift in lower auto-merge band routes through grey-zone verifier.
        stage_shifted = (
            adj_score < 0.88
            and bool(article_title)
            and bool(cluster_title)
            and detect_stage_shift(
                article_title,
                article_body,
                published_time,
                cluster_title,
                cluster_body,
                getattr(cluster, "published_time", None),
            )
        )

        if auto_ok and not stage_shifted:
            auto_candidates.append((adj_score, eff_cos_title, eff_cos_body, cluster))
        elif grey_ok:
            grey_candidates.append(
                (
                    adj_score,
                    sem_score,
                    eff_cos_title,
                    eff_cos_body,
                    cluster,
                    cluster_title,
                    cluster_body,
                    cluster_lang,
                )
            )

    if auto_candidates:
        auto_candidates.sort(key=lambda item: item[0], reverse=True)
        for score, cos_t, cos_b, winner in auto_candidates:
            resolved_winner = await _resolve_live_cluster(session, winner, cluster_index)
            if resolved_winner is not None:
                return ClusterMatchResult(
                    cluster=resolved_winner,
                    decision="same_event",
                    verified_parent_id=None,
                    score=score,
                    cos_title=cos_t,
                    cos_body=cos_b,
                )

    if grey_candidates:
        active_verifier = verifier or build_pair_verifier()
        grey_candidates.sort(key=lambda item: item[0], reverse=True)
        for (
            adj_score,
            sem_score,
            cos_t,
            cos_b,
            cluster,
            cluster_title,
            cluster_body,
            cluster_lang,
        ) in grey_candidates[:3]:
            ctx = PairContext(
                title_a=article_title,
                body_a=article_body,
                lang_a=article_language or "",
                pub_a=published_time,
                district_a=primary_district_id,
                extracted_districts_a=list(extracted_district_ids),
                title_b=cluster_title,
                body_b=cluster_body,
                lang_b=cluster_lang,
                pub_b=getattr(cluster, "published_time", None),
                district_b=cluster.district_id,
                mentioned_districts_b=list(
                    getattr(cluster, "mentioned_district_ids", None) or []
                ),
                cos_title=cos_t,
                cos_body=cos_b,
                sem_score=sem_score,
            )
            decision = await active_verifier.verify(session, ctx)
            if decision == "same_event":
                resolved_winner = await _resolve_live_cluster(session, cluster, cluster_index)
                if resolved_winner is not None:
                    return ClusterMatchResult(
                        cluster=resolved_winner,
                        decision="same_event",
                        verified_parent_id=None,
                        score=adj_score,
                        cos_title=cos_t,
                        cos_body=cos_b,
                    )
            if decision == "followup":
                cluster_pub = getattr(cluster, "published_time", None)
                if cluster_pub is None or _to_utc_dt(cluster_pub) <= _to_utc_dt(published_time):
                    followup_candidates.append((adj_score, cos_t, cos_b, cluster))

    if followup_candidates:
        followup_candidates.sort(key=lambda item: item[0], reverse=True)
        for score, cos_t, cos_b, parent_cluster in followup_candidates:
            resolved_parent = await _resolve_live_cluster(
                session, parent_cluster, cluster_index
            )
            if resolved_parent is not None:
                return ClusterMatchResult(
                    cluster=None,
                    decision="followup",
                    verified_parent_id=resolved_parent.id,
                    score=score,
                    cos_title=cos_t,
                    cos_body=cos_b,
                )

    return ClusterMatchResult(cluster=None, decision="different")


async def find_matching_cluster(
    session: AsyncSession,
    embedding: list[float],
    published_time: datetime,
    primary_district_id: str | None,
    primary_upazila_id: str | None,
    extracted_district_ids: list[str],
    *,
    title_embedding: list[float] | None = None,
    article_title: str | None = None,
    article_body: str = "",
    article_language: str | None = None,
    body_quality: str = "full",
    verifier: ClusterPairVerifierProtocol | None = None,
) -> NewsCluster | None:
    """Find closest compatible non-mock cluster in [-72h, +12h] with conflict guard.

    Preserves exact legacy single-vector behavior (LIMIT 10) when called with only the
    original 6 arguments; delegates to dual-vector matching when v2.2 args are supplied.
    """
    if (
        title_embedding is not None
        or article_title is not None
        or article_language is not None
        or verifier is not None
    ):
        result = await find_matching_cluster_detailed(
            session,
            embedding,
            published_time,
            primary_district_id,
            primary_upazila_id,
            extracted_district_ids,
            title_embedding=title_embedding,
            article_title=article_title or "",
            article_body=article_body,
            article_language=article_language,
            body_quality=body_quality,
            verifier=verifier,
        )
        return result.cluster

    window_start = published_time - timedelta(hours=CLUSTER_LOOKBACK_HOURS)
    window_end = published_time + timedelta(hours=CLUSTER_LOOKAHEAD_HOURS)
    distance_expr = NewsClusterVector.centroid_embedding.cosine_distance(embedding)

    last_article_col = getattr(NewsCluster, "last_article_time", None)
    cluster_time_expr = (
        func.coalesce(last_article_col, NewsCluster.published_time)
        if last_article_col is not None
        else NewsCluster.published_time
    )

    stmt = (
        select(NewsCluster)
        .join(NewsClusterVector, NewsClusterVector.cluster_id == NewsCluster.id)
        .where(
            NewsCluster.is_seeded_mock.is_(False),
            NewsClusterVector.centroid_embedding.is_not(None),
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
    *,
    title_embedding: list[float] | None = None,
    extracted_district_ids: Sequence[str] = (),
    article_title: str = "",
    article_body: str = "",
    article_language: str | None = None,
    body_quality: str = "full",
    exclude_cluster_id: UUID | None = None,
    cluster_index: ClusterVectorIndex | None = None,
) -> UUID | None:
    """Find closest causal (published_time <= target) parent cluster within prior 30d."""
    cutoff = published_time - timedelta(days=PARENT_CLUSTER_LOOKBACK_DAYS)
    body_dist = NewsClusterVector.centroid_embedding.cosine_distance(embedding)

    use_dual = (
        title_embedding is not None
        or bool(extracted_district_ids)
        or bool(article_title)
        or article_language is not None
    )

    if not use_dual:
        district_filter = (
            NewsCluster.district_id.is_(None)
            if district_id is None
            else NewsCluster.district_id == district_id
        )
        conditions = [
            NewsCluster.is_seeded_mock.is_(False),
            NewsCluster.content_type == "news",
            NewsClusterVector.centroid_embedding.is_not(None),
            NewsCluster.published_time >= cutoff,
            NewsCluster.published_time <= published_time,
            district_filter,
            body_dist <= PARENT_MAX_COSINE_DISTANCE,
        ]
        if exclude_cluster_id is not None:
            conditions.append(NewsCluster.id != exclude_cluster_id)
        stmt = (
            select(NewsCluster.id)
            .join(NewsClusterVector, NewsClusterVector.cluster_id == NewsCluster.id)
            .where(*conditions)
            .order_by(body_dist.asc())
            .limit(1)
        )
        return (await session.execute(stmt)).scalar_one_or_none()

    scored_candidates: list[tuple[Any, float, float]] = []
    if cluster_index is not None:
        scored_candidates = cluster_index.search_parent_candidates(
            embedding,
            title_embedding,
            cutoff,
            published_time,
            exclude_cluster_id=exclude_cluster_id,
            max_dist=PARENT_DUAL_MAX_COSINE_DISTANCE,
            limit=PARENT_CANDIDATE_LIMIT,
        )
    else:
        title_col = NewsClusterVector.title_centroid_embedding
        if title_embedding is not None:
            title_dist = func.coalesce(title_col.cosine_distance(title_embedding), 1.0)
            min_dist = func.least(body_dist, title_dist)
        else:
            min_dist = body_dist

        conditions = [
            NewsCluster.is_seeded_mock.is_(False),
            NewsCluster.content_type == "news",
            NewsClusterVector.centroid_embedding.is_not(None),
            NewsCluster.published_time >= cutoff,
            NewsCluster.published_time <= published_time,
            min_dist <= PARENT_DUAL_MAX_COSINE_DISTANCE,
        ]
        if exclude_cluster_id is not None:
            conditions.append(NewsCluster.id != exclude_cluster_id)

        stmt = (
            select(
                NewsCluster,
                NewsClusterVector.centroid_embedding,
                NewsClusterVector.title_centroid_embedding,
            )
            .join(NewsClusterVector, NewsClusterVector.cluster_id == NewsCluster.id)
            .where(*conditions)
            .order_by(min_dist.asc())
            .limit(PARENT_CANDIDATE_LIMIT)
        )
        candidates = (await session.execute(stmt)).all()
        for cluster, c_body_vec, c_title_vec in candidates:
            if exclude_cluster_id is not None and cluster.id == exclude_cluster_id:
                continue
            if _to_utc_dt(cluster.published_time) > _to_utc_dt(published_time):
                continue
            cos_body = (
                cosine_similarity(c_body_vec, embedding)
                if c_body_vec is not None
                else 0.0
            )
            cos_title = (
                cosine_similarity(c_title_vec, title_embedding)
                if (title_embedding is not None and c_title_vec is not None)
                else cos_body
            )
            scored_candidates.append((cluster, cos_body, cos_title))

    if not scored_candidates:
        return None

    ext_a = set(extracted_district_ids)
    if district_id:
        ext_a.add(district_id)
    art_ents = extract_entity_tokens(article_title, article_body[:200])
    art_nums = extract_significant_numbers(f"{article_title} {article_body[:200]}")

    parent_candidates: list[tuple[float, Any]] = []
    for cluster, cos_body, cos_title in scored_candidates:
        if exclude_cluster_id is not None and cluster.id == exclude_cluster_id:
            continue
        if _to_utc_dt(cluster.published_time) > _to_utc_dt(published_time):
            continue

        _, sem_score, _, _, same_sem, cross_sem = _score_entry_languages(
            cluster=cluster,
            cos_body=cos_body,
            cos_title=cos_title,
            embedding=embedding,
            title_embedding=title_embedding,
            article_language=article_language,
            body_quality=body_quality,
            body_len=len(article_body),
            anchor_delta=0.0,
        )

        # Tier A: Same district or both National.
        is_same_geo = (district_id is None and cluster.district_id is None) or (
            district_id is not None and cluster.district_id == district_id
        )
        if is_same_geo:
            mono_pass = same_sem is not None and same_sem >= PARENT_MIN_SCORE_SAME_GEO_MONO
            cross_pass = (
                cross_sem is not None and cross_sem >= PARENT_MIN_SCORE_SAME_GEO_CROSS
            )
            if mono_pass or cross_pass:
                parent_candidates.append((sem_score + 0.03, cluster))
            continue

        # Tier B: Cross-district affinity (mentioned district overlap or Dhaka/National follow-up).
        ment_b = set(getattr(cluster, "mentioned_district_ids", None) or [])
        if cluster.district_id:
            ment_b.add(cluster.district_id)
        district_overlap = bool(ext_a & ment_b)
        dhaka_or_national_followup = (
            district_id in (None, DHAKA_DISTRICT_ID)
            and cluster.district_id is not None
        )
        if not (district_overlap or dhaka_or_national_followup):
            continue

        cluster_title, cluster_body, _ = _cluster_representative_text(
            cluster, article_language
        )
        cand_ents = extract_entity_tokens(cluster_title, cluster_body[:200])
        cand_nums = extract_significant_numbers(f"{cluster_title} {cluster_body[:200]}")
        has_shared_anchor = bool(
            (art_ents & cand_ents)
            or (art_nums & cand_nums)
            or (not article_title and district_overlap)
        )
        if not has_shared_anchor:
            continue

        mono_pass = same_sem is not None and same_sem >= PARENT_MIN_SCORE_CROSS_GEO_MONO
        cross_pass = (
            cross_sem is not None and cross_sem >= PARENT_MIN_SCORE_CROSS_GEO_CROSS
        )
        if mono_pass or cross_pass:
            geo_bonus = 0.01 if district_overlap else 0.0
            parent_candidates.append((sem_score + geo_bonus, cluster))

    if parent_candidates:
        parent_candidates.sort(key=lambda item: item[0], reverse=True)
        for _, cand in parent_candidates:
            resolved_parent = await _resolve_live_cluster(session, cand, cluster_index)
            if resolved_parent is not None:
                return resolved_parent.id
    return None


async def evaluate_cluster_consolidation_pair(
    session: AsyncSession | None,
    older: NewsCluster,
    newer: NewsCluster,
    *,
    verifier: ClusterPairVerifierProtocol | None = None,
    older_body: Any | None = None,
    older_title: Any | None = None,
    newer_body: Any | None = None,
    newer_title: Any | None = None,
) -> PairDecision:
    """Evaluate whether two converged clusters (older, newer) represent the same event."""
    o_body = older_body if older_body is not None else getattr(older, "centroid_embedding", None)
    n_body = newer_body if newer_body is not None else getattr(newer, "centroid_embedding", None)
    if o_body is None or n_body is None:
        return "different"

    cos_body = cosine_similarity(o_body, n_body)
    o_title = (
        older_title
        if older_title is not None
        else getattr(older, "title_centroid_embedding", None)
    )
    n_title = (
        newer_title
        if newer_title is not None
        else getattr(newer, "title_centroid_embedding", None)
    )
    cos_title = (
        cosine_similarity(o_title, n_title)
        if (o_title is not None and n_title is not None)
        else cos_body
    )
    sem_score = compute_semantic_score(
        cos_body=cos_body,
        cos_title=cos_title,
        body_quality="full",
        body_len=max(len(newer.summary_en or ""), len(newer.summary_bn or ""), 240),
    )

    langs_older = set(getattr(older, "cluster_languages", None) or [])
    langs_newer = set(getattr(newer, "cluster_languages", None) or [])
    is_cross = bool(langs_older and langs_newer and not (langs_older & langs_newer))

    newer_lang = sorted(langs_newer)[0] if langs_newer else ""
    title_a, body_a, lang_a = _cluster_representative_text(newer, newer_lang or None)
    title_b, body_b, lang_b = _cluster_representative_text(older, newer_lang or None)

    mentioned_a = list(getattr(newer, "mentioned_district_ids", None) or [])
    mentioned_b = list(getattr(older, "mentioned_district_ids", None) or [])

    anchor_delta, reaction_mismatch = compute_anchor_delta(
        title_a=title_a,
        body_a=body_a,
        district_a=newer.district_id,
        extracted_districts_a=mentioned_a,
        title_b=title_b,
        body_b=body_b,
        district_b=older.district_id,
        mentioned_districts_b=mentioned_b,
    )
    if reaction_mismatch:
        return "followup"

    adj_score = sem_score + anchor_delta
    if not _passes_geo_guard(
        primary_district_id=newer.district_id,
        primary_upazila_id=newer.upazila_id,
        extracted_district_ids=mentioned_a,
        article_title=title_a,
        article_body=body_a,
        cluster=older,
        cluster_title=title_b,
        cluster_body=body_b,
        cos_title=cos_title,
        adj_score=adj_score,
    ):
        return "different"

    auto_thresh = CLUSTER_AUTO_MERGE_CROSS if is_cross else CLUSTER_AUTO_MERGE_MONO
    grey_thresh = CLUSTER_GREY_ZONE_CROSS if is_cross else CLUSTER_GREY_ZONE_MONO

    stage_shifted = (
        adj_score < 0.88
        and bool(title_a)
        and bool(title_b)
        and detect_stage_shift(
            title_a, body_a, newer.published_time, title_b, body_b, older.published_time
        )
    )
    if adj_score >= auto_thresh and not stage_shifted:
        return "same_event"
    if adj_score < grey_thresh:
        return "different"

    active_verifier = verifier or build_pair_verifier()
    ctx = PairContext(
        title_a=title_a,
        body_a=body_a,
        lang_a=lang_a,
        pub_a=newer.published_time,
        district_a=newer.district_id,
        extracted_districts_a=mentioned_a,
        title_b=title_b,
        body_b=body_b,
        lang_b=lang_b,
        pub_b=older.published_time,
        district_b=older.district_id,
        mentioned_districts_b=mentioned_b,
        cos_title=cos_title,
        cos_body=cos_body,
        sem_score=sem_score,
    )
    return await active_verifier.verify(session, ctx)


def update_centroid(
    existing: Sequence[float] | np.ndarray | None,
    new_vec: Sequence[float] | np.ndarray,
    count: int,
) -> list[float]:
    """Compute L2-normalized running mean given existing centroid of `count` vectors."""
    vec = np.asarray(new_vec, dtype=np.float64)
    vec_finite = bool(vec.size > 0 and np.all(np.isfinite(vec)))
    if existing is None or count <= 0:
        if not vec_finite:
            return np.zeros_like(vec).tolist()
        norm = float(np.linalg.norm(vec))
        return (vec / norm).tolist() if (np.isfinite(norm) and norm > 0.0) else vec.tolist()

    prev = np.asarray(existing, dtype=np.float64)
    prev_finite = bool(prev.size > 0 and np.all(np.isfinite(prev)))
    if not vec_finite:
        if not prev_finite:
            return np.zeros_like(vec).tolist()
        p_norm = float(np.linalg.norm(prev))
        return (
            (prev / p_norm).tolist() if (np.isfinite(p_norm) and p_norm > 0.0) else prev.tolist()
        )
    if not prev_finite:
        norm = float(np.linalg.norm(vec))
        return (vec / norm).tolist() if (np.isfinite(norm) and norm > 0.0) else vec.tolist()

    mean = (prev * float(count) + vec) / float(count + 1)
    if not np.all(np.isfinite(mean)):
        return np.zeros_like(vec).tolist()
    norm = float(np.linalg.norm(mean))
    return (mean / norm).tolist() if (np.isfinite(norm) and norm > 0.0) else mean.tolist()
