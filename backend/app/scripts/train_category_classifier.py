"""Train and cross-validate the numpy ridge head on bge-m3 embeddings using gold train+dev.

Strictly excludes ``split == "test"`` records so the 250-article holdout stays untouched.
Usage:
    uv run python -m app.scripts.train_category_classifier
"""

from __future__ import annotations

import asyncio
import json
from collections import defaultdict
from pathlib import Path
from typing import Any
from uuid import UUID

import numpy as np

from app.pipeline.classifier import (
    NEWS_CATEGORIES,
    ClassificationResult,
    EmbeddingCategoryClassifier,
    classify_article,
    fuse_lexical_and_embedding,
)
from app.pipeline.dedup_cluster import build_embedding_text
from app.pipeline.normalize import normalize_bangla, strip_article_boilerplate

_BACKEND_DIR = Path(__file__).resolve().parents[2]


def _load_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            stripped = line.strip()
            if stripped:
                rows.append(json.loads(stripped))
    return rows


async def _fetch_db_embeddings(article_ids: list[str]) -> dict[str, np.ndarray]:
    """Fetch precomputed dense_embeddings from PostgreSQL for known article UUIDs."""
    from sqlalchemy import select

    from app.db.models import NewsArticle
    from app.db.session import AsyncSessionLocal, engine

    uuids: list[UUID] = []
    for aid in article_ids:
        try:
            uuids.append(UUID(aid))
        except ValueError:
            continue
    if not uuids:
        return {}
    found: dict[str, np.ndarray] = {}
    try:
        async with AsyncSessionLocal() as session:
            for start in range(0, len(uuids), 500):
                chunk = uuids[start : start + 500]
                rows = (
                    await session.execute(
                        select(NewsArticle.id, NewsArticle.dense_embedding).where(
                            NewsArticle.id.in_(chunk),
                            NewsArticle.dense_embedding.is_not(None),
                        )
                    )
                ).all()
                for row_id, emb in rows:
                    if emb is not None:
                        found[str(row_id)] = np.asarray(emb, dtype=np.float32)
    except Exception:
        return found
    finally:
        await engine.dispose()
    return found


def encode_records(records: list[dict[str, Any]]) -> np.ndarray:
    """Resolve embeddings from DB cache first, encoding only missing rows with bge-m3."""
    aids = [str(r.get("article_id", "")) for r in records]
    db_vecs = asyncio.run(_fetch_db_embeddings(aids))

    missing_indices = [i for i, aid in enumerate(aids) if aid not in db_vecs]
    print(f"Embedding cache hit: {len(records) - len(missing_indices)}/{len(records)} from DB.")

    dim = next(iter(db_vecs.values())).shape[0] if db_vecs else 1024
    out = np.zeros((len(records), dim), dtype=np.float32)
    for i, aid in enumerate(aids):
        if aid in db_vecs:
            out[i] = db_vecs[aid]

    if missing_indices:
        from sentence_transformers import SentenceTransformer

        model = SentenceTransformer("BAAI/bge-m3", local_files_only=True)
        model.max_seq_length = 512
        # Length-sort missing texts so CPU padding is minimal.
        ordered = sorted(
            ((idx, _record_text(records[idx])) for idx in missing_indices),
            key=lambda item: len(item[1]),
        )
        encoded = np.asarray(
            model.encode(
                [txt for _, txt in ordered],
                batch_size=16,
                normalize_embeddings=True,
                show_progress_bar=False,
            ),
            dtype=np.float32,
        )
        for (idx, _), vec in zip(ordered, encoded, strict=True):
            out[idx] = vec
    return out


def _record_text(rec: dict[str, Any]) -> str:
    title_norm = normalize_bangla(str(rec.get("title", "")))
    body_norm = normalize_bangla(strip_article_boilerplate(str(rec.get("body", ""))))
    return build_embedding_text(title_norm, body_norm)


def _stratified_folds(labels: list[str], n_folds: int = 5) -> list[list[int]]:
    by_label: dict[str, list[int]] = defaultdict(list)
    for idx, lbl in enumerate(labels):
        by_label[lbl].append(idx)
    folds: list[list[int]] = [[] for _ in range(n_folds)]
    cursor = 0
    for lbl in sorted(by_label.keys()):
        for idx in by_label[lbl]:
            folds[cursor % n_folds].append(idx)
            cursor += 1
    return folds


def _macro_f1_and_acc(golds: list[str], preds: list[str]) -> tuple[float, float]:
    n = len(golds)
    if n == 0:
        return 0.0, 0.0
    acc = sum(1 for g, p in zip(golds, preds, strict=True) if g == p) / n
    f1_sum = 0.0
    for lbl in NEWS_CATEGORIES:
        tp = sum(1 for g, p in zip(golds, preds, strict=True) if g == lbl and p == lbl)
        fp = sum(1 for g, p in zip(golds, preds, strict=True) if g != lbl and p == lbl)
        fn = sum(1 for g, p in zip(golds, preds, strict=True) if g == lbl and p != lbl)
        denom = 2 * tp + fp + fn
        f1_sum += (2.0 * tp / denom) if denom > 0 else 0.0
    return f1_sum / len(NEWS_CATEGORIES), acc


def main() -> int:
    gold1_path = _BACKEND_DIR / "gold_sample.jsonl"
    batch2_path = _BACKEND_DIR / "gold_batch2_1000.jsonl"

    gold1_rows = _load_jsonl(gold1_path)
    batch2_rows = _load_jsonl(batch2_path)
    dev_rows = [r for r in batch2_rows if r.get("split") == "dev"]

    assert all(r.get("split") != "test" for r in gold1_rows), "Unexpected test split in gold1"
    assert all(r.get("split") == "dev" for r in dev_rows), "Test rows leaked into dev_rows"

    seen_ids: set[str] = set()
    train_extra: list[dict[str, Any]] = []
    for r in gold1_rows:
        aid = str(r["article_id"])
        if aid not in seen_ids and r.get("gold_category") in NEWS_CATEGORIES:
            seen_ids.add(aid)
            train_extra.append(r)

    dev_clean: list[dict[str, Any]] = []
    for r in dev_rows:
        aid = str(r["article_id"])
        if aid not in seen_ids and r.get("gold_category") in NEWS_CATEGORIES:
            seen_ids.add(aid)
            dev_clean.append(r)

    all_rows = train_extra + dev_clean
    print(
        f"Loaded {len(train_extra)} gold_sample + {len(dev_clean)} dev = "
        f"{len(all_rows)} rows (test split strictly excluded)."
    )

    print("Resolving embeddings for train+dev rows...")
    embeddings = encode_records(all_rows)
    x_extra = embeddings[: len(train_extra)]
    y_extra = [str(r["gold_category"]) for r in train_extra]
    x_dev = embeddings[len(train_extra) :]
    y_dev = [str(r["gold_category"]) for r in dev_clean]

    lex_dev: list[ClassificationResult] = [
        classify_article(
            str(r.get("title", "")),
            str(r.get("body", "")),
            url=r.get("url"),
            rss_categories=r.get("rss_categories"),
        )
        for r in dev_clean
    ]
    lex_f1, lex_acc = _macro_f1_and_acc(y_dev, [c.category for c in lex_dev])
    print(
        f"Lexical baseline on CV dev (n={len(dev_clean)}): "
        f"acc={lex_acc:.4f} macro_F1={lex_f1:.4f}"
    )

    folds = _stratified_folds(y_dev, n_folds=5)

    best_score = -1.0
    best_cfg: tuple[float, float, str, float, float] = (1.0, 0.2, "sqrt", 0.45, 0.72)
    best_stats: tuple[float, float, float, float] = (0.0, 0.0, 0.0, 0.0)

    # Precompute 5-fold embedding probability matrices per (alpha, temp, weight_mode)
    for sample_weight_mode in ("sqrt", "none", "balanced"):
        for alpha in (0.5, 1.0, 2.0, 5.0, 10.0):
            for temp in (0.12, 0.18, 0.25):
                oof_probs: list[dict[str, float]] = [{} for _ in range(len(dev_clean))]
                for val_indices in folds:
                    val_set = set(val_indices)
                    tr_indices = [i for i in range(len(dev_clean)) if i not in val_set]
                    x_tr = np.vstack([x_extra, x_dev[tr_indices]])
                    y_tr = y_extra + [y_dev[i] for i in tr_indices]
                    clf = EmbeddingCategoryClassifier(
                        alpha=alpha,
                        temperature=temp,
                        sample_weight_mode=sample_weight_mode,
                        include_bias=True,
                    ).fit(x_tr, y_tr)
                    for idx in val_indices:
                        oof_probs[idx] = clf.predict_proba(x_dev[idx])

                emb_preds = [
                    max(p, key=lambda lbl: (p[lbl], lbl != "other")) for p in oof_probs
                ]
                emb_f1, emb_acc = _macro_f1_and_acc(y_dev, emb_preds)

                for min_conf in (0.38, 0.45, 0.52):
                    for ov_conf in (0.68, 0.75, 0.82):
                        fused_preds = [
                            fuse_lexical_and_embedding(
                                lex_dev[i],
                                oof_probs[i],
                                min_emb_conf=min_conf,
                                override_high_lex_conf=ov_conf,
                            ).category
                            for i in range(len(dev_clean))
                        ]
                        fused_f1, fused_acc = _macro_f1_and_acc(y_dev, fused_preds)
                        obj = 0.5 * fused_f1 + 0.5 * fused_acc
                        if obj > best_score:
                            best_score = obj
                            best_cfg = (alpha, temp, sample_weight_mode, min_conf, ov_conf)
                            best_stats = (emb_acc, emb_f1, fused_acc, fused_f1)

    b_alpha, b_temp, b_wmode, b_min_conf, b_ov_conf = best_cfg
    b_emb_acc, b_emb_f1, b_fus_acc, b_fus_f1 = best_stats
    print(
        f"Best CV config: alpha={b_alpha}, temp={b_temp}, weight={b_wmode}, "
        f"min_emb_conf={b_min_conf}, override_high_lex_conf={b_ov_conf}"
    )
    print(f"  Pure embedding 5-fold CV : acc={b_emb_acc:.4f}  macro_F1={b_emb_f1:.4f}")
    print(f"  Fused lex+emb 5-fold CV  : acc={b_fus_acc:.4f}  macro_F1={b_fus_f1:.4f}")

    final_clf = EmbeddingCategoryClassifier(
        alpha=b_alpha,
        temperature=b_temp,
        sample_weight_mode=b_wmode,
        include_bias=True,
        min_emb_conf=b_min_conf,
        override_high_lex_conf=b_ov_conf,
    ).fit(embeddings, y_extra + y_dev)

    out_path = EmbeddingCategoryClassifier.DEFAULT_MODEL_PATH
    final_clf.save(out_path)
    print(
        f"Saved calibrated model ({final_clf._dim}d, "
        f"classes={len(final_clf.classes_)}) -> {out_path}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
