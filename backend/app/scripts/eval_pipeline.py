"""Step 0 Gold Evaluation Harness for event_time, geocoder, and classifier accuracy.

Usage:
    # Export a stratified sample of real articles from PostgreSQL for hand-labeling:
    uv run python -m app.scripts.eval_pipeline --export gold_template.jsonl --limit 300

    # Evaluate the pipeline against a hand-labeled JSONL file:
    uv run python -m app.scripts.eval_pipeline --eval gold_labeled.jsonl

    # Evaluate clustering pairs against a hand-labeled JSONL file:
    uv run python -m app.scripts.eval_pipeline \\
        --eval-clustering seed/gold_clustering_pairs.jsonl --use-embeddings

    # Smoke test against a built-in synthetic bilingual fixture (no DB or gold file required):
    uv run python -m app.scripts.eval_pipeline --smoke
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import inspect
import json
import random
import sys
from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np

from app.pipeline.classifier import (
    NEWS_CATEGORIES,
    ClassificationResult,
    EmbeddingCategoryClassifier,
    classify_article,
    fuse_lexical_and_embedding,
)
from app.pipeline.event_time import extract_event_time_detailed
from app.pipeline.geocoder import GeoGazetteer
from app.pipeline.normalize import is_junk_section_page, normalize_bangla

BST = ZoneInfo("Asia/Dhaka")
EVENT_TIME_TOLERANCE_MINUTES = 30
_RARE_CATEGORIES = frozenset(
    {"civic", "education", "health", "transport", "weather_disaster", "economy"}
)


@dataclass(slots=True)
class EvalPrediction:
    """Normalized pipeline predictions for a single article record."""

    event_time: datetime
    event_time_confidence: str
    event_time_evidence: str | None
    location_precision: str
    district_id: str | None
    upazila_id: str | None
    category: str
    subcategory: str | None
    content_type: str


def _parse_iso_bst(raw: str) -> datetime:
    dt = datetime.fromisoformat(raw)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=BST)
    return dt.astimezone(BST)


def _normalize_optional_label(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text if text else None


def _run_event_time(
    record: dict[str, Any], published_dt: datetime
) -> tuple[datetime, str, str | None]:
    """Call v2.1 extract_event_time_detailed with body_quality and evidence."""
    body_quality = str(record.get("body_quality") or "full")
    res = extract_event_time_detailed(
        str(record.get("title", "")),
        str(record.get("body", "")),
        published_dt,
        body_quality=body_quality,
    )
    return res.event_time, res.confidence, res.evidence


def _run_classifier(
    record: dict[str, Any],
    *,
    embedding: Sequence[float] | None = None,
    emb_classifier: EmbeddingCategoryClassifier | None = None,
) -> tuple[str, str | None, str]:
    """Call classify_article compatibly across v2.0 and v2.1 signatures."""
    sig = inspect.signature(classify_article)
    kwargs: dict[str, Any] = {}
    if "url" in sig.parameters and record.get("url"):
        kwargs["url"] = record["url"]
    if "outlet_id" in sig.parameters and record.get("outlet_id"):
        kwargs["outlet_id"] = record["outlet_id"]
    if "rss_categories" in sig.parameters and record.get("rss_categories") is not None:
        kwargs["rss_categories"] = record["rss_categories"]

    res: Any = classify_article(
        str(record.get("title", "")),
        str(record.get("body", "")),
        **kwargs,
    )
    if (
        isinstance(res, ClassificationResult)
        and emb_classifier is not None
        and emb_classifier.is_fitted
        and embedding is not None
        and len(embedding) == emb_classifier._dim
    ):
        res = fuse_lexical_and_embedding(
            res,
            emb_classifier.predict_proba(embedding),
            min_emb_conf=emb_classifier.min_emb_conf,
            override_high_lex_conf=emb_classifier.override_high_lex_conf,
        )
    category = str(getattr(res, "category", "other"))
    subcategory = getattr(res, "subcategory", None)
    content_type = str(getattr(res, "content_type", "news"))
    return category, subcategory, content_type


def predict_record(
    record: dict[str, Any],
    gazetteer: GeoGazetteer,
    *,
    embedding: Sequence[float] | None = None,
    emb_classifier: EmbeddingCategoryClassifier | None = None,
) -> EvalPrediction:
    """Run event_time, geocoder, and classifier on a single gold/fixture record."""
    pub_raw = record.get("published_time") or "2026-11-26T10:00:00+06:00"
    published_dt = _parse_iso_bst(str(pub_raw))

    evt_dt, evt_conf, evt_ev = _run_event_time(record, published_dt)
    geo = gazetteer.geocode(
        str(record.get("title", "")),
        str(record.get("body", "")),
        language=str(record.get("language", "bn")),
    )
    cat, subcat, ctype = _run_classifier(
        record, embedding=embedding, emb_classifier=emb_classifier
    )
    return EvalPrediction(
        event_time=evt_dt.astimezone(BST) if evt_dt.tzinfo else evt_dt.replace(tzinfo=BST),
        event_time_confidence=evt_conf,
        event_time_evidence=evt_ev,
        location_precision=geo.location_precision,
        district_id=geo.district_id,
        upazila_id=geo.upazila_id,
        category=cat,
        subcategory=subcat,
        content_type=ctype,
    )


def _safe_div(num: float, den: float) -> float:
    return (num / den) if den else 0.0


def _compute_binary_prf(tp: int, fp: int, fn: int) -> tuple[float, float, float]:
    prec = _safe_div(tp, tp + fp)
    rec = _safe_div(tp, tp + fn)
    f1 = _safe_div(2 * prec * rec, prec + rec)
    return prec, rec, f1


def evaluate_records(
    records: list[dict[str, Any]],
    gazetteer: GeoGazetteer | None = None,
    *,
    embeddings: Sequence[Sequence[float]] | None = None,
    emb_classifier: EmbeddingCategoryClassifier | None = None,
) -> dict[str, Any]:
    """Run pipeline modules over records and compute per-field metrics & confusion matrix."""
    gz = gazetteer or GeoGazetteer.from_json()

    # Event-time counters
    et_total = 0
    et_within_tol = 0
    et_same_date = 0
    et_tp = et_fp = et_fn = 0

    # District counters (National encoded as "National" or "__none__")
    dist_total = 0
    dist_exact = 0
    dist_tp = dist_fp = dist_fn = 0

    # Upazila counters
    upz_total = 0
    upz_exact = 0
    upz_tp = upz_fp = upz_fn = 0

    # Category counters + confusion matrix
    cat_total = 0
    cat_correct = 0
    cat_confusion: dict[str, Counter[str]] = defaultdict(Counter)
    cat_labels_seen: set[str] = set()

    # Content type counters
    ct_total = 0
    ct_correct = 0
    ct_news_tp = ct_news_fp = ct_news_fn = 0

    for idx, rec in enumerate(records):
        vec = embeddings[idx] if embeddings is not None and idx < len(embeddings) else None
        pred = predict_record(rec, gz, embedding=vec, emb_classifier=emb_classifier)

        # 1. Event time
        gold_et_raw = _normalize_optional_label(rec.get("gold_event_time"))
        if gold_et_raw is not None:
            et_total += 1
            pred_extracted = pred.event_time_confidence != "fallback"
            if gold_et_raw.lower() == "fallback":
                if not pred_extracted:
                    et_within_tol += 1
                    et_same_date += 1
                else:
                    et_fp += 1
            else:
                gold_dt = _parse_iso_bst(gold_et_raw)
                delta_min = abs((pred.event_time - gold_dt).total_seconds()) / 60.0
                within = delta_min <= EVENT_TIME_TOLERANCE_MINUTES
                if within:
                    et_within_tol += 1
                if pred.event_time.date() == gold_dt.date():
                    et_same_date += 1
                if pred_extracted and within:
                    et_tp += 1
                elif pred_extracted and not within:
                    et_fp += 1
                    et_fn += 1
                elif not pred_extracted:
                    et_fn += 1

        # 2. District ID
        if "gold_district_id" in rec and rec["gold_district_id"] is not None:
            raw_gd = str(rec["gold_district_id"]).strip()
            gold_dist = None if raw_gd in ("", "National", "NONE", "none") else raw_gd
            dist_total += 1
            if pred.district_id == gold_dist:
                dist_exact += 1
            if gold_dist is not None and pred.district_id == gold_dist:
                dist_tp += 1
            else:
                if pred.district_id is not None:
                    dist_fp += 1
                if gold_dist is not None:
                    dist_fn += 1

        # 3. Upazila ID
        if "gold_upazila_id" in rec and rec["gold_upazila_id"] is not None:
            raw_gu = str(rec["gold_upazila_id"]).strip()
            gold_upz = None if raw_gu in ("", "NONE", "none", "National") else raw_gu
            upz_total += 1
            if pred.upazila_id == gold_upz:
                upz_exact += 1
            if gold_upz is not None and pred.upazila_id == gold_upz:
                upz_tp += 1
            else:
                if pred.upazila_id is not None:
                    upz_fp += 1
                if gold_upz is not None:
                    upz_fn += 1

        # 4. Category
        gold_cat = _normalize_optional_label(rec.get("gold_category"))
        if gold_cat is not None:
            cat_total += 1
            cat_labels_seen.add(gold_cat)
            cat_labels_seen.add(pred.category)
            cat_confusion[gold_cat][pred.category] += 1
            if pred.category == gold_cat:
                cat_correct += 1

        # 5. Content type
        gold_ct = _normalize_optional_label(rec.get("gold_content_type"))
        if gold_ct is not None:
            ct_total += 1
            if pred.content_type == gold_ct:
                ct_correct += 1
            if gold_ct == "news" and pred.content_type == "news":
                ct_news_tp += 1
            elif gold_ct != "news" and pred.content_type == "news":
                ct_news_fp += 1
            elif gold_ct == "news" and pred.content_type != "news":
                ct_news_fn += 1

    # Macro P/R/F1 for category
    ordered_cats = [c for c in NEWS_CATEGORIES if c in cat_labels_seen] + sorted(
        cat_labels_seen - set(NEWS_CATEGORIES)
    )
    cat_per_class: dict[str, dict[str, float]] = {}
    for label in ordered_cats:
        tp = cat_confusion[label][label]
        fp = sum(cat_confusion[g][label] for g in ordered_cats if g != label)
        fn = sum(cat_confusion[label][p] for p in ordered_cats if p != label)
        p, r, f1 = _compute_binary_prf(tp, fp, fn)
        cat_per_class[label] = {"precision": p, "recall": r, "f1": f1, "support": tp + fn}

    macro_p = _safe_div(sum(v["precision"] for v in cat_per_class.values()), len(cat_per_class))
    macro_r = _safe_div(sum(v["recall"] for v in cat_per_class.values()), len(cat_per_class))
    macro_f1 = _safe_div(sum(v["f1"] for v in cat_per_class.values()), len(cat_per_class))

    et_p, et_r, et_f1 = _compute_binary_prf(et_tp, et_fp, et_fn)
    d_p, d_r, d_f1 = _compute_binary_prf(dist_tp, dist_fp, dist_fn)
    u_p, u_r, u_f1 = _compute_binary_prf(upz_tp, upz_fp, upz_fn)
    ct_p, ct_r, ct_f1 = _compute_binary_prf(ct_news_tp, ct_news_fp, ct_news_fn)

    return {
        "total_records": len(records),
        "event_time": {
            "evaluated": et_total,
            "accuracy_within_30m": _safe_div(et_within_tol, et_total),
            "same_bst_date_accuracy": _safe_div(et_same_date, et_total),
            "precision": et_p,
            "recall": et_r,
            "f1": et_f1,
        },
        "district": {
            "evaluated": dist_total,
            "accuracy": _safe_div(dist_exact, dist_total),
            "precision": d_p,
            "recall": d_r,
            "f1": d_f1,
        },
        "upazila": {
            "evaluated": upz_total,
            "accuracy": _safe_div(upz_exact, upz_total),
            "precision": u_p,
            "recall": u_r,
            "f1": u_f1,
        },
        "category": {
            "evaluated": cat_total,
            "accuracy": _safe_div(cat_correct, cat_total),
            "macro_precision": macro_p,
            "macro_recall": macro_r,
            "macro_f1": macro_f1,
            "per_class": cat_per_class,
            "labels": ordered_cats,
            "confusion": {g: dict(cat_confusion[g]) for g in ordered_cats},
        },
        "content_type": {
            "evaluated": ct_total,
            "accuracy": _safe_div(ct_correct, ct_total),
            "news_precision": ct_p,
            "news_recall": ct_r,
            "news_f1": ct_f1,
        },
    }


def format_report(metrics: dict[str, Any]) -> str:
    """Format evaluation metrics and category confusion matrix as a readable table."""
    lines: list[str] = []
    lines.append(f"=== Pipeline Evaluation Report (records={metrics['total_records']}) ===")

    et = metrics["event_time"]
    lines.append(
        f"event_time  (n={et['evaluated']:>3}): "
        f"acc@30m={et['accuracy_within_30m']:.3f}  "
        f"date_acc={et['same_bst_date_accuracy']:.3f}  "
        f"P={et['precision']:.3f}  R={et['recall']:.3f}  F1={et['f1']:.3f}"
    )

    dist = metrics["district"]
    lines.append(
        f"district_id (n={dist['evaluated']:>3}): "
        f"acc={dist['accuracy']:.3f}  "
        f"P={dist['precision']:.3f}  R={dist['recall']:.3f}  F1={dist['f1']:.3f}"
    )

    upz = metrics["upazila"]
    lines.append(
        f"upazila_id  (n={upz['evaluated']:>3}): "
        f"acc={upz['accuracy']:.3f}  "
        f"P={upz['precision']:.3f}  R={upz['recall']:.3f}  F1={upz['f1']:.3f}"
    )

    cat = metrics["category"]
    lines.append(
        f"category    (n={cat['evaluated']:>3}): "
        f"acc={cat['accuracy']:.3f}  "
        f"macro_P={cat['macro_precision']:.3f}  "
        f"macro_R={cat['macro_recall']:.3f}  "
        f"macro_F1={cat['macro_f1']:.3f}"
    )

    ct = metrics["content_type"]
    lines.append(
        f"content_type(n={ct['evaluated']:>3}): "
        f"acc={ct['accuracy']:.3f}  "
        f"news_P={ct['news_precision']:.3f}  "
        f"news_R={ct['news_recall']:.3f}  "
        f"news_F1={ct['news_f1']:.3f}"
    )

    labels: list[str] = cat["labels"]
    if labels:
        lines.append("")
        lines.append("Category Confusion Matrix (rows=gold, cols=pred):")
        col_w = max(8, max(len(lbl) for lbl in labels) + 1)
        header = f"{'gold \\ pred':<{col_w}}" + "".join(f"{lbl:>{col_w}}" for lbl in labels)
        lines.append(header)
        lines.append("-" * len(header))
        confusion: dict[str, dict[str, int]] = cat["confusion"]
        for g in labels:
            row_counts = "".join(f"{confusion.get(g, {}).get(p, 0):>{col_w}}" for p in labels)
            lines.append(f"{g:<{col_w}}{row_counts}")

    return "\n".join(lines)


def _smoke_fixture_records() -> list[dict[str, Any]]:
    """Built-in tiny synthetic bilingual fixture for offline --smoke verification."""
    return [
        {
            "article_id": "smoke-1",
            "outlet_id": "prothom-alo",
            "language": "bn",
            "url": "https://www.prothomalo.com/bangladesh/district/smoke-1",
            "title": "যমুনা সেতুতে ট্রাক বিকল, ১৪ কিলোমিটার যানজট",
            "body": "টাঙ্গাইলের কালিহাতী উপজেলায় আজ সকাল সাড়ে ৮টার দিকে ট্রাক বিকল হওয়ায় মহাসড়কে যানজট তৈরি হয়।",
            "published_time": "2026-11-26T10:15:00+06:00",
            "body_quality": "full",
            "rss_categories": ["Bangladesh"],
            "gold_event_time": "2026-11-26T08:30:00+06:00",
            "gold_district_id": "BD3093",
            "gold_upazila_id": "BD30930047",
            "gold_category": "transport",
            "gold_content_type": "news",
        },
        {
            "article_id": "smoke-2",
            "outlet_id": "thedailystar",
            "language": "en",
            "url": "https://www.thedailystar.net/news/bangladesh/smoke-2",
            "title": "Heavy rainfall triggers flash flood in Sylhet",
            "body": (
                "Continuous rainfall since 6:00 AM inundated low-lying areas "
                "of Sylhet district."
            ),
            "published_time": "2026-11-26T11:00:00+06:00",
            "body_quality": "full",
            "rss_categories": ["Environment"],
            "gold_event_time": "2026-11-26T06:00:00+06:00",
            "gold_district_id": "BD6091",
            "gold_upazila_id": "NONE",
            "gold_category": "weather_disaster",
            "gold_content_type": "news",
        },
        {
            "article_id": "smoke-3",
            "outlet_id": "tbs",
            "language": "en",
            "url": "https://www.tbsnews.net/economy/smoke-3",
            "title": "Bangladesh Bank updates policy rate to curb inflation",
            "body": (
                "Staff Correspondent, Dhaka: The central bank announced monetary "
                "measures to support export and remittance inflows."
            ),
            "published_time": "2026-11-26T15:00:00+06:00",
            "body_quality": "full",
            "rss_categories": ["Economy"],
            "gold_event_time": "fallback",
            "gold_district_id": "National",
            "gold_upazila_id": "NONE",
            "gold_category": "economy",
            "gold_content_type": "news",
        },
        {
            "article_id": "smoke-4",
            "outlet_id": "jugantor",
            "language": "bn",
            "url": "https://www.jugantor.com/country-news/smoke-4",
            "title": "চট্টগ্রামে ডাকাতির অভিযোগে তিনজন গ্রেপ্তার",
            "body": "চট্টগ্রাম জেলায় রাত ১০টার দিকে পুলিশ অভিযান চালিয়ে তিনজনকে গ্রেপ্তার করেছে।",
            "published_time": "2026-11-26T23:30:00+06:00",
            "body_quality": "full",
            "rss_categories": ["Crime"],
            "gold_event_time": "2026-11-26T22:00:00+06:00",
            "gold_district_id": "BD2015",
            "gold_upazila_id": "NONE",
            "gold_category": "crime",
            "gold_content_type": "news",
        },
        {
            "article_id": "smoke-5",
            "outlet_id": "bdnews24",
            "language": "en",
            "url": "https://bdnews24.com/health/smoke-5",
            "title": "Dengue hospital admissions rise in Chattogram",
            "body": (
                "Doctors at the hospital reported new dengue patients admitted "
                "at 2:30 PM in Chattogram."
            ),
            "published_time": "2026-11-26T17:00:00+06:00",
            "body_quality": "full",
            "rss_categories": ["Health"],
            "gold_event_time": "2026-11-26T14:30:00+06:00",
            "gold_district_id": "BD2015",
            "gold_upazila_id": "NONE",
            "gold_category": "health",
            "gold_content_type": "news",
        },
        {
            "article_id": "smoke-6",
            "outlet_id": "prothom-alo",
            "language": "bn",
            "url": "https://www.prothomalo.com/opinion/column/smoke-6",
            "title": "মতামত: নগর পরিকল্পনায় নতুন ভাবনা দরকার",
            "body": "লেখক: নগর গবেষণা বিশেষজ্ঞ। দেশের নগরায়ন ও নাগরিক সেবা নিয়ে দীর্ঘমেয়াদি পরিকল্পনা জরুরি।",
            "published_time": "2026-11-26T12:00:00+06:00",
            "body_quality": "full",
            "rss_categories": ["Opinion"],
            "gold_event_time": "fallback",
            "gold_district_id": "National",
            "gold_upazila_id": "NONE",
            "gold_category": "civic",
            "gold_content_type": "opinion",
        },
    ]


def _infer_body_quality(body_quality: str, url: str, body: str) -> str:
    """Infer whether an exported record is a full article or short RSS/GNews snippet."""
    if body_quality != "full":
        return body_quality
    if url.startswith("https://news.google.com/rss/articles/") or len(body.strip()) < 120:
        return "snippet"
    return "full"


def _round_robin_stratified(
    records: list[dict[str, Any]],
    limit: int,
    rng: random.Random,
) -> list[dict[str, Any]]:
    """Sample round-robin across (language, outlet_id) buckets with deterministic shuffling."""
    if limit <= 0 or not records:
        return []

    buckets: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for rec in records:
        buckets[(str(rec.get("language", "")), str(rec.get("outlet_id", "")))].append(rec)

    bucket_keys = sorted(buckets.keys())
    for key in bucket_keys:
        rng.shuffle(buckets[key])

    selected: list[dict[str, Any]] = []
    idx = 0
    while len(selected) < limit and bucket_keys:
        next_keys: list[tuple[str, str]] = []
        for key in bucket_keys:
            if len(selected) >= limit:
                break
            items = buckets[key]
            if idx < len(items):
                selected.append(items[idx])
                if idx + 1 < len(items):
                    next_keys.append(key)
        bucket_keys = next_keys
        idx += 1
    return selected


def select_targeted_records(
    records: list[dict[str, Any]],
    *,
    limit: int,
    holdout: int = 0,
    seed: int = 42,
    gazetteer: GeoGazetteer | None = None,
) -> list[dict[str, Any]]:
    """Select an unbiased blind `test` holdout plus a targeted `dev` calibration set."""
    clean = [
        rec
        for rec in records
        if not is_junk_section_page(str(rec.get("title", "")), str(rec.get("body", "")))
    ]
    if not clean or limit <= 0:
        return []

    rng = random.Random(seed)
    gz = gazetteer or GeoGazetteer.from_json()

    selected_ids: set[str] = set()
    test_records: list[dict[str, Any]] = []
    if holdout > 0:
        test_limit = min(holdout, limit, len(clean))
        for rec in _round_robin_stratified(clean, test_limit, rng):
            aid = str(rec["article_id"])
            if aid in selected_ids:
                continue
            selected_ids.add(aid)
            tagged = dict(rec)
            tagged["split"] = "test"
            test_records.append(tagged)

    dev_limit = min(max(0, limit - len(test_records)), len(clean) - len(test_records))
    remaining = [rec for rec in clean if str(rec["article_id"]) not in selected_ids]

    rare_or_non_news: list[dict[str, Any]] = []
    full_body_rest: list[dict[str, Any]] = []
    time_or_upazila_rest: list[dict[str, Any]] = []
    fallback_rest: list[dict[str, Any]] = []

    for rec in remaining:
        pred = predict_record(rec, gz)
        if pred.category in _RARE_CATEGORIES or pred.content_type != "news":
            rare_or_non_news.append(rec)
        elif rec.get("body_quality") == "full":
            full_body_rest.append(rec)
        elif pred.event_time_confidence != "fallback" or pred.upazila_id is not None:
            time_or_upazila_rest.append(rec)
        else:
            fallback_rest.append(rec)

    def _shuffle_full_first(bucket: list[dict[str, Any]]) -> list[dict[str, Any]]:
        full = [r for r in bucket if r.get("body_quality") == "full"]
        snip = [r for r in bucket if r.get("body_quality") != "full"]
        rng.shuffle(full)
        rng.shuffle(snip)
        return full + snip

    dev_records: list[dict[str, Any]] = []

    def _take_from(items: list[dict[str, Any]]) -> None:
        for rec in items:
            if len(dev_records) >= dev_limit:
                break
            aid = str(rec["article_id"])
            if aid in selected_ids:
                continue
            selected_ids.add(aid)
            tagged = dict(rec)
            tagged["split"] = "dev"
            dev_records.append(tagged)

    for bucket in (rare_or_non_news, full_body_rest, time_or_upazila_rest):
        _take_from(_shuffle_full_first(bucket))

    if len(dev_records) < dev_limit:
        leftovers = [r for r in fallback_rest if str(r["article_id"]) not in selected_ids]
        need = dev_limit - len(dev_records)
        _take_from(_round_robin_stratified(leftovers, need, rng))

    combined = dev_records + test_records
    rng.shuffle(combined)
    return combined


def _load_excluded_ids(exclude_paths: list[Path] | None) -> set[str]:
    excluded: set[str] = set()
    for path in exclude_paths or []:
        if not path.exists():
            continue
        for rec in load_jsonl(path):
            aid = rec.get("article_id")
            if aid:
                excluded.add(str(aid))
    return excluded


async def export_stratified_sample(
    out_path: Path,
    limit: int,
    *,
    exclude_paths: list[Path] | None = None,
    targeted: bool = False,
    holdout: int = 0,
    seed: int = 42,
) -> dict[str, Any]:
    """Export a stratified (or targeted + holdout) real-article sample to a gold template JSONL."""
    from sqlalchemy import select

    from app.db.models import NewsArticle, NewsCluster
    from app.db.session import AsyncSessionLocal, engine

    excluded_ids = _load_excluded_ids(exclude_paths)

    try:
        async with AsyncSessionLocal() as session:
            mock_cids = set(
                (
                    await session.execute(
                        select(NewsCluster.id).where(NewsCluster.is_seeded_mock.is_(True))
                    )
                )
                .scalars()
                .all()
            )
            stmt = select(NewsArticle).order_by(NewsArticle.published_time.desc())
            if not exclude_paths and not targeted:
                stmt = stmt.limit(max(limit * 10, 3000))
            rows = list((await session.execute(stmt)).scalars().all())
    finally:
        await engine.dispose()

    candidates: list[dict[str, Any]] = []
    for art in rows:
        aid = str(art.id)
        if aid in excluded_ids:
            continue
        if art.cluster_id is not None and art.cluster_id in mock_cids:
            continue
        body_text = art.body or ""
        if is_junk_section_page(art.title, body_text):
            continue
        pub_bst = (
            art.published_time.astimezone(BST)
            if art.published_time.tzinfo
            else art.published_time.replace(tzinfo=BST)
        )
        raw_bq = str(getattr(art, "body_quality", "full") or "full")
        candidates.append(
            {
                "article_id": aid,
                "outlet_id": art.outlet_id,
                "language": art.language,
                "url": art.url,
                "title": art.title,
                "body": body_text,
                "published_time": pub_bst.isoformat(),
                "body_quality": _infer_body_quality(raw_bq, art.url, body_text),
                "rss_categories": list(getattr(art, "rss_categories", []) or []),
                "gold_event_time": None,
                "gold_district_id": None,
                "gold_upazila_id": None,
                "gold_category": None,
                "gold_content_type": None,
            }
        )

    rng = random.Random(seed)
    if targeted:
        selected = select_targeted_records(candidates, limit=limit, holdout=holdout, seed=seed)
    else:
        selected = _round_robin_stratified(candidates, limit, rng)
        if holdout > 0:
            test_count = min(holdout, len(selected))
            tagged_selected: list[dict[str, Any]] = []
            for idx, rec in enumerate(selected):
                tagged = dict(rec)
                tagged["split"] = "test" if idx < test_count else "dev"
                tagged_selected.append(tagged)
            rng.shuffle(tagged_selected)
            selected = tagged_selected

    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", encoding="utf-8") as fh:
        for record in selected:
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")

    lang_counts = Counter(str(r.get("language", "")) for r in selected)
    full_count = sum(1 for r in selected if r.get("body_quality") == "full")
    snip_count = len(selected) - full_count
    dev_count = sum(1 for r in selected if r.get("split") == "dev")
    test_count = sum(1 for r in selected if r.get("split") == "test")
    outlet_count = len({str(r.get("outlet_id", "")) for r in selected})

    return {
        "count": len(selected),
        "dev": dev_count,
        "test": test_count,
        "full_body": full_count,
        "snippet": snip_count,
        "languages": dict(lang_counts),
        "outlets": outlet_count,
    }


def load_jsonl(path: Path) -> list[dict[str, Any]]:
    """Read non-empty JSONL lines from disk."""
    records: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            stripped = line.strip()
            if stripped:
                records.append(json.loads(stripped))
    return records


class _UnionFind:
    """Disjoint-set structure for connected event components in B-Cubed evaluation."""

    def __init__(self, items: Sequence[str]) -> None:
        self.parent: dict[str, str] = {item: item for item in items}

    def find(self, item: str) -> str:
        root = item
        while self.parent[root] != root:
            root = self.parent[root]
        curr = item
        while self.parent[curr] != root:
            nxt = self.parent[curr]
            self.parent[curr] = root
            curr = nxt
        return root

    def union(self, a: str, b: str) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self.parent[rb] = ra

    def components(self) -> dict[str, set[str]]:
        groups: dict[str, set[str]] = defaultdict(set)
        for item in self.parent:
            groups[self.find(item)].add(item)
        return dict(groups)


def compute_bcubed(
    items: Sequence[str],
    gold_edges: Sequence[tuple[str, str]],
    pred_edges: Sequence[tuple[str, str]],
) -> dict[str, float]:
    """Compute Bagga & Baldwin (1998) B-Cubed Precision, Recall, and F1 over components."""
    unique_items = list(dict.fromkeys(items))
    if not unique_items:
        return {"precision": 0.0, "recall": 0.0, "f1": 0.0, "items": 0.0}

    uf_gold = _UnionFind(unique_items)
    for a, b in gold_edges:
        if a in uf_gold.parent and b in uf_gold.parent:
            uf_gold.union(a, b)

    uf_pred = _UnionFind(unique_items)
    for a, b in pred_edges:
        if a in uf_pred.parent and b in uf_pred.parent:
            uf_pred.union(a, b)

    gold_groups = uf_gold.components()
    pred_groups = uf_pred.components()

    p_sum = 0.0
    r_sum = 0.0
    for item in unique_items:
        g_set = gold_groups[uf_gold.find(item)]
        p_set = pred_groups[uf_pred.find(item)]
        inter = len(g_set & p_set)
        p_sum += _safe_div(inter, len(p_set))
        r_sum += _safe_div(inter, len(g_set))

    prec = _safe_div(p_sum, len(unique_items))
    rec = _safe_div(r_sum, len(unique_items))
    f1 = _safe_div(2.0 * prec * rec, prec + rec)
    return {
        "precision": prec,
        "recall": rec,
        "f1": f1,
        "items": float(len(unique_items)),
        "gold_components": float(len(gold_groups)),
        "pred_components": float(len(pred_groups)),
    }


def _load_outlet_metadata() -> dict[str, dict[str, str]]:
    """Load seed/outlets.json metadata keyed by outlet_id for headline cleaning."""
    outlets_path = Path(__file__).resolve().parents[2] / "seed" / "outlets.json"
    if not outlets_path.is_file():
        return {}
    raw = json.loads(outlets_path.read_text(encoding="utf-8"))
    meta: dict[str, dict[str, str]] = {}
    for item in raw:
        oid = str(item.get("id", "")).strip()
        if oid:
            meta[oid] = {
                "name_en": str(item.get("name_en") or ""),
                "name_bn": str(item.get("name_bn") or ""),
                "domain": str(item.get("domain") or ""),
            }
    return meta


def _clean_title_for_clustering(
    title: str,
    outlet_id: str,
    outlet_meta: dict[str, dict[str, str]],
) -> str:
    """Clean headline using normalize.clean_headline_for_matching when available."""
    import app.pipeline.normalize as norm_mod

    cleaner = getattr(norm_mod, "clean_headline_for_matching", None)
    om = outlet_meta.get(outlet_id, {})
    if callable(cleaner):
        return str(
            cleaner(
                title,
                outlet_name_en=om.get("name_en") or None,
                outlet_name_bn=om.get("name_bn") or None,
                domain=om.get("domain") or None,
            )
        )
    return normalize_bangla(title)


class _OfflineHashEmbedder:
    """Fast deterministic word + char-3gram hashed unit-vector embedder for offline tests."""

    dim: int = 1024

    def encode(self, texts: list[str]) -> list[list[float]]:
        out: list[list[float]] = []
        for text in texts:
            vec = np.zeros(self.dim, dtype=np.float32)
            normed = normalize_bangla(text).lower()
            words = [w for w in normed.split() if len(w) >= 2]
            features: list[str] = list(words)
            compact = " ".join(words)
            for i in range(max(0, len(compact) - 2)):
                features.append(f"c:{compact[i : i + 3]}")
            if not features:
                features = [normed or "empty"]
            for feat in features:
                digest = hashlib.sha256(feat.encode("utf-8")).digest()
                idx = int.from_bytes(digest[:4], "little") % self.dim
                sign = 1.0 if (digest[4] & 1) == 0 else -1.0
                weight = 1.0 if not feat.startswith("c:") else 0.35
                vec[idx] += sign * weight
            norm = float(np.linalg.norm(vec))
            if norm > 0.0:
                vec /= norm
            else:
                vec[0] = 1.0
            out.append(vec.tolist())
        return out


def _article_key(side: dict[str, Any]) -> str:
    aid = side.get("article_id")
    if aid:
        return str(aid)
    raw = f"{side.get('outlet_id', '')}|{side.get('published_time', '')}|{side.get('title', '')}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:16]


def _cosine_sim(v1: Sequence[float], v2: Sequence[float]) -> float:
    a = np.asarray(v1, dtype=np.float32)
    b = np.asarray(v2, dtype=np.float32)
    denom = float(np.linalg.norm(a) * np.linalg.norm(b))
    if denom <= 0.0:
        return 0.0
    return float(np.dot(a, b) / denom)


def _is_snippet_side(side: dict[str, Any], title_clean: str, body_norm: str) -> bool:
    bq = str(side.get("body_quality") or "").strip().lower()
    if bq == "snippet":
        return True
    if len(body_norm) < 240:
        return True
    return len(body_norm) <= len(title_clean) + 25


def _score_pair_clustering(
    earlier: dict[str, Any],
    newer: dict[str, Any],
    *,
    title_clean_earlier: str,
    title_clean_newer: str,
    body_norm_earlier: str,
    body_norm_newer: str,
    tvec_earlier: Sequence[float],
    bvec_earlier: Sequence[float],
    tvec_newer: Sequence[float],
    bvec_newer: Sequence[float],
    verifier: Any | None = None,
) -> tuple[str, bool]:
    """Predict pair decision ('SAME_EVENT' | 'FOLLOWUP' | 'DIFFERENT') and backward-link check.

    Mirrors `find_matching_cluster_detailed` + `find_parent_cluster` from
    `app.pipeline.dedup_cluster` and `app.pipeline.pair_verifier` directly.
    Here `earlier` plays the role of an existing cluster and `newer` is the incoming article.
    """
    from app.pipeline.dedup_cluster import (
        CLUSTER_AUTO_MERGE_CROSS,
        CLUSTER_AUTO_MERGE_MONO,
        CLUSTER_GREY_ZONE_CROSS,
        CLUSTER_GREY_ZONE_MONO,
        DHAKA_DISTRICT_ID,
        PARENT_MIN_SCORE_CROSS_GEO_CROSS,
        PARENT_MIN_SCORE_CROSS_GEO_MONO,
        PARENT_MIN_SCORE_SAME_GEO_CROSS,
        PARENT_MIN_SCORE_SAME_GEO_MONO,
        compute_semantic_score,
        is_cross_lingual_pair,
    )
    from app.pipeline.pair_verifier import (
        PairContext,
        RuleBasedPairVerifier,
        compute_anchor_delta,
        detect_stage_shift,
        extract_entity_tokens,
        extract_significant_numbers,
        has_referral_cue,
    )

    pub_cl = _parse_iso_bst(str(earlier["published_time"]))
    pub_art = _parse_iso_bst(str(newer["published_time"]))
    is_causal = pub_cl <= pub_art

    cos_title = _cosine_sim(tvec_earlier, tvec_newer)
    cos_body = _cosine_sim(bvec_earlier, bvec_newer)

    bq_art = (
        "snippet"
        if _is_snippet_side(newer, title_clean_newer, body_norm_newer)
        else "full"
    )
    bq_cl = (
        "snippet"
        if _is_snippet_side(earlier, title_clean_earlier, body_norm_earlier)
        else "full"
    )
    eff_bq = "snippet" if (bq_art == "snippet" or bq_cl == "snippet") else "full"
    eff_body_len = min(len(body_norm_newer), len(body_norm_earlier))

    sem_score = compute_semantic_score(
        cos_body=cos_body,
        cos_title=cos_title,
        body_quality=eff_bq,
        body_len=eff_body_len,
    )
    lang_art = str(newer.get("language", "bn"))
    lang_cl = str(earlier.get("language", "bn"))
    is_cross = is_cross_lingual_pair(lang_art, [lang_cl])

    dist_art = newer.get("district_id")
    dist_cl = earlier.get("district_id")
    upz_art = newer.get("upazila_id")
    upz_cl = earlier.get("upazila_id")
    ext_art = list(newer.get("extracted_district_ids") or ([dist_art] if dist_art else []))
    ment_cl = list(earlier.get("extracted_district_ids") or ([dist_cl] if dist_cl else []))

    anchor_delta, reaction_mismatch = compute_anchor_delta(
        title_a=title_clean_newer,
        body_a=body_norm_newer,
        district_a=dist_art,
        extracted_districts_a=ext_art,
        title_b=title_clean_earlier,
        body_b=body_norm_earlier,
        district_b=dist_cl,
        mentioned_districts_b=ment_cl,
    )
    adj_score = sem_score + anchor_delta

    auto_thresh = CLUSTER_AUTO_MERGE_CROSS if is_cross else CLUSTER_AUTO_MERGE_MONO
    grey_thresh = CLUSTER_GREY_ZONE_CROSS if is_cross else CLUSTER_GREY_ZONE_MONO

    # 1. Reaction / protest veto -> NEVER merge; link as follow-up only when causal.
    if reaction_mismatch:
        if adj_score >= max(0.65, grey_thresh - 0.03) and is_causal:
            return "FOLLOWUP", False
        # Still check Tier A / Tier B chronological parent below if causal
        return _eval_parent_fallback(
            is_causal=is_causal,
            is_cross=is_cross,
            sem_score=sem_score,
            dist_art=dist_art,
            dist_cl=dist_cl,
            ext_art=ext_art,
            ment_cl=ment_cl,
            title_art=title_clean_newer,
            body_art=body_norm_newer,
            title_cl=title_clean_earlier,
            body_cl=body_norm_earlier,
            dhaka_id=DHAKA_DISTRICT_ID,
            min_same_mono=PARENT_MIN_SCORE_SAME_GEO_MONO,
            min_same_cross=PARENT_MIN_SCORE_SAME_GEO_CROSS,
            min_cross_mono=PARENT_MIN_SCORE_CROSS_GEO_MONO,
            min_cross_cross=PARENT_MIN_SCORE_CROSS_GEO_CROSS,
            extract_entity_tokens_fn=extract_entity_tokens,
            extract_significant_numbers_fn=extract_significant_numbers,
        )

    # 2. Geo conflict & referral relaxation guard (mirrors _passes_geo_guard).
    is_multi_district = len(set(ext_art)) >= 3
    upazila_conflict = upz_art is not None and upz_cl is not None and upz_art != upz_cl
    district_conflict = (
        not is_multi_district
        and dist_art is not None
        and dist_cl is not None
        and dist_art != dist_cl
    )
    geo_ok = True
    if upazila_conflict or district_conflict:
        ext_set = set(ext_art) | ({dist_art} if dist_art else set())
        ment_set = set(ment_cl) | ({dist_cl} if dist_cl else set())
        shares_district = bool(ext_set & ment_set)
        referral_relaxed = (
            shares_district
            and cos_title >= 0.83
            and (
                has_referral_cue(title_clean_newer, body_norm_newer)
                or has_referral_cue(title_clean_earlier, body_norm_earlier)
            )
        )
        if referral_relaxed:
            geo_ok = True
        elif upazila_conflict:
            geo_ok = adj_score >= 0.88 and not district_conflict
        else:
            geo_ok = False

    if geo_ok:
        stage_shifted = (
            adj_score < 0.88
            and bool(title_clean_newer)
            and bool(title_clean_earlier)
            and detect_stage_shift(
                title_clean_newer,
                body_norm_newer,
                pub_art,
                title_clean_earlier,
                body_norm_earlier,
                pub_cl,
            )
        )
        if adj_score >= auto_thresh and not stage_shifted:
            return "SAME_EVENT", False

        if adj_score >= grey_thresh:
            rule_verifier = verifier if verifier is not None else RuleBasedPairVerifier()
            ctx = PairContext(
                title_a=title_clean_newer,
                body_a=body_norm_newer,
                lang_a=lang_art,
                pub_a=pub_art,
                district_a=dist_art,
                extracted_districts_a=ext_art,
                title_b=title_clean_earlier,
                body_b=body_norm_earlier,
                lang_b=lang_cl,
                pub_b=pub_cl,
                district_b=dist_cl,
                mentioned_districts_b=ment_cl,
                cos_title=cos_title,
                cos_body=cos_body,
                sem_score=sem_score,
            )
            if hasattr(rule_verifier, "decide_with_confidence"):
                v_dec, _ = rule_verifier.decide_with_confidence(ctx)
            else:
                v_dec = asyncio.run(rule_verifier.verify(None, ctx))
            if v_dec == "same_event":
                return "SAME_EVENT", False
            if v_dec == "followup" and is_causal:
                return "FOLLOWUP", False

    # 3. Chronological parent-cluster fallback (Tier A / Tier B).
    return _eval_parent_fallback(
        is_causal=is_causal,
        is_cross=is_cross,
        sem_score=sem_score,
        dist_art=dist_art,
        dist_cl=dist_cl,
        ext_art=ext_art,
        ment_cl=ment_cl,
        title_art=title_clean_newer,
        body_art=body_norm_newer,
        title_cl=title_clean_earlier,
        body_cl=body_norm_earlier,
        dhaka_id=DHAKA_DISTRICT_ID,
        min_same_mono=PARENT_MIN_SCORE_SAME_GEO_MONO,
        min_same_cross=PARENT_MIN_SCORE_SAME_GEO_CROSS,
        min_cross_mono=PARENT_MIN_SCORE_CROSS_GEO_MONO,
        min_cross_cross=PARENT_MIN_SCORE_CROSS_GEO_CROSS,
        extract_entity_tokens_fn=extract_entity_tokens,
        extract_significant_numbers_fn=extract_significant_numbers,
    )


def _eval_parent_fallback(
    *,
    is_causal: bool,
    is_cross: bool,
    sem_score: float,
    dist_art: str | None,
    dist_cl: str | None,
    ext_art: Sequence[str],
    ment_cl: Sequence[str],
    title_art: str,
    body_art: str,
    title_cl: str,
    body_cl: str,
    dhaka_id: str,
    min_same_mono: float,
    min_same_cross: float,
    min_cross_mono: float,
    min_cross_cross: float,
    extract_entity_tokens_fn: Any,
    extract_significant_numbers_fn: Any,
) -> tuple[str, bool]:
    """Mirror `find_parent_cluster` Tier A/Tier B causality & cross-district affinity."""
    if not is_causal:
        return "DIFFERENT", False

    is_same_geo = (dist_art is None and dist_cl is None) or (
        dist_art is not None and dist_art == dist_cl
    )
    if is_same_geo:
        min_score = min_same_cross if is_cross else min_same_mono
        if sem_score >= min_score:
            return "FOLLOWUP", False
        return "DIFFERENT", False

    ext_set = set(ext_art) | ({dist_art} if dist_art else set())
    ment_set = set(ment_cl) | ({dist_cl} if dist_cl else set())
    district_overlap = bool(ext_set & ment_set)
    dhaka_or_national_followup = dist_art in (None, dhaka_id) and dist_cl is not None
    if not (district_overlap or dhaka_or_national_followup):
        return "DIFFERENT", False

    art_ents = extract_entity_tokens_fn(title_art, body_art[:200])
    art_nums = extract_significant_numbers_fn(f"{title_art} {body_art[:200]}")
    cl_ents = extract_entity_tokens_fn(title_cl, body_cl[:200])
    cl_nums = extract_significant_numbers_fn(f"{title_cl} {body_cl[:200]}")
    if not ((art_ents & cl_ents) or (art_nums & cl_nums)):
        return "DIFFERENT", False

    min_score = min_cross_cross if is_cross else min_cross_mono
    if sem_score >= min_score:
        return "FOLLOWUP", False
    return "DIFFERENT", False


def evaluate_clustering_pairs(
    pairs: list[dict[str, Any]],
    *,
    use_embeddings: bool = False,
    embedder: Any | None = None,
) -> dict[str, Any]:
    """Evaluate pairwise clustering & follow-up threading metrics on labeled pairs."""
    from app.pipeline.dedup_cluster import BgeM3Embedder, build_embedding_text

    outlet_meta = _load_outlet_metadata()

    # Collect unique articles across all pairs for single batched encoding
    unique_articles: dict[str, dict[str, Any]] = {}
    for rec in pairs:
        for side_name in ("a", "b"):
            side = rec[side_name]
            key = _article_key(side)
            if key not in unique_articles:
                unique_articles[key] = side

    ordered_keys = list(unique_articles.keys())
    cleaned_titles: dict[str, str] = {}
    body_norms: dict[str, str] = {}
    is_snippets: dict[str, bool] = {}

    texts_to_encode: list[str] = []
    title_slot: dict[str, int] = {}
    body_slot: dict[str, int] = {}

    for key in ordered_keys:
        side = unique_articles[key]
        t_clean = _clean_title_for_clustering(
            str(side.get("title", "")),
            str(side.get("outlet_id", "")),
            outlet_meta,
        )
        b_norm = normalize_bangla(str(side.get("body", "")))
        snip = _is_snippet_side(side, t_clean, b_norm)
        cleaned_titles[key] = t_clean
        body_norms[key] = b_norm
        is_snippets[key] = snip

        t_idx = len(texts_to_encode)
        texts_to_encode.append(t_clean)
        title_slot[key] = t_idx
        if snip:
            body_slot[key] = t_idx
        else:
            b_idx = len(texts_to_encode)
            texts_to_encode.append(build_embedding_text(t_clean, b_norm))
            body_slot[key] = b_idx

    active_embedder = embedder
    if active_embedder is None:
        active_embedder = BgeM3Embedder() if use_embeddings else _OfflineHashEmbedder()

    encoded = active_embedder.encode(texts_to_encode) if texts_to_encode else []

    # Optionally instantiate deterministic RuleBasedPairVerifier if present
    verifier = None
    try:
        from app.pipeline.pair_verifier import RuleBasedPairVerifier

        verifier = RuleBasedPairVerifier()
    except ImportError:
        verifier = None

    # Metric accumulators
    slices = ("overall", "monolingual", "cross_lingual", "snippet_vs_full")
    same_counts: dict[str, dict[str, int]] = {
        s: {"tp": 0, "fp": 0, "fn": 0, "support": 0} for s in slices
    }
    fp_on_followup = 0
    fp_on_different = 0
    followup_total = 0
    followup_pred_followup = 0
    followup_pred_linked = 0
    backward_links = 0
    causality_checks = 0

    gold_same_edges: list[tuple[str, str]] = []
    pred_same_edges: list[tuple[str, str]] = []

    for rec in pairs:
        gold_label = str(rec["label"]).upper()
        is_xl = bool(rec.get("is_cross_lingual", False))
        is_sf = bool(rec.get("is_snippet_vs_full", False))
        ka = _article_key(rec["a"])
        kb = _article_key(rec["b"])

        pred_label, backward_flag = _score_pair_clustering(
            rec["a"],
            rec["b"],
            title_clean_earlier=cleaned_titles[ka],
            title_clean_newer=cleaned_titles[kb],
            body_norm_earlier=body_norms[ka],
            body_norm_newer=body_norms[kb],
            tvec_earlier=encoded[title_slot[ka]],
            bvec_earlier=encoded[body_slot[ka]],
            tvec_newer=encoded[title_slot[kb]],
            bvec_newer=encoded[body_slot[kb]],
            verifier=verifier,
        )
        if backward_flag:
            backward_links += 1

        # Also test temporal causality in reverse direction for non-zero dt pairs
        pub_a = _parse_iso_bst(str(rec["a"]["published_time"]))
        pub_b = _parse_iso_bst(str(rec["b"]["published_time"]))
        if pub_b > pub_a:
            causality_checks += 1
            rev_pred, rev_backward = _score_pair_clustering(
                rec["b"],
                rec["a"],
                title_clean_earlier=cleaned_titles[kb],
                title_clean_newer=cleaned_titles[ka],
                body_norm_earlier=body_norms[kb],
                body_norm_newer=body_norms[ka],
                tvec_earlier=encoded[title_slot[kb]],
                bvec_earlier=encoded[body_slot[kb]],
                tvec_newer=encoded[title_slot[ka]],
                bvec_newer=encoded[body_slot[ka]],
                verifier=verifier,
            )
            if rev_backward or rev_pred == "FOLLOWUP":
                # Reverse order (pub_b > pub_a) must NOT produce a backward parent link
                backward_links += 1

        if gold_label == "SAME_EVENT":
            gold_same_edges.append((ka, kb))
        if pred_label == "SAME_EVENT":
            pred_same_edges.append((ka, kb))

        active_slices = ["overall", "cross_lingual" if is_xl else "monolingual"]
        if is_sf:
            active_slices.append("snippet_vs_full")

        gold_is_same = gold_label == "SAME_EVENT"
        pred_is_same = pred_label == "SAME_EVENT"
        for sl in active_slices:
            if gold_is_same:
                same_counts[sl]["support"] += 1
            if gold_is_same and pred_is_same:
                same_counts[sl]["tp"] += 1
            elif not gold_is_same and pred_is_same:
                same_counts[sl]["fp"] += 1
            elif gold_is_same and not pred_is_same:
                same_counts[sl]["fn"] += 1

        if pred_is_same and gold_label == "FOLLOWUP":
            fp_on_followup += 1
        elif pred_is_same and gold_label == "DIFFERENT":
            fp_on_different += 1

        if gold_label == "FOLLOWUP":
            followup_total += 1
            if pred_label == "FOLLOWUP":
                followup_pred_followup += 1
                followup_pred_linked += 1
            elif pred_label == "SAME_EVENT":
                followup_pred_linked += 1

    same_metrics: dict[str, dict[str, float]] = {}
    for sl in slices:
        c = same_counts[sl]
        p, r, f1 = _compute_binary_prf(c["tp"], c["fp"], c["fn"])
        same_metrics[sl] = {
            "precision": p,
            "recall": r,
            "f1": f1,
            "tp": float(c["tp"]),
            "fp": float(c["fp"]),
            "fn": float(c["fn"]),
            "support": float(c["support"]),
        }

    bcubed = compute_bcubed(ordered_keys, gold_same_edges, pred_same_edges)

    return {
        "total_pairs": len(pairs),
        "unique_articles": len(ordered_keys),
        "encoded_vectors": len(texts_to_encode),
        "use_embeddings": use_embeddings,
        "same_event": same_metrics,
        "false_positives": {
            "on_followup": fp_on_followup,
            "on_different": fp_on_different,
        },
        "followup": {
            "evaluated": followup_total,
            "recall": _safe_div(followup_pred_followup, followup_total),
            "linked_recall": _safe_div(followup_pred_linked, followup_total),
            "causality_checks": causality_checks,
            "backward_links": backward_links,
            "backward_link_rate": _safe_div(backward_links, max(1, causality_checks)),
        },
        "bcubed": bcubed,
    }


def format_clustering_report(metrics: dict[str, Any]) -> str:
    """Format clustering evaluation metrics into a concise readable report."""
    mode = "bge-m3" if metrics["use_embeddings"] else "offline-hash"
    lines: list[str] = [
        f"=== Clustering Evaluation Report (pairs={metrics['total_pairs']}, "
        f"articles={metrics['unique_articles']}, "
        f"vectors={metrics['encoded_vectors']}, mode={mode}) ==="
    ]
    se = metrics["same_event"]
    for label, key in (
        ("SAME_EVENT overall     ", "overall"),
        ("SAME_EVENT monolingual ", "monolingual"),
        ("SAME_EVENT cross-ling  ", "cross_lingual"),
        ("SAME_EVENT snip-vs-full", "snippet_vs_full"),
    ):
        row = se[key]
        lines.append(
            f"{label} (n={int(row['support']):>3}): "
            f"P={row['precision']:.3f}  R={row['recall']:.3f}  F1={row['f1']:.3f}  "
            f"(TP={int(row['tp'])}, FP={int(row['fp'])}, FN={int(row['fn'])})"
        )
    fp = metrics["false_positives"]
    lines.append(
        f"SAME_EVENT FP breakdown : on_FOLLOWUP={fp['on_followup']}  "
        f"on_DIFFERENT={fp['on_different']}"
    )
    fu = metrics["followup"]
    lines.append(
        f"FOLLOWUP threading      (n={fu['evaluated']:>3}): "
        f"R={fu['recall']:.3f}  backward_links={fu['backward_links']}/{fu['causality_checks']} "
        f"({fu['backward_link_rate']:.3f})"
    )
    b3 = metrics["bcubed"]
    lines.append(
        f"B-Cubed components      (n={int(b3['items']):>3}): "
        f"P={b3['precision']:.3f}  R={b3['recall']:.3f}  F1={b3['f1']:.3f}  "
        f"(gold_c={int(b3['gold_components'])}, pred_c={int(b3['pred_components'])})"
    )
    return "\n".join(lines)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Step 0 gold dataset exporter and pipeline accuracy evaluator."
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--export",
        type=Path,
        metavar="OUT_JSONL",
        help="Export a stratified sample of real articles from DB to a gold template JSONL.",
    )
    mode.add_argument(
        "--eval",
        type=Path,
        metavar="GOLD_JSONL",
        help="Evaluate event_time, geocoder, and classifier against a labeled JSONL file.",
    )
    mode.add_argument(
        "--eval-clustering",
        type=Path,
        metavar="PAIRS_JSONL",
        help="Evaluate pairwise clustering, follow-up causality, and B-Cubed F1 on labeled pairs.",
    )
    mode.add_argument(
        "--smoke",
        action="store_true",
        help="Run evaluation on built-in synthetic bilingual fixture (offline, no DB required).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=300,
        help="Maximum articles to export in --export mode (default: 300).",
    )
    parser.add_argument(
        "--exclude",
        action="append",
        type=Path,
        default=None,
        metavar="JSONL",
        help="Exclude article_ids already present in an existing JSONL (repeatable).",
    )
    parser.add_argument(
        "--targeted",
        action="store_true",
        help="Prioritize rare categories, full bodies, and non-fallback times/upazilas in dev.",
    )
    parser.add_argument(
        "--holdout",
        type=int,
        default=0,
        help="Reserve N unbiased stratified articles tagged with split='test' (default: 0).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed for deterministic sampling and split interleaving (default: 42).",
    )
    parser.add_argument(
        "--split",
        choices=["all", "dev", "test"],
        default="all",
        help="Evaluate only records matching this split in --eval mode (default: all).",
    )
    parser.add_argument(
        "--use-embeddings",
        action="store_true",
        help="Fuse lexical classification with local bge-m3 ridge classifier in --eval mode.",
    )
    return parser


def _encode_for_eval(records: list[dict[str, Any]]) -> Any:
    """Resolve embeddings from DB cache first, encoding only missing rows with bge-m3."""
    from app.scripts.train_category_classifier import encode_records

    return encode_records(records)


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.export is not None:
        summary = asyncio.run(
            export_stratified_sample(
                args.export,
                limit=max(1, args.limit),
                exclude_paths=args.exclude,
                targeted=args.targeted,
                holdout=max(0, args.holdout),
                seed=args.seed,
            )
        )
        print(
            f"Exported {summary['count']} articles to {args.export} "
            f"(dev={summary['dev']}, test={summary['test']}, "
            f"full={summary['full_body']}, snippet={summary['snippet']}, "
            f"languages={summary['languages']}, outlets={summary['outlets']})"
        )
        return 0

    if args.eval_clustering is not None:
        pairs = load_jsonl(args.eval_clustering)
        c_metrics = evaluate_clustering_pairs(pairs, use_embeddings=args.use_embeddings)
        print(format_clustering_report(c_metrics))
        return 0

    if args.smoke:
        records = _smoke_fixture_records()
    else:
        records = load_jsonl(args.eval)
        if args.split != "all":
            records = [r for r in records if r.get("split") == args.split]

    embeddings = None
    emb_clf: EmbeddingCategoryClassifier | None = None
    if args.use_embeddings and not args.smoke:
        emb_clf = EmbeddingCategoryClassifier.load_default()
        if emb_clf is not None and records:
            embeddings = _encode_for_eval(records)

    metrics = evaluate_records(records, embeddings=embeddings, emb_classifier=emb_clf)
    print(format_report(metrics))
    return 0


if __name__ == "__main__":
    sys.exit(main())
