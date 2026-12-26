"""Background ingestion and news intelligence worker (--once or APScheduler daemon)."""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
import sys
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from contextlib import AsyncExitStack
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal, cast
from uuid import UUID, uuid4
from weakref import WeakKeyDictionary
from zoneinfo import ZoneInfo

import numpy as np
from apscheduler.events import (
    EVENT_JOB_ERROR,
    EVENT_JOB_EXECUTED,
    EVENT_JOB_MAX_INSTANCES,
    EVENT_JOB_MISSED,
    EVENT_JOB_SUBMITTED,
)
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from sqlalchemy import and_, delete, func, or_, select, update
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer

from app.config import settings
from app.db.models import (
    ClusterMerge,
    DevelopingEvent,
    FeedFrontier,
    NewsArticle,
    NewsCluster,
    NewsClusterVector,
    Outlet,
    RealtimeOutbox,
    SeenUrl,
)
from app.db.repositories import (
    claim_pending_summary_clusters,
    get_auto_live_event_ids,
    get_cluster_vector,
    get_developing_event_policy,
    get_today_llm_spend_usd,
    insert_outbox_event,
    list_cluster_articles,
    list_cluster_revisions,
    list_clusters_articles_bulk,
    list_clusters_revisions_bulk,
    mark_articles_transient_or_failed,
    record_cluster_merge,
    record_llm_usage,
    release_orphaned_in_progress_summaries,
    release_summary_claim,
    upsert_cluster_vectors,
    upsert_seen_urls,
)
from app.db.session import AsyncSessionLocal, engine
from app.db.worker_lock import WorkerAdvisoryLock, WorkerLockBusyError
from app.pipeline import summarizer as _summarizer
from app.pipeline.alerts.news_extractor import retire_incident_alerts_for_refs
from app.pipeline.alerts.poller import poll_due_alert_sources
from app.pipeline.classifier import (
    NEWS_CATEGORIES,
    ClassificationResult,
    EmbeddingCategoryClassifier,
    classify_article,
    detect_travel_alert,
    fuse_lexical_and_embedding,
    resolve_cluster_classification,
)
from app.pipeline.dedup_cluster import (
    PARENT_CLUSTER_LOOKBACK_DAYS,
    WIRE_DEDUP_WINDOW_HOURS,
    BgeM3Embedder,
    ClusterMatchResult,
    ClusterVectorIndex,
    EmbedderProtocol,
    WireDedupIndex,
    WireDedupMatch,
    build_embedding_text,
    check_wire_duplicate,
    evaluate_cluster_consolidation_pair,
    find_matching_cluster_detailed,
    find_parent_cluster,
    update_centroid,
    vector_index_cache_path,
)
from app.pipeline.developing_events import _emit_event_outbox, sync_developing_events
from app.pipeline.event_time import (
    EventTimeResult,
    extract_event_time_detailed,
    resolve_cluster_event_time,
)
from app.pipeline.geocoder import (
    GeocodeResult,
    GeoGazetteer,
    LazyTransformerLocationNer,
    LocationNerProtocol,
    NullLocationNer,
)
from app.pipeline.ingest import poll_due_outlets
from app.pipeline.llm_profiles import get_llm_profile, get_model_spec
from app.pipeline.llm_utils import (
    hydrate_model_quota_state,
    is_model_daily_exhausted,
    persist_model_exhausted_safe,
    persist_model_usage_safe,
)
from app.pipeline.normalize import clean_headline_for_matching, normalize_bangla
from app.pipeline.pair_verifier import (
    ClusterPairVerifierProtocol,
    build_pair_verifier,
    reset_pair_verifier_tick_counters,
)
from app.pipeline.scope_filter import (
    check_article_scope,
    has_foreign_subject_title,
    is_foreign_subject_article,
)
from app.pipeline.summarizer import (
    ClusterSummaryInput,
    SummarySynthesisResult,
    apply_cluster_summary_and_emit,
    begin_batch_deferred_tracking,
    compute_affected_dates,
    end_batch_deferred_tracking,
    slice_summary_batches,
    snapshot_cluster_sources,
    synthesize_cluster_batch_llm,
)
from app.worker_telemetry import (
    JobEvent,
    StageEvent,
    SummaryCollector,
    TickSummaryEvent,
    configure_worker_logging,
    emit,
    subscribe,
    unsubscribe,
)

logger = logging.getLogger("app.worker")
_DEFAULT_APPLY_CLUSTER_SUMMARY = apply_cluster_summary_and_emit
_DEFAULT_LIST_CLUSTER_ARTICLES = list_cluster_articles
_DEFAULT_LIST_CLUSTER_REVISIONS = list_cluster_revisions
_DEFAULT_CLAIM_PENDING_SUMMARY_CLUSTERS = claim_pending_summary_clusters
_DEFAULT_SYNTHESIZE_CLUSTER_SUMMARY = _summarizer.synthesize_cluster_summary
_SUMMARY_MAX_ATTEMPTS = 3
_SUMMARY_BATCH_STAGGER_S = 0.75
_SUMMARY_IN_PASS_RETRY_MAX_CLUSTERS = 20
_SUMMARY_IN_PASS_RETRY_MAX_ITEMS = 2
_SUMMARY_IN_PASS_RETRY_MAX_CHARS = 8_000
_SUMMARY_CLAIM_LIMIT = 64
_SUMMARY_STALE_MINUTES = 10
_VECTOR_INDEX_MIN_PENDING = 8
_PROCESS_COMMIT_BATCH_SIZE = 20
_ARTICLE_TRANSIENT_MAX_ATTEMPTS = 3

BST = ZoneInfo("Asia/Dhaka")
_TIME_CONF_RANK: dict[str, int] = {"fallback": 0, "medium": 1, "high": 2}
_PRECISION_RANK: dict[str, int] = {
    "National": 0,
    "District-wide": 1,
    "Upazila": 2,
    "Exact": 3,
}
_VALID_NEWS_CATEGORIES = frozenset(NEWS_CATEGORIES)
_LLM_CLASSIFIER_CONF_THRESHOLD = 0.5
_CONSOLIDATION_PREFILTER_MIN_COS = 0.65
_EMPTY_ALERT_STATS: dict[str, int] = {
    "polled_sources": 0,
    "succeeded_sources": 0,
    "failed_sources": 0,
    "not_modified_sources": 0,
    "upserted_alerts": 0,
    "changed_alerts": 0,
    "expired_alerts": 0,
}


def _point_wkt(coords: tuple[float, float] | None) -> str | None:
    """Format (lon, lat) tuple as EWKT point for GeoAlchemy2."""
    if coords is None:
        return None
    lon, lat = coords
    return f"SRID=4326;POINT({lon} {lat})"


async def _run_tracked_thread(
    job_id: str,
    name: str,
    fn: Any,
    *args: Any,
    parent: str = "",
    detail: str = "",
    current: int = 0,
    total: int = 0,
    **kwargs: Any,
) -> Any:
    """Run blocking work in a worker thread while emitting JobEvent lifecycle updates."""
    t0 = time.monotonic()
    emit(
        JobEvent(
            job_id=job_id,
            kind="task",
            name=name,
            status="running",
            current=current,
            total=total,
            detail=detail,
            parent=parent,
        )
    )
    try:
        res = await asyncio.to_thread(fn, *args, **kwargs)
    except Exception as exc:
        emit(
            JobEvent(
                job_id=job_id,
                kind="task",
                name=name,
                status="error",
                current=current,
                total=total,
                detail=str(exc) or type(exc).__name__,
                elapsed_s=time.monotonic() - t0,
                parent=parent,
            )
        )
        raise
    emit(
        JobEvent(
            job_id=job_id,
            kind="task",
            name=name,
            status="done",
            current=current,
            total=total,
            detail=detail,
            elapsed_s=time.monotonic() - t0,
            parent=parent,
        )
    )
    return res


def _ner_fallback_enabled() -> bool:
    """Return True only when optional transformer NER fallback is explicitly enabled."""
    if bool(getattr(settings, "GEOCODER_NER_FALLBACK_ENABLED", False)):
        return True
    env_val = os.environ.get("GEOCODER_NER_FALLBACK_ENABLED", "").strip().lower()
    return env_val in ("1", "true", "yes")


def _should_generalize_cluster_to_national(
    cluster: NewsCluster,
    district_mentions: list[str] | Mapping[str, int],
) -> bool:
    """Return True if non-Exact cluster spans >=3 districts with no single dominant locus."""
    if cluster.location_precision in ("National", "Exact"):
        return False
    counts = Counter(district_mentions)
    if len(counts) < 3:
        return False
    top_two = counts.most_common(2)
    return top_two[0][1] < top_two[1][1] * 2


def _matches_ambiguous_upazila(
    regeo: GeocodeResult,
    gazetteer: GeoGazetteer,
    ambiguous_upazilas: list[str] | None,
) -> bool:
    """Return True if regeo resolved to one of the ambiguous upazilas (by name or P-code)."""
    if not ambiguous_upazilas:
        return False
    ambig_norm = {item.strip().lower() for item in ambiguous_upazilas if item and item.strip()}
    if not ambig_norm:
        return False
    if regeo.upazila_id and regeo.upazila_id.lower() in ambig_norm:
        return True
    if regeo.locality_name_en and regeo.locality_name_en.strip().lower() in ambig_norm:
        return True
    if regeo.upazila_id:
        upz = gazetteer.upazilas.get(regeo.upazila_id)
        if upz is not None:
            upz_en = upz.name_en.strip().lower()
            if upz_en in ambig_norm or any(upz_en.startswith(f"{a} ") for a in ambig_norm):
                return True
            if upz.name_bn_norm.strip().lower() in ambig_norm:
                return True
    return False


def _resolve_llm_time_reference(
    cluster: NewsCluster,
    synth: SummarySynthesisResult,
    source_articles: Sequence[Any] | None = None,
    *,
    fallback_body_quality: str = "full",
    fallback_reference_time: datetime | None = None,
) -> tuple[datetime, str]:
    """Select citing article's published_time & body_quality for relative time phrases."""
    default_time = fallback_reference_time or cluster.published_time
    if not synth.event_time_phrase or not source_articles:
        return default_time, fallback_body_quality

    art_by_id: dict[str, Any] = {}
    originals: list[Any] = []
    for entry in source_articles:
        art = entry[0] if isinstance(entry, tuple) else entry
        art_id = getattr(art, "id", None)
        if art_id is not None:
            art_by_id[str(art_id)] = art
        if not getattr(art, "is_wire_duplicate", False):
            originals.append(art)

    phrase_norm = normalize_bangla(synth.event_time_phrase).casefold()
    if phrase_norm:
        for attr in synth.fact_attributions or ():
            for ev in attr.get("evidence") or ():
                quote = normalize_bangla(str(ev.get("verbatim_quote") or "")).casefold()
                if phrase_norm in quote:
                    art = art_by_id.get(str(ev.get("article_id") or ""))
                    if art is not None:
                        return (
                            art.published_time,
                            str(getattr(art, "body_quality", None) or "full"),
                        )
                    raw_pub = ev.get("published_time")
                    if isinstance(raw_pub, str) and raw_pub:
                        try:
                            return datetime.fromisoformat(raw_pub), fallback_body_quality
                        except ValueError:
                            pass

        for art in originals:
            body = normalize_bangla(str(getattr(art, "body", "") or "")).casefold()
            title = normalize_bangla(str(getattr(art, "title", "") or "")).casefold()
            if phrase_norm in body or phrase_norm in title:
                return (
                    art.published_time,
                    str(getattr(art, "body_quality", None) or "full"),
                )

    for attr in synth.fact_attributions or ():
        for ev in attr.get("evidence") or ():
            cand = art_by_id.get(str(ev.get("article_id") or ""))
            if cand is not None:
                return (
                    cand.published_time,
                    str(getattr(cand, "body_quality", None) or "full"),
                )

    return default_time, fallback_body_quality


def apply_llm_low_confidence_verification(
    cluster: NewsCluster,
    synth: SummarySynthesisResult,
    *,
    gazetteer: GeoGazetteer,
    cls_confidence: float,
    ambiguous_upazilas: list[str] | None = None,
    language: str = "bn",
    body_quality: str = "full",
    reference_time: datetime | None = None,
    is_foreign_subject: bool = False,
    source_articles: Sequence[Any] | None = None,
) -> None:
    """Apply §5 LLM suggestions ONLY on low deterministic confidence via deterministic re-parsing.

    Never invents P-codes, coordinates, or raw timestamps: every phrase is resolved through
    ``extract_event_time_detailed`` and ``gazetteer.geocode``.
    """
    if not synth.used_llm:
        return

    # 1. Event time re-parsing when deterministic confidence is fallback or medium.
    if (
        synth.event_time_phrase
        and cluster.event_time_confidence in ("fallback", "medium")
    ):
        ref_time, eff_body_quality = _resolve_llm_time_reference(
            cluster,
            synth,
            source_articles=source_articles,
            fallback_body_quality=body_quality,
            fallback_reference_time=reference_time,
        )
        reparsed = extract_event_time_detailed(
            synth.event_time_phrase,
            "",
            ref_time,
            body_quality=eff_body_quality,
        )
        curr_rank = _TIME_CONF_RANK.get(cluster.event_time_confidence, 0)
        new_rank = _TIME_CONF_RANK.get(reparsed.confidence, 0)
        if new_rank > curr_rank or (
            new_rank == curr_rank
            and new_rank > 0
            and cluster.event_time_evidence is None
            and reparsed.evidence is not None
        ):
            cluster.event_time = reparsed.event_time
            cluster.event_time_confidence = reparsed.confidence
            cluster.event_time_evidence = reparsed.evidence

    # 2. Location re-geocoding when cluster is National or had ambiguous duplicate upazilas.
    mentioned_count = len({d for d in (cluster.mentioned_district_ids or ()) if d})
    has_foreign_provenance = (
        is_foreign_subject
        or has_foreign_subject_title(cluster.headline_en or "")
        or has_foreign_subject_title(cluster.headline_bn or "")
    )
    if not has_foreign_provenance and source_articles:
        originals = [
            entry[0] if isinstance(entry, tuple) else entry
            for entry in source_articles
            if not getattr(
                entry[0] if isinstance(entry, tuple) else entry,
                "is_wire_duplicate",
                False,
            )
        ]
        if originals:
            has_foreign_provenance = all(
                is_foreign_subject_article(
                    art.title,
                    url=getattr(art, "url", None),
                    rss_categories=getattr(art, "rss_categories", None),
                    outlet_id=getattr(art, "outlet_id", None),
                )
                for art in originals
            )

    skip_regeocode = mentioned_count >= 3 or has_foreign_provenance
    location_changed = False
    has_ambiguous = bool(ambiguous_upazilas)
    if (
        not skip_regeocode
        and synth.location_phrase
        and (
            cluster.location_precision == "National"
            or (has_ambiguous and cluster.location_precision != "Exact")
        )
    ):
        regeo = gazetteer.geocode(
            synth.location_phrase,
            "",
            language=language,
            ner=None,
        )
        if (
            regeo.location_precision != "National"
            and regeo.district_id is not None
            and regeo.coordinates is not None
        ):
            if cluster.location_precision == "National":
                cluster.location_precision = regeo.location_precision
                cluster.district_id = regeo.district_id
                cluster.upazila_id = regeo.upazila_id
                cluster.resolved_landmark = regeo.resolved_landmark
                cluster.geom = _point_wkt(regeo.coordinates)
                cluster.locality_name_en = regeo.locality_name_en
                cluster.locality_name_bn = regeo.locality_name_bn
                location_changed = True
            elif (
                has_ambiguous
                and cluster.location_precision != "Exact"
                and regeo.location_precision in ("Upazila", "Exact")
            ):
                # Settle ambiguous upazila when re-geocoding pins a concrete upazila/exact spot.
                if (
                    cluster.district_id is None
                    or regeo.district_id == cluster.district_id
                    or _matches_ambiguous_upazila(regeo, gazetteer, ambiguous_upazilas)
                ):
                    cluster.location_precision = regeo.location_precision
                    cluster.district_id = regeo.district_id
                    cluster.upazila_id = regeo.upazila_id
                    cluster.resolved_landmark = regeo.resolved_landmark
                    cluster.geom = _point_wkt(regeo.coordinates)
                    if regeo.locality_name_en is not None:
                        cluster.locality_name_en = regeo.locality_name_en
                        cluster.locality_name_bn = regeo.locality_name_bn
                    location_changed = True

    # 3. Category verification when deterministic classifier confidence is below threshold.
    # Never allow LLM to override a cluster into the scope-dropped "health" category.
    category_changed = False
    if (
        cls_confidence < _LLM_CLASSIFIER_CONF_THRESHOLD
        and synth.suggested_category is not None
        and synth.suggested_category != "health"
        and synth.suggested_category in _VALID_NEWS_CATEGORIES
    ):
        if cluster.category != synth.suggested_category:
            cluster.category = synth.suggested_category
            category_changed = True
        if synth.suggested_subcategory and cluster.subcategory is None:
            cluster.subcategory = synth.suggested_subcategory
            category_changed = True

    # 4. Keep derived geo/travel fields consistent whenever location or category changed.
    if location_changed and cluster.district_id is not None:
        mentioned = {d for d in (cluster.mentioned_district_ids or ()) if d}
        mentioned.add(cluster.district_id)
        cluster.mentioned_district_ids = sorted(mentioned)

    if (location_changed or category_changed) and not cluster.is_travel_alert:
        if detect_travel_alert(
            synth.headline_en or cluster.headline_en or "",
            synth.summary_en or cluster.summary_en or "",
        ) or detect_travel_alert(
            synth.headline_bn or cluster.headline_bn or "",
            synth.summary_bn or cluster.summary_bn or "",
        ):
            cluster.is_travel_alert = True


def _upgrade_cluster_location(
    cluster: NewsCluster,
    geo_res: GeocodeResult,
) -> None:
    """Refine cluster precision and sub-upazila locality when a joining article is more specific."""
    _upgrade_cluster_location_from_snapshot(
        cluster,
        (
            geo_res.location_precision,
            geo_res.district_id,
            geo_res.upazila_id,
            geo_res.resolved_landmark,
            _point_wkt(geo_res.coordinates),
            geo_res.locality_name_en,
            geo_res.locality_name_bn,
        ),
    )


def _maybe_fuse_embedding_cls(
    lex: ClassificationResult,
    vec: list[float] | object | None,
    emb_classifier: EmbeddingCategoryClassifier | None,
) -> ClassificationResult:
    """Fuse lexical/URL classification with calibrated embedding probs when available."""
    if emb_classifier is None or not emb_classifier.is_fitted or vec is None:
        return lex
    if len(vec) != emb_classifier._dim:  # type: ignore[arg-type]
        return lex
    emb_probs = emb_classifier.predict_proba(vec)  # type: ignore[arg-type]
    return fuse_lexical_and_embedding(
        lex,
        emb_probs,
        min_emb_conf=emb_classifier.min_emb_conf,
        override_high_lex_conf=emb_classifier.override_high_lex_conf,
    )


def _snapshot_detached_outlet(outlet: Outlet) -> Outlet:
    """Return a transient in-memory copy of a session-bound Outlet immune to rollback."""
    if not isinstance(outlet, Outlet):
        return outlet
    state = sa_inspect(outlet, raiseerr=False)
    if state is None or state.session is None:
        return outlet
    return Outlet(
        **{
            attr.key: getattr(outlet, attr.key)
            for attr in sa_inspect(Outlet).mapper.column_attrs
        }
    )


def _resolve_title_clean_norm(
    article: NewsArticle,
    outlet: Outlet | None = None,
) -> str:
    """Return masthead-cleaned normalized headline, persisting onto article if missing."""
    existing = (getattr(article, "title_clean_norm", None) or "").strip()
    if existing:
        return existing
    cleaned = clean_headline_for_matching(
        article.title or article.title_norm,
        outlet_name_en=outlet.name_en if outlet is not None else None,
        outlet_name_bn=outlet.name_bn if outlet is not None else None,
        domain=outlet.domain if outlet is not None else None,
    )
    resolved = cleaned or article.title_norm
    article.title_clean_norm = resolved
    return resolved


def _should_reuse_title_embedding(
    title_clean: str,
    title_norm: str,
    body_norm: str,
    body_quality: str,
) -> bool:
    """Return True when body adds no extra text beyond headline (single BGE-M3 call)."""
    b = (body_norm or "").strip()
    t = (title_clean or "").strip()
    tn = (title_norm or "").strip()
    if not b or b == t or b == tn:
        return True
    return body_quality == "snippet" and len(b) <= len(t) + 25


def _compute_mean_centroid(
    vectors: Sequence[Sequence[float] | object | None],
) -> list[float] | None:
    """Compute L2-normalized mean vector across non-null finite dense embeddings."""
    valid: list[np.ndarray] = []
    for vec in vectors:
        if vec is None:
            continue
        arr = np.asarray(vec, dtype=np.float64)
        if arr.size == 0 or not np.all(np.isfinite(arr)):
            continue
        valid.append(arr)
    if not valid:
        return None
    mean = np.mean(np.stack(valid, axis=0), axis=0)
    if not np.all(np.isfinite(mean)):
        return None
    norm = float(np.linalg.norm(mean))
    return (mean / norm).tolist() if (np.isfinite(norm) and norm > 0.0) else mean.tolist()


def _to_unit_vector(vec: Sequence[float] | object) -> np.ndarray:
    """Convert dense vector to unit-normalized float64 numpy array."""
    arr = np.asarray(vec, dtype=np.float64)
    norm = float(np.linalg.norm(arr))
    return arr / norm if norm > 0.0 else arr


def _collect_cluster_languages(originals: Sequence[tuple[NewsArticle, Outlet]]) -> list[str]:
    """Return sorted unique ISO language codes across original cluster articles."""
    return sorted({art.language for art, _ in originals if art.language})


def _collect_mentioned_district_ids(
    originals: Sequence[tuple[NewsArticle, Outlet]],
) -> list[str]:
    """Return sorted unique district P-codes mentioned across original cluster articles."""
    districts: set[str] = set()
    for art, _ in originals:
        if art.extracted_district_ids:
            districts.update(d for d in art.extracted_district_ids if d)
        if art.primary_district_id:
            districts.add(art.primary_district_id)
    return sorted(districts)


_LocationSnapshot = tuple[
    str,
    str | None,
    str | None,
    str | None,
    object | None,
    str | None,
    str | None,
]


def _upgrade_cluster_location_from_snapshot(
    cluster: NewsCluster,
    loc_snapshot: _LocationSnapshot,
) -> None:
    """Adopt a more specific location tuple (from a merged cluster) while respecting constraints."""
    precision, dist_id, upz_id, landmark, geom, loc_en, loc_bn = loc_snapshot
    if precision == "National" or dist_id is None or geom is None:
        return
    if cluster.location_precision == "National":
        cluster.location_precision = precision
        cluster.district_id = dist_id
        cluster.upazila_id = upz_id
        cluster.resolved_landmark = landmark
        cluster.geom = geom
        cluster.locality_name_en = loc_en
        cluster.locality_name_bn = loc_bn
        return
    if cluster.district_id != dist_id:
        return
    if _PRECISION_RANK.get(precision, 0) > _PRECISION_RANK.get(cluster.location_precision, 0):
        prev_precision = cluster.location_precision
        cluster.location_precision = precision
        if upz_id is not None or prev_precision != "Upazila":
            cluster.upazila_id = upz_id
        cluster.resolved_landmark = landmark
        cluster.geom = geom
        cluster.locality_name_en = loc_en
        cluster.locality_name_bn = loc_bn
    elif (
        cluster.location_precision in ("Upazila", "Exact")
        and cluster.locality_name_en is None
        and loc_en is not None
        and cluster.upazila_id is not None
        and upz_id is not None
        and cluster.upazila_id == upz_id
    ):
        cluster.locality_name_en = loc_en
        cluster.locality_name_bn = loc_bn


def _to_utc_dt_worker(dt: datetime) -> datetime:
    """Normalize naive or tz-aware datetime to UTC."""
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


async def _ensure_parent_link_causal(
    session: AsyncSession,
    cluster: NewsCluster,
) -> bool:
    """Clear parent_cluster_id if missing, self-referential, cyclic, or non-causal.

    Walks up to 16 ancestors in DB/session and rejects any cycle or self-link.
    Returns True when parent_cluster_id is absent or valid; False when cleared.
    """
    if cluster.parent_cluster_id is None:
        return True
    if cluster.parent_cluster_id == cluster.id:
        cluster.parent_cluster_id = None
        return False

    seen: set[UUID] = {cluster.id}
    curr_id: UUID | None = cluster.parent_cluster_id
    child_pub = _to_utc_dt_worker(cluster.published_time)
    for hop in range(16):
        if curr_id is None:
            return True
        if curr_id in seen:
            cluster.parent_cluster_id = None
            return False
        seen.add(curr_id)
        ancestor = await session.get(NewsCluster, curr_id)
        if ancestor is None:
            if hop == 0:
                cluster.parent_cluster_id = None
                return False
            return True
        anc_pub = _to_utc_dt_worker(ancestor.published_time)
        if anc_pub > child_pub:
            cluster.parent_cluster_id = None
            return False
        if (
            anc_pub == child_pub
            and cluster.developing_event_id is not None
            and ancestor.developing_event_id == cluster.developing_event_id
        ):
            cluster.parent_cluster_id = None
            return False
        child_pub = anc_pub
        curr_id = ancestor.parent_cluster_id

    if curr_id is not None and curr_id in seen:
        cluster.parent_cluster_id = None
        return False
    return True


def _persist_article_cls(article: NewsArticle, cls_res: ClassificationResult) -> None:
    """Persist per-article classification onto NewsArticle columns for consensus."""
    article.content_type = cls_res.content_type
    article.subcategory = cls_res.subcategory
    article.article_category = cls_res.category
    article.article_subcategory = cls_res.subcategory
    article.article_cls_confidence = float(cls_res.confidence)


async def _recompute_cluster_consensus(
    cluster: NewsCluster,
    originals: Sequence[tuple[NewsArticle, Outlet]],
    *,
    current_article_id: UUID | None = None,
    current_cls: ClassificationResult | None = None,
    geo_res: GeocodeResult | None = None,
    location_snapshot: _LocationSnapshot | None = None,
    emb_classifier: EmbeddingCategoryClassifier | None = None,
) -> float:
    """Recompute B5 event_time, category, languages, mentioned districts, and location."""
    cluster.cluster_languages = _collect_cluster_languages(originals)
    cluster.mentioned_district_ids = _collect_mentioned_district_ids(originals)

    time_candidates = [
        (
            art.extracted_event_time or art.published_time,
            art.extracted_time_conf or "fallback",
            art.extracted_event_time_evidence,
            art.outlet_id,
            getattr(art, "body_quality", "full"),
        )
        for art, _ in originals
    ]
    if time_candidates:
        c_time, c_conf, c_ev = resolve_cluster_event_time(time_candidates)
        cluster.event_time = c_time
        cluster.event_time_confidence = c_conf
        cluster.event_time_evidence = c_ev

    cls_votes: list[tuple[str, str | None, str, float]] = []
    max_cls_conf = current_cls.confidence if current_cls is not None else 0.0
    travel_votes = 0
    for art, _outlet in originals:
        if (
            current_article_id is not None
            and current_cls is not None
            and art.id == current_article_id
        ):
            art_cat = current_cls.category
            art_sub = current_cls.subcategory
            art_ct = current_cls.content_type
            art_conf = float(current_cls.confidence)
            art_travel = bool(current_cls.is_travel_alert)
        elif getattr(art, "article_category", None) is not None:
            art_cat = str(art.article_category)
            art_sub = art.article_subcategory
            art_ct = art.content_type or "news"
            art_conf = float(art.article_cls_confidence or 0.0)
            art_travel = detect_travel_alert(art.title, art.body or "")
        else:
            art_cls = await _run_tracked_thread(
                "task:consolidate_classify",
                "classify_article",
                classify_article,
                art.title,
                art.body,
                url=art.url,
                rss_categories=art.rss_categories,
                outlet_id=art.outlet_id,
                parent="consolidate",
                detail=art.outlet_id,
            )
            state = sa_inspect(art, raiseerr=False)
            emb_loaded = state is None or "dense_embedding" not in state.unloaded
            art_emb = art.dense_embedding if emb_loaded else None
            if emb_classifier is not None and art_emb is not None:
                art_cls = _maybe_fuse_embedding_cls(
                    art_cls, [float(x) for x in art_emb], emb_classifier
                )
            art_cat = art_cls.category
            art_sub = art_cls.subcategory
            art_ct = art_cls.content_type
            art_conf = float(art_cls.confidence)
            art_travel = bool(art_cls.is_travel_alert)
        cls_votes.append((art_cat, art_sub, art_ct, art_conf))
        if art_conf > max_cls_conf:
            max_cls_conf = art_conf
        if art_travel:
            travel_votes += 1

    if cls_votes:
        c_cat, c_sub, c_ct = resolve_cluster_classification(cls_votes)
        cluster.category = c_cat
        cluster.subcategory = c_sub
        cluster.content_type = c_ct
    if originals:
        cluster.is_travel_alert = (
            (travel_votes * 2 >= len(originals))
            if len(originals) >= 2
            else (travel_votes > 0)
        )
    else:
        cluster.is_travel_alert = False

    weighted_mentions: Counter[str] = Counter()
    for art, _ in originals:
        seen_art: set[str] = set()
        for d in art.extracted_district_ids or ():
            if d:
                weighted_mentions[d] += 1
                seen_art.add(d)
        if art.primary_district_id:
            weighted_mentions[art.primary_district_id] += (
                1 if art.primary_district_id in seen_art else 2
            )

    if _should_generalize_cluster_to_national(cluster, weighted_mentions):
        cluster.location_precision = "National"
        cluster.district_id = None
        cluster.upazila_id = None
        cluster.resolved_landmark = None
        cluster.geom = None
        cluster.locality_name_en = None
        cluster.locality_name_bn = None
    elif geo_res is not None:
        _upgrade_cluster_location(cluster, geo_res)
    elif location_snapshot is not None:
        _upgrade_cluster_location_from_snapshot(cluster, location_snapshot)

    return max_cls_conf


async def _mark_article_filtered(
    session: AsyncSession,
    article: NewsArticle,
    cls_res: ClassificationResult,
    *,
    cluster_index: ClusterVectorIndex | None = None,
    staged_cluster_ops: list[tuple[str, Any]] | None = None,
    emb_classifier: EmbeddingCategoryClassifier | None = None,
) -> None:
    """Convert an out-of-scope article into a lightweight filtered URL tombstone."""
    old_cluster_id = article.cluster_id
    if old_cluster_id is not None:
        article.cluster_id = None
    else:
        await session.execute(
            update(NewsArticle)
            .where(NewsArticle.duplicate_of_article_id == article.id)
            .values(duplicate_of_article_id=None)
        )
    await session.flush()

    if old_cluster_id is not None:
        remaining_cnt = int(
            (
                await session.execute(
                    select(func.count(NewsArticle.id)).where(
                        NewsArticle.cluster_id == old_cluster_id
                    )
                )
            ).scalar_one()
            or 0
        )
        if remaining_cnt == 0:
            await session.execute(
                update(NewsArticle)
                .where(NewsArticle.duplicate_of_article_id == article.id)
                .values(duplicate_of_article_id=None)
            )
            old_cluster = await session.get(NewsCluster, old_cluster_id)
            if old_cluster is not None and not old_cluster.is_seeded_mock:
                if old_cluster.parent_cluster_id is not None:
                    parent_pub_time = (
                        await session.execute(
                            select(NewsCluster.published_time).where(
                                NewsCluster.id == old_cluster.parent_cluster_id
                            )
                        )
                    ).scalar_one_or_none()
                    if parent_pub_time is not None:
                        await session.execute(
                            update(NewsCluster)
                            .where(
                                NewsCluster.parent_cluster_id == old_cluster_id,
                                NewsCluster.id != old_cluster.parent_cluster_id,
                                NewsCluster.published_time >= parent_pub_time,
                            )
                            .values(parent_cluster_id=old_cluster.parent_cluster_id)
                            .execution_options(synchronize_session="fetch")
                        )
                await session.execute(
                    update(NewsCluster)
                    .where(NewsCluster.parent_cluster_id == old_cluster_id)
                    .values(parent_cluster_id=None)
                    .execution_options(synchronize_session="fetch")
                )
                await session.execute(
                    delete(ClusterMerge).where(
                        or_(
                            ClusterMerge.absorbed_cluster_id == old_cluster_id,
                            ClusterMerge.survivor_cluster_id == old_cluster_id,
                        )
                    )
                )
                if (
                    old_cluster.content_type == "news"
                    and old_cluster.location_precision != "National"
                ):
                    removed_dates = compute_affected_dates(old_cluster.event_time)
                    for d_str in removed_dates:
                        await insert_outbox_event(
                            session,
                            event_type="cluster_removed",
                            district_id=old_cluster.district_id,
                            affected_dates=removed_dates,
                            payload={
                                "id": str(old_cluster.id),
                                "merged_into_id": None,
                                "date": d_str,
                            },
                        )
                await retire_incident_alerts_for_refs(
                    session,
                    [f"cluster:{old_cluster_id}"],
                    now_utc=datetime.now(UTC),
                )
                await session.delete(old_cluster)
                if staged_cluster_ops is not None:
                    staged_cluster_ops.append(("remove", old_cluster_id))
                elif cluster_index is not None:
                    cluster_index.remove(old_cluster_id)
        else:
            old_cluster = await session.get(NewsCluster, old_cluster_id)
            if old_cluster is not None and not old_cluster.is_seeded_mock:
                remaining_all = await list_cluster_articles(
                    session,
                    old_cluster_id,
                    include_wire_duplicates=True,
                )
                originals = [
                    (art, out)
                    for art, out in remaining_all
                    if not art.is_wire_duplicate
                ]
                wire_dups = [
                    (art, out) for art, out in remaining_all if art.is_wire_duplicate
                ]
                if not originals and wire_dups:
                    # Promote the best surviving wire duplicate (full over snippet, earliest pub).
                    wire_dups.sort(
                        key=lambda pair: (
                            0 if pair[0].body_quality == "full" else 1,
                            pair[0].published_time,
                            str(pair[0].id),
                        )
                    )
                    promoted_art, promoted_out = wire_dups[0]
                    promoted_art.is_wire_duplicate = False
                    promoted_art.duplicate_of_article_id = None
                    for other_dup, _ in wire_dups[1:]:
                        if other_dup.duplicate_of_article_id in (None, article.id):
                            other_dup.duplicate_of_article_id = promoted_art.id
                    originals = [(promoted_art, promoted_out)]
                elif originals and wire_dups:
                    lead_id = originals[0][0].id
                    for dup_art, _ in wire_dups:
                        if dup_art.duplicate_of_article_id == article.id:
                            dup_art.duplicate_of_article_id = lead_id

                # Flush repoints before clearing any remaining cross-cluster references.
                await session.flush()
                await session.execute(
                    update(NewsArticle)
                    .where(NewsArticle.duplicate_of_article_id == article.id)
                    .values(duplicate_of_article_id=None)
                )

                if originals:
                    prev_event_time = old_cluster.event_time
                    prev_precision = old_cluster.location_precision
                    prev_district_id = old_cluster.district_id

                    new_body_centroid = _compute_mean_centroid(
                        [art.dense_embedding for art, _ in originals]
                    )
                    new_title_centroid = _compute_mean_centroid(
                        [
                            art.title_embedding
                            if art.title_embedding is not None
                            else art.dense_embedding
                            for art, _ in originals
                        ]
                    )
                    if new_body_centroid is not None or new_title_centroid is not None:
                        await upsert_cluster_vectors(
                            session,
                            old_cluster.id,
                            centroid_embedding=new_body_centroid,
                            title_centroid_embedding=new_title_centroid,
                            update_body=new_body_centroid is not None,
                            update_title=new_title_centroid is not None,
                        )

                    old_cluster.last_article_time = max(
                        art.published_time for art, _ in remaining_all
                    )
                    old_cluster.updated_at = datetime.now(UTC)
                    await _recompute_cluster_consensus(
                        old_cluster,
                        originals,
                        emb_classifier=emb_classifier,
                    )
                    await session.flush()
                    await apply_cluster_summary_and_emit(
                        session,
                        old_cluster,
                        trigger_article_ids=[art.id for art, _ in originals],
                        previous_event_time=prev_event_time,
                        previous_location_precision=prev_precision,
                        previous_district_id=prev_district_id,
                        force_revision=True,
                        allow_llm=False,
                    )
                    if (
                        getattr(old_cluster, "content_type", "news") == "news"
                        and len(originals) >= 2
                    ):
                        old_cluster.summary_status = "pending_llm"
                        old_cluster.summary_attempts = 0
                        old_cluster.summary_last_error_at = None
                    if staged_cluster_ops is not None:
                        staged_cluster_ops.append(
                            ("upsert", (old_cluster, new_body_centroid, new_title_centroid))
                        )
                        staged_cluster_ops.append(
                            ("subcentroids", (old_cluster.id, originals))
                        )
                    elif cluster_index is not None:
                        cluster_index.upsert(
                            old_cluster,
                            originals=originals,
                            body_embedding=new_body_centroid,
                            title_embedding=new_title_centroid,
                            preserve_existing_vectors=(new_body_centroid is None),
                        )
            else:
                await session.execute(
                    update(NewsArticle)
                    .where(NewsArticle.duplicate_of_article_id == article.id)
                    .values(duplicate_of_article_id=None)
                )

    article.pipeline_status = "filtered"
    _persist_article_cls(article, cls_res)
    article.body = ""
    article.body_norm = ""
    article.raw_html_zstd = None
    article.minhash_sig = b""
    article.dense_embedding = None
    article.title_embedding = None
    article.is_wire_duplicate = False
    article.duplicate_of_article_id = None
    article.extracted_district_ids = []
    article.primary_district_id = None
    article.primary_upazila_id = None
    article.primary_landmark_id = None
    article.extracted_locality_en = None
    article.extracted_locality_bn = None
    if article.url:
        await upsert_seen_urls(
            session,
            [(article.url, article.outlet_id, "filtered")],
        )
    await session.flush()


async def _cleanup_filtered_clustered_articles(
    session: AsyncSession,
    *,
    out_of_scope_edit_ids: Sequence[UUID] = (),
    cluster_index: ClusterVectorIndex | None = None,
    emb_classifier: EmbeddingCategoryClassifier | None = None,
) -> int:
    """Run _mark_article_filtered on out-of-scope edits that still hold a cluster_id."""
    cond = and_(
        NewsArticle.pipeline_status == "filtered",
        NewsArticle.cluster_id.is_not(None),
    )
    if out_of_scope_edit_ids:
        cond = or_(
            cond,
            and_(
                NewsArticle.id.in_(list(dict.fromkeys(out_of_scope_edit_ids))),
                NewsArticle.cluster_id.is_not(None),
            ),
        )
    rows = list((await session.execute(select(NewsArticle).where(cond))).scalars().all())
    if not rows:
        return 0
    cleaned = 0
    for art in rows:
        art_cls = ClassificationResult(
            category="other",
            subcategory=art.subcategory,
            content_type=art.content_type or "news",
            is_travel_alert=False,
            confidence=1.0,
            source="rule",
        )
        await _mark_article_filtered(
            session,
            art,
            art_cls,
            cluster_index=cluster_index,
            emb_classifier=emb_classifier,
        )
        cleaned += 1
    return cleaned


def _stage_lsh_add_article(
    *,
    article: NewsArticle,
    title_clean: str,
    cluster_id: UUID | None,
    lsh_index: WireDedupIndex | None,
) -> None:
    """Insert a news article into the wire-dedup LSH index if active."""
    if lsh_index is None:
        return
    lsh_index.add_article(
        article_id=article.id,
        minhash_sig=article.minhash_sig,
        published_time=article.published_time,
        outlet_id=article.outlet_id,
        title_clean_norm=title_clean,
        body_quality=article.body_quality,
        body_norm=article.body_norm,
        cluster_id=cluster_id,
    )


async def _process_single_article(
    session: AsyncSession,
    article: NewsArticle,
    gazetteer: GeoGazetteer,
    embedder: EmbedderProtocol,
    *,
    precomputed_vec: list[float] | None = None,
    precomputed_title_vec: list[float] | None = None,
    precomputed_cls: ClassificationResult | None = None,
    precomputed_dup_of_id: UUID | None = None,
    precomputed_promote_snippet_id: UUID | None = None,
    skip_dup_check: bool = False,
    lsh_index: WireDedupIndex | None = None,
    ner: LocationNerProtocol | None = None,
    outlet: Outlet | None = None,
    emb_classifier: EmbeddingCategoryClassifier | None = None,
    verifier: ClusterPairVerifierProtocol | None = None,
    allow_llm_summary: bool = True,
    dirty_summary_clusters: dict[UUID, dict[str, Any]] | None = None,
    initial_extractive_cluster_ids: set[UUID] | None = None,
    cluster_index: ClusterVectorIndex | None = None,
    staged_cluster_ops: list[tuple[str, Any]] | None = None,
) -> None:
    """Run dedup, geo/time/category extraction, dual-vector clustering, and summarization."""
    outlet_obj = outlet if outlet is not None else await session.get(Outlet, article.outlet_id)
    title_clean = _resolve_title_clean_norm(article, outlet_obj)
    is_inplace_edit = article.cluster_id is not None and (article.update_count or 0) > 0

    cls_res: ClassificationResult = precomputed_cls or await _run_tracked_thread(
        "task:process_classify",
        "classify_article",
        classify_article,
        article.title,
        article.body,
        url=article.url,
        rss_categories=article.rss_categories,
        outlet_id=article.outlet_id,
        parent="process",
        detail=article.outlet_id,
    )
    _persist_article_cls(article, cls_res)

    scope_dec = check_article_scope(
        article.title,
        article.body,
        url=article.url,
        rss_categories=article.rss_categories,
        outlet_id=article.outlet_id,
        classification=cls_res,
    )
    if not scope_dec.in_scope:
        await _mark_article_filtered(
            session,
            article,
            cls_res,
            cluster_index=cluster_index,
            staged_cluster_ops=staged_cluster_ops,
        )
        return

    promote_snippet_id: UUID | None = None
    if is_inplace_edit:
        dup_of_id: UUID | None = None
    elif skip_dup_check:
        dup_of_id = precomputed_dup_of_id
        promote_snippet_id = precomputed_promote_snippet_id
    else:
        dup_res = await check_wire_duplicate(
            session, article, lsh_index=lsh_index, detailed=True
        )
        if isinstance(dup_res, WireDedupMatch):
            if dup_res.promote_incoming_over_snippet:
                dup_of_id = None
                promote_snippet_id = dup_res.original_article_id
            else:
                dup_of_id = dup_res.original_article_id
        else:
            dup_of_id = dup_res

    if dup_of_id is not None:
        orig = await session.get(NewsArticle, dup_of_id)
        seen_chain: set[UUID] = {dup_of_id}
        while (
            orig is not None
            and orig.is_wire_duplicate
            and orig.duplicate_of_article_id is not None
            and orig.duplicate_of_article_id not in seen_chain
        ):
            seen_chain.add(orig.duplicate_of_article_id)
            dup_of_id = orig.duplicate_of_article_id
            orig = await session.get(NewsArticle, dup_of_id)

        cluster = (
            await session.get(NewsCluster, orig.cluster_id)
            if orig is not None
            and orig.cluster_id is not None
            and not orig.is_wire_duplicate
            else None
        )
        if (
            orig is None
            or orig.cluster_id is None
            or orig.is_wire_duplicate
            or cluster is None
        ):
            # Orphan guard: original was filtered, failed, or rolled back -> fall through
            # to normal embedding + clustering instead of committing an orphan wire dup.
            dup_of_id = None
        else:
            article.is_wire_duplicate = True
            article.duplicate_of_article_id = dup_of_id
            article.cluster_id = orig.cluster_id
            article.pipeline_status = "completed"
            await session.flush()
            dup_summary_kwargs = _extractive_replace_kwargs(
                cluster,
                allow_llm_summary,
                dirty_summary_clusters,
                initial_extractive_cluster_ids,
            )
            diff_detected = await apply_cluster_summary_and_emit(
                session,
                cluster,
                trigger_article_ids=[article.id],
                allow_llm=allow_llm_summary,
                **dup_summary_kwargs,
            )
            if (
                dirty_summary_clusters is not None
                and not allow_llm_summary
                and diff_detected
                and getattr(cluster, "content_type", "news") == "news"
            ):
                _merge_dirty_cluster_entry(
                    dirty_summary_clusters,
                    cluster.id,
                    {
                        "trigger_article_ids": [article.id],
                        "previous_event_time": cluster.event_time,
                        "previous_location_precision": cluster.location_precision,
                        "previous_district_id": cluster.district_id,
                        "language": article.language,
                        "is_update": True,
                        "initial_extractive_rev": (
                            bool(dup_summary_kwargs)
                            and int(getattr(cluster, "current_revision_no", 0) or 0) == 1
                        ),
                    },
                )
            return

    time_res: EventTimeResult = await _run_tracked_thread(
        "task:process_event_time",
        "extract_event_time",
        extract_event_time_detailed,
        article.title,
        article.body,
        article.published_time,
        body_quality=article.body_quality,
        parent="process",
        detail=article.outlet_id,
    )
    article.extracted_event_time = time_res.event_time
    article.extracted_time_conf = time_res.confidence
    article.extracted_event_time_evidence = time_res.evidence

    # Non-news content (opinion, editorial, feature, analysis): skip bge-m3 encoding & Map pins.
    # Store as standalone National cluster with content_type set so Portal shows it & Map hides it.
    if cls_res.content_type != "news":
        article.extracted_district_ids = []
        article.primary_district_id = None
        article.primary_upazila_id = None
        article.primary_landmark_id = None
        article.extracted_locality_en = None
        article.extracted_locality_bn = None

        if is_inplace_edit and article.cluster_id is not None:
            existing_non_news = await session.get(NewsCluster, article.cluster_id)
            if existing_non_news is not None:
                prev_evt = existing_non_news.event_time
                prev_prec = existing_non_news.location_precision
                prev_dist = existing_non_news.district_id
                existing_non_news.category = cls_res.category
                existing_non_news.subcategory = cls_res.subcategory
                existing_non_news.content_type = cls_res.content_type
                existing_non_news.event_time = time_res.event_time
                existing_non_news.event_time_confidence = time_res.confidence
                existing_non_news.event_time_evidence = time_res.evidence
                current_last = (
                    existing_non_news.last_article_time or existing_non_news.published_time
                )
                existing_non_news.last_article_time = max(
                    current_last, article.content_updated_at or article.published_time
                )
                article.pipeline_status = "completed"
                await session.flush()
                await apply_cluster_summary_and_emit(
                    session,
                    existing_non_news,
                    trigger_article_ids=[article.id],
                    previous_event_time=prev_evt,
                    previous_location_precision=prev_prec,
                    previous_district_id=prev_dist,
                    force_revision=True,
                    allow_llm=allow_llm_summary,
                )
                if staged_cluster_ops is not None:
                    staged_cluster_ops.append(("remove", existing_non_news.id))
                elif cluster_index is not None:
                    cluster_index.remove(existing_non_news.id)
                return

        standalone_cluster = NewsCluster(
            id=uuid4(),
            parent_cluster_id=None,
            district_id=None,
            upazila_id=None,
            locality_name_en=None,
            locality_name_bn=None,
            location_precision="National",
            resolved_landmark=None,
            geom=None,
            category=cls_res.category,
            subcategory=cls_res.subcategory,
            content_type=cls_res.content_type,
            is_travel_alert=False,
            event_time=time_res.event_time,
            event_time_confidence=time_res.confidence,
            event_time_evidence=time_res.evidence,
            published_time=article.published_time,
            last_article_time=article.published_time,
            headline_en=article.title,
            headline_bn=article.title,
            summary_en="",
            summary_bn="",
            corroboration_index=Decimal("0.0"),
            coverage_breakdown={},
            fact_attributions=[],
            centroid_embedding=None,
            title_centroid_embedding=None,
            cluster_languages=[article.language] if article.language else [],
            mentioned_district_ids=[],
            is_seeded_mock=False,
            current_revision_no=1,
        )
        session.add(standalone_cluster)
        await session.flush()
        article.cluster_id = standalone_cluster.id
        article.pipeline_status = "completed"
        await session.flush()

        standalone_summary_kwargs: dict[str, Any] = {}
        if (
            apply_cluster_summary_and_emit is _DEFAULT_APPLY_CLUSTER_SUMMARY
            and outlet_obj is not None
        ):
            standalone_summary_kwargs["preloaded_articles"] = [(article, outlet_obj)]
            standalone_summary_kwargs["preloaded_revisions"] = []

        await apply_cluster_summary_and_emit(
            session,
            standalone_cluster,
            trigger_article_ids=[article.id],
            allow_llm=allow_llm_summary,
            **standalone_summary_kwargs,
        )
        return

    is_foreign_subj = is_foreign_subject_article(
        article.title,
        url=article.url,
        rss_categories=article.rss_categories,
        outlet_id=article.outlet_id,
    )
    outlet_district_id = (
        outlet_obj.district_id
        if (
            not is_foreign_subj
            and outlet_obj is not None
            and outlet_obj.scope == "local"
        )
        else None
    )
    geo_res: GeocodeResult = await _run_tracked_thread(
        "task:process_geocode_ner",
        "geocode_and_ner",
        gazetteer.geocode,
        article.title,
        article.body,
        language=article.language,
        ner=ner,
        outlet_district_id=outlet_district_id,
        parent="process",
        detail=article.outlet_id,
    )
    if is_foreign_subj and geo_res.location_precision != "National":
        title_geo = gazetteer.geocode(
            article.title,
            "",
            language=article.language,
            ner=None,
            outlet_district_id=None,
        )
        if title_geo.location_precision == "National":
            geo_res = GeocodeResult(
                location_precision="National",
                district_id=None,
                upazila_id=None,
                landmark_id=None,
                resolved_landmark=None,
                coordinates=None,
            )

    if precomputed_vec is not None:
        vec = precomputed_vec
        if precomputed_title_vec is not None:
            title_vec = precomputed_title_vec
        elif not is_inplace_edit and article.title_embedding is not None:
            title_vec = [float(x) for x in article.title_embedding]
        else:
            title_vec = list(vec)
    elif not is_inplace_edit and article.dense_embedding is not None:
        vec = [float(x) for x in article.dense_embedding]
        if precomputed_title_vec is not None:
            title_vec = precomputed_title_vec
        elif article.title_embedding is not None:
            title_vec = [float(x) for x in article.title_embedding]
        else:
            title_vec = list(vec)
    else:
        if _should_reuse_title_embedding(
            title_clean, article.title_norm, article.body_norm, article.body_quality
        ):
            raw_vecs = await _run_tracked_thread(
                "task:process_embed",
                "embedder.encode",
                embedder.encode,
                [title_clean],
                parent="process",
                detail=article.outlet_id,
            )
            vec = [float(x) for x in raw_vecs[0]]
            title_vec = list(vec)
        else:
            emb_text = build_embedding_text(title_clean, article.body_norm)
            raw_vecs = await _run_tracked_thread(
                "task:process_embed",
                "embedder.encode",
                embedder.encode,
                [title_clean, emb_text],
                parent="process",
                detail=article.outlet_id,
            )
            title_vec = [float(x) for x in raw_vecs[0]]
            vec = [float(x) for x in raw_vecs[1]]

    if emb_classifier is not None:
        cls_res = _maybe_fuse_embedding_cls(cls_res, vec, emb_classifier)
        _persist_article_cls(article, cls_res)
        post_emb_scope = check_article_scope(
            article.title,
            article.body,
            url=article.url,
            rss_categories=article.rss_categories,
            outlet_id=article.outlet_id,
            classification=cls_res,
        )
        if not post_emb_scope.in_scope:
            await _mark_article_filtered(
                session,
                article,
                cls_res,
                cluster_index=cluster_index,
                staged_cluster_ops=staged_cluster_ops,
                emb_classifier=emb_classifier,
            )
            return

    article.extracted_district_ids = geo_res.extracted_district_ids
    article.primary_district_id = geo_res.district_id
    article.primary_upazila_id = geo_res.upazila_id
    article.primary_landmark_id = geo_res.landmark_id
    article.extracted_locality_en = geo_res.locality_name_en
    article.extracted_locality_bn = geo_res.locality_name_bn
    article.dense_embedding = vec
    article.title_embedding = title_vec
    article.pipeline_status = "embedded"
    if is_inplace_edit:
        await session.flush()

    # In-place update on an existing clustered article: refresh centroids + B5 consensus
    # and append a new ClusterRevision WITHOUT creating a duplicate cluster.
    if is_inplace_edit and article.cluster_id is not None:
        existing_cluster = await session.get(NewsCluster, article.cluster_id)
        if existing_cluster is not None:
            prev_event_time = existing_cluster.event_time
            prev_precision = existing_cluster.location_precision
            prev_district_id = existing_cluster.district_id

            article.pipeline_status = "completed"
            await session.flush()

            originals = await list_cluster_articles(
                session, existing_cluster.id, include_wire_duplicates=False
            )
            new_body_centroid = _compute_mean_centroid(
                [art.dense_embedding for art, _ in originals]
            )
            new_title_centroid = _compute_mean_centroid(
                [
                    art.title_embedding
                    if art.title_embedding is not None
                    else art.dense_embedding
                    for art, _ in originals
                ]
            )
            if new_body_centroid is not None or new_title_centroid is not None:
                await upsert_cluster_vectors(
                    session,
                    existing_cluster.id,
                    centroid_embedding=new_body_centroid,
                    title_centroid_embedding=new_title_centroid,
                    update_body=new_body_centroid is not None,
                    update_title=new_title_centroid is not None,
                )

            current_last = existing_cluster.last_article_time or existing_cluster.published_time
            existing_cluster.last_article_time = max(
                current_last, article.content_updated_at or article.published_time
            )
            existing_cluster.updated_at = datetime.now(UTC)

            max_cls_conf = await _recompute_cluster_consensus(
                existing_cluster,
                originals,
                current_article_id=article.id,
                current_cls=cls_res,
                geo_res=geo_res,
                emb_classifier=emb_classifier,
            )
            await session.flush()

            def _verify_on_inplace_edit(synth: SummarySynthesisResult) -> None:
                apply_llm_low_confidence_verification(
                    existing_cluster,
                    synth,
                    gazetteer=gazetteer,
                    cls_confidence=max_cls_conf,
                    ambiguous_upazilas=geo_res.ambiguous_upazilas,
                    language=article.language,
                    body_quality=article.body_quality,
                    reference_time=article.published_time,
                    is_foreign_subject=bool(is_foreign_subj and not originals),
                    source_articles=originals,
                )

            edit_summary_kwargs = _extractive_replace_kwargs(
                existing_cluster,
                allow_llm_summary,
                dirty_summary_clusters,
                initial_extractive_cluster_ids,
            )
            edit_was_tick_initial = bool(edit_summary_kwargs)
            edit_deferred = _should_defer_llm_revision(
                existing_cluster,
                originals,
                allow_llm_summary=allow_llm_summary,
                dirty_summary_clusters=dirty_summary_clusters,
                initial_extractive_cluster_ids=initial_extractive_cluster_ids,
            )
            if edit_deferred:
                edit_summary_kwargs["defer_llm_revision"] = True
            diff_detected = await apply_cluster_summary_and_emit(
                session,
                existing_cluster,
                trigger_article_ids=[article.id],
                previous_event_time=prev_event_time,
                previous_location_precision=prev_precision,
                previous_district_id=prev_district_id,
                force_revision=True,
                allow_llm=allow_llm_summary,
                on_synthesis=_verify_on_inplace_edit,
                **edit_summary_kwargs,
            )
            if (
                dirty_summary_clusters is not None
                and not allow_llm_summary
                and diff_detected
                and getattr(existing_cluster, "content_type", "news") == "news"
                and len(originals) >= 2
            ):
                prior_st = getattr(existing_cluster, "summary_status", None)
                existing_cluster.summary_status = "pending_llm"
                if prior_st not in ("pending_llm", "in_progress"):
                    existing_cluster.summary_attempts = 0
                    existing_cluster.summary_last_error_at = None
            if staged_cluster_ops is not None:
                staged_cluster_ops.append(
                    ("upsert", (existing_cluster, new_body_centroid, new_title_centroid))
                )
                staged_cluster_ops.append(
                    ("subcentroids", (existing_cluster.id, originals))
                )
            elif cluster_index is not None:
                cluster_index.upsert(
                    existing_cluster,
                    originals=originals,
                    body_embedding=new_body_centroid,
                    title_embedding=new_title_centroid,
                    preserve_existing_vectors=(new_body_centroid is None),
                )
            if (
                dirty_summary_clusters is not None
                and not allow_llm_summary
                and diff_detected
                and getattr(existing_cluster, "content_type", "news") == "news"
            ):
                _merge_dirty_cluster_entry(
                    dirty_summary_clusters,
                    existing_cluster.id,
                    {
                        "trigger_article_ids": [article.id],
                        "previous_event_time": existing_cluster.event_time,
                        "previous_location_precision": existing_cluster.location_precision,
                        "previous_district_id": existing_cluster.district_id,
                        "max_cls_conf": max_cls_conf,
                        "ambiguous_upazilas": list(geo_res.ambiguous_upazilas or []),
                        "language": article.language,
                        "body_quality": article.body_quality,
                        "is_foreign_subject": is_foreign_subj,
                        "is_update": True,
                        "initial_extractive_rev": (
                            not edit_deferred
                            and edit_was_tick_initial
                            and int(getattr(existing_cluster, "current_revision_no", 0) or 0) == 1
                        ),
                    },
                )
            _stage_lsh_add_article(
                article=article,
                title_clean=title_clean,
                cluster_id=existing_cluster.id,
                lsh_index=lsh_index,
            )
            return

    snip_orig: NewsArticle | None = None
    snip_cluster: NewsCluster | None = None
    if promote_snippet_id is not None and article.body_quality == "full":
        cand_snip = await session.get(NewsArticle, promote_snippet_id)
        if (
            cand_snip is not None
            and not cand_snip.is_wire_duplicate
            and cand_snip.body_quality == "snippet"
            and cand_snip.pipeline_status == "completed"
            and cand_snip.cluster_id is not None
        ):
            cand_cl = await session.get(NewsCluster, cand_snip.cluster_id)
            if (
                cand_cl is not None
                and cand_cl.content_type == "news"
                and not cand_cl.is_seeded_mock
            ):
                snip_orig = cand_snip
                snip_cluster = cand_cl

    active_verifier = verifier if verifier is not None else build_pair_verifier()
    match_res: ClusterMatchResult = await find_matching_cluster_detailed(
        session,
        vec,
        article.published_time,
        geo_res.district_id,
        geo_res.upazila_id,
        geo_res.extracted_district_ids,
        title_embedding=title_vec,
        article_title=title_clean,
        article_body=article.body_norm,
        article_language=article.language,
        body_quality=article.body_quality,
        verifier=active_verifier,
        cluster_index=cluster_index,
    )

    matched_cluster: NewsCluster | None = match_res.cluster
    if matched_cluster is None and snip_cluster is not None:
        matched_cluster = snip_cluster

    if matched_cluster is not None:
        prev_event_time = matched_cluster.event_time
        prev_precision = matched_cluster.location_precision
        prev_district_id = matched_cluster.district_id

        did_promote_snippet = (
            snip_orig is not None
            and snip_cluster is not None
            and matched_cluster.id == snip_cluster.id
        )
        if did_promote_snippet and snip_orig is not None:
            snip_orig.is_wire_duplicate = True
            snip_orig.duplicate_of_article_id = article.id
            await session.execute(
                update(NewsArticle)
                .where(NewsArticle.duplicate_of_article_id == snip_orig.id)
                .values(duplicate_of_article_id=article.id)
            )
            if lsh_index is not None:
                lsh_index.demote_snippet(snip_orig.id)

            article.is_wire_duplicate = False
            article.duplicate_of_article_id = None
            article.cluster_id = matched_cluster.id
            article.pipeline_status = "completed"
            await session.flush()

            originals = await list_cluster_articles(
                session,
                matched_cluster.id,
                include_wire_duplicates=False,
                include_embeddings=True,
            )
            if outlet_obj is not None and all(
                art.id != article.id for art, _ in originals
            ):
                originals = [*originals, (article, outlet_obj)]
            new_body_centroid = _compute_mean_centroid(
                [art.dense_embedding for art, _ in originals]
            )
            new_title_centroid = _compute_mean_centroid(
                [
                    art.title_embedding
                    if art.title_embedding is not None
                    else art.dense_embedding
                    for art, _ in originals
                ]
            )
            if new_body_centroid is not None or new_title_centroid is not None:
                await upsert_cluster_vectors(
                    session,
                    matched_cluster.id,
                    centroid_embedding=new_body_centroid,
                    title_centroid_embedding=new_title_centroid,
                    update_body=new_body_centroid is not None,
                    update_title=new_title_centroid is not None,
                )
            matched_body_vec = new_body_centroid
            matched_title_vec = new_title_centroid

            langs = sorted({art.language for art, _ in originals if art.language})
            if langs:
                matched_cluster.cluster_languages = langs
            matched_cluster.mentioned_district_ids = sorted(
                {
                    d
                    for art, _ in originals
                    for d in (art.extracted_district_ids or ())
                    if d
                }
                | ({geo_res.district_id} if geo_res.district_id else set())
            )
            if len(originals) == 1 and originals[0][0].id == article.id:
                matched_cluster.location_precision = geo_res.location_precision
                matched_cluster.district_id = geo_res.district_id
                matched_cluster.upazila_id = geo_res.upazila_id
                matched_cluster.resolved_landmark = geo_res.resolved_landmark
                matched_cluster.geom = _point_wkt(geo_res.coordinates)
                matched_cluster.locality_name_en = geo_res.locality_name_en
                matched_cluster.locality_name_bn = geo_res.locality_name_bn
        else:
            existing_originals = await list_cluster_articles(
                session,
                matched_cluster.id,
                include_wire_duplicates=False,
                include_embeddings=False,
            )
            orig_count = len(existing_originals)

            existing_vec_row = await get_cluster_vector(session, matched_cluster.id)
            existing_centroid = (
                list(existing_vec_row.centroid_embedding)
                if (
                    existing_vec_row is not None
                    and existing_vec_row.centroid_embedding is not None
                )
                else None
            )
            matched_body_vec = update_centroid(existing_centroid, vec, orig_count)
            existing_title_centroid = (
                list(existing_vec_row.title_centroid_embedding)
                if (
                    existing_vec_row is not None
                    and existing_vec_row.title_centroid_embedding is not None
                )
                else existing_centroid
            )
            matched_title_vec = update_centroid(
                existing_title_centroid, title_vec, orig_count
            )
            await upsert_cluster_vectors(
                session,
                matched_cluster.id,
                centroid_embedding=matched_body_vec,
                title_centroid_embedding=matched_title_vec,
            )

            article.cluster_id = matched_cluster.id
            article.pipeline_status = "completed"
            await session.flush()

            if outlet_obj is not None and all(
                art.id != article.id for art, _ in existing_originals
            ):
                originals = [*existing_originals, (article, outlet_obj)]
            else:
                originals = await list_cluster_articles(
                    session,
                    matched_cluster.id,
                    include_wire_duplicates=False,
                    include_embeddings=False,
                )

        if article.published_time < matched_cluster.published_time:
            matched_cluster.published_time = article.published_time
            await _ensure_parent_link_causal(session, matched_cluster)

        current_last = matched_cluster.last_article_time or matched_cluster.published_time
        matched_cluster.last_article_time = max(current_last, article.published_time)
        matched_cluster.updated_at = datetime.now(UTC)

        max_cls_conf = await _recompute_cluster_consensus(
            matched_cluster,
            originals,
            current_article_id=article.id,
            current_cls=cls_res,
            geo_res=geo_res,
            emb_classifier=emb_classifier,
        )
        await session.flush()

        def _verify_on_join(synth: SummarySynthesisResult) -> None:
            apply_llm_low_confidence_verification(
                matched_cluster,
                synth,
                gazetteer=gazetteer,
                cls_confidence=max_cls_conf,
                ambiguous_upazilas=geo_res.ambiguous_upazilas,
                language=article.language,
                body_quality=article.body_quality,
                reference_time=article.published_time,
                is_foreign_subject=bool(is_foreign_subj and not originals),
                source_articles=originals,
            )

        was_unrevised = (
            int(getattr(matched_cluster, "current_revision_no", 0) or 0) < 1
            or not matched_cluster.summary_en
        )
        join_summary_kwargs = _extractive_replace_kwargs(
            matched_cluster,
            allow_llm_summary,
            dirty_summary_clusters,
            initial_extractive_cluster_ids,
        )
        join_was_tick_initial = bool(join_summary_kwargs)
        join_deferred = _should_defer_llm_revision(
            matched_cluster,
            originals,
            allow_llm_summary=allow_llm_summary,
            dirty_summary_clusters=dirty_summary_clusters,
            initial_extractive_cluster_ids=initial_extractive_cluster_ids,
        )
        if join_deferred:
            join_summary_kwargs["defer_llm_revision"] = True
        diff_detected = await apply_cluster_summary_and_emit(
            session,
            matched_cluster,
            trigger_article_ids=[article.id],
            previous_event_time=prev_event_time,
            previous_location_precision=prev_precision,
            previous_district_id=prev_district_id,
            force_revision=did_promote_snippet and not was_unrevised,
            allow_llm=allow_llm_summary,
            on_synthesis=_verify_on_join,
            **join_summary_kwargs,
        )
        if (
            dirty_summary_clusters is not None
            and not allow_llm_summary
            and diff_detected
            and getattr(matched_cluster, "content_type", "news") == "news"
            and len(originals) >= 2
        ):
            prior_st = getattr(matched_cluster, "summary_status", None)
            matched_cluster.summary_status = "pending_llm"
            if prior_st not in ("pending_llm", "in_progress"):
                matched_cluster.summary_attempts = 0
                matched_cluster.summary_last_error_at = None
        _stage_lsh_add_article(
            article=article,
            title_clean=title_clean,
            cluster_id=matched_cluster.id,
            lsh_index=lsh_index,
        )
        if staged_cluster_ops is not None:
            staged_cluster_ops.append(
                ("upsert", (matched_cluster, matched_body_vec, matched_title_vec))
            )
            staged_cluster_ops.append(("subcentroids", (matched_cluster.id, originals)))
        elif cluster_index is not None:
            cluster_index.upsert(
                matched_cluster,
                originals=originals,
                body_embedding=matched_body_vec,
                title_embedding=matched_title_vec,
                preserve_existing_vectors=(matched_body_vec is None),
            )
        if (
            dirty_summary_clusters is not None
            and not allow_llm_summary
            and diff_detected
            and getattr(matched_cluster, "content_type", "news") == "news"
        ):
            _merge_dirty_cluster_entry(
                dirty_summary_clusters,
                matched_cluster.id,
                {
                    "trigger_article_ids": [article.id],
                    "previous_event_time": matched_cluster.event_time,
                    "previous_location_precision": matched_cluster.location_precision,
                    "previous_district_id": matched_cluster.district_id,
                    "max_cls_conf": max_cls_conf,
                    "ambiguous_upazilas": list(geo_res.ambiguous_upazilas or []),
                    "language": article.language,
                    "body_quality": article.body_quality,
                    "is_foreign_subject": is_foreign_subj,
                    "is_update": True,
                    "initial_extractive_rev": (
                        not join_deferred
                        and (join_was_tick_initial or was_unrevised)
                        and int(getattr(matched_cluster, "current_revision_no", 0) or 0) == 1
                    ),
                },
            )
        return

    if match_res.decision == "followup" and match_res.verified_parent_id is not None:
        parent_cluster_id: UUID | None = match_res.verified_parent_id
    else:
        parent_cluster_id = await find_parent_cluster(
            session,
            vec,
            article.published_time,
            geo_res.district_id,
            title_embedding=title_vec,
            extracted_district_ids=geo_res.extracted_district_ids,
            article_title=title_clean,
            article_body=article.body_norm,
            article_language=article.language,
            body_quality=article.body_quality,
            cluster_index=cluster_index,
        )

    initial_mentioned = sorted(
        {d for d in (*geo_res.extracted_district_ids, geo_res.district_id) if d}
    )
    new_cluster = NewsCluster(
        id=uuid4(),
        parent_cluster_id=parent_cluster_id,
        district_id=geo_res.district_id,
        upazila_id=geo_res.upazila_id,
        locality_name_en=geo_res.locality_name_en,
        locality_name_bn=geo_res.locality_name_bn,
        location_precision=geo_res.location_precision,
        resolved_landmark=geo_res.resolved_landmark,
        geom=_point_wkt(geo_res.coordinates),
        category=cls_res.category,
        subcategory=cls_res.subcategory,
        content_type=cls_res.content_type,
        is_travel_alert=cls_res.is_travel_alert,
        event_time=time_res.event_time,
        event_time_confidence=time_res.confidence,
        event_time_evidence=time_res.evidence,
        published_time=article.published_time,
        last_article_time=article.published_time,
        headline_en=article.title,
        headline_bn=article.title,
        summary_en="",
        summary_bn="",
        corroboration_index=Decimal("0.0"),
        coverage_breakdown={},
        fact_attributions=[],
        centroid_embedding=None,
        title_centroid_embedding=None,
        cluster_languages=[article.language] if article.language else [],
        mentioned_district_ids=initial_mentioned,
        is_seeded_mock=False,
        current_revision_no=1,
    )
    session.add(new_cluster)
    await session.flush()
    await upsert_cluster_vectors(
        session,
        new_cluster.id,
        centroid_embedding=vec,
        title_centroid_embedding=title_vec,
    )
    article.cluster_id = new_cluster.id
    article.pipeline_status = "completed"
    await session.flush()

    def _verify_on_create(synth: SummarySynthesisResult) -> None:
        apply_llm_low_confidence_verification(
            new_cluster,
            synth,
            gazetteer=gazetteer,
            cls_confidence=cls_res.confidence,
            ambiguous_upazilas=geo_res.ambiguous_upazilas,
            language=article.language,
            body_quality=article.body_quality,
            reference_time=article.published_time,
            is_foreign_subject=is_foreign_subj,
            source_articles=[(article, outlet_obj)] if outlet_obj is not None else [article],
        )

    new_summary_kwargs: dict[str, Any] = {}
    if apply_cluster_summary_and_emit is _DEFAULT_APPLY_CLUSTER_SUMMARY and outlet_obj is not None:
        new_summary_kwargs["preloaded_articles"] = [(article, outlet_obj)]
        new_summary_kwargs["preloaded_revisions"] = []
        new_summary_kwargs["precomputed_coords"] = geo_res.coordinates

    diff_detected = await apply_cluster_summary_and_emit(
        session,
        new_cluster,
        trigger_article_ids=[article.id],
        allow_llm=allow_llm_summary,
        on_synthesis=_verify_on_create,
        **new_summary_kwargs,
    )
    _stage_lsh_add_article(
        article=article,
        title_clean=title_clean,
        cluster_id=new_cluster.id,
        lsh_index=lsh_index,
    )
    initial_originals: list[Any] = (
        [(article, outlet_obj)] if outlet_obj is not None else [article]
    )
    if staged_cluster_ops is not None:
        staged_cluster_ops.append(("upsert", (new_cluster, vec, title_vec)))
        staged_cluster_ops.append(("subcentroids", (new_cluster.id, initial_originals)))
    elif cluster_index is not None:
        cluster_index.upsert(
            new_cluster,
            originals=initial_originals,
            body_embedding=vec,
            title_embedding=title_vec,
        )
    if (
        dirty_summary_clusters is not None
        and not allow_llm_summary
        and diff_detected
        and getattr(new_cluster, "content_type", "news") == "news"
    ):
        _merge_dirty_cluster_entry(
            dirty_summary_clusters,
            new_cluster.id,
            {
                "trigger_article_ids": [article.id],
                "previous_event_time": new_cluster.event_time,
                "previous_location_precision": new_cluster.location_precision,
                "previous_district_id": new_cluster.district_id,
                "max_cls_conf": cls_res.confidence,
                "ambiguous_upazilas": list(geo_res.ambiguous_upazilas or []),
                "language": article.language,
                "body_quality": article.body_quality,
                "is_foreign_subject": is_foreign_subj,
                "is_update": False,
                "initial_extractive_rev": (
                    int(getattr(new_cluster, "current_revision_no", 0) or 0) == 1
                ),
            },
        )


def _is_tick_initial_extractive(
    cluster: NewsCluster,
    dirty_summary_clusters: dict[UUID, dict[str, Any]] | None,
    initial_extractive_cluster_ids: set[UUID] | None,
) -> bool:
    """Return True if cluster holds only an inline extractive rev 1 from this tick."""
    if int(getattr(cluster, "current_revision_no", 0) or 0) != 1:
        return False
    cid = getattr(cluster, "id", None)
    if cid is None:
        return False
    if initial_extractive_cluster_ids is not None and cid in initial_extractive_cluster_ids:
        return True
    if dirty_summary_clusters is not None:
        return bool(dirty_summary_clusters.get(cid, {}).get("initial_extractive_rev"))
    return False


def _should_defer_llm_revision(
    cluster: NewsCluster,
    originals: Sequence[Any],
    *,
    allow_llm_summary: bool,
    dirty_summary_clusters: dict[UUID, dict[str, Any]] | None,
    initial_extractive_cluster_ids: set[UUID] | None,
) -> bool:
    """Return True on free/proxy when a cross-tick multi-article cluster skips extractive rev."""
    if allow_llm_summary or dirty_summary_clusters is None:
        return False
    if getattr(cluster, "content_type", "news") != "news":
        return False
    if int(getattr(cluster, "current_revision_no", 0) or 0) < 1 or not cluster.summary_en:
        return False
    if _is_tick_initial_extractive(
        cluster, dirty_summary_clusters, initial_extractive_cluster_ids
    ):
        return False
    non_wire_count = sum(
        1
        for entry in originals
        if not getattr(
            entry[0] if isinstance(entry, tuple) else entry,
            "is_wire_duplicate",
            False,
        )
    )
    return non_wire_count >= 2


def _extractive_replace_kwargs(
    cluster: NewsCluster,
    allow_llm_summary: bool,
    dirty_summary_clusters: dict[UUID, dict[str, Any]] | None,
    initial_extractive_cluster_ids: set[UUID] | None,
) -> dict[str, Any]:
    """Return replace_initial_revision kwarg when overwriting a tick-local extractive rev."""
    if not allow_llm_summary and _is_tick_initial_extractive(
        cluster, dirty_summary_clusters, initial_extractive_cluster_ids
    ):
        return {"replace_initial_revision": True}
    return {}


def _is_same_tick_extractive_rev1(existing_revs: Sequence[Any]) -> bool:
    """Return True if the sole rev 1 is a same-tick multi-article extractive summary."""
    return (
        len(existing_revs) == 1
        and int(getattr(existing_revs[0], "revision_no", 0) or 0) == 1
        and str(getattr(existing_revs[0], "what_changed_en", "") or "").startswith(
            "Updated summary incorporating "
        )
    )


def _recover_resumed_cls_conf(
    meta: Mapping[str, Any],
    originals: Sequence[tuple[Any, Any]],
) -> float:
    """Recover max article classification confidence from tick metadata or DB originals."""
    if meta.get("max_cls_conf") is not None:
        return float(meta["max_cls_conf"])
    return max(
        (
            float(art.article_cls_confidence)
            for art, _ in originals
            if getattr(art, "article_cls_confidence", None) is not None
        ),
        default=0.0,
    )


def _recover_resumed_trigger_ids(
    meta: Mapping[str, Any],
    originals: Sequence[tuple[Any, Any]],
    existing_revs: Sequence[Any],
    *,
    replacing_initial: bool,
) -> list[UUID]:
    """Recover trigger_article_ids from tick metadata, or diff against the latest revision."""
    raw_triggers = meta.get("trigger_article_ids") or []
    if raw_triggers:
        return list(raw_triggers)
    original_ids = [art.id for art, _ in originals]
    if replacing_initial:
        return original_ids
    recorded_ids: set[UUID] = set()
    if existing_revs:
        last_rev = max(
            existing_revs,
            key=lambda r: int(getattr(r, "revision_no", 0) or 0),
        )
        for raw_id in getattr(last_rev, "trigger_article_ids", None) or ():
            if isinstance(raw_id, UUID):
                recorded_ids.add(raw_id)
            else:
                try:
                    recorded_ids.add(UUID(str(raw_id)))
                except (TypeError, ValueError):
                    continue
    diff_ids = [aid for aid in original_ids if aid not in recorded_ids]
    return diff_ids if diff_ids else original_ids


async def _mark_summary_outcome_db(
    session: AsyncSession,
    cluster_id: UUID,
    *,
    outcome: Literal[
        "llm_ready", "retry_or_fail", "budget_skip", "extractive_only", "requeue_cancelled"
    ],
    attempts_override: int | None = None,
    allow_from_pending: bool = False,
    max_attempts: int = _SUMMARY_MAX_ATTEMPTS,
    now_utc: datetime | None = None,
) -> None:
    """Persist summary queue outcome without overwriting a newly re-enqueued pending_llm row."""
    if not isinstance(session, AsyncSession):
        return
    row = (
        await session.execute(
            select(NewsCluster.summary_status, NewsCluster.summary_attempts)
            .where(NewsCluster.id == cluster_id)
            .with_for_update()
        )
    ).first()
    if row is None:
        return
    curr_status = str(row[0] or "extractive_only")
    curr_attempts = int(row[1] or 0)
    ts = now_utc or datetime.now(UTC)

    if outcome == "llm_ready":
        # Never let a stale llm_ready clobber a row concurrently re-enqueued as pending_llm.
        if curr_status == "pending_llm" and not allow_from_pending:
            return
        await release_summary_claim(
            session,
            cluster_id,
            status="llm_ready",
            last_error_at=None,
            reset_attempts=True,
        )
        return

    if outcome == "extractive_only":
        if curr_status == "in_progress":
            await release_summary_claim(
                session,
                cluster_id,
                status="extractive_only",
                last_error_at=None,
                reset_attempts=True,
            )
        return

    if outcome == "budget_skip":
        if curr_status in ("in_progress", "pending_llm"):
            restored_attempts = (
                max(0, curr_attempts - 1) if curr_status == "in_progress" else curr_attempts
            )
            await session.execute(
                update(NewsCluster)
                .where(NewsCluster.id == cluster_id)
                .values(
                    summary_status="pending_llm",
                    summary_attempts=restored_attempts,
                    summary_last_error_at=ts,
                )
            )
            await session.flush()
        return

    if outcome == "requeue_cancelled":
        if curr_status in ("in_progress", "pending_llm"):
            restored_attempts = (
                max(0, curr_attempts - 1) if curr_status == "in_progress" else curr_attempts
            )
            await session.execute(
                update(NewsCluster)
                .where(NewsCluster.id == cluster_id)
                .values(
                    summary_status="pending_llm",
                    summary_attempts=restored_attempts,
                    summary_last_error_at=None,
                )
            )
            await session.flush()
        return

    # outcome == "retry_or_fail"
    if attempts_override is not None:
        effective_attempts = int(attempts_override)
    elif curr_status == "in_progress":
        effective_attempts = curr_attempts
    else:
        effective_attempts = curr_attempts + 1
    next_status: Literal["pending_llm", "failed"] = (
        "failed" if effective_attempts >= max_attempts else "pending_llm"
    )
    await session.execute(
        update(NewsCluster)
        .where(NewsCluster.id == cluster_id)
        .values(
            summary_status=next_status,
            summary_attempts=effective_attempts,
            summary_last_error_at=ts,
        )
    )
    await session.flush()


async def _release_summary_outcomes_safe(
    session: AsyncSession,
    cluster_ids: Sequence[UUID],
    *,
    outcome: Literal["retry_or_fail", "budget_skip", "extractive_only", "requeue_cancelled"],
    attempts_by_cid: dict[UUID, int] | None = None,
    max_attempts: int = _SUMMARY_MAX_ATTEMPTS,
    now_utc: datetime | None = None,
) -> None:
    """Release summary claims safely, committing in isolation so rollback cannot drop status."""
    if not isinstance(session, AsyncSession) or not cluster_ids:
        return
    try:
        async with session.begin_nested():
            for cid in cluster_ids:
                override = (
                    attempts_by_cid.get(cid) if attempts_by_cid is not None else None
                )
                await _mark_summary_outcome_db(
                    session,
                    cid,
                    outcome=outcome,
                    attempts_override=override,
                    max_attempts=max_attempts,
                    now_utc=now_utc,
                )
        await session.commit()
        return
    except Exception as exc:
        try:
            if not getattr(session, "is_active", True):
                await session.rollback()
        except Exception:
            pass
        logger.warning(
            "Primary session failed persisting summary queue outcome (%s): %s; "
            "retrying on fresh session.",
            outcome,
            exc,
        )
    try:
        async with AsyncSessionLocal() as fresh_session:
            async with fresh_session.begin_nested():
                for cid in cluster_ids:
                    override = (
                        attempts_by_cid.get(cid) if attempts_by_cid is not None else None
                    )
                    await _mark_summary_outcome_db(
                        fresh_session,
                        cid,
                        outcome=outcome,
                        attempts_override=override,
                        max_attempts=max_attempts,
                        now_utc=now_utc,
                    )
            await fresh_session.commit()
    except Exception as fallback_exc:
        logger.warning(
            "Failed to persist summary queue outcome (%s) on fallback session: %s",
            outcome,
            fallback_exc,
        )


async def _persist_llm_ledger_isolated(
    session: AsyncSession,
    *,
    profile_name: str,
    api_key: str,
    usage_recs: Sequence[Any],
    exh_list: Sequence[tuple[str, datetime]],
) -> None:
    """Persist and immediately commit LLM usage/exhaustion ledger rows before cluster writes.

    Leaves rollback handling to the caller so callers can inspect ``session.is_active``,
    roll back, and invalidate any session-bound ORM caches atomically.
    """
    if not usage_recs and not exh_list:
        return
    async with session.begin_nested():
        for u in usage_recs:
            await persist_model_usage_safe(
                session,
                profile_name=profile_name,
                api_key=api_key,
                model=u.model,
                prompt_tokens=u.prompt_tokens,
                completion_tokens=u.completion_tokens,
            )
            await record_llm_usage(
                session,
                prompt_tokens=u.prompt_tokens,
                completion_tokens=u.completion_tokens,
                cost_usd=u.cost_usd,
            )
        for exh_model, until_utc in exh_list:
            await persist_model_exhausted_safe(
                session,
                profile_name=profile_name,
                api_key=api_key,
                model=exh_model,
                exhausted_until=until_utc,
            )
    await session.commit()


def _extract_initial_extractive_ids(
    *dirty_maps: dict[UUID, dict[str, Any]] | None,
) -> set[UUID]:
    """Collect cluster IDs whose rev 1 in ``dirty_maps`` is a tick-local extractive placeholder."""
    return {
        cid
        for dirty_map in dirty_maps
        if dirty_map is not None
        for cid, entry in dirty_map.items()
        if entry.get("initial_extractive_rev")
    }


def _resolve_surviving_cluster_id(
    cluster_id: UUID,
    merged_into: dict[UUID, UUID],
) -> UUID:
    """Resolve transitive cluster consolidation chains (A -> B -> C) with cycle guard."""
    current = cluster_id
    visited: set[UUID] = {current}
    while current in merged_into:
        nxt = merged_into[current]
        if nxt in visited:
            logger.warning(
                "Detected cycle while resolving merged cluster %s (stopped at %s).",
                cluster_id,
                current,
            )
            break
        visited.add(nxt)
        current = nxt
    return current


def _merge_dirty_cluster_entry(
    target: dict[UUID, dict[str, Any]],
    cluster_id: UUID,
    incoming: dict[str, Any],
) -> None:
    """Merge dirty-summary metadata for ``cluster_id``, preserving earliest snapshot."""
    existing = target.get(cluster_id)
    if existing is None:
        trigger_ids: list[UUID] = []
        seen_ids: set[UUID] = set()
        for aid in incoming.get("trigger_article_ids") or ():
            if aid not in seen_ids:
                seen_ids.add(aid)
                trigger_ids.append(aid)
        ambig: list[str] = []
        seen_ambig: set[str] = set()
        for name in incoming.get("ambiguous_upazilas") or ():
            if name and name not in seen_ambig:
                seen_ambig.add(name)
                ambig.append(name)
        target[cluster_id] = {
            "trigger_article_ids": trigger_ids,
            "previous_event_time": incoming.get("previous_event_time"),
            "previous_location_precision": incoming.get("previous_location_precision"),
            "previous_district_id": incoming.get("previous_district_id"),
            "max_cls_conf": incoming.get("max_cls_conf"),
            "ambiguous_upazilas": ambig,
            "language": incoming.get("language"),
            "body_quality": incoming.get("body_quality") or "full",
            "is_foreign_subject": bool(incoming.get("is_foreign_subject", False)),
            "is_update": bool(incoming.get("is_update", False)),
            "initial_extractive_rev": bool(incoming.get("initial_extractive_rev", False)),
        }
        return

    seen_ids = set(existing["trigger_article_ids"])
    for aid in incoming.get("trigger_article_ids") or ():
        if aid not in seen_ids:
            seen_ids.add(aid)
            existing["trigger_article_ids"].append(aid)

    for snap_key in (
        "previous_event_time",
        "previous_location_precision",
        "previous_district_id",
        "language",
    ):
        if existing.get(snap_key) is None and incoming.get(snap_key) is not None:
            existing[snap_key] = incoming[snap_key]

    in_conf = incoming.get("max_cls_conf")
    if in_conf is not None:
        ex_conf = existing.get("max_cls_conf")
        existing["max_cls_conf"] = (
            float(in_conf) if ex_conf is None else max(float(ex_conf), float(in_conf))
        )

    seen_ambig = set(existing["ambiguous_upazilas"])
    for name in incoming.get("ambiguous_upazilas") or ():
        if name and name not in seen_ambig:
            seen_ambig.add(name)
            existing["ambiguous_upazilas"].append(name)

    if incoming.get("is_update") and not incoming.get("initial_extractive_rev"):
        existing["initial_extractive_rev"] = False
    elif not existing.get("is_update") and incoming.get("initial_extractive_rev"):
        existing["initial_extractive_rev"] = True

    if incoming.get("body_quality") == "full":
        existing["body_quality"] = "full"
    elif existing.get("body_quality") is None and incoming.get("body_quality") is not None:
        existing["body_quality"] = incoming["body_quality"]

    if "is_foreign_subject" in incoming:
        existing["is_foreign_subject"] = bool(
            existing.get("is_foreign_subject", False)
        ) and bool(incoming.get("is_foreign_subject", False))

    if incoming.get("is_update"):
        existing["is_update"] = True


async def _run_coalesced_llm_summaries(
    session: AsyncSession,
    dirty_clusters: dict[UUID, dict[str, Any]],
    merged_into: dict[UUID, UUID],
    gazetteer: GeoGazetteer,
    *,
    cluster_index: ClusterVectorIndex | None = None,
) -> int:
    """Summarize each surviving eligible dirty/queued cluster via LLM at most once per tick."""
    now_utc = datetime.now(UTC)
    resolved_dirty: dict[UUID, dict[str, Any]] = {}
    for raw_cid, entry in dirty_clusters.items():
        survivor_id = _resolve_surviving_cluster_id(raw_cid, merged_into)
        _merge_dirty_cluster_entry(resolved_dirty, survivor_id, entry)

    can_claim_db = (
        isinstance(session, AsyncSession)
        or claim_pending_summary_clusters is not _DEFAULT_CLAIM_PENDING_SUMMARY_CLUSTERS
    )
    claimed_ids: list[UUID] = []
    if can_claim_db:
        try:
            claimed_ids = list(
                await claim_pending_summary_clusters(
                    session,
                    limit=_SUMMARY_CLAIM_LIMIT,
                    max_attempts=_SUMMARY_MAX_ATTEMPTS,
                    stale_minutes=_SUMMARY_STALE_MINUTES,
                    now_utc=now_utc,
                )
            )
            if claimed_ids and isinstance(session, AsyncSession):
                await session.commit()
        except Exception as exc:
            if isinstance(session, AsyncSession) and not getattr(session, "is_active", True):
                await session.rollback()
            logger.warning("Failed to claim pending summary clusters: %s", exc)
            claimed_ids = []

    claimed_set: set[UUID] = set()
    for raw_cid in claimed_ids:
        survivor_id = _resolve_surviving_cluster_id(raw_cid, merged_into)
        claimed_set.add(survivor_id)
        if survivor_id not in resolved_dirty:
            resolved_dirty[survivor_id] = {"trigger_article_ids": []}

    if not resolved_dirty:
        emit(StageEvent("summarize", "done", current=0, total=0, detail="0 clusters"))
        return 0

    can_bulk_db = (
        isinstance(session, AsyncSession)
        and list_cluster_articles is _DEFAULT_LIST_CLUSTER_ARTICLES
        and list_cluster_revisions is _DEFAULT_LIST_CLUSTER_REVISIONS
    )
    clusters_by_id: dict[UUID, NewsCluster] = {}
    articles_by_cid: dict[UUID, list[tuple[NewsArticle, Outlet]]] = {}
    revs_by_cid: dict[UUID, list[Any]] = {}
    coords_by_cid: dict[UUID, tuple[float, float]] = {}

    if can_bulk_db and resolved_dirty:
        dirty_cids = list(resolved_dirty.keys())
        cluster_stmt = select(NewsCluster).where(NewsCluster.id.in_(dirty_cids))
        if cluster_index is None:
            cluster_stmt = cluster_stmt.options(
                defer(NewsCluster.centroid_embedding),
                defer(NewsCluster.title_centroid_embedding),
            )
        fetched_clusters = (await session.execute(cluster_stmt)).scalars().all()
        clusters_by_id = {cl.id: cl for cl in fetched_clusters}
        news_ids = [
            cid
            for cid, cl in clusters_by_id.items()
            if getattr(cl, "content_type", "news") == "news"
        ]
        if news_ids:
            articles_by_cid = await list_clusters_articles_bulk(
                session,
                news_ids,
                include_wire_duplicates=True,
                include_embeddings=False,
            )

    eligible: list[tuple[UUID, dict[str, Any]]] = []
    ineligible_claimed: list[UUID] = []
    attempts_by_cid: dict[UUID, int] = {}
    pre_updated_at_by_cid: dict[UUID, datetime | None] = {}
    allow_single_outlet_by_cid: dict[UUID, bool] = {}
    originals_by_cid: dict[UUID, list[tuple[NewsArticle, Outlet]]] = {}

    for survivor_id, meta in resolved_dirty.items():
        cluster = (
            clusters_by_id.get(survivor_id)
            if can_bulk_db
            else await session.get(NewsCluster, survivor_id)
        )
        if cluster is None or getattr(cluster, "content_type", "news") != "news":
            if survivor_id in claimed_set:
                ineligible_claimed.append(survivor_id)
            continue
        if can_bulk_db:
            originals = [
                pair
                for pair in articles_by_cid.get(survivor_id, ())
                if not pair[0].is_wire_duplicate
            ]
        else:
            originals = await list_cluster_articles(
                session, survivor_id, include_wire_duplicates=False
            )
        if not originals:
            if survivor_id in claimed_set:
                ineligible_claimed.append(survivor_id)
            continue
        distinct_outlets = {art.outlet_id for art, _ in originals}
        is_update = (
            bool(meta.get("is_update"))
            or bool(cluster.summary_en)
            or int(getattr(cluster, "current_revision_no", 0) or 0) > 1
        )
        if len(distinct_outlets) < 2 and not (is_update and len(originals) >= 2):
            if survivor_id in claimed_set:
                ineligible_claimed.append(survivor_id)
            continue
        curr_attempts = int(getattr(cluster, "summary_attempts", 0) or 0)
        attempts_by_cid[survivor_id] = (
            max(1, curr_attempts) if survivor_id in claimed_set else curr_attempts + 1
        )
        pre_updated_at_by_cid[survivor_id] = getattr(cluster, "updated_at", None)
        allow_single_outlet_by_cid[survivor_id] = is_update and len(originals) >= 2
        originals_by_cid[survivor_id] = originals
        eligible.append((survivor_id, meta))

    if ineligible_claimed and isinstance(session, AsyncSession):
        await _release_summary_outcomes_safe(
            session,
            ineligible_claimed,
            outcome="extractive_only",
            now_utc=now_utc,
        )

    if can_bulk_db and eligible:
        eligible_ids = [cid for cid, _ in eligible]
        revs_by_cid = await list_clusters_revisions_bulk(session, eligible_ids)
        localized_ids = [
            cid
            for cid in eligible_ids
            if (cl := clusters_by_id.get(cid)) is not None
            and cl.location_precision != "National"
            and cl.district_id is not None
        ]
        if localized_ids:
            coord_rows = (
                await session.execute(
                    select(
                        NewsCluster.id,
                        func.ST_X(NewsCluster.geom),
                        func.ST_Y(NewsCluster.geom),
                    ).where(
                        NewsCluster.id.in_(localized_ids),
                        NewsCluster.geom.is_not(None),
                    )
                )
            ).all()
            for cid, lon, lat in coord_rows:
                if lon is not None and lat is not None:
                    coords_by_cid[cid] = (float(lon), float(lat))

    sum_t0 = time.monotonic()
    total = len(eligible)
    emit(StageEvent("summarize", "started", current=0, total=total))
    summarized = 0
    failed = 0

    active_profile = get_llm_profile(
        settings.LLM_PROFILE,
        settings.CLOUD_LLM_MODEL,
        task_models=settings.llm_task_models,
    )
    concurrency = settings.effective_summary_concurrency(active_profile)
    lead_model = (active_profile.lanes.get("summarizer") or [settings.CLOUD_LLM_MODEL])[0]
    lead_spec = get_model_spec(lead_model, active_profile)
    batch_items, batch_chars = settings.effective_summary_batch_limits(lead_spec)
    api_key = settings.LLM_API_KEY.strip()

    use_batch_concurrent = (
        apply_cluster_summary_and_emit is _DEFAULT_APPLY_CLUSTER_SUMMARY
        and bool(api_key)
        and (batch_items > 1 or concurrency > 1)
        and total > 0
    )

    if use_batch_concurrent:
        if active_profile.enforce_usd_budget:
            today_spend = await get_today_llm_spend_usd(session)
            if today_spend >= settings.DAILY_LLM_BUDGET_USD:
                logger.info(
                    "Daily LLM budget reached (%.4f >= %.4f); skipping coalesced summaries.",
                    today_spend,
                    settings.DAILY_LLM_BUDGET_USD,
                )
                if isinstance(session, AsyncSession):
                    await _release_summary_outcomes_safe(
                        session,
                        [cid for cid, _ in eligible],
                        outcome="budget_skip",
                        now_utc=now_utc,
                    )
                emit(
                    StageEvent(
                        stage="summarize",
                        status="done",
                        current=0,
                        total=total,
                        detail="budget_skip",
                        elapsed_s=time.monotonic() - sum_t0,
                    )
                )
                return 0

        meta_by_id: dict[UUID, dict[str, Any]] = {}
        replace_initial_ids: set[UUID] = set()
        summary_inputs: list[ClusterSummaryInput] = []
        for survivor_id, meta in eligible:
            cluster = (
                clusters_by_id.get(survivor_id)
                if can_bulk_db
                else await session.get(NewsCluster, survivor_id)
            )
            if cluster is None or getattr(cluster, "content_type", "news") != "news":
                continue
            articles_with_outlets = (
                articles_by_cid.get(survivor_id, [])
                if can_bulk_db
                else await list_cluster_articles(
                    session, survivor_id, include_wire_duplicates=True
                )
            )
            if not articles_with_outlets:
                continue
            existing_revs = (
                revs_by_cid.get(survivor_id, [])
                if can_bulk_db
                else await list_cluster_revisions(session, survivor_id)
            )
            is_new_cluster = len(existing_revs) == 0
            should_replace_initial = (
                (
                    bool(meta["initial_extractive_rev"])
                    if "initial_extractive_rev" in meta
                    else _is_same_tick_extractive_rev1(existing_revs)
                )
                and len(existing_revs) == 1
                and int(existing_revs[0].revision_no) == 1
            )
            treat_as_initial = is_new_cluster or should_replace_initial
            if should_replace_initial:
                replace_initial_ids.add(survivor_id)
            meta_by_id[survivor_id] = meta
            summary_inputs.append(
                ClusterSummaryInput(
                    cluster_id=survivor_id,
                    sources=snapshot_cluster_sources(articles_with_outlets),
                    existing_summary_en=None if treat_as_initial else cluster.summary_en,
                    is_update=not treat_as_initial,
                    allow_single_outlet_multi_article=(
                        should_replace_initial
                        or bool(allow_single_outlet_by_cid.get(survivor_id))
                    ),
                )
            )

        batches = slice_summary_batches(
            summary_inputs, max_items=batch_items, max_chars=batch_chars
        )
        if batches:
            logger.info(
                "Summarizing %d clusters in %d batches "
                "(max_items=%d, max_chars=%d, concurrency=%d)",
                len(summary_inputs),
                len(batches),
                batch_items,
                batch_chars,
                concurrency,
            )

        sem = asyncio.Semaphore(concurrency)

        async def _run_one_batch(
            batch: list[ClusterSummaryInput],
            batch_idx: int = 0,
        ) -> tuple[
            list[ClusterSummaryInput],
            dict[UUID, SummarySynthesisResult],
            list[Any],
            list[tuple[str, datetime]],
            set[UUID],
            Exception | None,
        ]:
            async with sem:
                if batch_idx > 0 and batch_idx < concurrency and _SUMMARY_BATCH_STAGGER_S > 0:
                    await asyncio.sleep(batch_idx * _SUMMARY_BATCH_STAGGER_S)
                deferred_ids: set[UUID] = set()
                token = begin_batch_deferred_tracking(deferred_ids)
                try:
                    res_map, usage_recs, exh_list = await synthesize_cluster_batch_llm(
                        batch,
                        profile=active_profile,
                        api_key=api_key,
                        cooldown_wait_cap_s=active_profile.summary_cooldown_wait_cap_s,
                    )
                    return batch, res_map, usage_recs, exh_list, deferred_ids, None
                except Exception as exc:
                    return batch, {}, [], [], set(), exc
                finally:
                    end_batch_deferred_tracking(token)

        # Close read-only transaction before launching concurrent LLM HTTP calls
        # (expunge first so loaded ORM snapshots stay readable without lazy loads).
        if isinstance(session, AsyncSession) and session.in_transaction():
            session.expunge_all()
            await session.rollback()

        tasks = [asyncio.create_task(_run_one_batch(b, idx)) for idx, b in enumerate(batches)]
        completed_count = 0
        settled_cids: set[UUID] = set()
        retry_candidates: list[ClusterSummaryInput] = []
        retry_candidate_ids: set[UUID] = set()

        async def _record_batch_failure(
            batch_list: list[ClusterSummaryInput],
            batch_exc: Exception,
        ) -> None:
            nonlocal failed, completed_count
            batch_fail_ids = [item.cluster_id for item in batch_list]
            failed += len(batch_fail_ids) if batch_fail_ids else 1
            completed_count += len(batch_fail_ids)
            if batch_fail_ids and isinstance(session, AsyncSession):
                await _release_summary_outcomes_safe(
                    session,
                    batch_fail_ids,
                    outcome="retry_or_fail",
                    attempts_by_cid=attempts_by_cid,
                    now_utc=now_utc,
                )
            settled_cids.update(item.cluster_id for item in batch_list)
            logger.error("Concurrent summary batch task failed: %s", batch_exc)
            emit(
                StageEvent(
                    stage="summarize",
                    status="progress",
                    current=completed_count,
                    total=total,
                    detail=f"ok={summarized} fail={failed}",
                    elapsed_s=time.monotonic() - sum_t0,
                )
            )

        async def _apply_batch_results(
            batch_list: list[ClusterSummaryInput],
            res_map: dict[UUID, SummarySynthesisResult],
            usage_recs: list[Any],
            exh_list: list[tuple[str, datetime]],
            batch_deferred_ids: set[UUID],
            *,
            allow_defer_retry: bool,
        ) -> None:
            nonlocal summarized, failed, completed_count, can_bulk_db
            batch_dirty = False
            batch_summarized = 0
            batch_upserted_clusters: list[NewsCluster] = []
            batch_failed_ids: list[UUID] = []
            batch_deferred_cids: list[UUID] = []
            batch_succeeded_ids: list[UUID] = []
            if usage_recs or exh_list:
                try:
                    await _persist_llm_ledger_isolated(
                        session,
                        profile_name=active_profile.name,
                        api_key=api_key,
                        usage_recs=usage_recs,
                        exh_list=exh_list,
                    )
                except Exception as exc:
                    session_invalid = not getattr(session, "is_active", True)
                    tx_open = callable(getattr(session, "in_transaction", None)) and bool(
                        session.in_transaction()
                    )
                    if session_invalid or tx_open:
                        await session.rollback()
                        clusters_by_id.clear()
                        articles_by_cid.clear()
                        originals_by_cid.clear()
                        revs_by_cid.clear()
                        coords_by_cid.clear()
                        can_bulk_db = False
                    logger.warning("Failed to persist batch LLM usage: %s", exc)

            for item in batch_list:
                meta = meta_by_id[item.cluster_id]
                synth = res_map.get(item.cluster_id)
                if synth is None:
                    if item.cluster_id in batch_deferred_ids:
                        batch_deferred_cids.append(item.cluster_id)
                        continue
                    completed_count += 1
                    failed += 1
                    batch_failed_ids.append(item.cluster_id)
                    logger.warning(
                        "Coalesced LLM summary missing for cluster %s; "
                        "leaving existing summary unchanged.",
                        item.cluster_id,
                    )
                else:
                    completed_count += 1
                    try:
                        updated = False
                        was_requeued = False
                        async with session.begin_nested():
                            cluster = (
                                clusters_by_id.get(item.cluster_id)
                                if can_bulk_db
                                else await session.get(NewsCluster, item.cluster_id)
                            )
                            if (
                                cluster is not None
                                and isinstance(session, AsyncSession)
                                and cluster not in session
                            ):
                                cluster = await session.merge(cluster, load=False)
                                clusters_by_id[item.cluster_id] = cluster
                            if (
                                isinstance(session, AsyncSession)
                                and can_bulk_db
                                and item.cluster_id in revs_by_cid
                            ):
                                revs_by_cid[item.cluster_id] = [
                                    await session.merge(rev_obj, load=False)
                                    if rev_obj not in session
                                    else rev_obj
                                    for rev_obj in revs_by_cid[item.cluster_id]
                                ]
                            if (
                                cluster is not None
                                and getattr(cluster, "content_type", "news") == "news"
                            ):
                                if isinstance(session, AsyncSession):
                                    locked_row = (
                                        await session.execute(
                                            select(
                                                NewsCluster.summary_status,
                                                NewsCluster.updated_at,
                                            )
                                            .where(NewsCluster.id == cluster.id)
                                            .with_for_update()
                                        )
                                    ).first()
                                    if locked_row is not None:
                                        locked_status, locked_updated_at = locked_row
                                        if cluster.id in claimed_set:
                                            was_requeued = locked_status == "pending_llm"
                                        else:
                                            prev_upd = pre_updated_at_by_cid.get(cluster.id)
                                            was_requeued = (
                                                locked_status == "pending_llm"
                                                and prev_upd is not None
                                                and locked_updated_at is not None
                                                and locked_updated_at > prev_upd
                                            )
                                        if was_requeued:
                                            cluster.summary_status = "pending_llm"
                                pre_event_time = (
                                    meta.get("previous_event_time")
                                    if cluster.event_time is None
                                    else cluster.event_time
                                )
                                pre_precision = (
                                    meta.get("previous_location_precision")
                                    if cluster.location_precision is None
                                    else cluster.location_precision
                                )
                                pre_district_id = (
                                    meta.get("previous_district_id")
                                    if cluster.district_id is None
                                    and cluster.location_precision is None
                                    else cluster.district_id
                                )
                                need_batch_meta = (
                                    meta.get("max_cls_conf") is None
                                    or not (meta.get("trigger_article_ids") or [])
                                )
                                batch_revs: Sequence[Any] = (
                                    (
                                        revs_by_cid.get(item.cluster_id, [])
                                        if can_bulk_db
                                        else await list_cluster_revisions(
                                            session, item.cluster_id
                                        )
                                    )
                                    if need_batch_meta
                                    else ()
                                )
                                batch_originals: Sequence[Any] = (
                                    originals_by_cid.get(item.cluster_id) or ()
                                )
                                if not batch_originals and need_batch_meta:
                                    batch_all = (
                                        articles_by_cid.get(item.cluster_id, [])
                                        if can_bulk_db
                                        else await list_cluster_articles(
                                            session,
                                            item.cluster_id,
                                            include_wire_duplicates=False,
                                        )
                                    )
                                    batch_originals = [
                                        pair
                                        for pair in batch_all
                                        if isinstance(pair, tuple)
                                        and len(pair) == 2
                                        and not getattr(pair[0], "is_wire_duplicate", False)
                                    ]
                                cls_conf = _recover_resumed_cls_conf(meta, batch_originals)
                                ambig_upazilas: list[str] | None = (
                                    meta.get("ambiguous_upazilas") or None
                                )
                                rep_lang = (
                                    meta.get("language")
                                    or (
                                        cluster.cluster_languages[0]
                                        if cluster.cluster_languages
                                        else None
                                    )
                                    or "bn"
                                )
                                trigger_ids = _recover_resumed_trigger_ids(
                                    meta,
                                    batch_originals,
                                    batch_revs,
                                    replacing_initial=(
                                        item.cluster_id in replace_initial_ids
                                    ),
                                )

                                def _verify_on_batched(
                                    s_res: SummarySynthesisResult,
                                    *,
                                    _cluster: NewsCluster = cluster,
                                    _gaz: GeoGazetteer = gazetteer,
                                    _conf: float = cls_conf,
                                    _ambig: list[str] | None = ambig_upazilas,
                                    _lang: str = rep_lang,
                                    _bq: str = str(meta.get("body_quality") or "full"),
                                    _foreign: bool = bool(
                                        meta.get("is_foreign_subject", False)
                                    ),
                                    _sources: Sequence[Any] | None = (
                                        articles_by_cid.get(item.cluster_id)
                                        if can_bulk_db
                                        else originals_by_cid.get(item.cluster_id)
                                    ),
                                ) -> None:
                                    apply_llm_low_confidence_verification(
                                        _cluster,
                                        s_res,
                                        gazetteer=_gaz,
                                        cls_confidence=_conf,
                                        ambiguous_upazilas=_ambig,
                                        language=_lang,
                                        body_quality=_bq,
                                        is_foreign_subject=_foreign,
                                        source_articles=_sources,
                                    )

                                extra_summary_kwargs: dict[str, Any] = {}
                                if (
                                    can_bulk_db
                                    and apply_cluster_summary_and_emit
                                    is _DEFAULT_APPLY_CLUSTER_SUMMARY
                                ):
                                    extra_summary_kwargs["preloaded_articles"] = (
                                        articles_by_cid.get(item.cluster_id)
                                    )
                                    extra_summary_kwargs["preloaded_revisions"] = (
                                        revs_by_cid.get(item.cluster_id)
                                    )
                                    extra_summary_kwargs["precomputed_coords"] = (
                                        coords_by_cid.get(item.cluster_id)
                                    )
                                if item.cluster_id in replace_initial_ids:
                                    extra_summary_kwargs["replace_initial_revision"] = True
                                if was_requeued:
                                    extra_summary_kwargs["preserve_pending_llm"] = True

                                updated = await apply_cluster_summary_and_emit(
                                    session,
                                    cluster,
                                    trigger_article_ids=trigger_ids,
                                    previous_event_time=pre_event_time,
                                    previous_location_precision=pre_precision,
                                    previous_district_id=pre_district_id,
                                    force_revision=True,
                                    allow_llm=True,
                                    require_llm=True,
                                    on_synthesis=_verify_on_batched,
                                    precomputed_synthesis=synth,
                                    **extra_summary_kwargs,
                                )
                                if (
                                    updated
                                    and not was_requeued
                                    and isinstance(session, AsyncSession)
                                ):
                                    await _mark_summary_outcome_db(
                                        session,
                                        cluster.id,
                                        outcome="llm_ready",
                                        allow_from_pending=(cluster.id not in claimed_set),
                                        now_utc=now_utc,
                                    )
                        batch_dirty = True
                        if updated:
                            batch_summarized += 1
                            batch_succeeded_ids.append(item.cluster_id)
                            if cluster is not None:
                                batch_upserted_clusters.append(cluster)
                        else:
                            failed += 1
                            batch_failed_ids.append(item.cluster_id)
                    except Exception as exc:
                        batch_failed_ids.append(item.cluster_id)
                        if not getattr(session, "is_active", True):
                            await session.rollback()
                            batch_dirty = False
                            batch_failed_ids.extend(batch_succeeded_ids)
                            batch_succeeded_ids.clear()
                            failed += batch_summarized + 1
                            batch_summarized = 0
                            batch_upserted_clusters.clear()
                            clusters_by_id.clear()
                            articles_by_cid.clear()
                            originals_by_cid.clear()
                            revs_by_cid.clear()
                            coords_by_cid.clear()
                            can_bulk_db = False
                        else:
                            failed += 1
                        logger.exception(
                            "Coalesced LLM commit failed for cluster %s: %s",
                            item.cluster_id,
                            exc,
                        )

                emit(
                    StageEvent(
                        stage="summarize",
                        status="progress",
                        current=completed_count,
                        total=total,
                        detail=(
                            f"ok={summarized + batch_summarized} fail={failed}"
                            if failed
                            else f"ok={summarized + batch_summarized}"
                        ),
                        elapsed_s=time.monotonic() - sum_t0,
                    )
                )

            if batch_dirty:
                try:
                    await session.commit()
                    summarized += batch_summarized
                    if cluster_index is not None:
                        for upserted_cluster in batch_upserted_clusters:
                            cluster_index.upsert(
                                upserted_cluster, preserve_existing_vectors=True
                            )
                except Exception as exc:
                    await session.rollback()
                    failed += batch_summarized
                    batch_failed_ids.extend(batch_succeeded_ids)
                    clusters_by_id.clear()
                    articles_by_cid.clear()
                    originals_by_cid.clear()
                    revs_by_cid.clear()
                    coords_by_cid.clear()
                    can_bulk_db = False
                    logger.warning("Batch summary commit failed: %s", exc)

            held_this_batch: set[UUID] = set()
            if batch_deferred_cids:
                unique_deferred = list(dict.fromkeys(batch_deferred_cids))
                immediate_defer_cids: list[UUID] = []
                if (
                    allow_defer_retry
                    and not exh_list
                    and len(retry_candidates) < _SUMMARY_IN_PASS_RETRY_MAX_CLUSTERS
                ):
                    item_by_cid = {item.cluster_id: item for item in batch_list}
                    for cid in unique_deferred:
                        if cid in retry_candidate_ids:
                            continue
                        if len(retry_candidates) < _SUMMARY_IN_PASS_RETRY_MAX_CLUSTERS:
                            retry_candidates.append(item_by_cid[cid])
                            retry_candidate_ids.add(cid)
                            held_this_batch.add(cid)
                        else:
                            immediate_defer_cids.append(cid)
                else:
                    immediate_defer_cids = unique_deferred

                if immediate_defer_cids:
                    completed_count += len(immediate_defer_cids)
                    logger.info(
                        "Coalesced LLM summary deferred for %d cluster(s) due to model "
                        "cooldown/provider error; preserving attempt budget.",
                        len(immediate_defer_cids),
                    )
                    if isinstance(session, AsyncSession):
                        await _release_summary_outcomes_safe(
                            session,
                            immediate_defer_cids,
                            outcome="budget_skip",
                            attempts_by_cid=attempts_by_cid,
                            now_utc=now_utc,
                        )
                    emit(
                        StageEvent(
                            stage="summarize",
                            status="progress",
                            current=completed_count,
                            total=total,
                            detail=(
                                f"ok={summarized} fail={failed}"
                                if failed
                                else f"ok={summarized}"
                            ),
                            elapsed_s=time.monotonic() - sum_t0,
                        )
                    )

            if batch_failed_ids and isinstance(session, AsyncSession):
                await _release_summary_outcomes_safe(
                    session,
                    list(dict.fromkeys(batch_failed_ids)),
                    outcome="retry_or_fail",
                    attempts_by_cid=attempts_by_cid,
                    now_utc=now_utc,
                )
            settled_cids.update(
                item.cluster_id
                for item in batch_list
                if item.cluster_id not in held_this_batch
            )

        try:
            for done_task in asyncio.as_completed(tasks):
                try:
                    (
                        batch_list,
                        res_map,
                        usage_recs,
                        exh_list,
                        batch_deferred_ids,
                        batch_exc,
                    ) = await done_task
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    failed += 1
                    logger.exception("Concurrent summary batch task failed unexpectedly: %s", exc)
                    emit(
                        StageEvent(
                            stage="summarize",
                            status="progress",
                            current=completed_count,
                            total=total,
                            detail=f"ok={summarized} fail={failed}",
                            elapsed_s=time.monotonic() - sum_t0,
                        )
                    )
                    continue

                if batch_exc is not None:
                    await _record_batch_failure(batch_list, batch_exc)
                    continue

                await _apply_batch_results(
                    batch_list,
                    res_map,
                    usage_recs,
                    exh_list,
                    batch_deferred_ids,
                    allow_defer_retry=True,
                )

            if retry_candidates:
                any_not_daily_exhausted = any(
                    not is_model_daily_exhausted(m)
                    for m in active_profile.lanes.get("summarizer", [])
                )
                if any_not_daily_exhausted:
                    retry_max_items = min(_SUMMARY_IN_PASS_RETRY_MAX_ITEMS, batch_items)
                    retry_max_chars = (
                        min(_SUMMARY_IN_PASS_RETRY_MAX_CHARS, batch_chars)
                        if batch_chars > 0
                        else 0
                    )
                    retry_batches = slice_summary_batches(
                        retry_candidates,
                        max_items=retry_max_items,
                        max_chars=retry_max_chars,
                    )
                    logger.info(
                        "Retrying %d deferred cluster(s) in %d recovery batch(es) (concurrency=1)",
                        len(retry_candidates),
                        len(retry_batches),
                    )
                    for r_idx, retry_batch in enumerate(retry_batches):
                        deferred_ids: set[UUID] = set()
                        token = begin_batch_deferred_tracking(deferred_ids)
                        try:
                            res_map, usage_recs, exh_list = await synthesize_cluster_batch_llm(
                                retry_batch,
                                profile=active_profile,
                                api_key=api_key,
                                cooldown_wait_cap_s=active_profile.summary_cooldown_wait_cap_s,
                            )
                        except asyncio.CancelledError:
                            raise
                        except Exception as exc:
                            await _record_batch_failure(retry_batch, exc)
                            continue
                        finally:
                            end_batch_deferred_tracking(token)
                        await _apply_batch_results(
                            retry_batch,
                            res_map,
                            usage_recs,
                            exh_list,
                            deferred_ids,
                            allow_defer_retry=False,
                        )
                        remaining_batches = retry_batches[r_idx + 1 :]
                        if remaining_batches and (
                            (not res_map and deferred_ids)
                            or (
                                exh_list
                                and not any(
                                    not is_model_daily_exhausted(m)
                                    for m in active_profile.lanes.get("summarizer", [])
                                )
                            )
                        ):
                            remaining_cids = [
                                item.cluster_id
                                for rem_batch in remaining_batches
                                for item in rem_batch
                            ]
                            logger.info(
                                "Aborting remaining %d recovery batch(es) (%d cluster(s)) "
                                "deferred due to model cooldown/provider outage; preserving "
                                "attempt budget.",
                                len(remaining_batches),
                                len(remaining_cids),
                            )
                            if isinstance(session, AsyncSession):
                                await _release_summary_outcomes_safe(
                                    session,
                                    remaining_cids,
                                    outcome="budget_skip",
                                    attempts_by_cid=attempts_by_cid,
                                    now_utc=now_utc,
                                )
                            settled_cids.update(remaining_cids)
                            completed_count += len(remaining_cids)
                            emit(
                                StageEvent(
                                    stage="summarize",
                                    status="progress",
                                    current=completed_count,
                                    total=total,
                                    detail=(
                                        f"ok={summarized} fail={failed}"
                                        if failed
                                        else f"ok={summarized}"
                                    ),
                                    elapsed_s=time.monotonic() - sum_t0,
                                )
                            )
                            break
                else:
                    retry_ids = [item.cluster_id for item in retry_candidates]
                    completed_count += len(retry_ids)
                    logger.info(
                        "Coalesced LLM summary deferred for %d cluster(s) due to daily model "
                        "cooldown/exhaustion; skipping recovery wave and preserving attempt "
                        "budget.",
                        len(retry_ids),
                    )
                    if isinstance(session, AsyncSession):
                        await _release_summary_outcomes_safe(
                            session,
                            retry_ids,
                            outcome="budget_skip",
                            attempts_by_cid=attempts_by_cid,
                            now_utc=now_utc,
                        )
                    settled_cids.update(retry_ids)
                    emit(
                        StageEvent(
                            stage="summarize",
                            status="progress",
                            current=completed_count,
                            total=total,
                            detail=(
                                f"ok={summarized} fail={failed}"
                                if failed
                                else f"ok={summarized}"
                            ),
                            elapsed_s=time.monotonic() - sum_t0,
                        )
                    )
        except asyncio.CancelledError:
            for t in tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            unsettled_cids = [
                item.cluster_id
                for item in summary_inputs
                if item.cluster_id not in settled_cids
            ]
            if unsettled_cids and isinstance(session, AsyncSession):
                try:
                    if session.in_transaction():
                        await session.rollback()
                except Exception:
                    pass
                try:
                    await _release_summary_outcomes_safe(
                        session,
                        unsettled_cids,
                        outcome="requeue_cancelled",
                        now_utc=now_utc,
                    )
                except Exception as rel_exc:
                    logger.warning(
                        "Failed releasing %d cancelled summary claims: %s",
                        len(unsettled_cids),
                        rel_exc,
                    )
            logger.warning(
                "Coalesced summary run cancelled; released %d unsettled cluster(s).",
                len(unsettled_cids),
            )
            raise

        emit(
            StageEvent(
                stage="summarize",
                status="done",
                current=total,
                total=total,
                detail=(
                    f"ok={summarized}/{total} fail={failed}"
                    if failed
                    else f"ok={summarized}/{total}"
                ),
                elapsed_s=time.monotonic() - sum_t0,
            )
        )
        return summarized

    settled_seq_cids: set[UUID] = set()
    try:
        for idx, (survivor_id, meta) in enumerate(eligible, start=1):
            try:
                updated = False
                was_requeued = False
                pre_synth: SummarySynthesisResult | None = None
                seq_articles_pre: list[tuple[Any, Any]] | None = None
                seq_revs_pre: list[Any] | None = None
                seq_replace_initial: bool | None = None
                seq_use_precomputed = (
                    apply_cluster_summary_and_emit is _DEFAULT_APPLY_CLUSTER_SUMMARY
                )
                seq_budget_exceeded = False

                if seq_use_precomputed:
                    # Short read snapshot (no FOR UPDATE held) before external LLM call.
                    snap_cluster = (
                        clusters_by_id.get(survivor_id)
                        if can_bulk_db
                        else await session.get(NewsCluster, survivor_id)
                    )
                    if (
                        snap_cluster is None
                        or getattr(snap_cluster, "content_type", "news") != "news"
                    ):
                        continue
                    seq_articles_pre = (
                        articles_by_cid.get(survivor_id, [])
                        if can_bulk_db
                        else await list_cluster_articles(
                            session,
                            survivor_id,
                            include_wire_duplicates=True,
                            include_embeddings=False,
                        )
                    )
                    if not seq_articles_pre:
                        continue
                    seq_revs_pre = (
                        revs_by_cid.get(survivor_id, [])
                        if can_bulk_db
                        else await list_cluster_revisions(session, survivor_id)
                    )
                    is_new_cluster = len(seq_revs_pre) == 0
                    should_replace_initial = (
                        (
                            bool(meta["initial_extractive_rev"])
                            if "initial_extractive_rev" in meta
                            else _is_same_tick_extractive_rev1(seq_revs_pre)
                        )
                        and len(seq_revs_pre) == 1
                        and int(seq_revs_pre[0].revision_no) == 1
                    )
                    seq_replace_initial = should_replace_initial
                    treat_as_initial = is_new_cluster or should_replace_initial
                    existing_summary_en = None if treat_as_initial else snap_cluster.summary_en
                    originals_for_elig = [
                        art for art, _ in seq_articles_pre if not art.is_wire_duplicate
                    ]
                    distinct_outlets_for_elig = {str(art.outlet_id) for art in originals_for_elig}
                    allow_single_outlet = (
                        should_replace_initial
                        and len(distinct_outlets_for_elig) < 2
                        and len(originals_for_elig) >= 2
                    )
                    use_batch_single = (
                        _summarizer.synthesize_cluster_summary
                        is _DEFAULT_SYNTHESIZE_CLUSTER_SUMMARY
                        and bool(api_key)
                    )
                    if use_batch_single and active_profile.enforce_usd_budget:
                        today_spend = await get_today_llm_spend_usd(session)
                        if today_spend >= settings.DAILY_LLM_BUDGET_USD:
                            seq_budget_exceeded = True
                            logger.info(
                                "Daily LLM budget reached (%.4f >= %.4f); "
                                "skipping coalesced summary for cluster %s.",
                                today_spend,
                                settings.DAILY_LLM_BUDGET_USD,
                                survivor_id,
                            )
                    seq_item = (
                        ClusterSummaryInput(
                            cluster_id=survivor_id,
                            sources=snapshot_cluster_sources(seq_articles_pre),
                            existing_summary_en=existing_summary_en,
                            is_update=not treat_as_initial,
                            allow_single_outlet_multi_article=(
                                should_replace_initial
                                or bool(allow_single_outlet_by_cid.get(survivor_id))
                            ),
                        )
                        if use_batch_single and not seq_budget_exceeded
                        else None
                    )

                    # Release read transaction before running external LLM HTTP call.
                    if isinstance(session, AsyncSession) and session.in_transaction():
                        session.expunge_all()
                        await session.rollback()

                    if seq_budget_exceeded:
                        failed += 1
                        if isinstance(session, AsyncSession):
                            await _release_summary_outcomes_safe(
                                session,
                                [survivor_id],
                                outcome="budget_skip",
                                now_utc=now_utc,
                            )
                        settled_seq_cids.add(survivor_id)
                        emit(
                            StageEvent(
                                stage="summarize",
                                status="progress",
                                current=idx,
                                total=total,
                                detail=f"ok={summarized} fail={failed}",
                                elapsed_s=time.monotonic() - sum_t0,
                            )
                        )
                        continue

                    seq_deferred_ids: set[UUID] = set()
                    if seq_item is not None:
                        seq_token = begin_batch_deferred_tracking(seq_deferred_ids)
                        try:
                            res_map, seq_usage_recs, seq_exh_list = (
                                await synthesize_cluster_batch_llm(
                                    [seq_item],
                                    profile=active_profile,
                                    api_key=api_key,
                                    cooldown_wait_cap_s=active_profile.summary_cooldown_wait_cap_s,
                                )
                            )
                        finally:
                            end_batch_deferred_tracking(seq_token)
                        pre_synth = res_map.get(survivor_id)
                        if seq_usage_recs or seq_exh_list:
                            try:
                                await _persist_llm_ledger_isolated(
                                    session,
                                    profile_name=active_profile.name,
                                    api_key=api_key,
                                    usage_recs=seq_usage_recs,
                                    exh_list=seq_exh_list,
                                )
                            except Exception as ledger_exc:
                                session_invalid = not getattr(session, "is_active", True)
                                tx_open = callable(
                                    getattr(session, "in_transaction", None)
                                ) and bool(session.in_transaction())
                                if session_invalid or tx_open:
                                    await session.rollback()
                                    clusters_by_id.clear()
                                    articles_by_cid.clear()
                                    originals_by_cid.clear()
                                    revs_by_cid.clear()
                                    coords_by_cid.clear()
                                    can_bulk_db = False
                                logger.warning(
                                    "Failed to persist sequential LLM usage for %s: %s",
                                    survivor_id,
                                    ledger_exc,
                                )
                    elif (
                        _summarizer.synthesize_cluster_summary
                        is not _DEFAULT_SYNTHESIZE_CLUSTER_SUMMARY
                    ):
                        extra_seq_synth: dict[str, Any] = {}
                        if allow_single_outlet:
                            extra_seq_synth["allow_single_outlet_multi_article"] = True
                        pre_synth = await _summarizer.synthesize_cluster_summary(
                            session,
                            seq_articles_pre,
                            is_update=not treat_as_initial,
                            existing_summary_en=existing_summary_en,
                            allow_llm=True,
                            **extra_seq_synth,
                        )

                    if pre_synth is None or not pre_synth.used_llm:
                        if survivor_id in seq_deferred_ids:
                            logger.info(
                                "Coalesced LLM summary deferred for cluster %s due to model "
                                "cooldown/provider error; preserving attempt budget.",
                                survivor_id,
                            )
                            if isinstance(session, AsyncSession):
                                await _release_summary_outcomes_safe(
                                    session,
                                    [survivor_id],
                                    outcome="budget_skip",
                                    attempts_by_cid=attempts_by_cid,
                                    now_utc=now_utc,
                                )
                            settled_seq_cids.add(survivor_id)
                            emit(
                                StageEvent(
                                    stage="summarize",
                                    status="progress",
                                    current=idx,
                                    total=total,
                                    detail=f"ok={summarized} fail={failed}",
                                    elapsed_s=time.monotonic() - sum_t0,
                                )
                            )
                            continue
                        failed += 1
                        if isinstance(session, AsyncSession):
                            await _release_summary_outcomes_safe(
                                session,
                                [survivor_id],
                                outcome="retry_or_fail",
                                attempts_by_cid=attempts_by_cid,
                                now_utc=now_utc,
                            )
                        settled_seq_cids.add(survivor_id)
                        emit(
                            StageEvent(
                                stage="summarize",
                                status="progress",
                                current=idx,
                                total=total,
                                detail=f"ok={summarized} fail={failed}",
                                elapsed_s=time.monotonic() - sum_t0,
                            )
                        )
                        continue

                async with session.begin_nested():
                    cluster = await session.get(NewsCluster, survivor_id)
                    if cluster is None or getattr(cluster, "content_type", "news") != "news":
                        continue
                    if isinstance(session, AsyncSession):
                        locked_row = (
                            await session.execute(
                                select(NewsCluster.summary_status, NewsCluster.updated_at)
                                .where(NewsCluster.id == cluster.id)
                                .with_for_update()
                            )
                        ).first()
                        if locked_row is not None:
                            locked_status, locked_updated_at = locked_row
                            if cluster.id in claimed_set:
                                was_requeued = locked_status == "pending_llm"
                            else:
                                prev_upd = pre_updated_at_by_cid.get(cluster.id)
                                was_requeued = (
                                    locked_status == "pending_llm"
                                    and prev_upd is not None
                                    and locked_updated_at is not None
                                    and locked_updated_at > prev_upd
                                )
                            if was_requeued:
                                cluster.summary_status = "pending_llm"
                    pre_event_time = (
                        meta.get("previous_event_time")
                        if cluster.event_time is None
                        else cluster.event_time
                    )
                    pre_precision = (
                        meta.get("previous_location_precision")
                        if cluster.location_precision is None
                        else cluster.location_precision
                    )
                    pre_district_id = (
                        meta.get("previous_district_id")
                        if cluster.district_id is None and cluster.location_precision is None
                        else cluster.district_id
                    )
                    need_seq_revs = (
                        seq_revs_pre is None
                        and (
                            (seq_replace_initial is None and "initial_extractive_rev" not in meta)
                            or not (meta.get("trigger_article_ids") or [])
                        )
                    )
                    seq_revs_for_meta: Sequence[Any] = (
                        seq_revs_pre
                        if seq_revs_pre is not None
                        else (
                            (
                                revs_by_cid.get(survivor_id, [])
                                if can_bulk_db
                                else await list_cluster_revisions(session, survivor_id)
                            )
                            if need_seq_revs
                            else ()
                        )
                    )
                    need_seq_originals = (
                        meta.get("max_cls_conf") is None
                        or not (meta.get("trigger_article_ids") or [])
                    )
                    seq_originals_for_meta: Sequence[Any] = (
                        originals_by_cid.get(survivor_id) or ()
                    )
                    if not seq_originals_for_meta and need_seq_originals:
                        seq_all = (
                            seq_articles_pre
                            if seq_articles_pre is not None
                            else (
                                articles_by_cid.get(survivor_id, [])
                                if can_bulk_db
                                else await list_cluster_articles(
                                    session,
                                    survivor_id,
                                    include_wire_duplicates=False,
                                )
                            )
                        )
                        seq_originals_for_meta = [
                            pair
                            for pair in seq_all
                            if isinstance(pair, tuple)
                            and len(pair) == 2
                            and not getattr(pair[0], "is_wire_duplicate", False)
                        ]
                    if seq_replace_initial is not None:
                        should_replace_seq = seq_replace_initial
                    else:
                        should_replace_seq = (
                            (
                                bool(meta["initial_extractive_rev"])
                                if "initial_extractive_rev" in meta
                                else _is_same_tick_extractive_rev1(seq_revs_for_meta)
                            )
                            and len(seq_revs_for_meta) == 1
                            and int(seq_revs_for_meta[0].revision_no) == 1
                        )
                    cls_conf = _recover_resumed_cls_conf(meta, seq_originals_for_meta)
                    ambig_upazilas: list[str] | None = meta.get("ambiguous_upazilas") or None
                    rep_lang = (
                        meta.get("language")
                        or (cluster.cluster_languages[0] if cluster.cluster_languages else None)
                        or "bn"
                    )
                    trigger_ids = _recover_resumed_trigger_ids(
                        meta,
                        seq_originals_for_meta,
                        seq_revs_for_meta,
                        replacing_initial=should_replace_seq,
                    )

                    def _verify_on_coalesced(
                        synth: SummarySynthesisResult,
                        *,
                        _cluster: NewsCluster = cluster,
                        _gaz: GeoGazetteer = gazetteer,
                        _conf: float = cls_conf,
                        _ambig: list[str] | None = ambig_upazilas,
                        _lang: str = rep_lang,
                        _bq: str = str(meta.get("body_quality") or "full"),
                        _foreign: bool = bool(meta.get("is_foreign_subject", False)),
                        _sources: Sequence[Any] | None = originals_by_cid.get(survivor_id),
                    ) -> None:
                        apply_llm_low_confidence_verification(
                            _cluster,
                            synth,
                            gazetteer=_gaz,
                            cls_confidence=_conf,
                            ambiguous_upazilas=_ambig,
                            language=_lang,
                            body_quality=_bq,
                            is_foreign_subject=_foreign,
                            source_articles=_sources,
                        )

                    seq_summary_kwargs: dict[str, Any] = {}
                    if (
                        should_replace_seq
                        and int(getattr(cluster, "current_revision_no", 0) or 0) == 1
                    ):
                        seq_summary_kwargs["replace_initial_revision"] = True
                    if was_requeued:
                        seq_summary_kwargs["preserve_pending_llm"] = True
                    if pre_synth is not None:
                        seq_summary_kwargs["precomputed_synthesis"] = pre_synth
                        if not isinstance(session, AsyncSession):
                            if seq_articles_pre is not None:
                                seq_summary_kwargs["preloaded_articles"] = seq_articles_pre
                            if seq_revs_pre is not None:
                                seq_summary_kwargs["preloaded_revisions"] = seq_revs_pre

                    updated = await apply_cluster_summary_and_emit(
                        session,
                        cluster,
                        trigger_article_ids=trigger_ids,
                        previous_event_time=pre_event_time,
                        previous_location_precision=pre_precision,
                        previous_district_id=pre_district_id,
                        force_revision=True,
                        allow_llm=True,
                        require_llm=True,
                        on_synthesis=_verify_on_coalesced,
                        **seq_summary_kwargs,
                    )
                    if updated and not was_requeued and isinstance(session, AsyncSession):
                        await _mark_summary_outcome_db(
                            session,
                            cluster.id,
                            outcome="llm_ready",
                            allow_from_pending=(cluster.id not in claimed_set),
                            now_utc=now_utc,
                        )
                await session.commit()
                if updated:
                    summarized += 1
                    if cluster_index is not None and cluster is not None:
                        cluster_index.upsert(cluster, preserve_existing_vectors=True)
                else:
                    failed += 1
                    if isinstance(session, AsyncSession):
                        await _release_summary_outcomes_safe(
                            session,
                            [survivor_id],
                            outcome="retry_or_fail",
                            attempts_by_cid=attempts_by_cid,
                            now_utc=now_utc,
                        )
                settled_seq_cids.add(survivor_id)
            except Exception as exc:
                await session.rollback()
                originals_by_cid.clear()
                failed += 1
                if isinstance(session, AsyncSession):
                    await _release_summary_outcomes_safe(
                        session,
                        [survivor_id],
                        outcome="retry_or_fail",
                        attempts_by_cid=attempts_by_cid,
                        now_utc=now_utc,
                    )
                settled_seq_cids.add(survivor_id)
                logger.exception(
                    "Coalesced LLM summarization failed for cluster %s: %s",
                    survivor_id,
                    exc,
                )

            emit(
                StageEvent(
                    stage="summarize",
                    status="progress",
                    current=idx,
                    total=total,
                    detail=f"ok={summarized} fail={failed}" if failed else f"ok={summarized}",
                    elapsed_s=time.monotonic() - sum_t0,
                )
            )
    except asyncio.CancelledError:
        unsettled_cids = [
            cid for cid, _ in eligible if cid not in settled_seq_cids
        ]
        if unsettled_cids and isinstance(session, AsyncSession):
            try:
                if session.in_transaction():
                    await session.rollback()
            except Exception:
                pass
            try:
                await _release_summary_outcomes_safe(
                    session,
                    unsettled_cids,
                    outcome="requeue_cancelled",
                    now_utc=now_utc,
                )
            except Exception as rel_exc:
                logger.warning(
                    "Failed releasing %d cancelled sequential summary claims: %s",
                    len(unsettled_cids),
                    rel_exc,
                )
        logger.warning(
            "Sequential coalesced summary run cancelled; released %d unsettled cluster(s).",
            len(unsettled_cids),
        )
        raise

    emit(
        StageEvent(
            stage="summarize",
            status="done",
            current=total,
            total=total,
            detail=(
                f"ok={summarized}/{total} fail={failed}"
                if failed
                else f"ok={summarized}/{total}"
            ),
            elapsed_s=time.monotonic() - sum_t0,
        )
    )
    return summarized


async def _reconcile_merged_cluster_events(
    session: AsyncSession,
    older: NewsCluster,
    newer: NewsCluster,
) -> None:
    """Reconcile developing_event_id when older absorbs newer during consolidation."""

    def _repoint_cluster_refs(ev: DevelopingEvent) -> None:
        if ev.root_cluster_id == newer.id:
            ev.root_cluster_id = older.id
        if ev.latest_cluster_id == newer.id:
            ev.latest_cluster_id = older.id

    older_ev_id = older.developing_event_id
    newer_ev_id = newer.developing_event_id
    if older_ev_id is None:
        if newer_ev_id is not None:
            newer_ev = await session.get(DevelopingEvent, newer_ev_id)
            if not getattr(older, "event_membership_locked", False):
                older.developing_event_id = newer_ev_id
                if newer_ev is not None:
                    _repoint_cluster_refs(newer_ev)
            elif newer_ev is not None:
                if newer_ev.root_cluster_id == newer.id:
                    newer_ev.root_cluster_id = None
                if newer_ev.latest_cluster_id == newer.id:
                    newer_ev.latest_cluster_id = None
        return
    if newer_ev_id is None:
        return
    if older_ev_id == newer_ev_id:
        shared_ev = await session.get(DevelopingEvent, older_ev_id)
        if shared_ev is not None:
            _repoint_cluster_refs(shared_ev)
        return

    older_ev = await session.get(DevelopingEvent, older_ev_id)
    newer_ev = await session.get(DevelopingEvent, newer_ev_id)
    if older_ev is None or newer_ev is None:
        return

    older_priority = (
        not bool(older_ev.is_force_retired),
        older_ev.status in ("developing", "monitoring"),
        bool(older_ev.is_approved),
        bool(older_ev.is_pinned_spotlight),
        float(older_ev.spotlight_score),
        True,
    )
    newer_priority = (
        not bool(newer_ev.is_force_retired),
        newer_ev.status in ("developing", "monitoring"),
        bool(newer_ev.is_approved),
        bool(newer_ev.is_pinned_spotlight),
        float(newer_ev.spotlight_score),
        False,
    )
    if older_priority >= newer_priority:
        surviving_ev, absorbed_ev = older_ev, newer_ev
    else:
        surviving_ev, absorbed_ev = newer_ev, older_ev

    absorbed_clusters = list(
        (
            await session.execute(
                select(NewsCluster).where(NewsCluster.developing_event_id == absorbed_ev.id)
            )
        )
        .scalars()
        .all()
    )
    await session.execute(
        update(NewsCluster)
        .where(
            NewsCluster.developing_event_id == absorbed_ev.id,
            NewsCluster.event_membership_locked.is_(False),
            NewsCluster.id != newer.id,
        )
        .values(developing_event_id=surviving_ev.id)
        .execution_options(synchronize_session="fetch")
    )
    if older.developing_event_id == absorbed_ev.id:
        if not getattr(older, "event_membership_locked", False):
            older.developing_event_id = surviving_ev.id
        else:
            older.developing_event_id = None

    # Unlink remaining event_membership_locked clusters before archiving absorbed_ev
    # so they do not stay stranded on a 0-count archived event.
    await session.execute(
        update(NewsCluster)
        .where(
            NewsCluster.developing_event_id == absorbed_ev.id,
            NewsCluster.id != newer.id,
        )
        .values(developing_event_id=None)
        .execution_options(synchronize_session="fetch")
    )
    if absorbed_ev.root_cluster_id == newer.id:
        absorbed_ev.root_cluster_id = None
    if absorbed_ev.latest_cluster_id == newer.id:
        absorbed_ev.latest_cluster_id = None

    _repoint_cluster_refs(surviving_ev)

    now_utc = datetime.now(UTC)
    was_active = absorbed_ev.status in ("developing", "monitoring")
    policy = await get_developing_event_policy(session)
    auto_live_ids = await get_auto_live_event_ids(session, policy)
    was_public = (
        not bool(absorbed_ev.is_force_retired)
        and was_active
        and (
            bool(absorbed_ev.is_approved)
            or policy.mode == "open"
            or (policy.mode == "autopilot" and absorbed_ev.id in auto_live_ids)
        )
    )
    absorbed_ev.status = "archived"
    absorbed_ev.is_pinned_spotlight = False
    absorbed_ev.pinned_at = None
    absorbed_ev.cluster_count = 0
    absorbed_ev.spotlight_score = Decimal("0.00")
    absorbed_ev.updated_at = now_utc
    await retire_incident_alerts_for_refs(
        session,
        [f"event:{absorbed_ev.id}"],
        now_utc=now_utc,
    )
    if was_active:
        await _emit_event_outbox(
            session,
            absorbed_ev,
            absorbed_clusters,
            [],
            retired=True,
            is_public=was_public,
        )


async def consolidate_recent_clusters(
    session: AsyncSession,
    *,
    gazetteer: GeoGazetteer | None = None,
    verifier: ClusterPairVerifierProtocol | None = None,
    emb_classifier: EmbeddingCategoryClassifier | None = None,
    lookback_hours: int = 48,
    reference_time: datetime | None = None,
    anchor_cluster_ids: Sequence[UUID] | None = None,
    include_all_active: bool = False,
    allow_llm_summary: bool = True,
    merged_into: dict[UUID, UUID] | None = None,
    dirty_summary_clusters: dict[UUID, dict[str, Any]] | None = None,
    initial_extractive_cluster_ids: set[UUID] | None = None,
    cluster_index: ClusterVectorIndex | None = None,
) -> int:
    """Merge converged split non-mock news clusters within lookback_hours.

    For each confirmed merge (older survivor <- newer absorbed):
    1. Moves NewsArticle.cluster_id and reparents causal child parent_cluster_id.
    2. Calls record_cluster_merge(session, absorbed.id, survivor.id).
    3. Emits Contract v2.1 `cluster_removed` for absorbed BEFORE upserting survivor.
    4. Deletes absorbed cluster, recomputes survivor centroids & B5 consensus, and
       emits an updated ClusterRevision + outbox upsert on survivor.
    """
    cluster_time_expr = func.coalesce(NewsCluster.last_article_time, NewsCluster.published_time)
    base_conditions = [
        NewsCluster.is_seeded_mock.is_(False),
        NewsCluster.content_type == "news",
        NewsClusterVector.centroid_embedding.is_not(None),
    ]

    anchor_set: set[UUID] | None = (
        set(anchor_cluster_ids) if anchor_cluster_ids is not None else None
    )
    if anchor_set is not None and not anchor_set:
        return 0

    if not include_all_active:
        if anchor_set is not None:
            min_ts: datetime | None = None
            max_ts: datetime | None = None
            prefilter_ids: set[UUID] | None = None
            if cluster_index is not None:
                idx_entries = [cluster_index.get_entry(aid) for aid in anchor_set]
                if idx_entries and all(entry is not None for entry in idx_entries):
                    eff_times = [
                        (entry.last_article_time or entry.published_time)
                        for entry in idx_entries
                        if entry is not None
                    ]
                    min_ts, max_ts = min(eff_times), max(eff_times)
                    prefilter_ids = cluster_index.find_consolidation_candidate_ids(
                        anchor_set,
                        min_ts=min_ts,
                        max_ts=max_ts,
                        lookback_hours=lookback_hours,
                        min_cos=_CONSOLIDATION_PREFILTER_MIN_COS,
                    )
                    if len(prefilter_ids) < 2:
                        return 0
            if min_ts is None or max_ts is None:
                anchor_times = (
                    await session.execute(
                        select(
                            func.min(cluster_time_expr),
                            func.max(cluster_time_expr),
                        ).where(
                            NewsCluster.id.in_(anchor_set),
                            NewsCluster.is_seeded_mock.is_(False),
                            NewsCluster.content_type == "news",
                        )
                    )
                ).first()
                if anchor_times is None or anchor_times[0] is None or anchor_times[1] is None:
                    return 0
                min_ts, max_ts = anchor_times[0], anchor_times[1]
            base_conditions.append(cluster_time_expr >= min_ts - timedelta(hours=lookback_hours))
            base_conditions.append(cluster_time_expr <= max_ts + timedelta(hours=lookback_hours))
            if prefilter_ids is not None:
                base_conditions.append(NewsCluster.id.in_(prefilter_ids))
        elif reference_time is not None:
            base_conditions.append(
                cluster_time_expr >= reference_time - timedelta(hours=lookback_hours)
            )
            base_conditions.append(
                cluster_time_expr <= reference_time + timedelta(hours=lookback_hours)
            )
        else:
            cutoff = datetime.now(UTC) - timedelta(hours=lookback_hours)
            base_conditions.append(
                or_(cluster_time_expr >= cutoff, NewsCluster.updated_at >= cutoff)
            )

    stmt = (
        select(
            NewsCluster,
            NewsClusterVector.centroid_embedding,
            NewsClusterVector.title_centroid_embedding,
        )
        .join(NewsClusterVector, NewsClusterVector.cluster_id == NewsCluster.id)
        .where(*base_conditions)
        .order_by(
            NewsCluster.published_time.asc(),
            NewsCluster.created_at.asc(),
            NewsCluster.id.asc(),
        )
    )
    cluster_rows = (await session.execute(stmt)).all()
    clusters = [cl for cl, _, _ in cluster_rows]
    vectors_by_cid: dict[UUID, tuple[Any, Any]] = {
        cl.id: (b_vec, t_vec) for cl, b_vec, t_vec in cluster_rows
    }
    if len(clusters) < 2:
        return 0

    active_verifier = verifier if verifier is not None else build_pair_verifier()
    active_gazetteer = gazetteer
    max_delta_seconds = float(lookback_hours * 3600)

    dead_ids: set[UUID] = set()
    merged_count = 0
    con_t0 = time.monotonic()

    for _pass_idx in range(3):
        live_clusters = [cl for cl in clusters if cl.id not in dead_ids]
        if len(live_clusters) < 2:
            break
        live_clusters.sort(
            key=lambda cl: (
                _to_utc_dt_worker(cl.published_time),
                _to_utc_dt_worker(cl.created_at or cl.published_time),
                cl.id,
            )
        )
        clusters = live_clusters
        body_mat = np.stack(
            [_to_unit_vector(vectors_by_cid[cl.id][0]) for cl in clusters],
            axis=0,
        )
        title_mat = np.stack(
            [
                _to_unit_vector(
                    vectors_by_cid[cl.id][1]
                    if vectors_by_cid[cl.id][1] is not None
                    else vectors_by_cid[cl.id][0]
                )
                for cl in clusters
            ],
            axis=0,
        )

        pass_merged = 0
        n = len(clusters)

        for i in range(n):
            older = clusters[i]
            if older.id in dead_ids:
                emit(
                    StageEvent(
                        stage="consolidate",
                        status="progress",
                        current=i + 1,
                        total=n,
                        detail=f"merged={merged_count}",
                        elapsed_s=time.monotonic() - con_t0,
                    )
                )
                continue
            if i + 1 >= n:
                emit(
                    StageEvent(
                        stage="consolidate",
                        status="progress",
                        current=i + 1,
                        total=n,
                        detail=f"merged={merged_count}",
                        elapsed_s=time.monotonic() - con_t0,
                    )
                )
                break

            body_sims = body_mat[i + 1 :] @ body_mat[i]
            title_sims = title_mat[i + 1 :] @ title_mat[i]
            best_sims = np.maximum(body_sims, title_sims)

            candidate_indices: list[tuple[float, int]] = []
            for offset, sim_val in enumerate(best_sims):
                if float(sim_val) < _CONSOLIDATION_PREFILTER_MIN_COS:
                    continue
                j = i + 1 + offset
                newer = clusters[j]
                if newer.id in dead_ids:
                    continue
                if (
                    anchor_set is not None
                    and older.id not in anchor_set
                    and newer.id not in anchor_set
                ):
                    continue
                dt_sec = abs(
                    (
                        _to_utc_dt_worker(newer.published_time)
                        - _to_utc_dt_worker(older.published_time)
                    ).total_seconds()
                )
                if dt_sec > max_delta_seconds:
                    continue
                candidate_indices.append((float(sim_val), j))

            candidate_indices.sort(key=lambda item: item[0], reverse=True)

            for _, j in candidate_indices:
                newer = clusters[j]
                if older.id in dead_ids or newer.id in dead_ids:
                    continue

                older_body_vec, older_title_vec = vectors_by_cid.get(older.id, (None, None))
                newer_body_vec, newer_title_vec = vectors_by_cid.get(newer.id, (None, None))
                decision = await evaluate_cluster_consolidation_pair(
                    session,
                    older,
                    newer,
                    verifier=active_verifier,
                    older_body=older_body_vec,
                    older_title=older_title_vec,
                    newer_body=newer_body_vec,
                    newer_title=newer_title_vec,
                )
                if decision != "same_event":
                    continue

                absorbed_id = newer.id
                prev_event_time = older.event_time
                prev_precision = older.location_precision
                prev_district_id = older.district_id

                newer_loc_snapshot = (
                    newer.location_precision,
                    newer.district_id,
                    newer.upazila_id,
                    newer.resolved_landmark,
                    newer.geom,
                    newer.locality_name_en,
                    newer.locality_name_bn,
                )
                absorbed_evt_bst = (
                    newer.event_time.astimezone(BST)
                    if newer.event_time.tzinfo
                    else newer.event_time.replace(tzinfo=BST)
                )
                absorbed_affected_dates = compute_affected_dates(newer.event_time)
                absorbed_district_id = newer.district_id
                inherited_parent_id = (
                    newer.parent_cluster_id
                    if (
                        older.parent_cluster_id is None
                        and newer.parent_cluster_id is not None
                        and newer.parent_cluster_id != older.id
                    )
                    else None
                )

                moved_articles = await list_cluster_articles(
                    session,
                    absorbed_id,
                    include_wire_duplicates=True,
                    include_embeddings=False,
                )
                moved_original_ids = [
                    art.id for art, _ in moved_articles if not art.is_wire_duplicate
                ]
                trigger_ids = moved_original_ids or [art.id for art, _ in moved_articles]

                # 1. Move all articles from absorbed -> survivor.
                await session.execute(
                    update(NewsArticle)
                    .where(NewsArticle.cluster_id == absorbed_id)
                    .values(cluster_id=older.id)
                    .execution_options(synchronize_session="fetch")
                )

                # 2. Reparent causal child clusters from absorbed -> survivor (clear non-causal).
                older_ancestor_ids: set[UUID] = {older.id}
                anc_cursor = older.parent_cluster_id
                for _ in range(16):
                    if anc_cursor is None or anc_cursor in older_ancestor_ids:
                        break
                    older_ancestor_ids.add(anc_cursor)
                    anc_row = await session.get(NewsCluster, anc_cursor)
                    anc_cursor = anc_row.parent_cluster_id if anc_row is not None else None

                await session.execute(
                    update(NewsCluster)
                    .where(
                        NewsCluster.parent_cluster_id == absorbed_id,
                        NewsCluster.id.not_in(older_ancestor_ids),
                        NewsCluster.published_time >= older.published_time,
                    )
                    .values(parent_cluster_id=older.id)
                    .execution_options(synchronize_session="fetch")
                )
                await session.execute(
                    update(NewsCluster)
                    .where(NewsCluster.parent_cluster_id == absorbed_id)
                    .values(parent_cluster_id=None)
                    .execution_options(synchronize_session="fetch")
                )
                if older.parent_cluster_id == absorbed_id:
                    older.parent_cluster_id = None
                elif inherited_parent_id is not None:
                    older.parent_cluster_id = inherited_parent_id
                await _reconcile_merged_cluster_events(session, older, newer)

                # 3. Record redirect absorbed -> survivor before deleting absorbed.
                await record_cluster_merge(session, absorbed_id, older.id)

                # 4. Emit Contract v2.1 cluster_removed for absorbed BEFORE upserting survivor.
                for d_str in (
                    absorbed_affected_dates or [absorbed_evt_bst.strftime("%Y-%m-%d")]
                ):
                    await insert_outbox_event(
                        session,
                        event_type="cluster_removed",
                        district_id=absorbed_district_id,
                        affected_dates=absorbed_affected_dates,
                        payload={
                            "id": str(absorbed_id),
                            "merged_into_id": str(older.id),
                            "date": d_str,
                        },
                    )

                await retire_incident_alerts_for_refs(
                    session,
                    [f"cluster:{absorbed_id}"],
                    now_utc=datetime.now(UTC),
                )

                # 5. Delete absorbed cluster (revisions cascade; redirects already reparented).
                await session.delete(newer)
                await session.flush()

                # 6. Recompute survivor centroids, timestamps, languages, districts, & B5 consensus.
                all_older_articles = await list_cluster_articles(
                    session, older.id, include_wire_duplicates=True
                )
                originals = [
                    (art, outlet)
                    for art, outlet in all_older_articles
                    if not art.is_wire_duplicate
                ]
                if originals:
                    new_body_centroid = _compute_mean_centroid(
                        [art.dense_embedding for art, _ in originals]
                    )
                    new_title_centroid = _compute_mean_centroid(
                        [
                            art.title_embedding
                            if art.title_embedding is not None
                            else art.dense_embedding
                            for art, _ in originals
                        ]
                    )
                    if new_body_centroid is not None or new_title_centroid is not None:
                        await upsert_cluster_vectors(
                            session,
                            older.id,
                            centroid_embedding=new_body_centroid,
                            title_centroid_embedding=new_title_centroid,
                            update_body=new_body_centroid is not None,
                            update_title=new_title_centroid is not None,
                        )
                        cur_body, cur_title = vectors_by_cid.get(older.id, (None, None))
                        vectors_by_cid[older.id] = (
                            new_body_centroid if new_body_centroid is not None else cur_body,
                            new_title_centroid if new_title_centroid is not None else cur_title,
                        )
                    if new_body_centroid is not None:
                        body_mat[i] = _to_unit_vector(new_body_centroid)
                    if new_title_centroid is not None:
                        title_mat[i] = _to_unit_vector(new_title_centroid)

                    older.published_time = min(art.published_time for art, _ in originals)
                    older.last_article_time = max(
                        (art.content_updated_at or art.published_time) for art, _ in originals
                    )
                older.updated_at = datetime.now(UTC)

                await _ensure_parent_link_causal(session, older)
                max_cls_conf = await _recompute_cluster_consensus(
                    older,
                    originals,
                    location_snapshot=newer_loc_snapshot,
                    emb_classifier=emb_classifier,
                )
                await session.flush()

                if active_gazetteer is None:
                    gaz_t0 = time.monotonic()
                    emit(
                        JobEvent(
                            job_id="init:gazetteer",
                            kind="model_load",
                            name="GeoGazetteer.from_db",
                            status="running",
                            parent="consolidate",
                        )
                    )
                    try:
                        active_gazetteer = await GeoGazetteer.from_db(session)
                    except Exception as exc:
                        emit(
                            JobEvent(
                                job_id="init:gazetteer",
                                kind="model_load",
                                name="GeoGazetteer.from_db",
                                status="error",
                                detail=str(exc) or type(exc).__name__,
                                elapsed_s=time.monotonic() - gaz_t0,
                                parent="consolidate",
                            )
                        )
                        raise
                    emit(
                        JobEvent(
                            job_id="init:gazetteer",
                            kind="model_load",
                            name="GeoGazetteer.from_db",
                            status="done",
                            detail=(
                                f"{len(getattr(active_gazetteer, 'districts', ()) or ())} "
                                "districts"
                            ),
                            elapsed_s=time.monotonic() - gaz_t0,
                            parent="consolidate",
                        )
                    )
                rep_lang = older.cluster_languages[0] if older.cluster_languages else "bn"

                def _verify_on_consolidate(
                    synth: SummarySynthesisResult,
                    *,
                    _cluster: NewsCluster = older,
                    _gaz: GeoGazetteer = active_gazetteer,
                    _conf: float = max_cls_conf,
                    _lang: str = rep_lang,
                    _sources: Sequence[Any] = originals,
                ) -> None:
                    apply_llm_low_confidence_verification(
                        _cluster,
                        synth,
                        gazetteer=_gaz,
                        cls_confidence=_conf,
                        ambiguous_upazilas=None,
                        language=_lang,
                        source_articles=_sources,
                    )

                # 7. Append revision & emit upserted event for survivor AFTER cluster_removed.
                consolidate_summary_kwargs = _extractive_replace_kwargs(
                    older,
                    allow_llm_summary,
                    dirty_summary_clusters,
                    initial_extractive_cluster_ids,
                )
                consolidate_was_tick_initial = bool(consolidate_summary_kwargs)
                consolidate_deferred = _should_defer_llm_revision(
                    older,
                    originals,
                    allow_llm_summary=allow_llm_summary,
                    dirty_summary_clusters=dirty_summary_clusters,
                    initial_extractive_cluster_ids=initial_extractive_cluster_ids,
                )
                if consolidate_deferred:
                    consolidate_summary_kwargs["defer_llm_revision"] = True
                if apply_cluster_summary_and_emit is _DEFAULT_APPLY_CLUSTER_SUMMARY:
                    consolidate_summary_kwargs["preloaded_articles"] = all_older_articles
                diff_detected = await apply_cluster_summary_and_emit(
                    session,
                    older,
                    trigger_article_ids=trigger_ids,
                    previous_event_time=prev_event_time,
                    previous_location_precision=prev_precision,
                    previous_district_id=prev_district_id,
                    force_revision=True,
                    allow_llm=allow_llm_summary,
                    on_synthesis=_verify_on_consolidate,
                    **consolidate_summary_kwargs,
                )
                if (
                    dirty_summary_clusters is not None
                    and not allow_llm_summary
                    and diff_detected
                    and getattr(older, "content_type", "news") == "news"
                    and len(originals) >= 2
                ):
                    prior_st = getattr(older, "summary_status", None)
                    older.summary_status = "pending_llm"
                    if prior_st not in ("pending_llm", "in_progress"):
                        older.summary_attempts = 0
                        older.summary_last_error_at = None

                if merged_into is not None:
                    for k, v in list(merged_into.items()):
                        if v == absorbed_id:
                            merged_into[k] = older.id
                    merged_into[absorbed_id] = older.id
                if (
                    dirty_summary_clusters is not None
                    and not allow_llm_summary
                    and diff_detected
                    and getattr(older, "content_type", "news") == "news"
                ):
                    _merge_dirty_cluster_entry(
                        dirty_summary_clusters,
                        older.id,
                        {
                            "trigger_article_ids": list(trigger_ids),
                            "previous_event_time": older.event_time,
                            "previous_location_precision": older.location_precision,
                            "previous_district_id": older.district_id,
                            "max_cls_conf": max_cls_conf,
                            "language": rep_lang,
                            "is_update": True,
                            "initial_extractive_rev": (
                                not consolidate_deferred
                                and consolidate_was_tick_initial
                                and int(getattr(older, "current_revision_no", 0) or 0) == 1
                            ),
                        },
                    )

                dead_ids.add(absorbed_id)
                vectors_by_cid.pop(absorbed_id, None)
                if cluster_index is not None:
                    cur_body, cur_title = vectors_by_cid.get(older.id, (None, None))
                    cluster_index.remove(absorbed_id)
                    cluster_index.upsert(
                        older,
                        originals=originals,
                        body_embedding=cur_body,
                        title_embedding=cur_title,
                        preserve_existing_vectors=(cur_body is None),
                    )
                if anchor_set is not None:
                    anchor_set.add(older.id)
                merged_count += 1
                pass_merged += 1

            emit(
                StageEvent(
                    stage="consolidate",
                    status="progress",
                    current=i + 1,
                    total=n,
                    detail=f"merged={merged_count}",
                    elapsed_s=time.monotonic() - con_t0,
                )
            )

        if pass_merged == 0:
            break

    if merged_count:
        logger.info("Consolidated %d split clusters into surviving events.", merged_count)
    return merged_count


async def prune_stale_storage(
    session: AsyncSession,
    *,
    now_utc: datetime | None = None,
) -> dict[str, int]:
    """Prune expired HTML archives, stale embeddings/bodies, and old outbox frames."""
    ref_now = now_utc or datetime.now(UTC)
    article_cutoff = ref_now - timedelta(hours=max(1, settings.PRUNE_ARTICLE_RETENTION_HOURS))
    backfill_cutoff = ref_now - timedelta(hours=24)
    outbox_cutoff = ref_now - timedelta(hours=max(1, settings.PRUNE_OUTBOX_RETENTION_HOURS))
    cluster_cutoff = ref_now - timedelta(
        days=max(1, settings.PRUNE_CLUSTER_VECTOR_RETENTION_DAYS)
    )

    cleared_html = 0
    if not settings.STORE_RAW_HTML:
        html_res = await session.execute(
            update(NewsArticle)
            .where(NewsArticle.raw_html_zstd.is_not(None))
            .values(raw_html_zstd=None)
        )
        cleared_html = int(html_res.rowcount or 0)

    active_cluster_exists = (
        select(1)
        .select_from(NewsCluster)
        .where(
            NewsCluster.id == NewsArticle.cluster_id,
            func.coalesce(
                NewsCluster.last_article_time,
                NewsCluster.published_time,
            )
            >= article_cutoff,
        )
        .exists()
    )

    art_res = await session.execute(
        update(NewsArticle)
        .where(
            NewsArticle.pipeline_status == "completed",
            NewsArticle.published_time < article_cutoff,
            NewsArticle.created_at <= backfill_cutoff,
            ~active_cluster_exists,
            or_(
                NewsArticle.dense_embedding.is_not(None),
                NewsArticle.title_embedding.is_not(None),
                NewsArticle.body != "",
                NewsArticle.body_norm != "",
                NewsArticle.minhash_sig != b"",
            ),
        )
        .values(
            dense_embedding=None,
            title_embedding=None,
            body="",
            body_norm="",
            minhash_sig=b"",
        )
    )

    outbox_res = await session.execute(
        delete(RealtimeOutbox).where(RealtimeOutbox.created_at < outbox_cutoff)
    )

    cluster_res = await session.execute(
        delete(NewsClusterVector).where(
            NewsClusterVector.cluster_id.in_(
                select(NewsCluster.id)
                .outerjoin(
                    DevelopingEvent,
                    DevelopingEvent.id == NewsCluster.developing_event_id,
                )
                .where(
                    NewsCluster.is_seeded_mock.is_(False),
                    func.coalesce(
                        NewsCluster.last_article_time,
                        NewsCluster.published_time,
                    )
                    < cluster_cutoff,
                    or_(
                        NewsCluster.developing_event_id.is_(None),
                        DevelopingEvent.status == "archived",
                    ),
                )
            )
        )
    )

    filtered_del = await session.execute(
        delete(NewsArticle).where(
            NewsArticle.pipeline_status == "filtered",
            NewsArticle.published_time < article_cutoff,
        )
    )

    seen_cutoff = ref_now - timedelta(days=90)
    seen_del = await session.execute(
        delete(SeenUrl).where(SeenUrl.seen_at < seen_cutoff)
    )

    frontier_cutoff = ref_now - timedelta(days=14)
    frontier_del = await session.execute(
        delete(FeedFrontier).where(
            FeedFrontier.status.in_(("fetched", "failed")),
            FeedFrontier.discovered_at < frontier_cutoff,
        )
    )

    summary = {
        "cleared_html": cleared_html,
        "pruned_articles": int(art_res.rowcount or 0),
        "deleted_outbox": int(outbox_res.rowcount or 0),
        "pruned_cluster_vectors": int(cluster_res.rowcount or 0),
        "deleted_filtered": int(filtered_del.rowcount or 0),
        "deleted_seen_urls": int(seen_del.rowcount or 0),
        "deleted_frontier": int(frontier_del.rowcount or 0),
    }
    if any(summary.values()):
        logger.info("Storage pruning summary: %s", summary)
    return summary


async def prune_archived_event_vectors(
    session: AsyncSession,
    *,
    now_utc: datetime | None = None,
) -> int:
    """Clear centroid_embedding on archived developing events older than retention window."""
    ref_now = now_utc or datetime.now(UTC)
    cluster_cutoff = ref_now - timedelta(
        days=max(1, settings.PRUNE_CLUSTER_VECTOR_RETENTION_DAYS)
    )
    res = await session.execute(
        update(DevelopingEvent)
        .where(
            DevelopingEvent.status == "archived",
            DevelopingEvent.last_development_at < cluster_cutoff,
            DevelopingEvent.centroid_embedding.is_not(None),
        )
        .values(centroid_embedding=None)
    )
    return int(res.rowcount or 0)


_ALERT_PIPELINE_LOCKS: WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
    WeakKeyDictionary()
)


def _get_alert_pipeline_lock() -> asyncio.Lock:
    """Return the single-flight lock for alert pipeline runs on the active event loop."""
    loop = asyncio.get_running_loop()
    lock = _ALERT_PIPELINE_LOCKS.get(loop)
    if lock is None:
        lock = asyncio.Lock()
        _ALERT_PIPELINE_LOCKS[loop] = lock
    return lock


async def run_alert_pipeline_once(
    *,
    force_all: bool = False,
    gazetteer: GeoGazetteer | None = None,
    advisory_lock_held: bool = False,
) -> dict[str, int]:
    """Execute one isolated official alert-source poll, normalization, and expiry pass."""
    alert_lock = _get_alert_pipeline_lock()
    if alert_lock.locked():
        logger.warning(
            "Skipping overlapping run_alert_pipeline_once pass; "
            "another alert pipeline pass is already active."
        )
        return dict(_EMPTY_ALERT_STATS)
    async with alert_lock:
        if advisory_lock_held:
            return await _run_alert_pipeline_once_unlocked(
                force_all=force_all,
                gazetteer=gazetteer,
            )
        async with WorkerAdvisoryLock("alerts", engine=engine, raise_on_busy=False) as acquired:
            if not acquired:
                logger.warning(
                    "Skipping run_alert_pipeline_once pass; "
                    "another alerts worker holds the advisory lock."
                )
                return dict(_EMPTY_ALERT_STATS)
            return await _run_alert_pipeline_once_unlocked(
                force_all=force_all,
                gazetteer=gazetteer,
            )


async def _run_alert_pipeline_once_unlocked(
    *,
    force_all: bool = False,
    gazetteer: GeoGazetteer | None = None,
) -> dict[str, int]:
    """Run one official alert-source poll pass while holding the alert pipeline lock."""
    t0 = time.monotonic()
    emit(StageEvent("alerts", "started"))
    emit(
        JobEvent(
            job_id="tick:alerts",
            kind="tick",
            name="Alert Pipeline Tick",
            status="running",
        )
    )
    async with AsyncSessionLocal() as session:
        try:
            await hydrate_model_quota_state(
                session,
                profile_name=settings.LLM_PROFILE,
                api_key=settings.LLM_API_KEY,
            )
            if isinstance(session, AsyncSession) and session.in_transaction():
                await session.rollback()
            alert_stats = await poll_due_alert_sources(
                session,
                gazetteer=gazetteer,
                force_all=force_all,
            )
            await session.commit()
            elapsed = time.monotonic() - t0
            daily_spend = await get_today_llm_spend_usd(session)
            detail_str = (
                f"up={alert_stats.get('upserted_alerts', 0)} "
                f"chg={alert_stats.get('changed_alerts', 0)} "
                f"exp={alert_stats.get('expired_alerts', 0)}"
            )
            emit(
                StageEvent(
                    stage="alerts",
                    status="done",
                    current=alert_stats.get("polled_sources", 0),
                    total=alert_stats.get("polled_sources", 0),
                    detail=detail_str,
                    elapsed_s=elapsed,
                )
            )
            emit(
                JobEvent(
                    job_id="tick:alerts",
                    kind="tick",
                    name="Alert Pipeline Tick",
                    status="done",
                    current=alert_stats.get("polled_sources", 0),
                    total=alert_stats.get("polled_sources", 0),
                    detail=detail_str,
                    elapsed_s=elapsed,
                )
            )
            emit(
                TickSummaryEvent(
                    kind="alerts",
                    stats=dict(alert_stats),
                    duration_s=elapsed,
                    daily_spend_usd=daily_spend,
                    daily_budget_usd=settings.DAILY_LLM_BUDGET_USD,
                )
            )
            logger.info("Alert pipeline pass complete: %s", alert_stats)
            return alert_stats
        except Exception as exc:
            try:
                await session.rollback()
            except Exception:
                pass
            err_detail = str(exc) or type(exc).__name__
            elapsed = time.monotonic() - t0
            emit(
                StageEvent(
                    stage="alerts",
                    status="error",
                    detail=err_detail,
                    elapsed_s=elapsed,
                )
            )
            emit(
                JobEvent(
                    job_id="tick:alerts",
                    kind="tick",
                    name="Alert Pipeline Tick",
                    status="error",
                    detail=err_detail,
                    elapsed_s=elapsed,
                )
            )
            logger.exception("Alert pipeline pass failed.")
            return dict(_EMPTY_ALERT_STATS)


def _build_pending_articles_stmt() -> Any:
    """Build pending articles query including transient_error retries and deferred HTML."""
    return (
        select(NewsArticle, Outlet)
        .join(Outlet, NewsArticle.outlet_id == Outlet.id)
        .options(defer(NewsArticle.raw_html_zstd))
        .where(
            NewsArticle.pipeline_status.in_(
                ("ingested", "embedded", "transient_error")
            )
        )
        .order_by(
            NewsArticle.published_time.asc(),
            NewsArticle.id.asc(),
        )
    )


async def _mark_articles_failed_safe(article_ids: Sequence[UUID]) -> None:
    """Best-effort bulk-mark chunk articles as transient_error or failed without raising."""
    unique_ids = list(dict.fromkeys(article_ids))
    if not unique_ids:
        return
    try:
        async with AsyncSessionLocal() as err_session:
            await mark_articles_transient_or_failed(
                err_session,
                unique_ids,
                max_attempts=_ARTICLE_TRANSIENT_MAX_ATTEMPTS,
            )
            await err_session.commit()
    except Exception as err_exc:
        logger.warning(
            "Failed to mark articles %s as transient_error/failed: %s",
            unique_ids,
            err_exc,
        )


async def _commit_article_chunk(
    session: AsyncSession,
    *,
    chunk_article_ids: list[UUID],
    chunk_processed: int,
    chunk_filtered: int,
    chunk_dirty_clusters: dict[UUID, dict[str, Any]],
    chunk_touched_ids: list[UUID],
    stats: dict[str, int],
    dirty_summary_clusters: dict[UUID, dict[str, Any]],
    touched_cluster_ids: list[UUID],
    seen_touched: set[UUID],
    cluster_index: ClusterVectorIndex | None,
) -> ClusterVectorIndex | None:
    """Commit staged article chunk; on failure roll back, invalidate index, and mark failed."""
    if not chunk_article_ids:
        return cluster_index
    try:
        await session.commit()
    except Exception as exc:
        logger.exception(
            "Failed committing %d-article chunk (%s); rolling back chunk.",
            len(chunk_article_ids),
            exc,
        )
        try:
            await session.rollback()
        except Exception:
            pass
        await _mark_articles_failed_safe(chunk_article_ids)
        stats["failed"] += len(chunk_article_ids)
        return None

    stats["processed"] += chunk_processed
    stats["filtered"] += chunk_filtered
    for cid, entry in chunk_dirty_clusters.items():
        _merge_dirty_cluster_entry(dirty_summary_clusters, cid, entry)
    for cid in chunk_touched_ids:
        if cid not in seen_touched:
            seen_touched.add(cid)
            touched_cluster_ids.append(cid)
    if hasattr(session, "expunge_all"):
        session.expunge_all()
    return cluster_index


_NEWS_PIPELINE_LOCKS: WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
    WeakKeyDictionary()
)


def _get_news_pipeline_lock() -> asyncio.Lock:
    """Return the single-flight lock for news pipeline runs on the active event loop."""
    loop = asyncio.get_running_loop()
    lock = _NEWS_PIPELINE_LOCKS.get(loop)
    if lock is None:
        lock = asyncio.Lock()
        _NEWS_PIPELINE_LOCKS[loop] = lock
    return lock


_EMPTY_PIPELINE_STATS: dict[str, int] = {
    "ingested": 0,
    "processed": 0,
    "filtered": 0,
    "failed": 0,
    "consolidated": 0,
    "summarized": 0,
    "events_synced": 0,
    "alerts_polled": 0,
    "alerts_succeeded": 0,
    "alerts_failed": 0,
    "alerts_upserted": 0,
    "alerts_changed": 0,
    "alerts_expired": 0,
}


async def _recover_orphaned_summaries_safe(*, require_real_session: bool = False) -> int:
    """Reset orphaned in_progress summary rows back to pending_llm, logging any failure."""
    try:
        async with AsyncSessionLocal() as rec_sess:
            if require_real_session and not isinstance(rec_sess, AsyncSession):
                return 0
            recovered = await release_orphaned_in_progress_summaries(rec_sess)
            await rec_sess.commit()
        if recovered > 0:
            logger.info(
                "Recovered %d orphaned in_progress summary cluster(s) on startup.",
                recovered,
            )
        return recovered
    except Exception as exc:
        logger.warning("Startup orphaned summary recovery failed; continuing: %s", exc)
        return 0


async def run_pipeline_once(
    *,
    force_all: bool = False,
    max_articles_per_outlet: int = 10,
    target_date: date | None = None,
    embedder: EmbedderProtocol | None = None,
    ner: LocationNerProtocol | None = None,
    emb_classifier: EmbeddingCategoryClassifier | None = None,
    verifier: ClusterPairVerifierProtocol | None = None,
    gazetteer: GeoGazetteer | None = None,
    cluster_index: ClusterVectorIndex | None = None,
    run_alerts: bool = False,
    alerts_only: bool = False,
    run_prune: bool = True,
    event_sync_mode: Literal["full", "lifecycle", "skip"] = "full",
    stagger_polls: bool = False,
    daemon_state: dict[str, float] | None = None,
    advisory_lock_held: bool = False,
    stop_event: asyncio.Event | None = None,
) -> dict[str, int]:
    """Execute one full ingest -> dedup/classify -> dual-embed -> cluster -> consolidate pass."""
    if not alerts_only:
        news_lock = _get_news_pipeline_lock()
        if news_lock.locked():
            logger.warning(
                "Skipping overlapping run_pipeline_once pass; "
                "another news pipeline pass is already active."
            )
            return dict(_EMPTY_PIPELINE_STATS)
        async with news_lock:
            if not advisory_lock_held:
                async with WorkerAdvisoryLock(
                    "news", engine=engine, raise_on_busy=False
                ) as acquired:
                    if not acquired:
                        logger.warning(
                            "Skipping run_pipeline_once pass; "
                            "another news worker holds the advisory lock."
                        )
                        return dict(_EMPTY_PIPELINE_STATS)
                    await _recover_orphaned_summaries_safe(require_real_session=True)
                    return await _run_pipeline_once_unlocked(
                        force_all=force_all,
                        max_articles_per_outlet=max_articles_per_outlet,
                        target_date=target_date,
                        embedder=embedder,
                        ner=ner,
                        emb_classifier=emb_classifier,
                        verifier=verifier,
                        gazetteer=gazetteer,
                        cluster_index=cluster_index,
                        run_alerts=run_alerts,
                        alerts_only=alerts_only,
                        run_prune=run_prune,
                        event_sync_mode=event_sync_mode,
                        stagger_polls=stagger_polls,
                        daemon_state=daemon_state,
                        stop_event=stop_event,
                    )
            return await _run_pipeline_once_unlocked(
                force_all=force_all,
                max_articles_per_outlet=max_articles_per_outlet,
                target_date=target_date,
                embedder=embedder,
                ner=ner,
                emb_classifier=emb_classifier,
                verifier=verifier,
                gazetteer=gazetteer,
                cluster_index=cluster_index,
                run_alerts=run_alerts,
                alerts_only=alerts_only,
                run_prune=run_prune,
                event_sync_mode=event_sync_mode,
                stagger_polls=stagger_polls,
                daemon_state=daemon_state,
                stop_event=stop_event,
            )

    if not advisory_lock_held:
        async with WorkerAdvisoryLock(
            "alerts", engine=engine, raise_on_busy=False
        ) as acquired:
            if not acquired:
                logger.warning(
                    "Skipping alerts-only run_pipeline_once pass; "
                    "another alerts worker holds the advisory lock."
                )
                return dict(_EMPTY_PIPELINE_STATS)
            return await _run_pipeline_once_unlocked(
                force_all=force_all,
                max_articles_per_outlet=max_articles_per_outlet,
                target_date=target_date,
                embedder=embedder,
                ner=ner,
                emb_classifier=emb_classifier,
                verifier=verifier,
                gazetteer=gazetteer,
                cluster_index=cluster_index,
                run_alerts=run_alerts,
                alerts_only=alerts_only,
                run_prune=run_prune,
                event_sync_mode=event_sync_mode,
                stagger_polls=stagger_polls,
                daemon_state=daemon_state,
                stop_event=stop_event,
            )

    return await _run_pipeline_once_unlocked(
        force_all=force_all,
        max_articles_per_outlet=max_articles_per_outlet,
        target_date=target_date,
        embedder=embedder,
        ner=ner,
        emb_classifier=emb_classifier,
        verifier=verifier,
        gazetteer=gazetteer,
        cluster_index=cluster_index,
        run_alerts=run_alerts,
        alerts_only=alerts_only,
        run_prune=run_prune,
        event_sync_mode=event_sync_mode,
        stagger_polls=stagger_polls,
        daemon_state=daemon_state,
        stop_event=stop_event,
    )


async def _run_pipeline_once_unlocked(
    *,
    force_all: bool = False,
    max_articles_per_outlet: int = 10,
    target_date: date | None = None,
    embedder: EmbedderProtocol | None = None,
    ner: LocationNerProtocol | None = None,
    emb_classifier: EmbeddingCategoryClassifier | None = None,
    verifier: ClusterPairVerifierProtocol | None = None,
    gazetteer: GeoGazetteer | None = None,
    cluster_index: ClusterVectorIndex | None = None,
    run_alerts: bool = False,
    alerts_only: bool = False,
    run_prune: bool = True,
    event_sync_mode: Literal["full", "lifecycle", "skip"] = "full",
    stagger_polls: bool = False,
    daemon_state: dict[str, float] | None = None,
    stop_event: asyncio.Event | None = None,
) -> dict[str, int]:
    """Internal implementation of run_pipeline_once (caller enforces single-flight)."""
    pass_t0 = time.monotonic()
    caller_cluster_index = cluster_index
    cluster_index = None
    index_invalidated = False
    cache_stem: Path | None = None
    prune_summary: dict[str, int] = {}
    stats: dict[str, int] = {
        "ingested": 0,
        "processed": 0,
        "filtered": 0,
        "failed": 0,
        "consolidated": 0,
        "summarized": 0,
        "events_synced": 0,
        "alerts_polled": 0,
        "alerts_succeeded": 0,
        "alerts_failed": 0,
        "alerts_upserted": 0,
        "alerts_changed": 0,
        "alerts_expired": 0,
    }
    shared_gazetteer = gazetteer
    if run_alerts and not alerts_only and shared_gazetteer is None:
        gaz_t0 = time.monotonic()
        emit(
            JobEvent(
                job_id="init:gazetteer",
                kind="model_load",
                name="GeoGazetteer.from_db",
                status="running",
                parent=None,
            )
        )
        try:
            async with AsyncSessionLocal() as gaz_session:
                loaded_gaz = await GeoGazetteer.from_db(gaz_session)
            shared_gazetteer = (
                loaded_gaz if getattr(loaded_gaz, "districts", None) else None
            )
            emit(
                JobEvent(
                    job_id="init:gazetteer",
                    kind="model_load",
                    name="GeoGazetteer.from_db",
                    status="done",
                    detail=f"{len(getattr(loaded_gaz, 'districts', ()) or ())} districts",
                    elapsed_s=time.monotonic() - gaz_t0,
                    parent=None,
                )
            )
        except Exception as exc:
            emit(
                JobEvent(
                    job_id="init:gazetteer",
                    kind="model_load",
                    name="GeoGazetteer.from_db",
                    status="error",
                    detail=str(exc) or type(exc).__name__,
                    elapsed_s=time.monotonic() - gaz_t0,
                    parent=None,
                )
            )
            shared_gazetteer = None

    if run_alerts or alerts_only:
        try:
            alert_call_kwargs: dict[str, Any] = {
                "force_all": force_all,
                "gazetteer": shared_gazetteer,
            }
            if alerts_only:
                alert_call_kwargs["advisory_lock_held"] = True
            alert_stats = await run_alert_pipeline_once(**alert_call_kwargs)
        except Exception:
            logger.exception("Alert polling wrapper failed; continuing news pipeline.")
            alert_stats = dict(_EMPTY_ALERT_STATS)
        stats["alerts_polled"] = alert_stats.get("polled_sources", 0)
        stats["alerts_succeeded"] = alert_stats.get("succeeded_sources", 0)
        stats["alerts_failed"] = alert_stats.get("failed_sources", 0)
        stats["alerts_upserted"] = alert_stats.get("upserted_alerts", 0)
        stats["alerts_changed"] = alert_stats.get("changed_alerts", 0)
        stats["alerts_expired"] = alert_stats.get("expired_alerts", 0)

    if alerts_only:
        logger.info("Worker alerts-only pass complete: %s", stats)
        return stats

    emit(
        JobEvent(
            job_id="tick:news",
            kind="tick",
            name="News Pipeline Tick",
            status="running",
        )
    )
    try:
        init_t0 = time.monotonic()
        emit(
            JobEvent(
                job_id="init:models",
                kind="model_load",
                name="Embedder/NER/Classifier init",
                status="running",
                parent="tick:news",
            )
        )
        try:
            active_embedder: EmbedderProtocol = embedder or BgeM3Embedder()
            active_ner: LocationNerProtocol = (
                ner
                if ner is not None
                else (
                    LazyTransformerLocationNer()
                    if _ner_fallback_enabled()
                    else NullLocationNer()
                )
            )
            active_verifier: ClusterPairVerifierProtocol = (
                verifier if verifier is not None else build_pair_verifier()
            )
            active_emb_cls = (
                emb_classifier
                if emb_classifier is not None
                else (
                    EmbeddingCategoryClassifier.load_default()
                    if isinstance(active_embedder, BgeM3Embedder)
                    else None
                )
            )
        except Exception as exc:
            emit(
                JobEvent(
                    job_id="init:models",
                    kind="model_load",
                    name="Embedder/NER/Classifier init",
                    status="error",
                    detail=str(exc) or type(exc).__name__,
                    elapsed_s=time.monotonic() - init_t0,
                    parent="tick:news",
                )
            )
            raise
        emit(
            JobEvent(
                job_id="init:models",
                kind="model_load",
                name="Embedder/NER/Classifier init",
                status="done",
                detail=getattr(active_embedder, "active_backend", type(active_embedder).__name__),
                elapsed_s=time.monotonic() - init_t0,
                parent="tick:news",
            )
        )

        out_of_scope_edit_ids: list[UUID] = []
        async with AsyncSessionLocal() as session:
            poll_t0 = time.monotonic()
            try:
                new_ids = await poll_due_outlets(
                    session,
                    force_all=force_all,
                    max_articles_per_outlet=max_articles_per_outlet,
                    target_date=target_date,
                    stagger_polls=stagger_polls,
                    out_of_scope_edit_ids=out_of_scope_edit_ids,
                )
                stats["ingested"] = len(new_ids)
                await session.commit()
            except Exception as exc:
                await session.rollback()
                emit(
                    StageEvent(
                        stage="feed_poll",
                        status="error",
                        detail=str(exc) or type(exc).__name__,
                        elapsed_s=time.monotonic() - poll_t0,
                    )
                )
                logger.exception("Feed polling pass failed; continuing to pending articles.")

        # Unit 2 (short read session): hydrate quota, load gazetteer, fetch pending batch
        # (with raw_html_zstd deferred) and completed LSH seed rows, then close BEFORE ML/CPU I/O.
        reset_pair_verifier_tick_counters()
        active_profile = get_llm_profile(
            settings.LLM_PROFILE,
            settings.CLOUD_LLM_MODEL,
            task_models=settings.llm_task_models,
        )
        coalesce_summaries = bool(active_profile.coalesce_summaries_per_tick)
        allow_llm_summary = not coalesce_summaries
        dirty_summary_clusters: dict[UUID, dict[str, Any]] = {}
        merged_into: dict[UUID, UUID] = {}
        completed_lsh_rows: list[tuple[Any, ...]] = []

        async with AsyncSessionLocal() as session:
            await hydrate_model_quota_state(
                session,
                profile_name=settings.LLM_PROFILE,
                api_key=settings.LLM_API_KEY,
            )

            if shared_gazetteer is not None:
                active_gazetteer = shared_gazetteer
            else:
                gaz_t0 = time.monotonic()
                emit(
                    JobEvent(
                        job_id="init:gazetteer",
                        kind="model_load",
                        name="GeoGazetteer.from_db",
                        status="running",
                        parent="tick:news",
                    )
                )
                try:
                    active_gazetteer = await GeoGazetteer.from_db(session)
                except Exception as exc:
                    emit(
                        JobEvent(
                            job_id="init:gazetteer",
                            kind="model_load",
                            name="GeoGazetteer.from_db",
                            status="error",
                            detail=str(exc) or type(exc).__name__,
                            elapsed_s=time.monotonic() - gaz_t0,
                            parent="tick:news",
                        )
                    )
                    raise
                emit(
                    JobEvent(
                        job_id="init:gazetteer",
                        kind="model_load",
                        name="GeoGazetteer.from_db",
                        status="done",
                        detail=f"{len(getattr(active_gazetteer, 'districts', ()) or ())} districts",
                        elapsed_s=time.monotonic() - gaz_t0,
                        parent="tick:news",
                    )
                )
            gazetteer = active_gazetteer

            pending_stmt = _build_pending_articles_stmt()
            pending_rows = list((await session.execute(pending_stmt)).all())
            pending_ids = [art.id for art, _ in pending_rows]
            earliest_pub = (
                min(art.published_time for art, _ in pending_rows) if pending_rows else None
            )
            detached_outlets: dict[Any, Outlet] = {}
            outlet_by_id: dict[UUID, Outlet] = {}
            for art, outlet in pending_rows:
                outlet_key = getattr(outlet, "id", None) or art.outlet_id
                if outlet_key not in detached_outlets:
                    detached_outlets[outlet_key] = _snapshot_detached_outlet(outlet)
                outlet_by_id[art.id] = detached_outlets[outlet_key]

            if pending_rows and earliest_pub is not None:
                now_utc = datetime.now(UTC)
                earliest_utc = (
                    earliest_pub.replace(tzinfo=UTC)
                    if earliest_pub.tzinfo is None
                    else earliest_pub.astimezone(UTC)
                )
                clamped_anchor = max(earliest_utc, now_utc - timedelta(days=7))
                cutoff = clamped_anchor - timedelta(hours=WIRE_DEDUP_WINDOW_HOURS)
                # Pre-load ONLY already-completed news originals so unprocessed pending rows
                # cannot shadow an already-completed original with a later timestamp.
                completed_stmt = (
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
                        NewsArticle.pipeline_status == "completed",
                        NewsArticle.content_type == "news",
                        NewsArticle.minhash_sig != b"",
                        NewsArticle.published_time >= cutoff,
                    )
                    .order_by(NewsArticle.published_time.asc(), NewsArticle.id.asc())
                )
                completed_lsh_rows = list((await session.execute(completed_stmt)).all())

            # Detach loaded ORM snapshots so attributes stay readable after session closes.
            if hasattr(session, "expunge_all"):
                session.expunge_all()

        # No-DB stage: wire-dedup + classification + BGE-M3 batch encoding (zero DB session open).
        lsh_index = WireDedupIndex()
        pre_cls_by_id: dict[UUID, ClassificationResult] = {}
        pre_dup_of_by_id: dict[UUID, UUID] = {}
        pre_promote_snippet_id_by_id: dict[UUID, UUID] = {}
        vec_by_id: dict[UUID, list[float]] = {}
        title_vec_by_id: dict[UUID, list[float]] = {}

        if pending_rows:
            pre_t0 = time.monotonic()
            emit(StageEvent("pre_dedup", "started", current=0, total=len(pending_rows)))

            for (
                cand_id,
                cand_sig,
                cand_pub,
                cand_outlet_id,
                cand_title_clean,
                cand_title_norm,
                cand_body_quality,
                cand_body_norm,
                cand_cluster_id,
            ) in completed_lsh_rows:
                if not cand_sig:
                    continue
                resolved_cand_title = (
                    cand_title_clean
                    or clean_headline_for_matching(cand_title_norm or "")
                    or ""
                )
                lsh_index.add_article(
                    cand_id,
                    cand_sig,
                    cand_pub,
                    outlet_id=cand_outlet_id,
                    title_clean_norm=resolved_cand_title,
                    body_quality=cand_body_quality or "full",
                    body_norm=cand_body_norm or "",
                    cluster_id=cand_cluster_id,
                )
            # Release raw body_norm strings immediately after building fourgrams/LSH entries.
            completed_lsh_rows.clear()

            # (article_id, kind: "both" | "title" | "body", text)
            encode_jobs: list[tuple[UUID, str, str]] = []

            total_pre = len(pending_rows)
            for pre_idx, (art, outlet) in enumerate(pending_rows, start=1):
                title_clean = _resolve_title_clean_norm(art, outlet)
                cls_res = await _run_tracked_thread(
                    "task:pre_dedup_classify",
                    "classify_article",
                    classify_article,
                    art.title,
                    art.body,
                    url=art.url,
                    rss_categories=art.rss_categories,
                    outlet_id=art.outlet_id,
                    parent="pre_dedup",
                    detail=art.outlet_id,
                    current=pre_idx,
                    total=total_pre,
                )
                pre_cls_by_id[art.id] = cls_res

                scope_dec = check_article_scope(
                    art.title,
                    art.body,
                    url=art.url,
                    rss_categories=art.rss_categories,
                    outlet_id=art.outlet_id,
                    classification=cls_res,
                )
                if not scope_dec.in_scope:
                    emit(
                        StageEvent(
                            stage="pre_dedup",
                            status="progress",
                            current=pre_idx,
                            total=total_pre,
                            detail=art.outlet_id,
                            elapsed_s=time.monotonic() - pre_t0,
                        )
                    )
                    continue

                is_inplace_edit = art.cluster_id is not None and (art.update_count or 0) > 0
                if not is_inplace_edit and cls_res.content_type == "news":
                    dup_res = await check_wire_duplicate(
                        cast(AsyncSession, None), art, lsh_index=lsh_index, detailed=True
                    )
                    if isinstance(dup_res, WireDedupMatch):
                        if dup_res.promote_incoming_over_snippet:
                            dup_of_id = None
                            pre_promote_snippet_id_by_id[art.id] = (
                                dup_res.original_article_id
                            )
                            lsh_index.demote_snippet(dup_res.original_article_id)
                        else:
                            dup_of_id = dup_res.original_article_id
                    else:
                        dup_of_id = dup_res

                    if dup_of_id is not None:
                        while dup_of_id in pre_dup_of_by_id:
                            dup_of_id = pre_dup_of_by_id[dup_of_id]
                        pre_dup_of_by_id[art.id] = dup_of_id
                        emit(
                            StageEvent(
                                stage="pre_dedup",
                                status="progress",
                                current=pre_idx,
                                total=total_pre,
                                detail=f"dup:{art.outlet_id}",
                                elapsed_s=time.monotonic() - pre_t0,
                            )
                        )
                        continue

                emit(
                    StageEvent(
                        stage="pre_dedup",
                        status="progress",
                        current=pre_idx,
                        total=total_pre,
                        detail=art.outlet_id,
                        elapsed_s=time.monotonic() - pre_t0,
                    )
                )

                if cls_res.content_type != "news":
                    continue

                lsh_index.add_article(
                    art.id,
                    art.minhash_sig,
                    art.published_time,
                    outlet_id=art.outlet_id,
                    title_clean_norm=title_clean,
                    body_quality=art.body_quality,
                    body_norm=art.body_norm,
                    cluster_id=art.cluster_id,
                )

                need_body = is_inplace_edit or art.dense_embedding is None
                need_title = is_inplace_edit or art.title_embedding is None
                if not need_body and not need_title:
                    continue

                if _should_reuse_title_embedding(
                    title_clean, art.title_norm, art.body_norm, art.body_quality
                ):
                    if need_body and need_title:
                        encode_jobs.append((art.id, "both", title_clean))
                    elif need_title and art.dense_embedding is not None:
                        title_vec_by_id[art.id] = [float(x) for x in art.dense_embedding]
                    elif need_body and art.title_embedding is not None:
                        vec_by_id[art.id] = [float(x) for x in art.title_embedding]
                    else:
                        encode_jobs.append((art.id, "both", title_clean))
                else:
                    if need_title:
                        encode_jobs.append((art.id, "title", title_clean))
                    if need_body:
                        encode_jobs.append(
                            (art.id, "body", build_embedding_text(title_clean, art.body_norm))
                        )

            # Pre-compute dual embeddings in length-sorted batches of 32 for original news only
            encode_jobs.sort(key=lambda item: len(item[2]))
            emit(
                StageEvent(
                    stage="pre_dedup",
                    status="done",
                    current=len(pending_rows),
                    total=len(pending_rows),
                    detail=(
                        f"{len(encode_jobs)} embed inputs, "
                        f"{len(pre_dup_of_by_id)} wire dups"
                    ),
                    elapsed_s=time.monotonic() - pre_t0,
                )
            )
            if encode_jobs:
                emb_t0 = time.monotonic()
                total_jobs = len(encode_jobs)
                emit(StageEvent("embed", "started", current=0, total=total_jobs))
                logger.info(
                    "Batch-encoding %d embedding inputs for original news...",
                    total_jobs,
                )
                try:
                    for start in range(0, total_jobs, 32):
                        chunk = encode_jobs[start : start + 32]
                        texts = [row[2] for row in chunk]
                        done_so_far = min(start + 32, total_jobs)
                        encoded = await _run_tracked_thread(
                            "task:embed_batch",
                            "BGE-M3 batch encode",
                            active_embedder.encode,
                            texts,
                            parent="embed",
                            detail=f"{done_so_far}/{total_jobs}",
                            current=done_so_far,
                            total=total_jobs,
                        )
                        for (art_id, kind, _), vec in zip(chunk, encoded, strict=True):
                            vec_list = [float(x) for x in vec]
                            if kind == "both":
                                vec_by_id[art_id] = vec_list
                                title_vec_by_id[art_id] = list(vec_list)
                            elif kind == "title":
                                title_vec_by_id[art_id] = vec_list
                            else:
                                vec_by_id[art_id] = vec_list
                        emit(
                            StageEvent(
                                stage="embed",
                                status="progress",
                                current=done_so_far,
                                total=total_jobs,
                                elapsed_s=time.monotonic() - emb_t0,
                            )
                        )
                except Exception as exc:
                    emit(
                        StageEvent(
                            stage="embed",
                            status="error",
                            detail=str(exc) or type(exc).__name__,
                            elapsed_s=time.monotonic() - emb_t0,
                        )
                    )
                    raise
                emit(
                    StageEvent(
                        stage="embed",
                        status="done",
                        current=total_jobs,
                        total=total_jobs,
                        detail=f"{total_jobs} vectors encoded",
                        elapsed_s=time.monotonic() - emb_t0,
                    )
                )
                logger.info("Batch encoding complete.")
            else:
                emit(
                    StageEvent(
                        stage="embed",
                        status="done",
                        current=0,
                        total=0,
                        detail="0 embed inputs",
                    )
                )
        else:
            emit(StageEvent("pre_dedup", "done", current=0, total=0, detail="0 pending"))
            emit(StageEvent("embed", "done", current=0, total=0, detail="0 pending"))

        # Unit 3 runs with skip_dup_check=True; free LSH index before clustering/LLM stages.
        del lsh_index

        total_pending = len(pending_ids)
        cluster_index = None
        cache_stem = (
            vector_index_cache_path(settings.PG_DSN, settings.VECTOR_INDEX_CACHE_DIR)
            if settings.VECTOR_INDEX_CACHE_ENABLED
            else None
        )
        touched_cluster_ids: list[UUID] = []
        seen_touched: set[UUID] = set()

        # Unit 3 (DB session): sync ClusterVectorIndex, process 20-article chunks, consolidate.
        async with AsyncSessionLocal() as session:
            should_sync_cluster_index = earliest_pub is not None and (
                total_pending >= _VECTOR_INDEX_MIN_PENDING
                or (total_pending > 0 and caller_cluster_index is not None)
            )
            if should_sync_cluster_index and earliest_pub is not None:
                vec_cutoff = earliest_pub - timedelta(days=PARENT_CLUSTER_LOOKBACK_DAYS)
                idx_t0 = time.monotonic()
                emit(
                    JobEvent(
                        job_id="init:cluster_index",
                        kind="model_load",
                        name="ClusterVectorIndex.sync_recent",
                        status="running",
                        parent="tick:news",
                    )
                )
                try:
                    cluster_index, sync_stats = await ClusterVectorIndex.sync_recent(
                        session,
                        cutoff=vec_cutoff,
                        existing=caller_cluster_index,
                        cache_stem=cache_stem,
                    )
                    emit(
                        JobEvent(
                            job_id="init:cluster_index",
                            kind="model_load",
                            name="ClusterVectorIndex.sync_recent",
                            status="done",
                            detail=(
                                f"{len(cluster_index)} clusters "
                                f"(fetched={sync_stats['fetched']} "
                                f"reused={sync_stats['reused']} "
                                f"removed={sync_stats['removed']})"
                            ),
                            elapsed_s=time.monotonic() - idx_t0,
                            parent="tick:news",
                        )
                    )
                except Exception as exc:
                    emit(
                        JobEvent(
                            job_id="init:cluster_index",
                            kind="model_load",
                            name="ClusterVectorIndex.sync_recent",
                            status="error",
                            detail=str(exc) or type(exc).__name__,
                            elapsed_s=time.monotonic() - idx_t0,
                            parent="tick:news",
                        )
                    )
                    logger.warning(
                        "ClusterVectorIndex sync failed; falling back to SQL: %s",
                        exc,
                    )
                    cluster_index = None
                    index_invalidated = True

            # Clean up any out-of-scope edits that still reference a cluster (crash-safe).
            cleaned_oos = await _cleanup_filtered_clustered_articles(
                session,
                out_of_scope_edit_ids=out_of_scope_edit_ids,
                cluster_index=cluster_index,
                emb_classifier=active_emb_cls,
            )
            if cleaned_oos:
                stats["filtered"] = stats.get("filtered", 0) + cleaned_oos
                await session.commit()

            proc_t0 = time.monotonic()
            if total_pending:
                emit(StageEvent("process", "started", current=0, total=total_pending))

            chunk_article_ids: list[UUID] = []
            chunk_processed = 0
            chunk_filtered = 0
            chunk_dirty_clusters: dict[UUID, dict[str, Any]] = {}
            chunk_touched_ids: list[UUID] = []
            global_idx = 0
            for chunk_start in range(0, total_pending, _PROCESS_COMMIT_BATCH_SIZE):
                chunk_slice = pending_ids[chunk_start : chunk_start + _PROCESS_COMMIT_BATCH_SIZE]
                chunk_articles_by_id: dict[UUID, NewsArticle] = {}
                if isinstance(session, AsyncSession):
                    chunk_rows = (
                        await session.execute(
                            select(NewsArticle)
                            .options(defer(NewsArticle.raw_html_zstd))
                            .where(NewsArticle.id.in_(chunk_slice))
                        )
                    ).scalars().all()
                    chunk_articles_by_id = {row.id: row for row in chunk_rows}

                for article_id in chunk_slice:
                    global_idx += 1
                    idx = global_idx
                    if article_id in chunk_articles_by_id:
                        article: NewsArticle | None = chunk_articles_by_id[article_id]
                    else:
                        article = await session.get(NewsArticle, article_id)
                    if article is None or article.pipeline_status in ("completed", "filtered"):
                        continue
                    try:
                        article_dirty: dict[UUID, dict[str, Any]] = {}
                        article_cluster_ops: list[tuple[str, Any]] = []
                        known_initial_extractive_ids = (
                            _extract_initial_extractive_ids(
                                dirty_summary_clusters, chunk_dirty_clusters
                            )
                            if coalesce_summaries
                            else None
                        )
                        async with session.begin_nested():
                            await _process_single_article(
                                session,
                                article,
                                gazetteer,
                                active_embedder,
                                precomputed_vec=vec_by_id.get(article_id),
                                precomputed_title_vec=title_vec_by_id.get(article_id),
                                precomputed_cls=pre_cls_by_id.get(article_id),
                                precomputed_dup_of_id=pre_dup_of_by_id.get(article_id),
                                precomputed_promote_snippet_id=pre_promote_snippet_id_by_id.get(
                                    article_id
                                ),
                                skip_dup_check=True,
                                lsh_index=None,
                                ner=active_ner,
                                outlet=outlet_by_id.get(article_id),
                                emb_classifier=active_emb_cls,
                                verifier=active_verifier,
                                allow_llm_summary=allow_llm_summary,
                                dirty_summary_clusters=(
                                    article_dirty if coalesce_summaries else None
                                ),
                                initial_extractive_cluster_ids=known_initial_extractive_ids,
                                cluster_index=cluster_index,
                                staged_cluster_ops=(
                                    article_cluster_ops if cluster_index is not None else None
                                ),
                            )
                        if cluster_index is not None:
                            for op, payload in article_cluster_ops:
                                if op == "remove":
                                    cluster_index.remove(payload)
                                elif op == "upsert":
                                    if isinstance(payload, tuple) and len(payload) == 3:
                                        cl_obj, b_vec, t_vec = payload
                                        cluster_index.upsert(
                                            cl_obj,
                                            body_embedding=b_vec,
                                            title_embedding=t_vec,
                                            preserve_existing_vectors=(b_vec is None),
                                        )
                                    else:
                                        cluster_index.upsert(payload)
                                elif op == "subcentroids":
                                    cid, origs = payload
                                    cluster_index.update_subcentroids(cid, origs)
                        chunk_article_ids.append(article_id)
                        if article.pipeline_status == "filtered":
                            chunk_filtered += 1
                        else:
                            chunk_processed += 1
                        if article_dirty:
                            for cid, entry in article_dirty.items():
                                _merge_dirty_cluster_entry(chunk_dirty_clusters, cid, entry)
                        if (
                            article.cluster_id is not None
                            and article.content_type == "news"
                            and article.cluster_id not in seen_touched
                            and article.cluster_id not in chunk_touched_ids
                        ):
                            chunk_touched_ids.append(article.cluster_id)
                        emit(
                            StageEvent(
                                stage="process",
                                status="progress",
                                current=idx,
                                total=total_pending,
                                detail=article.outlet_id,
                                elapsed_s=time.monotonic() - proc_t0,
                            )
                        )
                        if idx % 50 == 0 or idx == total_pending:
                            logger.info("Processed %d/%d pending articles...", idx, total_pending)
                        if len(chunk_article_ids) >= _PROCESS_COMMIT_BATCH_SIZE:
                            prev_had_index = cluster_index is not None
                            cluster_index = await _commit_article_chunk(
                                session,
                                chunk_article_ids=chunk_article_ids,
                                chunk_processed=chunk_processed,
                                chunk_filtered=chunk_filtered,
                                chunk_dirty_clusters=chunk_dirty_clusters,
                                chunk_touched_ids=chunk_touched_ids,
                                stats=stats,
                                dirty_summary_clusters=dirty_summary_clusters,
                                touched_cluster_ids=touched_cluster_ids,
                                seen_touched=seen_touched,
                                cluster_index=cluster_index,
                            )
                            if prev_had_index and cluster_index is None:
                                index_invalidated = True
                            chunk_articles_by_id.clear()
                            chunk_article_ids = []
                            chunk_processed = 0
                            chunk_filtered = 0
                            chunk_dirty_clusters = {}
                            chunk_touched_ids = []
                            if stop_event is not None and stop_event.is_set():
                                raise asyncio.CancelledError
                    except Exception as exc:
                        logger.exception("Failed processing article %s: %s", article_id, exc)
                        if not getattr(session, "is_active", True):
                            try:
                                await session.rollback()
                            except Exception:
                                pass
                            if cluster_index is not None:
                                index_invalidated = True
                            cluster_index = None
                            failed_ids = [*chunk_article_ids, article_id]
                            await _mark_articles_failed_safe(failed_ids)
                            stats["failed"] += len(failed_ids)
                        else:
                            if chunk_article_ids:
                                prev_had_index = cluster_index is not None
                                cluster_index = await _commit_article_chunk(
                                    session,
                                    chunk_article_ids=chunk_article_ids,
                                    chunk_processed=chunk_processed,
                                    chunk_filtered=chunk_filtered,
                                    chunk_dirty_clusters=chunk_dirty_clusters,
                                    chunk_touched_ids=chunk_touched_ids,
                                    stats=stats,
                                    dirty_summary_clusters=dirty_summary_clusters,
                                    touched_cluster_ids=touched_cluster_ids,
                                    seen_touched=seen_touched,
                                    cluster_index=cluster_index,
                                )
                                if prev_had_index and cluster_index is None:
                                    index_invalidated = True
                            await _mark_articles_failed_safe([article_id])
                            stats["failed"] += 1
                        chunk_articles_by_id.clear()
                        chunk_article_ids = []
                        chunk_processed = 0
                        chunk_filtered = 0
                        chunk_dirty_clusters = {}
                        chunk_touched_ids = []
                        emit(
                            StageEvent(
                                stage="process",
                                status="progress",
                                current=idx,
                                total=total_pending,
                                detail=f"failed:{article_id}",
                                elapsed_s=time.monotonic() - proc_t0,
                            )
                        )

            if chunk_article_ids:
                prev_had_index = cluster_index is not None
                cluster_index = await _commit_article_chunk(
                    session,
                    chunk_article_ids=chunk_article_ids,
                    chunk_processed=chunk_processed,
                    chunk_filtered=chunk_filtered,
                    chunk_dirty_clusters=chunk_dirty_clusters,
                    chunk_touched_ids=chunk_touched_ids,
                    stats=stats,
                    dirty_summary_clusters=dirty_summary_clusters,
                    touched_cluster_ids=touched_cluster_ids,
                    seen_touched=seen_touched,
                    cluster_index=cluster_index,
                )
                if prev_had_index and cluster_index is None:
                    index_invalidated = True

            if total_pending:
                emit(
                    StageEvent(
                        stage="process",
                        status="done",
                        current=total_pending,
                        total=total_pending,
                        detail=(
                            f"ok={stats['processed']} filt={stats['filtered']} "
                            f"fail={stats['failed']}"
                        ),
                        elapsed_s=time.monotonic() - proc_t0,
                    )
                )
            else:
                emit(StageEvent("process", "done", current=0, total=0, detail="0 pending"))

            consolidation_anchor_ids: list[UUID] = list(touched_cluster_ids)
            should_mark_boot_consolidation = False
            if (
                not consolidation_anchor_ids
                and daemon_state is not None
                and not daemon_state.get("boot_consolidation_done")
                and target_date is None
                and isinstance(session, AsyncSession)
            ):
                should_mark_boot_consolidation = True
                recent_cutoff = datetime.now(UTC) - timedelta(hours=2)
                recent_stmt = (
                    select(NewsCluster.id)
                    .where(
                        NewsCluster.is_seeded_mock.is_(False),
                        NewsCluster.content_type == "news",
                        NewsCluster.updated_at >= recent_cutoff,
                    )
                    .order_by(NewsCluster.updated_at.desc(), NewsCluster.id.asc())
                    .limit(200)
                )
                consolidation_anchor_ids = list(
                    (await session.execute(recent_stmt)).scalars().all()
                )

            if consolidation_anchor_ids:
                con_t0 = time.monotonic()
                emit(StageEvent("consolidate", "started"))
                con_merged_into: dict[UUID, UUID] = {}
                con_dirty: dict[UUID, dict[str, Any]] = {}
                try:
                    merged = await consolidate_recent_clusters(
                        session,
                        gazetteer=gazetteer,
                        verifier=active_verifier,
                        emb_classifier=active_emb_cls,
                        anchor_cluster_ids=consolidation_anchor_ids,
                        allow_llm_summary=allow_llm_summary,
                        merged_into=con_merged_into if coalesce_summaries else None,
                        dirty_summary_clusters=con_dirty if coalesce_summaries else None,
                        initial_extractive_cluster_ids=(
                            _extract_initial_extractive_ids(dirty_summary_clusters)
                            if coalesce_summaries
                            else None
                        ),
                        cluster_index=cluster_index,
                    )
                    await session.commit()
                    if daemon_state is not None and should_mark_boot_consolidation:
                        daemon_state["boot_consolidation_done"] = 1.0
                    if coalesce_summaries:
                        merged_into.update(con_merged_into)
                        for cid, entry in con_dirty.items():
                            _merge_dirty_cluster_entry(dirty_summary_clusters, cid, entry)
                    stats["consolidated"] = merged
                    emit(
                        StageEvent(
                            stage="consolidate",
                            status="done",
                            detail=f"merged={merged}",
                            elapsed_s=time.monotonic() - con_t0,
                        )
                    )
                except Exception as exc:
                    await session.rollback()
                    if cluster_index is not None:
                        index_invalidated = True
                    cluster_index = None
                    emit(
                        StageEvent(
                            stage="consolidate",
                            status="error",
                            detail=str(exc) or type(exc).__name__,
                            elapsed_s=time.monotonic() - con_t0,
                        )
                    )
                    logger.exception("End-of-tick cluster consolidation failed.")
            else:
                if daemon_state is not None and should_mark_boot_consolidation:
                    daemon_state["boot_consolidation_done"] = 1.0
                emit(
                    StageEvent(
                        stage="consolidate",
                        status="done",
                        current=0,
                        total=0,
                        detail="0 touched clusters",
                    )
                )

        # Unit 4 (dedicated session): coalesced LLM summaries (tx closed before LLM HTTP calls).
        if coalesce_summaries:
            async with AsyncSessionLocal() as session:
                coalesce_kwargs: dict[str, Any] = {}
                if cluster_index is not None:
                    coalesce_kwargs["cluster_index"] = cluster_index
                stats["summarized"] = await _run_coalesced_llm_summaries(
                    session,
                    dirty_summary_clusters,
                    merged_into,
                    gazetteer,
                    **coalesce_kwargs,
                )
        else:
            emit(
                StageEvent(
                    stage="summarize",
                    status="done",
                    current=0,
                    total=0,
                    detail="inline mode",
                )
            )

        # Unit 5 (dedicated session): developing events, storage pruning, daily spend.
        async with AsyncSessionLocal() as session:
            effective_event_sync_mode: Literal["full", "lifecycle", "skip"] = event_sync_mode
            if daemon_state is not None and event_sync_mode == "full":
                if (
                    touched_cluster_ids
                    or stats["processed"] > 0
                    or stats["consolidated"] > 0
                    or force_all
                ):
                    effective_event_sync_mode = "full"
                else:
                    last_ev_sync = daemon_state.get("last_event_sync_mono")
                    if last_ev_sync is None:
                        effective_event_sync_mode = "full"
                    elif (time.monotonic() - last_ev_sync) >= 3600.0:
                        effective_event_sync_mode = "lifecycle"
                    else:
                        effective_event_sync_mode = "skip"

            if effective_event_sync_mode == "skip":
                emit(
                    StageEvent(
                        stage="developing_events",
                        status="done",
                        current=0,
                        total=0,
                        detail="skipped (idle)",
                    )
                )
            else:
                events_t0 = time.monotonic()
                emit(StageEvent("developing_events", "started"))
                try:
                    ev_stats = await sync_developing_events(
                        session,
                        allow_llm=bool(settings.LLM_API_KEY.strip()),
                        lifecycle_only=(effective_event_sync_mode == "lifecycle"),
                        commit_before_llm=True,
                    )
                    if hasattr(session, "commit"):
                        await session.commit()
                    if daemon_state is not None:
                        daemon_state["last_event_sync_mono"] = time.monotonic()
                    stats["events_synced"] = (
                        ev_stats.get("promoted_events", 0)
                        + ev_stats.get("updated_events", 0)
                        + ev_stats.get("retired_events", 0)
                    )
                    emit(
                        StageEvent(
                            stage="developing_events",
                            status="done",
                            detail=(
                                f"attached={ev_stats.get('attached_clusters', 0)} "
                                f"promoted={ev_stats.get('promoted_events', 0)} "
                                f"updated={ev_stats.get('updated_events', 0)}"
                            ),
                            elapsed_s=time.monotonic() - events_t0,
                        )
                    )
                except Exception as exc:
                    if hasattr(session, "rollback"):
                        await session.rollback()
                    emit(
                        StageEvent(
                            stage="developing_events",
                            status="error",
                            detail=str(exc) or type(exc).__name__,
                            elapsed_s=time.monotonic() - events_t0,
                        )
                    )
                    logger.exception("End-of-tick developing events sync failed.")

            effective_run_prune = run_prune
            if daemon_state is not None and run_prune and target_date is None:
                last_prune = daemon_state.get("last_prune_mono")
                effective_run_prune = (
                    last_prune is None or (time.monotonic() - last_prune) >= 3600.0
                )

            if target_date is None and effective_run_prune:
                prune_t0 = time.monotonic()
                emit(StageEvent("prune", "started"))
                try:
                    prune_summary = await prune_stale_storage(session)
                    archived_vectors = await prune_archived_event_vectors(session)
                    await session.commit()
                    if daemon_state is not None:
                        daemon_state["last_prune_mono"] = time.monotonic()
                    if archived_vectors:
                        logger.info(
                            "Pruned %d archived developing-event vectors.",
                            archived_vectors,
                        )
                    prune_detail = (
                        f"art={prune_summary.get('pruned_articles', 0)} "
                        f"outbox={prune_summary.get('deleted_outbox', 0)} "
                        f"vec={prune_summary.get('pruned_cluster_vectors', 0)} "
                        f"filt={prune_summary.get('deleted_filtered', 0)} "
                        f"ev_vec={archived_vectors}"
                    )
                    emit(
                        StageEvent(
                            stage="prune",
                            status="done",
                            detail=prune_detail,
                            elapsed_s=time.monotonic() - prune_t0,
                        )
                    )
                except Exception as exc:
                    await session.rollback()
                    if cluster_index is not None:
                        index_invalidated = True
                    cluster_index = None
                    emit(
                        StageEvent(
                            stage="prune",
                            status="error",
                            detail=str(exc) or type(exc).__name__,
                            elapsed_s=time.monotonic() - prune_t0,
                        )
                    )
                    logger.exception("End-of-tick storage pruning failed.")
            else:
                emit(
                    StageEvent(
                        stage="prune",
                        status="done",
                        current=0,
                        total=0,
                        detail=(
                            "skipped (--date)"
                            if target_date is not None
                            else "skipped (hourly)"
                        ),
                    )
                )

            if index_invalidated and caller_cluster_index is not None:
                caller_cluster_index.clear()
            elif cluster_index is not None and not index_invalidated:
                if target_date is None and prune_summary.get("pruned_cluster_vectors", 0) > 0:
                    prune_cutoff = datetime.now(UTC) - timedelta(
                        days=max(1, settings.PRUNE_CLUSTER_VECTOR_RETENTION_DAYS)
                    )
                    stale_pruned_ids = [
                        cid
                        for cid, entry in list(cluster_index._entries.items())
                        if (
                            entry.published_time.replace(tzinfo=UTC)
                            if entry.published_time.tzinfo is None
                            else entry.published_time.astimezone(UTC)
                        )
                        < prune_cutoff
                    ]
                    for cid in stale_pruned_ids:
                        cluster_index.remove(cid)
                if cache_stem is not None and cluster_index.is_cache_dirty(cache_stem):
                    try:
                        await asyncio.to_thread(cluster_index.save_cache, cache_stem)
                    except Exception as exc:
                        logger.warning(
                            "Failed saving ClusterVectorIndex cache to %s: %s",
                            cache_stem,
                            exc,
                        )

            daily_spend = await get_today_llm_spend_usd(session)
    except asyncio.CancelledError:
        if (
            cluster_index is not None
            and not index_invalidated
            and cache_stem is not None
        ):
            try:
                if cluster_index.is_cache_dirty(cache_stem):
                    await asyncio.to_thread(cluster_index.save_cache, cache_stem)
            except Exception as cache_exc:
                logger.warning(
                    "Failed saving ClusterVectorIndex cache on cancel (%s): %s",
                    cache_stem,
                    cache_exc,
                )
        raise
    except Exception as exc:
        if caller_cluster_index is not None:
            caller_cluster_index.clear()
        emit(
            JobEvent(
                job_id="tick:news",
                kind="tick",
                name="News Pipeline Tick",
                status="error",
                detail=str(exc) or type(exc).__name__,
                elapsed_s=time.monotonic() - pass_t0,
            )
        )
        raise

    pass_elapsed = time.monotonic() - pass_t0
    emit(
        JobEvent(
            job_id="tick:news",
            kind="tick",
            name="News Pipeline Tick",
            status="done",
            current=stats["processed"],
            total=stats["processed"] + stats["filtered"] + stats["failed"],
            detail=f"ing={stats['ingested']} proc={stats['processed']} sum={stats['summarized']}",
            elapsed_s=pass_elapsed,
        )
    )
    emit(
        TickSummaryEvent(
            kind="news",
            stats=dict(stats),
            duration_s=pass_elapsed,
            daily_spend_usd=daily_spend,
            daily_budget_usd=settings.DAILY_LLM_BUDGET_USD,
        )
    )
    logger.info("Worker pass complete: %s", stats)
    return stats


def _emit_idle_countdown(scheduler: Any, fallback_minutes: int) -> None:
    """Emit StageEvent('idle', 'started') with real APScheduler remaining seconds."""
    detail = f"Every {fallback_minutes}m"
    news_rem_s: float | None = None
    alert_rem_s: float | None = None
    if hasattr(scheduler, "get_jobs"):
        try:
            jobs = scheduler.get_jobs() or []
            next_runs: list[datetime] = []
            for job in jobs:
                nrt = getattr(job, "next_run_time", None)
                if nrt is None:
                    continue
                next_runs.append(nrt)
                rem_s = max(0.0, (nrt - datetime.now(nrt.tzinfo or UTC)).total_seconds())
                job_id = str(getattr(job, "id", "") or "")
                if job_id == "news_pipeline_tick":
                    news_rem_s = rem_s
                elif job_id == "alert_pipeline_tick":
                    alert_rem_s = rem_s

            if news_rem_s is not None and alert_rem_s is not None:
                nm, ns = divmod(int(news_rem_s), 60)
                am, as_ = divmod(int(alert_rem_s), 60)
                detail = f"Next news in {nm:02d}:{ns:02d} · alerts in {am:02d}:{as_:02d}"
            elif news_rem_s is not None:
                nm, ns = divmod(int(news_rem_s), 60)
                detail = f"Next news in {nm:02d}:{ns:02d}"
            elif alert_rem_s is not None:
                am, as_ = divmod(int(alert_rem_s), 60)
                detail = f"Next alerts in {am:02d}:{as_:02d}"
            elif next_runs:
                earliest = min(next_runs)
                now_ref = datetime.now(earliest.tzinfo or UTC)
                rem_s_i = max(0, int((earliest - now_ref).total_seconds()))
                mins, secs = divmod(rem_s_i, 60)
                detail = f"Next tick in {mins:02d}:{secs:02d} (every {fallback_minutes}m)"
        except Exception:
            pass
    emit(
        StageEvent(
            "idle",
            "started",
            detail=detail,
            next_news_in_s=news_rem_s,
            next_alert_in_s=alert_rem_s,
        )
    )


async def run_daemon(
    interval_minutes: int = 30,
    *,
    alert_interval_minutes: int = 10,
    run_alerts: bool = True,
    alerts_only: bool = False,
    stop_event: asyncio.Event | None = None,
    trigger_event: asyncio.Event | None = None,
    shutdown_drain_timeout_s: float = 10.0,
) -> None:
    """Run continuous APScheduler worker loop with post-completion cooldowns."""
    scheduler = AsyncIOScheduler()
    shared_embedder: BgeM3Embedder | None = None
    shared_ner: LocationNerProtocol | None = None
    shared_gazetteer: GeoGazetteer | None = None
    shared_cluster_index = ClusterVectorIndex()
    daemon_state: dict[str, float] = {}
    active_sched_jobs: set[str] = set()
    active_stop = stop_event if stop_event is not None else asyncio.Event()

    async with AsyncExitStack() as lock_stack:
        if not alerts_only:
            await lock_stack.enter_async_context(
                WorkerAdvisoryLock(
                    "news",
                    engine=engine,
                    raise_on_busy=True,
                    on_lock_lost=active_stop.set,
                )
            )
            await _recover_orphaned_summaries_safe(require_real_session=False)
        if run_alerts or alerts_only:
            await lock_stack.enter_async_context(
                WorkerAdvisoryLock(
                    "alerts",
                    engine=engine,
                    raise_on_busy=True,
                    on_lock_lost=active_stop.set,
                )
            )

        return await _run_daemon_locked(
            interval_minutes=interval_minutes,
            alert_interval_minutes=alert_interval_minutes,
            run_alerts=run_alerts,
            alerts_only=alerts_only,
            active_stop=active_stop,
            stop_event=stop_event,
            trigger_event=trigger_event,
            shutdown_drain_timeout_s=shutdown_drain_timeout_s,
            scheduler=scheduler,
            shared_embedder=shared_embedder,
            shared_ner=shared_ner,
            shared_gazetteer=shared_gazetteer,
            shared_cluster_index=shared_cluster_index,
            daemon_state=daemon_state,
            active_sched_jobs=active_sched_jobs,
        )


async def _run_daemon_locked(
    *,
    interval_minutes: int,
    alert_interval_minutes: int,
    run_alerts: bool,
    alerts_only: bool,
    active_stop: asyncio.Event,
    stop_event: asyncio.Event | None,
    trigger_event: asyncio.Event | None,
    shutdown_drain_timeout_s: float,
    scheduler: AsyncIOScheduler,
    shared_embedder: BgeM3Embedder | None,
    shared_ner: LocationNerProtocol | None,
    shared_gazetteer: GeoGazetteer | None,
    shared_cluster_index: ClusterVectorIndex,
    daemon_state: dict[str, float],
    active_sched_jobs: set[str],
) -> None:
    """Run daemon body while Postgres advisory locks are held."""

    gaz_t0 = time.monotonic()
    emit(
        JobEvent(
            job_id="init:gazetteer",
            kind="model_load",
            name="GeoGazetteer.from_db",
            status="running",
        )
    )
    try:
        async with AsyncSessionLocal() as gaz_session:
            loaded_gaz = await GeoGazetteer.from_db(gaz_session)
        shared_gazetteer = (
            loaded_gaz if getattr(loaded_gaz, "districts", None) else None
        )
        emit(
            JobEvent(
                job_id="init:gazetteer",
                kind="model_load",
                name="GeoGazetteer.from_db",
                status="done",
                detail=f"{len(getattr(loaded_gaz, 'districts', ()) or ())} districts",
                elapsed_s=time.monotonic() - gaz_t0,
            )
        )
    except Exception as exc:
        emit(
            JobEvent(
                job_id="init:gazetteer",
                kind="model_load",
                name="GeoGazetteer.from_db",
                status="error",
                detail=str(exc) or type(exc).__name__,
                elapsed_s=time.monotonic() - gaz_t0,
            )
        )
        shared_gazetteer = None

    if not alerts_only:
        init_t0 = time.monotonic()
        emit(
            JobEvent(
                job_id="init:daemon_models",
                kind="model_load",
                name="Daemon Embedder/NER init",
                status="running",
            )
        )
        try:
            shared_embedder = BgeM3Embedder()
            shared_ner = (
                LazyTransformerLocationNer()
                if _ner_fallback_enabled()
                else NullLocationNer()
            )
        except Exception as exc:
            emit(
                JobEvent(
                    job_id="init:daemon_models",
                    kind="model_load",
                    name="Daemon Embedder/NER init",
                    status="error",
                    detail=str(exc) or type(exc).__name__,
                    elapsed_s=time.monotonic() - init_t0,
                )
            )
            raise
        emit(
            JobEvent(
                job_id="init:daemon_models",
                kind="model_load",
                name="Daemon Embedder/NER init",
                status="done",
                detail=getattr(shared_embedder, "active_backend", type(shared_embedder).__name__),
                elapsed_s=time.monotonic() - init_t0,
            )
        )

    def _reschedule_after_finish(target_job_id: str) -> None:
        if active_stop.is_set() or not hasattr(scheduler, "modify_job"):
            return
        job_interval = (
            alert_interval_minutes if target_job_id == "alert_pipeline_tick" else interval_minutes
        )
        try:
            scheduler.modify_job(
                target_job_id,
                next_run_time=datetime.now(UTC) + timedelta(minutes=job_interval),
            )
        except Exception:
            pass

    if hasattr(scheduler, "add_listener"):
        def _on_scheduler_event(event: Any) -> None:
            job_id = str(getattr(event, "job_id", "") or "unknown")
            sched_job_id = f"sched:{job_id}"
            code = getattr(event, "code", 0)
            if code == EVENT_JOB_SUBMITTED:
                active_sched_jobs.add(job_id)
                emit(
                    JobEvent(
                        job_id=sched_job_id,
                        kind="scheduler",
                        name=job_id,
                        status="running",
                        parent="scheduler",
                    )
                )
            elif code == EVENT_JOB_EXECUTED:
                active_sched_jobs.discard(job_id)
                _reschedule_after_finish(job_id)
                emit(
                    JobEvent(
                        job_id=sched_job_id,
                        kind="scheduler",
                        name=job_id,
                        status="done",
                        parent="scheduler",
                    )
                )
                if not active_sched_jobs and not active_stop.is_set():
                    _emit_idle_countdown(scheduler, interval_minutes)
            elif code == EVENT_JOB_ERROR:
                active_sched_jobs.discard(job_id)
                _reschedule_after_finish(job_id)
                exc = getattr(event, "exception", None)
                emit(
                    JobEvent(
                        job_id=sched_job_id,
                        kind="scheduler",
                        name=job_id,
                        status="error",
                        detail=str(exc) if exc is not None else "job error",
                        parent="scheduler",
                    )
                )
                if not active_sched_jobs and not active_stop.is_set():
                    _emit_idle_countdown(scheduler, interval_minutes)
            elif code == EVENT_JOB_MISSED:
                emit(
                    JobEvent(
                        job_id=sched_job_id,
                        kind="scheduler",
                        name=job_id,
                        status="skipped",
                        detail="missed",
                        parent="scheduler",
                    )
                )
            elif code == EVENT_JOB_MAX_INSTANCES:
                emit(
                    JobEvent(
                        job_id=sched_job_id,
                        kind="scheduler",
                        name=job_id,
                        status="skipped",
                        detail="max_instances=1",
                        parent="scheduler",
                    )
                )

        scheduler.add_listener(
            _on_scheduler_event,
            EVENT_JOB_SUBMITTED
            | EVENT_JOB_EXECUTED
            | EVENT_JOB_ERROR
            | EVENT_JOB_MISSED
            | EVENT_JOB_MAX_INSTANCES,
        )

    active_tasks: set[asyncio.Task[Any]] = set()
    force_stop = asyncio.Event()
    registered_signals: list[int] = []
    loop = asyncio.get_running_loop()

    def _cancel_active_tasks() -> None:
        for task in list(active_tasks):
            if not task.done():
                task.cancel()

    def _handle_shutdown_signal() -> None:
        if not active_stop.is_set():
            logger.info("Shutdown requested; cancelling active tasks and draining cleanly...")
            active_stop.set()
            _cancel_active_tasks()
        else:
            logger.warning("Second shutdown signal received; forcing immediate exit.")
            force_stop.set()
            _cancel_active_tasks()

    async def _run_cancellable_pass(coro: Any) -> bool:
        if active_stop.is_set():
            if hasattr(coro, "close"):
                coro.close()
            return False
        task: asyncio.Task[Any] = asyncio.create_task(coro)
        active_tasks.add(task)
        task.add_done_callback(active_tasks.discard)
        stop_waiter = asyncio.create_task(active_stop.wait())
        try:
            done, _ = await asyncio.wait(
                (task, stop_waiter),
                return_when=asyncio.FIRST_COMPLETED,
            )
            if task in done:
                task.result()
                return True
            if not task.done():
                task.cancel()
            return False
        except asyncio.CancelledError:
            if not task.done():
                task.cancel()
            return False
        finally:
            stop_waiter.cancel()
            await asyncio.gather(stop_waiter, return_exceptions=True)

    async def _scheduled_news_tick(**kwargs: Any) -> None:
        if active_stop.is_set():
            return
        curr = asyncio.current_task()
        if curr is not None:
            active_tasks.add(curr)
        try:
            await run_pipeline_once(**kwargs)
        finally:
            if curr is not None:
                active_tasks.discard(curr)

    async def _scheduled_alert_tick(**kwargs: Any) -> None:
        if active_stop.is_set():
            return
        curr = asyncio.current_task()
        if curr is not None:
            active_tasks.add(curr)
        try:
            await run_alert_pipeline_once(**kwargs)
        finally:
            if curr is not None:
                active_tasks.discard(curr)

    if stop_event is None:
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _handle_shutdown_signal)
                registered_signals.append(sig)
            except NotImplementedError:
                pass

    scheduler_started = False
    try:
        # Run immediate initial pass(es) BEFORE registering interval jobs so next_run_time
        # begins cooldown after boot finishes rather than anchoring to pre-boot startup time.
        if (run_alerts or alerts_only) and not active_stop.is_set():
            try:
                await _run_cancellable_pass(
                    run_alert_pipeline_once(
                        force_all=False,
                        gazetteer=shared_gazetteer,
                        advisory_lock_held=True,
                    )
                )
            except Exception:
                logger.exception("Initial boot alert pipeline pass failed; continuing startup.")
        if not alerts_only and not active_stop.is_set():
            try:
                await _run_cancellable_pass(
                    run_pipeline_once(
                        force_all=False,
                        max_articles_per_outlet=10,
                        embedder=shared_embedder,
                        ner=shared_ner,
                        gazetteer=shared_gazetteer,
                        cluster_index=shared_cluster_index,
                        run_alerts=False,
                        stagger_polls=True,
                        daemon_state=daemon_state,
                        advisory_lock_held=True,
                        stop_event=active_stop,
                    )
                )
            except Exception:
                logger.exception("Initial boot news pipeline pass failed; continuing startup.")

        if not alerts_only:
            scheduler.add_job(
                _scheduled_news_tick,
                "interval",
                minutes=interval_minutes,
                id="news_pipeline_tick",
                max_instances=1,
                coalesce=True,
                misfire_grace_time=60,
                kwargs={
                    "force_all": False,
                    "max_articles_per_outlet": 10,
                    "embedder": shared_embedder,
                    "ner": shared_ner,
                    "gazetteer": shared_gazetteer,
                    "cluster_index": shared_cluster_index,
                    "run_alerts": False,
                    "stagger_polls": True,
                    "daemon_state": daemon_state,
                    "advisory_lock_held": True,
                    "stop_event": active_stop,
                },
            )

        if run_alerts or alerts_only:
            scheduler.add_job(
                _scheduled_alert_tick,
                "interval",
                minutes=alert_interval_minutes,
                id="alert_pipeline_tick",
                max_instances=1,
                coalesce=True,
                misfire_grace_time=60,
                kwargs={
                    "force_all": False,
                    "gazetteer": shared_gazetteer,
                    "advisory_lock_held": True,
                },
            )

        if not active_stop.is_set():
            scheduler.start()
            scheduler_started = True
            logger.info(
                "Worker scheduler started (news=%dm cooldown, alerts=%dm cooldown, "
                "run_alerts=%s, alerts_only=%s).",
                interval_minutes,
                alert_interval_minutes,
                run_alerts,
                alerts_only,
            )

        while not active_stop.is_set():
            _emit_idle_countdown(scheduler, interval_minutes)
            if trigger_event is None:
                await active_stop.wait()
                break

            stop_waiter = asyncio.create_task(active_stop.wait())
            trig_waiter = asyncio.create_task(trigger_event.wait())
            done, pending_waiters = await asyncio.wait(
                (stop_waiter, trig_waiter),
                return_when=asyncio.FIRST_COMPLETED,
            )
            for p in pending_waiters:
                p.cancel()
            await asyncio.gather(*pending_waiters, return_exceptions=True)
            if active_stop.is_set():
                break
            if trig_waiter in done:
                trigger_event.clear()
                if run_alerts or alerts_only:
                    alert_was_locked = _get_alert_pipeline_lock().locked()
                    try:
                        completed = await _run_cancellable_pass(
                            run_alert_pipeline_once(
                                force_all=False,
                                gazetteer=shared_gazetteer,
                                advisory_lock_held=True,
                            )
                        )
                    except Exception:
                        logger.exception("Manual alert pipeline trigger failed.")
                    else:
                        if completed and scheduler_started and not alert_was_locked:
                            _reschedule_after_finish("alert_pipeline_tick")
                if not alerts_only and not active_stop.is_set():
                    news_was_locked = _get_news_pipeline_lock().locked()
                    try:
                        completed = await _run_cancellable_pass(
                            run_pipeline_once(
                                force_all=False,
                                max_articles_per_outlet=10,
                                embedder=shared_embedder,
                                ner=shared_ner,
                                gazetteer=shared_gazetteer,
                                cluster_index=shared_cluster_index,
                                run_alerts=False,
                                stagger_polls=True,
                                daemon_state=daemon_state,
                                advisory_lock_held=True,
                                stop_event=active_stop,
                            )
                        )
                    except Exception:
                        logger.exception("Manual news pipeline trigger failed.")
                    else:
                        if completed and scheduler_started and not news_was_locked:
                            _reschedule_after_finish("news_pipeline_tick")
    finally:
        if scheduler_started and hasattr(scheduler, "pause"):
            try:
                scheduler.pause()
            except Exception:
                pass
        pending_tasks = [t for t in active_tasks if not t.done()]
        for t in pending_tasks:
            t.cancel()
        if pending_tasks:
            drain_task = asyncio.create_task(
                asyncio.wait(pending_tasks, timeout=max(0.0, shutdown_drain_timeout_s))
            )
            force_waiter = asyncio.create_task(force_stop.wait())
            try:
                done_set, _ = await asyncio.wait(
                    (drain_task, force_waiter),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if drain_task not in done_set:
                    logger.warning(
                        "Force stop triggered; aborting drain with %d task(s) still running.",
                        sum(1 for t in pending_tasks if not t.done()),
                    )
            finally:
                if not drain_task.done():
                    drain_task.cancel()
                force_waiter.cancel()
                await asyncio.gather(drain_task, force_waiter, return_exceptions=True)
        if scheduler_started:
            scheduler.shutdown(wait=False)
        for sig in registered_signals:
            try:
                loop.remove_signal_handler(sig)
            except (NotImplementedError, RuntimeError):
                pass


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Aparajeyo News Intelligence ingestion & NLP worker"
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single full pipeline pass across due/all outlets and exit.",
    )
    alert_group = parser.add_mutually_exclusive_group()
    alert_group.add_argument(
        "--alerts-only",
        action="store_true",
        help="Poll only official alert sources (skip news outlet ingestion & NLP).",
    )
    alert_group.add_argument(
        "--skip-alerts",
        action="store_true",
        help="Skip official alert-source polling during this run.",
    )
    tui_group = parser.add_mutually_exclusive_group()
    tui_group.add_argument(
        "--tui",
        dest="tui",
        action="store_true",
        default=None,
        help="Force interactive Textual TUI dashboard.",
    )
    tui_group.add_argument(
        "--no-tui",
        dest="tui",
        action="store_false",
        help="Disable interactive TUI and use structured console logging.",
    )
    parser.add_argument(
        "--hold",
        action="store_true",
        help="Keep interactive TUI open after --once completes until q is pressed.",
    )
    parser.add_argument(
        "--log-file",
        type=str,
        default="logs/worker.log",
        help="Path for rotating worker log file (set '' or 'none' to disable).",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Include INFO logs from noisy HTTP/NLP libraries in worker logs.",
    )
    parser.add_argument(
        "--interval-minutes",
        type=int,
        default=30,
        help="News daemon post-completion cooldown in minutes (default: 30).",
    )
    parser.add_argument(
        "--alert-interval-minutes",
        type=int,
        default=10,
        help="Alert daemon post-completion cooldown in minutes (default: 10).",
    )
    parser.add_argument(
        "--max-articles",
        type=int,
        default=10,
        help="Maximum articles to fetch per outlet per pass (default: 10).",
    )
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Optional Asia/Dhaka BST date (YYYY-MM-DD) to scrape across all outlets.",
    )
    parser.add_argument(
        "--llm-profile",
        choices=("free", "paid", "proxy"),
        default=None,
        help="Override LLM_PROFILE ('free', 'paid', or 'proxy') for this worker run.",
    )
    return parser.parse_args(argv)


async def _async_main(
    args: argparse.Namespace,
    *,
    stop_event: asyncio.Event | None = None,
    trigger_event: asyncio.Event | None = None,
) -> None:
    target_date = date.fromisoformat(args.date) if args.date else None
    run_alerts = not args.skip_alerts
    try:
        if args.once:
            await run_pipeline_once(
                force_all=True,
                max_articles_per_outlet=args.max_articles,
                target_date=target_date,
                run_alerts=run_alerts,
                alerts_only=args.alerts_only,
            )
        else:
            await run_daemon(
                interval_minutes=args.interval_minutes,
                alert_interval_minutes=args.alert_interval_minutes,
                run_alerts=run_alerts,
                alerts_only=args.alerts_only,
                stop_event=stop_event,
                trigger_event=trigger_event,
            )
    finally:
        await engine.dispose()


def _resolve_log_path(raw: str | None) -> Path | None:
    cleaned = (raw or "").strip()
    if not cleaned or cleaned.lower() == "none":
        return None
    return Path(cleaned)


def main(argv: list[str] | None = None) -> None:
    """CLI entrypoint for `python -m app.worker`."""
    args = _parse_args(argv)
    if args.llm_profile is not None:
        settings.LLM_PROFILE = args.llm_profile
    use_tui = (
        args.tui
        if args.tui is not None
        else (sys.stdout.isatty() and sys.stdin.isatty())
    )
    log_path = _resolve_log_path(args.log_file)
    mode_label = (
        "alerts-only"
        if args.alerts_only
        else ("once" if args.once else "daemon")
    )

    if use_tui:
        from app.worker_tui import WorkerTuiApp, _mask_db_target, render_final_summary

        configure_worker_logging(
            tui_mode=True,
            log_file=log_path,
            verbose=args.verbose,
        )
        app = WorkerTuiApp(
            worker_coro_factory=lambda stop_ev, trig_ev: _async_main(
                args,
                stop_event=stop_ev,
                trigger_event=trig_ev,
            ),
            mode_label=mode_label,
            db_target=_mask_db_target(settings.DATABASE_URL),
            embedder_label="none" if args.alerts_only else settings.EMBEDDER_BACKEND,
            daily_budget_usd=settings.DAILY_LLM_BUDGET_USD,
            log_file=log_path,
            auto_exit_on_complete=bool(args.once and not args.hold),
            interval_minutes=None if args.once else args.interval_minutes,
            alert_interval_minutes=None if args.once else args.alert_interval_minutes,
            llm_profile=settings.LLM_PROFILE,
            verbose=args.verbose,
        )
        summary = app.run()
        if summary is not None:
            render_final_summary(summary)
        return

    collector: SummaryCollector | None = None
    if args.once:
        collector = SummaryCollector(
            mode=mode_label,
            daily_budget_usd=settings.DAILY_LLM_BUDGET_USD,
            log_file=log_path,
            llm_profile=settings.LLM_PROFILE,
        )
        subscribe(collector.on_event)

    configure_worker_logging(
        tui_mode=False,
        log_file=log_path,
        verbose=args.verbose,
    )
    try:
        asyncio.run(_async_main(args))
    except WorkerLockBusyError as exc:
        logger.error("%s", exc)
        raise SystemExit(2) from exc
    finally:
        if collector is not None:
            unsubscribe(collector.on_event)

    if collector is not None:
        from app.worker_tui import render_final_summary

        render_final_summary(collector.build_summary())


if __name__ == "__main__":
    main()
