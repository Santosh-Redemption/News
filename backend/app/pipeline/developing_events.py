"""Multi-day Developing Events grouping, two-tier promotion, scoring, and synthesis."""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import instructor
import litellm
import numpy as np
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer

from app.config import settings
from app.db.models import (
    DevelopingEvent,
    District,
    NewsArticle,
    NewsCluster,
    NewsClusterVector,
    Outlet,
)
from app.db.repositories import (
    get_auto_live_event_ids,
    get_developing_event_policy,
    get_today_llm_spend_usd,
    insert_outbox_event,
    list_clusters_articles_bulk,
    record_llm_usage,
)
from app.pipeline.alerts.news_extractor import (
    _SEVERE_INCIDENT_RE,
    classify_news_incident_alert,
    retire_incident_alerts_for_refs,
)
from app.pipeline.dedup_cluster import cosine_similarity, update_centroid
from app.pipeline.llm_profiles import LlmProfile, get_llm_profile, get_model_spec
from app.pipeline.llm_utils import (
    ClassifiedLlmError,
    _maybe_savepoint,
    acquire_model_slot,
    build_instructor_client,
    build_llm_request_kwargs,
    estimate_messages_tokens,
    get_model_daily_exhausted_until,
    persist_model_exhausted_safe,
    persist_model_usage_safe,
    reconcile_model_slot,
    record_model_error,
    record_model_success,
    resolve_instructor_mode,
    select_or_wait_candidates_for_task,
    should_bisect_batch_error,
)
from app.pipeline.normalize import normalize_bangla
from app.pipeline.pair_verifier import PairContext, RuleBasedPairVerifier, extract_entity_tokens
from app.pipeline.summarizer import (
    _BRACKET_TAG_RE,
    _SENTENCE_SPLIT_RE,
    LlmUsageRecord,
    _append_citation,
    extract_bracket_citations,
    normalize_citation_brackets,
)
from app.worker_telemetry import LlmCallEvent, StageEvent, emit

logger = logging.getLogger(__name__)
litellm.drop_params = True

BST = ZoneInfo("Asia/Dhaka")
DHAKA_DISTRICT_ID = "BD3026"

_BASE_SPOTLIGHT_WEIGHTS: dict[tuple[str, str], float] = {
    ("developing", "crisis"): 1000.0,
    ("developing", "trending"): 500.0,
    ("monitoring", "crisis"): 420.0,
    ("monitoring", "trending"): 150.0,
}

_EXCLUDED_TRENDING_SUBCATEGORIES = frozenset({"sports", "entertainment"})
_FALLBACK_INPUT_PRICE_PER_1M = 0.15
_FALLBACK_OUTPUT_PRICE_PER_1M = 0.60

CENTROID_OVERLAP_MIN_COSINE = 0.72
CENTROID_NATIONAL_MIN_COSINE = 0.76
_MEDOID_MIN_COSINE = 0.70
_DECAY_TAU_DAYS = 14.0
_DECAY_GRACE_DAYS = 2.0
_ANCHOR_RELAX_COSINE = 0.84
_BORDERLINE_MAX_COSINE = 0.82
_STEP_A2_PAIR_VERIFIER = RuleBasedPairVerifier()


class _LlmEventClaim(BaseModel):
    claim_en: str
    claim_bn: str
    outlet_ids: list[str] = Field(default_factory=list)


class _LlmEventSynthesis(BaseModel):
    title_en: str
    title_bn: str
    situation_summary_en: str
    situation_summary_bn: str
    claims: list[_LlmEventClaim] = Field(default_factory=list)

    @model_validator(mode="before")
    @classmethod
    def _unwrap_single_item_list(cls, value: Any) -> Any:
        """Unwrap a 1-element JSON array of an object (e.g. from Gemini Flash-Lite)."""
        if isinstance(value, list) and len(value) == 1 and isinstance(value[0], dict):
            return value[0]
        return value


class _LlmBatchEventSynthesisItem(_LlmEventSynthesis):
    event_id: str


class _LlmEventSynthesisBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[_LlmBatchEventSynthesisItem] = Field(min_length=1)

    @model_validator(mode="before")
    @classmethod
    def _coerce_bare_list(cls, value: Any) -> Any:
        """Accept a bare JSON array by wrapping it into {'items': value}."""
        if isinstance(value, list):
            return {"items": value}
        return value


_DEFERRED_CLUSTER_COLS = (
    defer(NewsCluster.title_centroid_embedding),
    defer(NewsCluster.centroid_embedding),
    defer(NewsCluster.geom),
)
_SPOTLIGHT_WRITE_MIN_DELTA = Decimal("0.50")


def _set_if_changed(obj: Any, attr: str, value: Any) -> None:
    if getattr(obj, attr) != value:
        setattr(obj, attr, value)


def _set_dt_if_changed(obj: Any, attr: str, value: datetime | None) -> None:
    current = getattr(obj, attr)
    if current is None and value is None:
        return
    if current is None or value is None or _ensure_utc(current) != _ensure_utc(value):
        setattr(obj, attr, value)


def _set_decimal_if_changed(obj: Any, attr: str, value: Decimal) -> None:
    current = getattr(obj, attr)
    if current is None or Decimal(str(current)) != value:
        setattr(obj, attr, value)


@dataclass(frozen=True, slots=True)
class EventTimelineStepSnapshot:
    """Detached timeline step snapshot safe for concurrent LLM dossier batching."""

    day_no: int
    date_iso: str
    loc_name: str
    headline_en: str
    headline_bn: str
    summary_en: str
    summary_bn: str


@dataclass(slots=True)
class EventDossierInput:
    """Detached input payload for one developing event's dossier synthesis."""

    event_id: UUID
    sensitivity_tier: str
    primary_category: str
    steps: list[EventTimelineStepSnapshot]
    sources: list[dict[str, Any]]
    latest_headline_en: str
    latest_headline_bn: str


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _to_bst(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=BST)
    return dt.astimezone(BST)


def _to_bst_iso(dt: datetime) -> str:
    return _to_bst(dt).isoformat(timespec="seconds")


def _to_epoch(dt: datetime) -> int:
    return int(_ensure_utc(dt).timestamp())


def _cluster_sort_key(cluster: NewsCluster) -> tuple[datetime, datetime, str]:
    created = getattr(cluster, "created_at", None) or cluster.published_time
    return (_ensure_utc(cluster.event_time), _ensure_utc(created), str(cluster.id))


def _first_sentence(text: str, fallback: str) -> str:
    cleaned = (text or "").strip()
    if not cleaned:
        return fallback.strip()
    parts = _SENTENCE_SPLIT_RE.split(cleaned)
    first = parts[0].strip() if parts else cleaned
    if len(first) > 320:
        first = first[:317].rstrip() + "..."
    return first or fallback.strip()


def compute_event_spotlight_score(
    *,
    status: str,
    sensitivity_tier: str,
    unique_original_sources_count: int,
    scopes_present: int,
    distinct_bst_days: int,
    max_corroboration_index: float,
    quiet_hours: float,
) -> float:
    """Compute deterministic spotlight ranking score without outlet prestige bias."""
    base = _BASE_SPOTLIGHT_WEIGHTS.get((status, sensitivity_tier), 0.0)
    if base <= 0.0:
        return 0.0
    score = (
        base
        + min(max(0, unique_original_sources_count), 40) * 3.5
        + min(max(0, scopes_present), 3) * 20.0
        + min(max(0, distinct_bst_days), 10) * 12.0
        + float(max_corroboration_index) * 0.5
        - max(0.0, float(quiet_hours) - 12.0) * 1.5
    )
    return round(max(0.0, score), 2)


def _is_severe_weather_cluster(cluster: NewsCluster) -> bool:
    if cluster.category != "weather_disaster":
        return False
    combined = normalize_bangla(
        f"{cluster.headline_en or ''}\n{cluster.headline_bn or ''}\n"
        f"{(cluster.summary_en or '')[:280]}\n{(cluster.summary_bn or '')[:280]}"
    )
    return bool(_SEVERE_INCIDENT_RE.search(combined))


def _matches_severe_incident_re(cluster: NewsCluster) -> bool:
    combined = normalize_bangla(
        f"{cluster.headline_en or ''}\n{cluster.headline_bn or ''}\n"
        f"{(cluster.summary_en or '')[:280]}\n{(cluster.summary_bn or '')[:280]}"
    )
    return bool(_SEVERE_INCIDENT_RE.search(combined))


def _component_can_possibly_promote(component: Sequence[NewsCluster]) -> bool:
    """Fast pure-Python pre-gate rejecting singletons that cannot pass promotion gates."""
    eligible = [
        c
        for c in component
        if getattr(c, "content_type", "news") == "news"
        and not getattr(c, "is_seeded_mock", False)
    ]
    if not eligible:
        return False
    if len(eligible) >= 2:
        return True
    c = eligible[0]
    if float(c.corroboration_index) < 70.0:
        return False
    classified = classify_news_incident_alert(
        c.headline_en,
        c.headline_bn,
        c.summary_en,
        c.summary_bn,
        category=c.category,
        is_travel_alert=bool(c.is_travel_alert),
        corroboration_index=float(c.corroboration_index),
        district_id=c.district_id,
        location_precision=c.location_precision,
    )
    return bool(
        (classified is not None and classified[1] == "severe")
        or _is_severe_weather_cluster(c)
    )


def classify_event_cluster_eligibility(
    clusters: Sequence[NewsCluster],
    *,
    unique_original_sources_count: int | None = None,
) -> tuple[Literal["crisis", "trending"], str | None] | None:
    """Evaluate a connected cluster component against Hybrid Two-Tier promotion gates."""
    eligible = [
        c
        for c in clusters
        if getattr(c, "content_type", "news") == "news" and not getattr(c, "is_seeded_mock", False)
    ]
    if not eligible:
        return None

    ordered = sorted(eligible, key=_cluster_sort_key)

    # 1. Crisis gate
    classifications: list[tuple[NewsCluster, tuple[str, str, str, str] | None]] = []
    best_alert_category: str | None = None
    has_multi_crisis_signal = False

    for c in ordered:
        corr = float(c.corroboration_index)
        c_orig = int((c.coverage_breakdown or {}).get("unique_original_count", 0) or 0)
        classified = classify_news_incident_alert(
            c.headline_en,
            c.headline_bn,
            c.summary_en,
            c.summary_bn,
            category=c.category,
            is_travel_alert=bool(c.is_travel_alert),
            corroboration_index=corr,
            district_id=c.district_id,
            location_precision=c.location_precision,
        )
        classifications.append((c, classified))
        if classified is not None:
            alert_cat, severity, _, _ = classified
            if (
                alert_cat in ("unrest", "law_enforcement")
                or (alert_cat == "transport" and severity == "severe")
            ) and (corr >= 50.0 or c_orig >= 2):
                has_multi_crisis_signal = True
                best_alert_category = alert_cat
        if (c.category == "weather_disaster" and corr >= 50.0) or (
            _matches_severe_incident_re(c) and corr >= 50.0
        ):
            has_multi_crisis_signal = True

    if len(ordered) >= 2 and has_multi_crisis_signal:
        return ("crisis", best_alert_category)

    if len(ordered) == 1:
        c = ordered[0]
        classified = classifications[0][1]
        cb = c.coverage_breakdown or {}
        single_orig = (
            unique_original_sources_count
            if unique_original_sources_count is not None
            else int(cb.get("unique_original_count", 0) or 0)
        )
        corr = float(c.corroboration_index)
        is_single_severe = (classified is not None and classified[1] == "severe") or (
            _is_severe_weather_cluster(c)
        )
        if is_single_severe and single_orig >= 4 and corr >= 70.0:
            return ("crisis", classified[0] if classified is not None else None)

    # 2. Trending gate
    if any(
        (getattr(c, "subcategory", None) or "").strip().lower() in _EXCLUDED_TRENDING_SUBCATEGORIES
        for c in ordered
    ):
        return None

    distinct_days = len({_to_bst(c.event_time).date() for c in ordered})
    max_corr = max(float(c.corroboration_index) for c in ordered)
    total_orig = (
        unique_original_sources_count
        if unique_original_sources_count is not None
        else sum(
            int((c.coverage_breakdown or {}).get("unique_original_count", 0) or 0)
            for c in ordered
        )
    )

    if (
        len(ordered) >= 3
        and distinct_days >= 2
        and total_orig >= 8
        and max_corr >= 75.0
    ):
        return ("trending", None)

    return None


def _ensure_citation_if_missing(
    sentence: str,
    cluster_id: UUID,
    outlet_names_by_cluster: dict[UUID, list[str]],
) -> str:
    if extract_bracket_citations(sentence):
        return sentence
    names = outlet_names_by_cluster.get(cluster_id) or []
    if names:
        return _append_citation(sentence, names[0])
    return sentence


def synthesize_event_dossier_fallback(
    event_clusters: Sequence[NewsCluster],
    *,
    outlet_names_by_cluster: dict[UUID, list[str]],
) -> tuple[str, str, str, str, list[dict[str, Any]]]:
    """Deterministic extractive fallback for event title, Situation So Far, and claims."""
    ordered = sorted(event_clusters, key=_cluster_sort_key)
    if not ordered:
        return ("", "", "", "", [])

    root = ordered[0]
    latest = ordered[-1]

    title_en = (latest.headline_en or root.headline_en).strip()
    title_bn = (latest.headline_bn or root.headline_bn).strip()

    root_en = _ensure_citation_if_missing(
        _first_sentence(root.summary_en, root.headline_en),
        root.id,
        outlet_names_by_cluster,
    )
    root_bn = _ensure_citation_if_missing(
        _first_sentence(root.summary_bn, root.headline_bn),
        root.id,
        outlet_names_by_cluster,
    )

    if len(ordered) >= 2:
        latest_en = _ensure_citation_if_missing(
            _first_sentence(latest.summary_en, latest.headline_en),
            latest.id,
            outlet_names_by_cluster,
        )
        latest_bn = _ensure_citation_if_missing(
            _first_sentence(latest.summary_bn, latest.headline_bn),
            latest.id,
            outlet_names_by_cluster,
        )
        situation_en = f"{root_en} {latest_en}" if latest_en != root_en else root_en
        situation_bn = f"{root_bn} {latest_bn}" if latest_bn != root_bn else root_bn
    else:
        situation_en = root_en
        situation_bn = root_bn

    claims: list[dict[str, Any]] = []
    seen_claims: set[tuple[str, str]] = set()
    source_clusters = [root] if root.id == latest.id else [root, latest]
    for cluster in source_clusters:
        for item in cluster.fact_attributions or []:
            claim_en = str(item.get("claim_en", "")).strip()
            claim_bn = str(item.get("claim_bn", "")).strip()
            if not claim_en or not claim_bn:
                continue
            key = (claim_en, claim_bn)
            if key in seen_claims:
                continue
            seen_claims.add(key)
            claims.append(
                {
                    "claim_en": claim_en,
                    "claim_bn": claim_bn,
                    "outlet_ids": list(item.get("outlet_ids", [])),
                }
            )
            if len(claims) >= 5:
                break
        if len(claims) >= 5:
            break

    return (title_en, title_bn, situation_en, situation_bn, claims)


def _build_event_dossier_snapshots(
    ordered: Sequence[NewsCluster],
    district_names: dict[str, str],
) -> list[EventTimelineStepSnapshot]:
    if not ordered:
        return []
    if len(ordered) <= 12:
        window = list(ordered)
    else:
        middle_indices = sorted(
            range(1, len(ordered) - 6),
            key=lambda i: (float(ordered[i].corroboration_index), i),
            reverse=True,
        )[:5]
        chosen_indices = sorted({0, *middle_indices, *range(len(ordered) - 6, len(ordered))})
        window = [ordered[i] for i in chosen_indices]

    root_date = _to_bst(ordered[0].event_time).date()
    steps: list[EventTimelineStepSnapshot] = []
    for c in window:
        bst_dt = _to_bst(c.event_time)
        day_no = (bst_dt.date() - root_date).days + 1
        loc = district_names.get(c.district_id, "National") if c.district_id else "National"
        steps.append(
            EventTimelineStepSnapshot(
                day_no=day_no,
                date_iso=bst_dt.date().isoformat(),
                loc_name=loc,
                headline_en=c.headline_en,
                headline_bn=c.headline_bn,
                summary_en=(c.summary_en or "")[:450],
                summary_bn=(c.summary_bn or "")[:450],
            )
        )
    return steps


def _format_event_timeline_lines(steps: Sequence[EventTimelineStepSnapshot]) -> str:
    lines: list[str] = []
    for idx, step in enumerate(steps, start=1):
        lines.append(
            f"Step {idx} (Day {step.day_no}, {step.date_iso}, {step.loc_name}):\n"
            f"  headline_en: {step.headline_en}\n"
            f"  headline_bn: {step.headline_bn}\n"
            f"  summary_en: {step.summary_en}\n"
            f"  summary_bn: {step.summary_bn}"
        )
    return "\n".join(lines)


def _format_bilingual_outlets(sources: Sequence[dict[str, Any]]) -> str:
    labels: list[str] = []
    seen: set[str] = set()
    for s in sources:
        en = str(s.get("outlet_name_en") or "").strip()
        bn = str(s.get("outlet_name_bn") or "").strip()
        if not en and not bn:
            continue
        label = f"{en} ({bn})" if en and bn and bn != en else (en or bn)
        if label not in seen:
            seen.add(label)
            labels.append(label)
    return ", ".join(sorted(labels)) if labels else "Verified Outlets"


def _build_single_event_prompt(dossier_input: EventDossierInput) -> str:
    valid_outlet_ids = {
        str(s["outlet_id"]) for s in dossier_input.sources if s.get("outlet_id")
    }
    outlet_names_text = _format_bilingual_outlets(dossier_input.sources)
    timeline_text = _format_event_timeline_lines(dossier_input.steps)
    return (
        "Synthesize an overarching bilingual (English & Bangla) Situation So Far dossier "
        f"for a multi-day Bangladesh developing event (tier={dossier_input.sensitivity_tier}, "
        f"category={dossier_input.primary_category}).\n"
        "Rules:\n"
        "1. title_en and title_bn must be concise overarching event headlines.\n"
        "2. situation_summary_en and situation_summary_bn must be 2-4 factual sentences "
        "tracing Day 1 through the latest development.\n"
        "3. Cite EVERY factual sentence using inline [Outlet] tags matching the verified "
        f"outlets ({outlet_names_text}); cite English outlet_name_en in situation_summary_en "
        "and Bangla outlet_name_bn in situation_summary_bn; separate multiple outlets as [A] [B].\n"
        "4. Never fabricate facts, dates, casualties, or coordinates outside the steps below.\n"
        f"5. Return 3-5 top claims citing valid outlet_ids "
        f"({', '.join(sorted(valid_outlet_ids))}).\n\n"
        "Chronological developments:\n" + timeline_text
    )


def _build_batch_event_prompt(entries: Sequence[tuple[str, EventDossierInput]]) -> str:
    sections: list[str] = []
    for short_id, item in entries:
        valid_outlet_ids = {str(s["outlet_id"]) for s in item.sources if s.get("outlet_id")}
        outlet_names_text = _format_bilingual_outlets(item.sources)
        timeline_text = _format_event_timeline_lines(item.steps)
        sections.append(
            f"=== EVENT event_id={short_id} (tier={item.sensitivity_tier}, "
            f"category={item.primary_category}) ===\n"
            f"Verified outlets: {outlet_names_text}\n"
            f"Valid outlet_ids: {', '.join(sorted(valid_outlet_ids))}\n"
            f"Chronological developments:\n{timeline_text}"
        )
    return (
        "Synthesize overarching bilingual (English & Bangla) Situation So Far dossiers "
        "for EACH developing event below.\n"
        "Rules:\n"
        "1. Return one entry in `items` for EVERY event_id listed below, copying "
        "`event_id` verbatim (e.g. 'e_a1b2c3d4'). Never mix facts, outlets, or "
        "claims across events.\n"
        "2. For each event, title_en and title_bn must be concise overarching event headlines, "
        "and situation_summary_en / situation_summary_bn must be 2-4 factual sentences tracing "
        "Day 1 through the latest development.\n"
        "3. Cite EVERY factual sentence using inline [Outlet] tags matching ONLY that event's "
        "verified outlets (English outlet_name_en in situation_summary_en, Bangla outlet_name_bn "
        "in situation_summary_bn); separate multiple outlets as [A] [B].\n"
        "4. Never fabricate facts, dates, casualties, or coordinates outside that event's steps.\n"
        "5. Return 3-5 top claims per event citing ONLY that event's valid outlet_ids.\n\n"
        + "\n\n".join(sections)
    )


def _parse_event_synthesis_output(
    parsed: _LlmEventSynthesis,
    dossier_input: EventDossierInput,
) -> tuple[str, str, str, str, list[dict[str, Any]]]:
    sources = dossier_input.sources
    valid_outlet_ids = {str(s["outlet_id"]) for s in sources if s.get("outlet_id")}

    title_en = parsed.title_en.strip() or dossier_input.latest_headline_en
    title_bn = parsed.title_bn.strip() or dossier_input.latest_headline_bn
    if sources:
        summary_en = normalize_citation_brackets(
            parsed.situation_summary_en,
            sources=sources,
            target_lang="en",
        )
        summary_bn = normalize_citation_brackets(
            parsed.situation_summary_bn,
            sources=sources,
            target_lang="bn",
        )
    else:
        summary_en = normalize_citation_brackets(parsed.situation_summary_en, None)
        summary_bn = normalize_citation_brackets(parsed.situation_summary_bn, None)
    if not extract_bracket_citations(summary_en) and sources:
        summary_en = _append_citation(summary_en or title_en, str(sources[0]["outlet_name_en"]))
    if not extract_bracket_citations(summary_bn) and sources:
        summary_bn = _append_citation(summary_bn or title_bn, str(sources[0]["outlet_name_bn"]))

    fallback_oid = [str(sources[0]["outlet_id"])] if sources else []
    claims: list[dict[str, Any]] = []
    for claim in parsed.claims[:5]:
        c_en = claim.claim_en.strip()
        c_bn = claim.claim_bn.strip()
        if not c_en or not c_bn:
            continue
        kept_oids = [oid for oid in dict.fromkeys(claim.outlet_ids) if oid in valid_outlet_ids]
        claims.append(
            {
                "claim_en": c_en,
                "claim_bn": c_bn,
                "outlet_ids": kept_oids or list(fallback_oid),
            }
        )
    return (title_en, title_bn, summary_en, summary_bn, claims)


def _estimate_event_dossier_chars(item: EventDossierInput) -> int:
    total = 400
    for step in item.steps:
        total += (
            120
            + len(step.headline_en)
            + len(step.headline_bn)
            + len(step.summary_en)
            + len(step.summary_bn)
        )
    return total


def slice_event_dossier_batches(
    items: Sequence[EventDossierInput],
    *,
    max_items: int,
    max_chars: int,
) -> list[list[EventDossierInput]]:
    """Greedily pack ``EventDossierInput`` items into batches bounded by item and char caps."""
    if not items:
        return []
    cap_items = max(1, int(max_items))
    cap_chars = max(0, int(max_chars))
    batches: list[list[EventDossierInput]] = []
    current: list[EventDossierInput] = []
    current_chars = 0

    for item in items:
        item_chars = _estimate_event_dossier_chars(item)
        if current and (
            len(current) >= cap_items
            or (cap_chars > 0 and current_chars + item_chars > cap_chars)
        ):
            batches.append(current)
            current = [item]
            current_chars = item_chars
        else:
            current.append(item)
            current_chars += item_chars

    if current:
        batches.append(current)
    return batches


def _batch_event_key(event_id: UUID) -> str:
    return f"e_{event_id.hex[:8]}"


async def synthesize_event_dossier_batch_llm(
    items: Sequence[EventDossierInput],
    *,
    profile: LlmProfile | None = None,
    api_key: str | None = None,
    cooldown_wait_cap_s: float | None = None,
    _allow_missing_retry: bool = True,
    _allow_step_trim: bool = True,
) -> tuple[
    dict[UUID, tuple[str, str, str, str, list[dict[str, Any]]]],
    list[LlmUsageRecord],
    list[tuple[str, datetime]],
]:
    """Synthesize 1..N event dossiers in one pure-Python LLM call with bisect fallback."""
    resolved_key = (api_key if api_key is not None else settings.LLM_API_KEY).strip()
    prepared = [item for item in items if item.steps]
    if not resolved_key or not prepared:
        return {}, [], []

    active_profile = profile or get_llm_profile(
        settings.LLM_PROFILE,
        settings.CLOUD_LLM_MODEL,
        task_models=settings.llm_task_models,
    )
    wait_cap = (
        active_profile.summary_cooldown_wait_cap_s
        if cooldown_wait_cap_s is None
        else float(cooldown_wait_cap_s)
    )

    is_batch = len(prepared) > 1
    batch_entries: list[tuple[str, EventDossierInput]] = []
    if is_batch:
        seen_keys: set[str] = set()
        for idx, item in enumerate(prepared):
            key = _batch_event_key(item.event_id)
            if key in seen_keys:
                key = f"{key}_{idx}"
            seen_keys.add(key)
            batch_entries.append((key, item))
        prompt = _build_batch_event_prompt(batch_entries)
        response_model: type[BaseModel] = _LlmEventSynthesisBatch
    else:
        prompt = _build_single_event_prompt(prepared[0])
        response_model = _LlmEventSynthesis

    messages = [
        {
            "role": "system",
            "content": "You are a precise bilingual Bangladeshi crisis & news intelligence editor.",
        },
        {"role": "user", "content": prompt},
    ]
    estimated_tokens = estimate_messages_tokens(messages)
    candidate_models = await select_or_wait_candidates_for_task(
        "summarizer",
        profile=active_profile,
        estimated_tokens=estimated_tokens,
        max_cooldown_wait_s=wait_cap,
    )
    if not candidate_models:
        return {}, [], []

    client = build_instructor_client(
        instructor,
        litellm.acompletion,
        mode_name=resolve_instructor_mode(settings.LLM_INSTRUCTOR_MODE, active_profile),
    )
    api_base = settings.effective_llm_api_base
    parsed: Any = None
    raw_completion: Any = None
    used_model = ""
    used_slot_id: str | None = None
    used_req_started_at: float | None = None
    last_exc: Exception | None = None
    last_classified: ClassifiedLlmError | None = None
    attempted_any = False
    exhausted_models: list[tuple[str, datetime]] = []

    for candidate_model in candidate_models:
        spec = get_model_spec(candidate_model, active_profile)
        slot_id = await acquire_model_slot(
            candidate_model,
            spec=spec,
            estimated_tokens=estimated_tokens,
        )
        if not slot_id:
            continue
        attempted_any = True
        max_tokens = settings.effective_summary_max_tokens(spec, batch_size=len(prepared))
        llm_kwargs = build_llm_request_kwargs(
            candidate_model,
            spec=spec,
            api_key=resolved_key,
            messages=messages,
            default_timeout=18.0 if is_batch else 15.0,
            temperature=0.1,
            max_tokens=max_tokens,
            api_base=api_base,
            extra={"response_model": response_model},
        )
        req_started_at = time.monotonic()
        try:
            candidate_parsed, raw_completion = await asyncio.wait_for(
                client.chat.completions.create_with_completion(**llm_kwargs),
                timeout=float(llm_kwargs["timeout"]) + 5.0,
            )
        except Exception as exc:
            last_exc = exc
            classified = record_model_error(
                candidate_model,
                exc,
                spec=spec,
                allow_daily_parking=active_profile.allow_daily_parking,
                slot_id=slot_id,
                request_started_at=req_started_at,
            )
            last_classified = classified
            if active_profile.allow_daily_parking and classified.kind in (
                "daily_quota",
                "not_found",
            ):
                until_utc = get_model_daily_exhausted_until(candidate_model)
                if until_utc is not None:
                    exhausted_models.append((candidate_model, until_utc))
            emit(
                LlmCallEvent(
                    caller="developing_events",
                    model=candidate_model,
                    status="error",
                    items=len(prepared),
                    detail=str(exc) or type(exc).__name__,
                )
            )
            continue
        if candidate_parsed is not None:
            parsed = candidate_parsed
            used_model = candidate_model
            used_slot_id = slot_id
            used_req_started_at = req_started_at
            break
        reconcile_model_slot(candidate_model, slot_id)

    if parsed is None:
        can_shrink = attempted_any and should_bisect_batch_error(last_classified, last_exc)
        if is_batch and can_shrink:
            mid = len(prepared) // 2
            l_res, l_usage, l_exh = await synthesize_event_dossier_batch_llm(
                prepared[:mid],
                profile=active_profile,
                api_key=resolved_key,
                cooldown_wait_cap_s=wait_cap,
                _allow_missing_retry=_allow_missing_retry,
                _allow_step_trim=_allow_step_trim,
            )
            r_res, r_usage, r_exh = await synthesize_event_dossier_batch_llm(
                prepared[mid:],
                profile=active_profile,
                api_key=resolved_key,
                cooldown_wait_cap_s=wait_cap,
                _allow_missing_retry=_allow_missing_retry,
                _allow_step_trim=_allow_step_trim,
            )
            return {**l_res, **r_res}, [*l_usage, *r_usage], [*exhausted_models, *l_exh, *r_exh]
        if _allow_step_trim and can_shrink and len(prepared[0].steps) > 4:
            only = prepared[0]
            trimmed_item = EventDossierInput(
                event_id=only.event_id,
                sensitivity_tier=only.sensitivity_tier,
                primary_category=only.primary_category,
                steps=[only.steps[0], *only.steps[-3:]],
                sources=only.sources,
                latest_headline_en=only.latest_headline_en,
                latest_headline_bn=only.latest_headline_bn,
            )
            t_res, t_usage, t_exh = await synthesize_event_dossier_batch_llm(
                [trimmed_item],
                profile=active_profile,
                api_key=resolved_key,
                cooldown_wait_cap_s=wait_cap,
                _allow_missing_retry=False,
                _allow_step_trim=False,
            )
            return t_res, t_usage, [*exhausted_models, *t_exh]
        return {}, [], exhausted_models

    usage = getattr(raw_completion, "usage", None)
    prompt_tokens = int(getattr(usage, "prompt_tokens", 0) or 0)
    completion_tokens = int(getattr(usage, "completion_tokens", 0) or 0)
    active_model = used_model or candidate_models[0]
    record_model_success(
        active_model,
        prompt_tokens=prompt_tokens,
        completion_tokens=completion_tokens,
        slot_id=used_slot_id,
        request_started_at=used_req_started_at,
    )
    try:
        cost_usd = float(litellm.completion_cost(completion_response=raw_completion))
    except Exception:
        cost_usd = (
            (prompt_tokens * _FALLBACK_INPUT_PRICE_PER_1M)
            + (completion_tokens * _FALLBACK_OUTPUT_PRICE_PER_1M)
        ) / 1_000_000.0
    usage_records = [
        LlmUsageRecord(
            model=active_model,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            cost_usd=cost_usd,
            items=len(prepared),
            caller="summarizer",
        )
    ]
    emit(
        LlmCallEvent(
            caller="developing_events",
            model=active_model,
            status="ok",
            items=len(prepared),
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            cost_usd=cost_usd,
        )
    )

    results: dict[UUID, tuple[str, str, str, str, list[dict[str, Any]]]] = {}
    if not is_batch:
        results[prepared[0].event_id] = _parse_event_synthesis_output(parsed, prepared[0])
        return results, usage_records, exhausted_models

    key_to_item: dict[str, EventDossierInput] = {}
    for key, item in batch_entries:
        key_to_item[key] = item
        key_to_item.setdefault(item.event_id.hex[:8], item)
        key_to_item.setdefault(str(item.event_id), item)
    for b_item in getattr(parsed, "items", []) or ():
        key = str(getattr(b_item, "event_id", "") or "").strip()
        item = key_to_item.get(key)
        if item is None or item.event_id in results:
            continue
        results[item.event_id] = _parse_event_synthesis_output(b_item, item)

    missing_items = [item for item in prepared if item.event_id not in results]
    if missing_items and _allow_missing_retry:
        for m_item in missing_items:
            m_res, m_usage, m_exh = await synthesize_event_dossier_batch_llm(
                [m_item],
                profile=active_profile,
                api_key=resolved_key,
                cooldown_wait_cap_s=wait_cap,
                _allow_missing_retry=False,
                _allow_step_trim=_allow_step_trim,
            )
            results.update(m_res)
            usage_records.extend(m_usage)
            exhausted_models.extend(m_exh)

    return results, usage_records, exhausted_models


async def synthesize_event_dossier_llm(
    session: AsyncSession,
    event: DevelopingEvent,
    event_clusters: Sequence[NewsCluster],
    *,
    sources: list[dict[str, Any]],
) -> tuple[str, str, str, str, list[dict[str, Any]]] | None:
    """Synthesize overarching bilingual Situation So Far via Instructor + LiteLLM."""
    api_key = settings.LLM_API_KEY.strip()
    if not api_key or not event_clusters:
        return None

    ordered = sorted(event_clusters, key=_cluster_sort_key)
    dist_ids = {c.district_id for c in ordered if c.district_id}
    district_names: dict[str, str] = {}
    if dist_ids:
        dist_rows = (
            (await session.execute(select(District).where(District.id.in_(dist_ids))))
            .scalars()
            .all()
        )
        district_names = {d.id: d.name_en for d in dist_rows}

    dossier_input = EventDossierInput(
        event_id=event.id,
        sensitivity_tier=event.sensitivity_tier,
        primary_category=event.primary_category,
        steps=_build_event_dossier_snapshots(ordered, district_names),
        sources=sources,
        latest_headline_en=ordered[-1].headline_en,
        latest_headline_bn=ordered[-1].headline_bn,
    )
    prompt = _build_single_event_prompt(dossier_input)

    messages = [
        {
            "role": "system",
            "content": "You are a precise bilingual Bangladeshi crisis & news intelligence editor.",
        },
        {"role": "user", "content": prompt},
    ]
    estimated_tokens = estimate_messages_tokens(messages)
    profile = get_llm_profile(
        settings.LLM_PROFILE,
        settings.CLOUD_LLM_MODEL,
        task_models=settings.llm_task_models,
    )
    candidate_models = await select_or_wait_candidates_for_task(
        "summarizer",
        profile=profile,
        estimated_tokens=estimated_tokens,
        max_cooldown_wait_s=profile.summary_cooldown_wait_cap_s,
    )
    if not candidate_models:
        return None

    if profile.enforce_usd_budget:
        today_spend = await get_today_llm_spend_usd(session)
        if today_spend >= settings.DAILY_LLM_BUDGET_USD:
            emit(
                LlmCallEvent(
                    caller="developing_events",
                    model=candidate_models[0],
                    status="budget_skip",
                    detail=f"${today_spend:.4f} >= ${settings.DAILY_LLM_BUDGET_USD:.2f}",
                )
            )
            return None

    client = build_instructor_client(
        instructor,
        litellm.acompletion,
        mode_name=resolve_instructor_mode(settings.LLM_INSTRUCTOR_MODE, profile),
    )
    api_base = settings.effective_llm_api_base
    parsed: _LlmEventSynthesis | None = None
    raw_completion: Any = None
    used_model = ""
    used_slot_id: str | None = None
    used_req_started_at: float | None = None

    for candidate_model in candidate_models:
        spec = get_model_spec(candidate_model, profile)
        slot_id = await acquire_model_slot(
            candidate_model,
            spec=spec,
            estimated_tokens=estimated_tokens,
        )
        if not slot_id:
            continue
        llm_kwargs = build_llm_request_kwargs(
            candidate_model,
            spec=spec,
            api_key=api_key,
            messages=messages,
            default_timeout=15,
            temperature=0.1,
            max_tokens=settings.effective_summary_max_tokens(spec, batch_size=1),
            api_base=api_base,
            extra={"response_model": _LlmEventSynthesis},
        )
        req_started_at = time.monotonic()
        try:
            candidate_parsed, raw_completion = await asyncio.wait_for(
                client.chat.completions.create_with_completion(**llm_kwargs),
                timeout=float(llm_kwargs["timeout"]) + 5.0,
            )
        except Exception as exc:
            classified = record_model_error(
                candidate_model,
                exc,
                spec=spec,
                allow_daily_parking=profile.allow_daily_parking,
                slot_id=slot_id,
                request_started_at=req_started_at,
            )
            if profile.allow_daily_parking and classified.kind in ("daily_quota", "not_found"):
                until_utc = get_model_daily_exhausted_until(candidate_model)
                if until_utc is not None:
                    await persist_model_exhausted_safe(
                        session,
                        profile_name=profile.name,
                        api_key=api_key,
                        model=candidate_model,
                        exhausted_until=until_utc,
                    )
            emit(
                LlmCallEvent(
                    caller="developing_events",
                    model=candidate_model,
                    status="error",
                    items=len(ordered),
                    detail=str(exc) or type(exc).__name__,
                )
            )
            continue
        if candidate_parsed is not None:
            parsed = candidate_parsed
            used_model = candidate_model
            used_slot_id = slot_id
            used_req_started_at = req_started_at
            break
        reconcile_model_slot(candidate_model, slot_id)

    if parsed is None:
        return None

    usage = getattr(raw_completion, "usage", None)
    prompt_tokens = int(getattr(usage, "prompt_tokens", 0) or 0)
    completion_tokens = int(getattr(usage, "completion_tokens", 0) or 0)
    active_model = used_model or candidate_models[0]
    record_model_success(
        active_model,
        prompt_tokens=prompt_tokens,
        completion_tokens=completion_tokens,
        slot_id=used_slot_id,
        request_started_at=used_req_started_at,
    )
    await persist_model_usage_safe(
        session,
        profile_name=profile.name,
        api_key=api_key,
        model=active_model,
        prompt_tokens=prompt_tokens,
        completion_tokens=completion_tokens,
    )
    try:
        cost_usd = float(litellm.completion_cost(completion_response=raw_completion))
    except Exception:
        cost_usd = (
            (prompt_tokens * _FALLBACK_INPUT_PRICE_PER_1M)
            + (completion_tokens * _FALLBACK_OUTPUT_PRICE_PER_1M)
        ) / 1_000_000.0
    await record_llm_usage(
        session,
        prompt_tokens=prompt_tokens,
        completion_tokens=completion_tokens,
        cost_usd=cost_usd,
    )
    emit(
        LlmCallEvent(
            caller="developing_events",
            model=active_model,
            status="ok",
            items=len(ordered),
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            cost_usd=cost_usd,
        )
    )

    return _parse_event_synthesis_output(parsed, dossier_input)


_DEFAULT_SYNTHESIZE_EVENT_DOSSIER_LLM = synthesize_event_dossier_llm


def _aggregate_cluster_source_stats(
    clusters: Sequence[NewsCluster],
    art_rows: Sequence[tuple[NewsArticle, Outlet]],
) -> tuple[dict[str, int], dict[UUID, list[str]], list[dict[str, Any]]]:
    """Compute deduplicated (outlet_id, scope) breakdown & source dicts from preloaded rows."""
    if not clusters:
        return (
            {
                "international_count": 0,
                "national_count": 0,
                "local_count": 0,
                "unique_original_count": 0,
                "syndicated_duplicate_count": 0,
            },
            {},
            [],
        )

    cluster_ids = [c.id for c in clusters]
    if not art_rows:
        # Synthetic/unit-test fallback when clusters have no persisted NewsArticle rows.
        intl = sum(
            int((c.coverage_breakdown or {}).get("international_count", 0) or 0)
            for c in clusters
        )
        nat = sum(
            int((c.coverage_breakdown or {}).get("national_count", 0) or 0)
            for c in clusters
        )
        loc = sum(
            int((c.coverage_breakdown or {}).get("local_count", 0) or 0)
            for c in clusters
        )
        orig = sum(
            int((c.coverage_breakdown or {}).get("unique_original_count", 0) or 0)
            for c in clusters
        )
        dup = sum(
            int((c.coverage_breakdown or {}).get("syndicated_duplicate_count", 0) or 0)
            for c in clusters
        )
        return (
            {
                "international_count": intl,
                "national_count": nat,
                "local_count": loc,
                "unique_original_count": orig,
                "syndicated_duplicate_count": dup,
            },
            {},
            [],
        )

    ordered_rows = (
        sorted(
            art_rows,
            key=lambda pair: (_ensure_utc(pair[0].published_time), str(pair[0].id)),
        )
        if len(clusters) > 1
        else art_rows
    )

    unique_outlets: dict[str, str] = {}
    dup_count = 0
    outlet_names_by_cluster: dict[UUID, list[str]] = {cid: [] for cid in cluster_ids}
    seen_outlet_in_cluster: dict[UUID, set[str]] = {cid: set() for cid in cluster_ids}
    dedup_sources: list[dict[str, Any]] = []
    seen_source_outlets: set[str] = set()
    outlet_cluster_ids: dict[str, set[UUID]] = {}

    for article, outlet in ordered_rows:
        if article.is_wire_duplicate:
            dup_count += 1
            continue
        unique_outlets[outlet.id] = str(outlet.scope)
        if article.cluster_id is not None:
            outlet_cluster_ids.setdefault(outlet.id, set()).add(article.cluster_id)
        if article.cluster_id is not None and article.cluster_id in seen_outlet_in_cluster:
            cid = article.cluster_id
            if outlet.id not in seen_outlet_in_cluster[cid]:
                seen_outlet_in_cluster[cid].add(outlet.id)
                outlet_names_by_cluster[cid].append(outlet.name_en)
        if outlet.id not in seen_source_outlets:
            seen_source_outlets.add(outlet.id)
            dedup_sources.append(
                {
                    "outlet_id": outlet.id,
                    "outlet_name_en": outlet.name_en,
                    "outlet_name_bn": outlet.name_bn,
                    "outlet_scope": outlet.scope,
                    "language": article.language,
                    "is_wire_duplicate": False,
                    "title": article.title,
                    "url": article.url,
                    "published_time": _to_bst_iso(article.published_time),
                }
            )

    if len(dedup_sources) > 24:
        ordered_clusters = sorted(clusters, key=_cluster_sort_key)
        corr_by_cid = {c.id: float(c.corroboration_index) for c in ordered_clusters}
        recency_by_cid = {c.id: idx for idx, c in enumerate(ordered_clusters)}
        earliest_cid = ordered_clusters[0].id
        latest_cid = ordered_clusters[-1].id
        selected_indices: set[int] = set()

        def _add_from_cids(target_cids: Sequence[UUID], cap: int) -> None:
            added = 0
            for cid in target_cids:
                for idx, src in enumerate(dedup_sources):
                    if idx in selected_indices:
                        continue
                    if cid in outlet_cluster_ids.get(src["outlet_id"], ()):
                        selected_indices.add(idx)
                        added += 1
                        if len(selected_indices) >= 24 or added >= cap:
                            return

        _add_from_cids([latest_cid], 8)
        _add_from_cids([earliest_cid], 8)
        top_corr_cids = [
            c.id
            for c in sorted(
                ordered_clusters,
                key=lambda c: (float(c.corroboration_index), recency_by_cid[c.id]),
                reverse=True,
            )
        ]
        _add_from_cids(top_corr_cids, 8)
        if len(selected_indices) < 24:
            remaining = [
                idx for idx in range(len(dedup_sources)) if idx not in selected_indices
            ]
            remaining.sort(
                key=lambda idx: max(
                    (
                        (recency_by_cid.get(cid, -1), corr_by_cid.get(cid, 0.0))
                        for cid in outlet_cluster_ids.get(
                            dedup_sources[idx]["outlet_id"], ()
                        )
                    ),
                    default=(-1, 0.0),
                ),
                reverse=True,
            )
            for idx in remaining[: 24 - len(selected_indices)]:
                selected_indices.add(idx)

        dedup_sources = [
            src for idx, src in enumerate(dedup_sources) if idx in selected_indices
        ]

    intl = sum(1 for sc in unique_outlets.values() if sc == "international")
    nat = sum(1 for sc in unique_outlets.values() if sc == "national")
    loc = sum(1 for sc in unique_outlets.values() if sc == "local")
    breakdown = {
        "international_count": intl,
        "national_count": nat,
        "local_count": loc,
        "unique_original_count": len(unique_outlets),
        "syndicated_duplicate_count": dup_count,
    }
    return (breakdown, outlet_names_by_cluster, dedup_sources)


async def _collect_cluster_source_stats(
    session: AsyncSession,
    clusters: Sequence[NewsCluster],
) -> tuple[dict[str, int], dict[UUID, list[str]], list[dict[str, Any]]]:
    """Compute deduplicated (outlet_id, scope) breakdown & ArticleSource dicts across clusters."""
    if not clusters:
        return _aggregate_cluster_source_stats(clusters, [])

    cluster_ids = [c.id for c in clusters]
    art_rows = (
        await session.execute(
            select(NewsArticle, Outlet)
            .join(Outlet, NewsArticle.outlet_id == Outlet.id)
            .options(
                defer(NewsArticle.dense_embedding),
                defer(NewsArticle.title_embedding),
                defer(NewsArticle.raw_html_zstd),
            )
            .where(NewsArticle.cluster_id.in_(cluster_ids))
            .order_by(NewsArticle.published_time.asc(), NewsArticle.id.asc())
        )
    ).all()
    return _aggregate_cluster_source_stats(clusters, art_rows)


async def _build_event_outbox_summary(
    session: AsyncSession,
    event: DevelopingEvent,
    clusters: Sequence[NewsCluster],
    sources: list[dict[str, Any]],
    *,
    districts_by_id: dict[str, District] | None = None,
) -> dict[str, Any]:
    """Serialize a DevelopingEventSummary dict matching Contract v2.6."""
    ordered = sorted(clusters, key=_cluster_sort_key)
    dist_ids = {
        d for d in [event.primary_district_id, *(c.district_id for c in ordered)] if d is not None
    }
    resolved_districts: dict[str, District] = {}
    if districts_by_id is not None:
        resolved_districts = districts_by_id
    elif dist_ids:
        rows = (
            (await session.execute(select(District).where(District.id.in_(dist_ids))))
            .scalars()
            .all()
        )
        resolved_districts = {d.id: d for d in rows}

    n = len(ordered)
    if n <= 3:
        chosen_indices = list(range(n))
    else:
        mid_idx = max(
            range(1, n - 1),
            key=lambda i: (float(ordered[i].corroboration_index), i),
        )
        chosen_indices = [0, mid_idx, n - 1]

    root_date = (
        _to_bst(ordered[0].event_time).date() if ordered else _to_bst(event.started_at).date()
    )
    recent_steps: list[dict[str, Any]] = []
    for idx in chosen_indices:
        c = ordered[idx]
        c_bst = _to_bst(c.event_time)
        dist = resolved_districts.get(c.district_id) if c.district_id else None
        recent_steps.append(
            {
                "cluster_id": str(c.id),
                "step_no": idx + 1,
                "day_number": (c_bst.date() - root_date).days + 1,
                "bst_date": c_bst.date().isoformat(),
                "headline_en": c.headline_en,
                "headline_bn": c.headline_bn,
                "location_precision": c.location_precision,
                "district_name_en": dist.name_en if dist else None,
                "district_name_bn": dist.name_bn if dist else None,
                "original_sources_count": int(
                    (c.coverage_breakdown or {}).get("unique_original_count", 0) or 0
                ),
                "corroboration_index": float(c.corroboration_index),
            }
        )

    prim_dist = (
        resolved_districts.get(event.primary_district_id) if event.primary_district_id else None
    )
    portal_base = settings.NEWS_PORTAL_BASE_URL.rstrip("/")
    return {
        "id": str(event.id),
        "status": event.status,
        "sensitivity_tier": event.sensitivity_tier,
        "is_pinned_spotlight": bool(event.is_pinned_spotlight),
        "primary_category": event.primary_category,
        "alert_category": event.alert_category,
        "title_en": event.title_en,
        "title_bn": event.title_bn,
        "situation_summary_en": event.situation_summary_en,
        "situation_summary_bn": event.situation_summary_bn,
        "primary_district_id": event.primary_district_id,
        "primary_district_name_en": prim_dist.name_en if prim_dist else None,
        "primary_district_name_bn": prim_dist.name_bn if prim_dist else None,
        "affected_district_ids": list(event.affected_district_ids or []),
        "cluster_count": int(event.cluster_count),
        "distinct_bst_days": int(event.distinct_bst_days),
        "unique_original_sources_count": int(event.unique_original_sources_count),
        "coverage_breakdown": dict(event.coverage_breakdown or {}),
        "max_corroboration_index": float(event.max_corroboration_index),
        "spotlight_score": float(event.spotlight_score),
        "started_at": _to_bst_iso(event.started_at),
        "started_at_epoch": _to_epoch(event.started_at),
        "last_development_at": _to_bst_iso(event.last_development_at),
        "last_development_at_epoch": _to_epoch(event.last_development_at),
        "recent_steps": recent_steps,
        "sources": _cap_outbox_sources(event, sources),
        "portal_url": f"{portal_base}/events/{event.id}",
    }


def _source_field(src: Any, field: str) -> str:
    val = src.get(field) if isinstance(src, Mapping) else getattr(src, field, None)
    return str(val or "")


def partition_cited_sources[SourceT](
    event: DevelopingEvent,
    sources: Sequence[SourceT],
    *,
    deduplicate: bool = False,
) -> tuple[list[SourceT], list[SourceT]]:
    """Partition sources into (cited, uncited) using summary brackets and fact attributions."""
    summary_text = (
        f"{event.situation_summary_en or ''} {event.situation_summary_bn or ''}"
    ).lower()
    claim_outlet_ids: set[str] = {
        str(oid).lower()
        for item in (event.fact_attributions or [])
        for oid in (item.get("outlet_ids") or [])
    }
    cited: list[SourceT] = []
    uncited: list[SourceT] = []
    seen_outlets: set[str] = set()

    for src in sources:
        oid_raw = _source_field(src, "outlet_id")
        if deduplicate:
            if oid_raw in seen_outlets:
                continue
            seen_outlets.add(oid_raw)
        oid = oid_raw.lower()
        name_en = _source_field(src, "outlet_name_en").lower()
        name_bn = _source_field(src, "outlet_name_bn").lower()
        is_cited = (
            (bool(oid) and oid in claim_outlet_ids)
            or (bool(oid) and f"[{oid}]" in summary_text)
            or (bool(name_en) and f"[{name_en}]" in summary_text)
            or (bool(name_bn) and f"[{name_bn}]" in summary_text)
        )
        if is_cited:
            cited.append(src)
        else:
            uncited.append(src)

    return cited, uncited


def _cap_outbox_sources(
    event: DevelopingEvent,
    sources: Sequence[dict[str, Any]],
    *,
    max_sources: int = 12,
) -> list[dict[str, Any]]:
    """Cap outbox payload sources while preserving outlets cited in summary/claims."""
    if len(sources) <= max_sources:
        return list(sources)
    cited, uncited = partition_cited_sources(event, sources)
    return (cited + uncited)[:max_sources]


def _event_affected_dates(
    event: DevelopingEvent,
    clusters: Sequence[NewsCluster],
) -> list[str]:
    dates = sorted({_to_bst(c.event_time).date().isoformat() for c in clusters})
    if dates:
        return dates
    return [_to_bst(event.last_development_at).date().isoformat()]


async def _emit_event_outbox(
    session: AsyncSession,
    event: DevelopingEvent,
    clusters: Sequence[NewsCluster],
    sources: list[dict[str, Any]],
    *,
    retired: bool,
    districts_by_id: dict[str, District] | None = None,
    is_public: bool | None = None,
) -> None:
    effective_public = bool(event.is_approved) if is_public is None else is_public
    if not effective_public:
        return
    affected_dates = _event_affected_dates(event, clusters)
    if retired:
        await insert_outbox_event(
            session,
            event_type="developing_event_retired",
            district_id=event.primary_district_id,
            affected_dates=affected_dates,
            payload={"id": str(event.id), "status": event.status},
        )
        return
    if event.status in ("resolved", "archived") or bool(event.is_force_retired):
        return
    summary_payload = await _build_event_outbox_summary(
        session,
        event,
        clusters,
        sources,
        districts_by_id=districts_by_id,
    )
    await insert_outbox_event(
        session,
        event_type="developing_event_upserted",
        district_id=event.primary_district_id,
        affected_dates=affected_dates,
        payload=summary_payload,
    )


def _extract_bilingual_entity_tokens(
    headline_en: str,
    headline_bn: str,
    summary_en: str = "",
    summary_bn: str = "",
) -> set[str]:
    """Extract canonical entity tokens exclusively from clean EN/BN headlines."""
    del summary_en, summary_bn
    clean_en = _BRACKET_TAG_RE.sub("", headline_en or "").strip()
    clean_bn = _BRACKET_TAG_RE.sub("", headline_bn or "").strip()
    return extract_entity_tokens(clean_en, "") | extract_entity_tokens(clean_bn, "")


def _cap_bilingual_entity_anchors_salience(
    token_counts: Mapping[str, int],
    limit: int = 64,
) -> list[str]:
    """Keep up to half ASCII and half non-ASCII anchors ranked by salience, backfilling to limit."""
    if limit <= 0 or not token_counts:
        return []
    half = limit // 2
    ascii_tokens = sorted(
        (t for t in token_counts if t.isascii()),
        key=lambda t: (-int(token_counts[t]), t),
    )
    non_ascii_tokens = sorted(
        (t for t in token_counts if not t.isascii()),
        key=lambda t: (-int(token_counts[t]), t),
    )
    selected_ascii = ascii_tokens[:half]
    selected_non_ascii = non_ascii_tokens[:half]
    spare = limit - len(selected_ascii) - len(selected_non_ascii)
    remaining = sorted(
        [*ascii_tokens[half:], *non_ascii_tokens[half:]],
        key=lambda t: (-int(token_counts[t]), t),
    )
    backfill = remaining[:spare] if spare > 0 else []
    return sorted([*selected_ascii, *selected_non_ascii, *backfill])


def _cap_bilingual_entity_anchors(entity_tokens: set[str], limit: int = 64) -> list[str]:
    """Keep up to half ASCII and half non-ASCII sorted tokens, backfilling up to limit."""
    return _cap_bilingual_entity_anchors_salience(
        {t: 1 for t in entity_tokens},
        limit=limit,
    )


async def recompute_event_aggregates(
    session: AsyncSession,
    event: DevelopingEvent,
    *,
    now_utc: datetime | None = None,
    allow_llm: bool = True,
    batch_llm_attempted: bool = False,
    precomputed_synthesis: tuple[str, str, str, str, list[dict[str, Any]]] | None = None,
    preloaded_clusters: Sequence[NewsCluster] | None = None,
    preloaded_source_stats: (
        tuple[dict[str, int], dict[UUID, list[str]], list[dict[str, Any]]] | None
    ) = None,
    flush: bool = True,
    centroid_by_cluster_id: Mapping[UUID, Any] | None = None,
) -> bool:
    """Recompute stats, lifecycle status, spotlight_score, and dossier synthesis for one event."""
    now = _ensure_utc(now_utc or datetime.now(UTC))
    if preloaded_clusters is not None:
        raw_clusters = list(preloaded_clusters)
    else:
        raw_clusters = (
            (
                await session.execute(
                    select(NewsCluster).where(NewsCluster.developing_event_id == event.id)
                )
            )
            .scalars()
            .all()
        )
    ordered = sorted(raw_clusters, key=_cluster_sort_key)

    if not ordered:
        changed = False
        if event.cluster_count != 0:
            event.cluster_count = 0
            changed = True
        if int(event.distinct_bst_days or 0) != 0:
            event.distinct_bst_days = 0
            changed = True
        if int(event.unique_original_sources_count or 0) != 0:
            event.unique_original_sources_count = 0
            changed = True
        if dict(event.coverage_breakdown or {}) != {}:
            event.coverage_breakdown = {}
            changed = True
        if Decimal(str(event.max_corroboration_index or 0)) != Decimal("0.00"):
            event.max_corroboration_index = Decimal("0.00")
            changed = True
        if event.primary_district_id is not None:
            event.primary_district_id = None
            changed = True
        if list(event.affected_district_ids or []) != []:
            event.affected_district_ids = []
            changed = True
        if event.root_cluster_id is not None:
            event.root_cluster_id = None
            changed = True
        if event.latest_cluster_id is not None:
            event.latest_cluster_id = None
            changed = True
        if event.centroid_embedding is not None:
            event.centroid_embedding = None
            changed = True
        if list(event.entity_anchors or []) != []:
            event.entity_anchors = []
            changed = True
        if event.status not in ("resolved", "archived"):
            event.status = "archived"
            changed = True
            await retire_incident_alerts_for_refs(
                session,
                [f"event:{event.id}"],
                now_utc=now,
            )
        if event.is_pinned_spotlight:
            event.is_pinned_spotlight = False
            event.pinned_at = None
            changed = True
        if float(event.spotlight_score or 0.0) != 0.0:
            event.spotlight_score = Decimal("0.00")
            changed = True
        if changed:
            event.updated_at = now
            if flush:
                await session.flush()
        return changed

    old_cluster_count = int(event.cluster_count or 0)
    old_last_dev = _ensure_utc(event.last_development_at) if event.last_development_at else None
    old_status = event.status
    old_tier = event.sensitivity_tier
    old_updated_at = _ensure_utc(event.updated_at) if event.updated_at else now
    old_unique_orig = int(event.unique_original_sources_count or 0)
    old_breakdown = dict(event.coverage_breakdown or {})
    old_max_corr = Decimal(str(event.max_corroboration_index or 0))
    old_primary_dist = event.primary_district_id
    old_affected_dists = list(event.affected_district_ids or [])
    old_primary_cat = event.primary_category
    old_alert_cat = event.alert_category
    old_score = event.spotlight_score

    root = ordered[0]
    latest = ordered[-1]

    started_at = root.event_time
    last_dev = latest.event_time
    cluster_updated_newer = any(
        _ensure_utc(c.updated_at) > old_updated_at
        for c in ordered
        if getattr(c, "updated_at", None) is not None
    )
    need_centroid_recompute = (
        event.centroid_embedding is None
        or old_cluster_count != len(ordered)
        or old_last_dev != _ensure_utc(last_dev)
        or event.root_cluster_id != root.id
        or event.latest_cluster_id != latest.id
        or cluster_updated_newer
    )
    distinct_days = len({_to_bst(c.event_time).date() for c in ordered})
    max_corr = max(Decimal(str(c.corroboration_index)) for c in ordered)

    category_counts = Counter(c.category for c in ordered)
    best_cat_count = max(category_counts.values())
    primary_category = next(
        c.category for c in reversed(ordered) if category_counts[c.category] == best_cat_count
    )

    affected_dists: list[str] = []
    seen_dists: set[str] = set()
    district_counts: Counter[str] = Counter()
    for c in ordered:
        if c.district_id:
            district_counts[c.district_id] += 1
            if c.district_id not in seen_dists:
                seen_dists.add(c.district_id)
                affected_dists.append(c.district_id)

    primary_district_id: str | None = None
    if district_counts:
        top_dist_count = max(district_counts.values())
        primary_district_id = next(
            c.district_id
            for c in reversed(ordered)
            if c.district_id and district_counts[c.district_id] == top_dist_count
        )

    if preloaded_source_stats is not None:
        breakdown, outlet_names_by_cluster, dedup_sources = preloaded_source_stats
    else:
        breakdown, outlet_names_by_cluster, dedup_sources = await _collect_cluster_source_stats(
            session, ordered
        )
    unique_orig = int(breakdown.get("unique_original_count", 0) or 0)
    scopes_present = sum(
        1
        for k in ("international_count", "national_count", "local_count")
        if int(breakdown.get(k, 0) or 0) > 0
    )

    running_centroid: list[float] | None = None
    centroid_count = 0
    entity_token_counts: Counter[str] = Counter()
    detected_alert_cat: str | None = None

    new_tier = event.sensitivity_tier
    if new_tier == "trending":
        elig = classify_event_cluster_eligibility(
            ordered,
            unique_original_sources_count=unique_orig,
        )
        if elig is not None and elig[0] == "crisis":
            new_tier = "crisis"
            if elig[1] is not None:
                detected_alert_cat = elig[1]
        else:
            for c in ordered:
                c_elig = classify_event_cluster_eligibility([c])
                if c_elig is not None and c_elig[0] == "crisis":
                    new_tier = "crisis"
                    if c_elig[1] is not None:
                        detected_alert_cat = c_elig[1]
                    break
    _set_if_changed(event, "sensitivity_tier", new_tier)

    for c in ordered:
        if need_centroid_recompute:
            c_vec = (
                centroid_by_cluster_id.get(c.id)
                if centroid_by_cluster_id is not None
                else c.centroid_embedding
            )
            if c_vec is not None:
                running_centroid = update_centroid(
                    running_centroid, c_vec, centroid_count
                )
                centroid_count += 1
        for tok in _extract_bilingual_entity_tokens(
            c.headline_en or "",
            c.headline_bn or "",
        ):
            entity_token_counts[tok] += 1
        if new_tier == "crisis":
            classified = classify_news_incident_alert(
                c.headline_en,
                c.headline_bn,
                c.summary_en,
                c.summary_bn,
                category=c.category,
                is_travel_alert=bool(c.is_travel_alert),
                corroboration_index=float(c.corroboration_index),
                district_id=c.district_id,
                location_precision=c.location_precision,
            )
            if classified is not None:
                detected_alert_cat = classified[0]

    # Lifecycle transition per Design Spec §5.2.C.1
    quiet_delta = now - _ensure_utc(last_dev)
    new_status = event.status
    if event.is_force_retired:
        if new_status not in ("resolved", "archived"):
            new_status = "archived"
    elif new_status == "resolved":
        pass
    elif quiet_delta > timedelta(days=settings.EVENT_ARCHIVE_AFTER_DAYS):
        new_status = "archived"
    elif quiet_delta > timedelta(hours=settings.EVENT_MONITORING_AFTER_HOURS):
        new_status = "monitoring"
    elif new_status == "monitoring":
        if (
            old_last_dev is not None
            and _ensure_utc(last_dev) > old_last_dev
            and len(ordered) > old_cluster_count
        ):
            new_status = "developing"
    else:
        new_status = "developing"
    _set_if_changed(event, "status", new_status)
    if new_status in ("resolved", "archived"):
        _set_if_changed(event, "is_pinned_spotlight", False)
        _set_if_changed(event, "pinned_at", None)
    if new_status in ("resolved", "archived") and (
        old_status not in ("resolved", "archived") or bool(event.is_force_retired)
    ):
        await retire_incident_alerts_for_refs(
            session,
            [f"event:{event.id}"],
            now_utc=now,
        )

    quiet_hours = max(0.0, quiet_delta.total_seconds() / 3600.0)
    score = compute_event_spotlight_score(
        status=new_status,
        sensitivity_tier=new_tier,
        unique_original_sources_count=unique_orig,
        scopes_present=scopes_present,
        distinct_bst_days=distinct_days,
        max_corroboration_index=float(max_corr),
        quiet_hours=quiet_hours,
    )

    _set_if_changed(event, "root_cluster_id", root.id)
    _set_if_changed(event, "latest_cluster_id", latest.id)
    _set_if_changed(event, "primary_category", primary_category)
    if new_tier == "crisis" and detected_alert_cat is not None:
        _set_if_changed(event, "alert_category", detected_alert_cat)
    elif new_tier != "crisis":
        _set_if_changed(event, "alert_category", None)
    _set_if_changed(event, "primary_district_id", primary_district_id)
    _set_if_changed(event, "affected_district_ids", affected_dists)
    _set_if_changed(event, "cluster_count", len(ordered))
    _set_if_changed(event, "distinct_bst_days", distinct_days)
    _set_if_changed(event, "unique_original_sources_count", unique_orig)
    _set_if_changed(event, "coverage_breakdown", breakdown)
    _set_decimal_if_changed(event, "max_corroboration_index", max_corr)
    _set_dt_if_changed(event, "started_at", started_at)
    _set_dt_if_changed(event, "last_development_at", last_dev)
    if need_centroid_recompute and running_centroid is not None:
        event.centroid_embedding = running_centroid
    capped_anchors = _cap_bilingual_entity_anchors_salience(
        entity_token_counts, limit=64
    )
    _set_if_changed(event, "entity_anchors", capped_anchors)

    missing_title = not event.is_manual_title and (
        not (event.title_en or "").strip() or not (event.title_bn or "").strip()
    )
    missing_summary = not event.is_manual_summary and (
        not (event.situation_summary_en or "").strip()
        or not (event.situation_summary_bn or "").strip()
    )
    is_dirty = (
        missing_title
        or missing_summary
        or old_cluster_count != len(ordered)
        or old_last_dev != _ensure_utc(last_dev)
        or cluster_updated_newer
    )

    allow_llm_for_synth = allow_llm and new_status not in ("resolved", "archived")
    synthesis_ran = False
    used_llm_fallback = False
    if is_dirty and (not event.is_manual_title or not event.is_manual_summary):
        synth: tuple[str, str, str, str, list[dict[str, Any]]] | None = precomputed_synthesis
        if synth is None and allow_llm_for_synth and not batch_llm_attempted:
            synth = await synthesize_event_dossier_llm(
                session,
                event,
                ordered,
                sources=dedup_sources,
            )
        if synth is None:
            used_llm_fallback = allow_llm_for_synth
            synth = synthesize_event_dossier_fallback(
                ordered,
                outlet_names_by_cluster=outlet_names_by_cluster,
            )
        new_title_en, new_title_bn, new_sum_en, new_sum_bn, new_claims = synth
        if not event.is_manual_title:
            if not used_llm_fallback or not (event.title_en or "").strip():
                _set_if_changed(event, "title_en", new_title_en)
            if not used_llm_fallback or not (event.title_bn or "").strip():
                _set_if_changed(event, "title_bn", new_title_bn)
        if not event.is_manual_summary:
            if not used_llm_fallback or not (event.situation_summary_en or "").strip():
                _set_if_changed(event, "situation_summary_en", new_sum_en)
            if not used_llm_fallback or not (event.situation_summary_bn or "").strip():
                _set_if_changed(event, "situation_summary_bn", new_sum_bn)
            if not used_llm_fallback or not event.fact_attributions:
                _set_if_changed(event, "fact_attributions", new_claims)
        if old_cluster_count > 0 and not used_llm_fallback:
            event.current_revision_no = int(event.current_revision_no or 1) + 1
        synthesis_ran = not used_llm_fallback

    new_score = Decimal(f"{score:.2f}")
    score_changed = (
        old_score is None
        or abs(new_score - Decimal(str(old_score))) >= _SPOTLIGHT_WRITE_MIN_DELTA
    )
    materially_changed = (
        synthesis_ran
        or old_status != new_status
        or old_tier != new_tier
        or old_cluster_count != len(ordered)
        or old_last_dev != _ensure_utc(last_dev)
        or old_unique_orig != unique_orig
        or old_breakdown != breakdown
        or old_max_corr != max_corr
        or old_primary_dist != primary_district_id
        or old_affected_dists != affected_dists
        or old_primary_cat != primary_category
        or old_alert_cat != event.alert_category
        or score_changed
    )
    if materially_changed or score_changed:
        _set_decimal_if_changed(event, "spotlight_score", new_score)

    if used_llm_fallback:
        max_cluster_updated = max(
            (
                _ensure_utc(c.updated_at)
                for c in ordered
                if getattr(c, "updated_at", None) is not None
            ),
            default=None,
        )
        if max_cluster_updated is not None:
            event.updated_at = min(
                _ensure_utc(old_updated_at),
                max_cluster_updated - timedelta(seconds=1),
            )
    elif materially_changed:
        event.updated_at = now
    if flush:
        await session.flush()
    return materially_changed


def _evaluate_step_a2_pair(
    *,
    sim: float,
    cluster_vec: Any,
    cluster_cat: str,
    cluster_subcat: str,
    cluster_dists: set[str],
    is_national_or_dhaka: bool,
    cluster_tokens: set[str],
    cluster_time: datetime | None,
    c_headline_en: str,
    c_headline_bn: str,
    c_summary_en: str,
    c_summary_bn: str,
    c_district_id: str | None,
    c_mentioned_districts: Sequence[str],
    event_cat: str,
    event_tier: str,
    event_dists: set[str],
    event_tokens: set[str],
    event_last_dev: datetime | None,
    root_medoid_vec: Any | None,
    ev_title_en: str = "",
    ev_title_bn: str = "",
    ev_summary_en: str = "",
    ev_summary_bn: str = "",
    ev_primary_district_id: str | None = None,
    check_verifier: bool = True,
) -> float | None:
    """Evaluate all Step A2 anti-chaining gates for one (cluster, event) pair."""
    if event_cat and cluster_cat != event_cat:
        return None
    if event_tier == "trending" and cluster_subcat in _EXCLUDED_TRENDING_SUBCATEGORIES:
        return None

    if root_medoid_vec is not None and cluster_vec is not None:
        if cosine_similarity(cluster_vec, root_medoid_vec) < _MEDOID_MIN_COSINE:
            return None

    if cluster_time is not None and event_last_dev is not None:
        age_days = max(
            0.0,
            (_ensure_utc(cluster_time) - _ensure_utc(event_last_dev)).total_seconds()
            / 86400.0,
        )
        decay = math.exp(-max(0.0, age_days - _DECAY_GRACE_DAYS) / _DECAY_TAU_DAYS)
    else:
        decay = 1.0
    sim_adj = sim * decay

    has_geo_overlap = bool(cluster_dists & event_dists)
    if has_geo_overlap and sim_adj >= CENTROID_OVERLAP_MIN_COSINE:
        pass
    elif is_national_or_dhaka and sim_adj >= CENTROID_NATIONAL_MIN_COSINE:
        pass
    else:
        return None

    shared_anchors = cluster_tokens & event_tokens
    if len(shared_anchors) >= 2:
        pass
    elif len(shared_anchors) >= 1 and sim_adj >= _ANCHOR_RELAX_COSINE:
        pass
    else:
        return None

    if check_verifier and sim_adj < _BORDERLINE_MAX_COSINE:
        c_has_en = bool((c_headline_en or "").strip())
        c_has_bn = bool((c_headline_bn or "").strip())
        ev_has_en = bool((ev_title_en or "").strip())
        ev_has_bn = bool((ev_title_bn or "").strip())
        if c_has_en and ev_has_en:
            lang_a = lang_b = "en"
        elif c_has_bn and ev_has_bn:
            lang_a = lang_b = "bn"
        else:
            lang_a = "en" if c_has_en else "bn"
            lang_b = "en" if ev_has_en else "bn"
        ctx = PairContext(
            title_a=f"{c_headline_en} {c_headline_bn}".strip(),
            body_a=_BRACKET_TAG_RE.sub("", f"{c_summary_en} {c_summary_bn}").strip(),
            lang_a=lang_a,
            pub_a=cluster_time or datetime.now(UTC),
            district_a=c_district_id,
            extracted_districts_a=list(c_mentioned_districts or ()),
            title_b=f"{ev_title_en} {ev_title_bn}".strip(),
            body_b=_BRACKET_TAG_RE.sub("", f"{ev_summary_en} {ev_summary_bn}").strip(),
            lang_b=lang_b,
            pub_b=event_last_dev,
            district_b=ev_primary_district_id,
            mentioned_districts_b=list(event_dists),
            cos_title=sim_adj,
            cos_body=sim_adj,
            sem_score=sim_adj,
        )
        decision, is_ambiguous = _STEP_A2_PAIR_VERIFIER.decide_with_confidence(ctx)
        if decision == "different":
            return None
        if decision == "same_event" and is_ambiguous and sim_adj < 0.785:
            return None

    return sim_adj


def _cluster_matches_active_event(
    cluster: NewsCluster,
    event: DevelopingEvent,
    *,
    root_medoid_embedding: Any | None = None,
    cluster_vec: Any | None = None,
) -> float | None:
    """Return decayed cosine similarity if cluster passes Step A2 anti-chaining gates."""
    eff_cluster_vec = cluster_vec if cluster_vec is not None else cluster.centroid_embedding
    if eff_cluster_vec is None or event.centroid_embedding is None:
        return None
    sim = cosine_similarity(eff_cluster_vec, event.centroid_embedding)
    cluster_dists = {
        d for d in [cluster.district_id, *(cluster.mentioned_district_ids or [])] if d
    }
    is_national_or_dhaka = (cluster.location_precision == "National") or (
        cluster.district_id == DHAKA_DISTRICT_ID
    )
    cluster_tokens = _extract_bilingual_entity_tokens(
        cluster.headline_en or "",
        cluster.headline_bn or "",
    )
    return _evaluate_step_a2_pair(
        sim=sim,
        cluster_vec=eff_cluster_vec,
        cluster_cat=(getattr(cluster, "category", None) or "").strip().lower(),
        cluster_subcat=(getattr(cluster, "subcategory", None) or "").strip().lower(),
        cluster_dists=cluster_dists,
        is_national_or_dhaka=is_national_or_dhaka,
        cluster_tokens=cluster_tokens,
        cluster_time=getattr(cluster, "event_time", None),
        c_headline_en=cluster.headline_en or "",
        c_headline_bn=cluster.headline_bn or "",
        c_summary_en=cluster.summary_en or "",
        c_summary_bn=cluster.summary_bn or "",
        c_district_id=cluster.district_id,
        c_mentioned_districts=cluster.mentioned_district_ids or (),
        event_cat=(getattr(event, "primary_category", None) or "").strip().lower(),
        event_tier=(getattr(event, "sensitivity_tier", None) or "").strip().lower(),
        event_dists=set(event.affected_district_ids or ()),
        event_tokens=set(event.entity_anchors or ()),
        event_last_dev=getattr(event, "last_development_at", None),
        root_medoid_vec=root_medoid_embedding,
        ev_title_en=getattr(event, "title_en", None) or "",
        ev_title_bn=getattr(event, "title_bn", None) or "",
        ev_summary_en=getattr(event, "situation_summary_en", None) or "",
        ev_summary_bn=getattr(event, "situation_summary_bn", None) or "",
        ev_primary_district_id=getattr(event, "primary_district_id", None),
        check_verifier=True,
    )


def _match_unattached_clusters_to_events_sync(
    cluster_snapshots: Sequence[tuple[Any, ...]],
    event_snapshots: Sequence[tuple[Any, ...]],
) -> list[tuple[int, int]]:
    """Vectorized Step A2 matching offloaded to a thread; returns (cluster_idx, event_idx) pairs."""
    if not cluster_snapshots or not event_snapshots:
        return []

    first_ev_vec = np.asarray(event_snapshots[0][1], dtype=np.float64)
    dim = int(first_ev_vec.size)
    if dim == 0:
        return []

    e_mat = np.zeros((len(event_snapshots), dim), dtype=np.float64)
    for row_idx, ev_snap in enumerate(event_snapshots):
        arr = np.asarray(ev_snap[1], dtype=np.float64)
        if arr.size == dim:
            norm = float(np.linalg.norm(arr))
            if norm > 0.0:
                e_mat[row_idx] = arr / norm

    valid_c_rows: list[int] = []
    c_vecs: list[np.ndarray] = []
    for row_idx, c_snap in enumerate(cluster_snapshots):
        arr = np.asarray(c_snap[1], dtype=np.float64)
        if arr.size == dim:
            norm = float(np.linalg.norm(arr))
            if norm > 0.0:
                valid_c_rows.append(row_idx)
                c_vecs.append(arr / norm)

    if not valid_c_rows:
        return []

    c_mat = np.vstack(c_vecs)
    sims = np.clip(c_mat @ e_mat.T, -1.0, 1.0)
    min_cos = min(CENTROID_OVERLAP_MIN_COSINE, CENTROID_NATIONAL_MIN_COSINE)

    matches: list[tuple[int, int]] = []
    for mat_row, c_snap_idx in enumerate(valid_c_rows):
        c_snap = cluster_snapshots[c_snap_idx]
        c_idx, c_vec, cluster_dists, is_national_or_dhaka = c_snap[:4]
        c_headline_en = str(c_snap[4] or "")
        c_headline_bn = str(c_snap[5] or "")
        c_summary_en = str(c_snap[6] or "") if len(c_snap) >= 7 else ""
        c_summary_bn = str(c_snap[7] or "") if len(c_snap) >= 8 else ""
        cluster_subcat = (str(c_snap[8] or "") if len(c_snap) >= 9 else "").strip().lower()
        cluster_cat = (str(c_snap[9] or "") if len(c_snap) >= 10 else "").strip().lower()
        cluster_time = c_snap[10] if len(c_snap) >= 11 else None
        c_district_id = c_snap[11] if len(c_snap) >= 12 else None
        c_mentioned = c_snap[12] if len(c_snap) >= 13 else ()

        row_sims = sims[mat_row]
        cand_ev_indices = np.flatnonzero(row_sims >= min_cos)
        if cand_ev_indices.size == 0:
            continue

        if len(c_snap) >= 8:
            cluster_tokens = _extract_bilingual_entity_tokens(
                c_headline_en, c_headline_bn
            )
        else:
            cluster_tokens = _extract_bilingual_entity_tokens(
                c_headline_en, ""
            )
        if not cluster_tokens:
            continue

        best_ev_idx: int | None = None
        best_sim = -1.0
        for ev_pos in cand_ev_indices.tolist():
            sim = float(row_sims[ev_pos])
            ev_snap = event_snapshots[ev_pos]
            ev_idx, _ev_vec, event_dists, event_tokens = ev_snap[:4]
            ev_tier = (str(ev_snap[4] or "") if len(ev_snap) >= 5 else "").strip().lower()
            ev_cat = (str(ev_snap[5] or "") if len(ev_snap) >= 6 else "").strip().lower()
            ev_last_dev = ev_snap[6] if len(ev_snap) >= 7 else None
            root_medoid_vec = ev_snap[7] if len(ev_snap) >= 8 else None
            ev_title_en = str(ev_snap[8] or "") if len(ev_snap) >= 9 else ""
            ev_title_bn = str(ev_snap[9] or "") if len(ev_snap) >= 10 else ""
            ev_summary_en = str(ev_snap[10] or "") if len(ev_snap) >= 11 else ""
            ev_summary_bn = str(ev_snap[11] or "") if len(ev_snap) >= 12 else ""
            ev_primary_dist = ev_snap[12] if len(ev_snap) >= 13 else None

            sim_adj = _evaluate_step_a2_pair(
                sim=sim,
                cluster_vec=c_vec,
                cluster_cat=cluster_cat,
                cluster_subcat=cluster_subcat,
                cluster_dists=cluster_dists,
                is_national_or_dhaka=is_national_or_dhaka,
                cluster_tokens=cluster_tokens,
                cluster_time=cluster_time,
                c_headline_en=c_headline_en,
                c_headline_bn=c_headline_bn,
                c_summary_en=c_summary_en,
                c_summary_bn=c_summary_bn,
                c_district_id=c_district_id,
                c_mentioned_districts=c_mentioned,
                event_cat=ev_cat,
                event_tier=ev_tier,
                event_dists=event_dists,
                event_tokens=event_tokens,
                event_last_dev=ev_last_dev,
                root_medoid_vec=root_medoid_vec,
                ev_title_en=ev_title_en,
                ev_title_bn=ev_title_bn,
                ev_summary_en=ev_summary_en,
                ev_summary_bn=ev_summary_bn,
                ev_primary_district_id=ev_primary_dist,
                check_verifier=len(ev_snap) >= 11,
            )
            if sim_adj is not None and sim_adj > best_sim:
                best_sim = sim_adj
                best_ev_idx = ev_idx

        if best_ev_idx is not None:
            matches.append((c_idx, best_ev_idx))

    return matches


def _connected_unattached_components(
    clusters: Sequence[NewsCluster],
) -> list[list[NewsCluster]]:
    """Group unattached clusters into connected parent_cluster_id components."""
    by_id = {c.id: c for c in clusters}
    parent: dict[UUID, UUID] = {c.id: c.id for c in clusters}

    def find(node: UUID) -> UUID:
        while parent[node] != node:
            parent[node] = parent[parent[node]]
            node = parent[node]
        return node

    def union(a: UUID, b: UUID) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[rb] = ra

    first_child_by_external_parent: dict[UUID, UUID] = {}
    for c in clusters:
        if c.parent_cluster_id is None:
            continue
        if c.parent_cluster_id in by_id:
            union(c.id, c.parent_cluster_id)
        else:
            first_child = first_child_by_external_parent.setdefault(
                c.parent_cluster_id, c.id
            )
            union(c.id, first_child)

    groups: dict[UUID, list[NewsCluster]] = {}
    for c in clusters:
        groups.setdefault(find(c.id), []).append(c)
    return sorted(
        (sorted(comp, key=_cluster_sort_key) for comp in groups.values()),
        key=lambda comp: _cluster_sort_key(comp[0]),
    )


def _filter_step_a2_candidates_sync(
    cluster_meta: Sequence[tuple[Any, ...]],
    event_meta: Sequence[tuple[Any, ...]],
) -> list[int]:
    """Return cluster indices passing Step A2 geo, category, subcategory, and anchor gates."""
    if not cluster_meta or not event_meta:
        return []
    qualifying: list[int] = []
    for c_row in cluster_meta:
        (
            c_idx,
            cluster_dists,
            is_national_or_dhaka,
            headline_en,
            headline_bn,
            summary_en,
            summary_bn,
            subcat,
        ) = c_row[:8]
        cluster_cat = (str(c_row[8] or "") if len(c_row) >= 9 else "").strip().lower()
        cluster_subcat = (subcat or "").strip().lower()
        geo_ev_tokens: list[set[str]] = []
        for ev_row in event_meta:
            event_dists, event_tokens, ev_tier = ev_row[:3]
            ev_cat = (str(ev_row[3] or "") if len(ev_row) >= 4 else "").strip().lower()
            if not event_tokens:
                continue
            if ev_cat and cluster_cat != ev_cat:
                continue
            if ev_tier == "trending" and cluster_subcat in _EXCLUDED_TRENDING_SUBCATEGORIES:
                continue
            if (cluster_dists & event_dists) or is_national_or_dhaka:
                geo_ev_tokens.append(event_tokens)
        if not geo_ev_tokens:
            continue
        cluster_tokens = _extract_bilingual_entity_tokens(
            headline_en, headline_bn, summary_en, summary_bn
        )
        if not cluster_tokens:
            continue
        if any(cluster_tokens & ev_tokens for ev_tokens in geo_ev_tokens):
            qualifying.append(c_idx)
    return qualifying


async def _fetch_cluster_centroids(
    session: AsyncSession,
    cluster_ids: Sequence[UUID] | set[UUID],
    target: dict[UUID, Any],
) -> None:
    """Batch-fetch NewsClusterVector.centroid_embedding for missing cluster IDs into target."""
    missing = [cid for cid in dict.fromkeys(cluster_ids) if cid not in target]
    if not missing:
        return
    rows = (
        await session.execute(
            select(
                NewsClusterVector.cluster_id,
                NewsClusterVector.centroid_embedding,
            ).where(
                NewsClusterVector.cluster_id.in_(missing),
                NewsClusterVector.centroid_embedding.is_not(None),
            )
        )
    ).all()
    for cid, vec in rows:
        if vec is not None:
            target[cid] = vec


async def sync_developing_events(
    session: AsyncSession,
    *,
    now_utc: datetime | None = None,
    allow_llm: bool = True,
    lifecycle_only: bool = False,
    commit_before_llm: bool = False,
) -> dict[str, int]:
    """Attach eligible clusters, promote qualifying events, refresh scores, and emit SSE."""
    dev_t0 = time.monotonic()
    now = _ensure_utc(now_utc or datetime.now(UTC))
    archive_cutoff = now - timedelta(days=settings.EVENT_ARCHIVE_AFTER_DAYS)
    stats = {
        "attached_clusters": 0,
        "promoted_events": 0,
        "updated_events": 0,
        "retired_events": 0,
    }

    all_open_events = list(
        (
            await session.execute(
                select(DevelopingEvent).where(
                    DevelopingEvent.status.in_(("developing", "monitoring"))
                )
            )
        )
        .scalars()
        .all()
    )
    active_events = [ev for ev in all_open_events if not ev.is_force_retired]
    active_by_id = {ev.id: ev for ev in active_events}

    attached_event_ids: set[UUID] = set()
    centroid_by_cluster_id: dict[UUID, Any] = {}
    promoted_event_ids: set[UUID] = set()
    promoted_pairs: list[tuple[DevelopingEvent, list[NewsCluster]]] = []
    promoted_source_stats_by_ev: dict[
        UUID, tuple[dict[str, int], dict[UUID, list[str]], list[dict[str, Any]]]
    ] = {}
    emitted_upserted_ids: set[UUID] = set()
    emitted_retired_ids: set[UUID] = set()
    policy_before = await get_developing_event_policy(session)
    auto_before = await get_auto_live_event_ids(session, policy_before)
    auto_step_c_before: set[UUID] = set(auto_before)

    active_profile = get_llm_profile(
        settings.LLM_PROFILE,
        settings.CLOUD_LLM_MODEL,
        task_models=settings.llm_task_models,
    )
    concurrency = settings.effective_summary_concurrency(active_profile)
    lead_model = (active_profile.lanes.get("summarizer") or [settings.CLOUD_LLM_MODEL])[0]
    lead_spec = get_model_spec(lead_model, active_profile)
    batch_items, batch_chars = settings.effective_summary_batch_limits(lead_spec)
    event_batch_items = min(4, batch_items)
    api_key = settings.LLM_API_KEY.strip()
    use_batch_concurrent = (
        allow_llm
        and synthesize_event_dossier_llm is _DEFAULT_SYNTHESIZE_EVENT_DOSSIER_LLM
        and bool(api_key)
        and (commit_before_llm or concurrency > 1 or event_batch_items > 1)
    )

    if not lifecycle_only:
        eligible_unattached = list(
            (
                await session.execute(
                    select(NewsCluster)
                    .options(*_DEFERRED_CLUSTER_COLS)
                    .where(
                        NewsCluster.developing_event_id.is_(None),
                        NewsCluster.content_type == "news",
                        NewsCluster.is_seeded_mock.is_(False),
                        NewsCluster.event_membership_locked.is_(False),
                        NewsCluster.event_time >= archive_cutoff,
                    )
                    .order_by(NewsCluster.event_time.asc(), NewsCluster.created_at.asc())
                )
            )
            .scalars()
            .all()
        )

        # Step A1: Lineage attachment via parent_cluster_id chain
        known_cluster_events: dict[UUID, UUID | None] = {}
        known_cluster_parents: dict[UUID, UUID | None] = {
            c.id: c.parent_cluster_id for c in eligible_unattached
        }
        known_cluster_locked: dict[UUID, bool] = {
            c.id: bool(c.event_membership_locked) for c in eligible_unattached
        }
        if eligible_unattached:
            parent_ids = {
                c.parent_cluster_id
                for c in eligible_unattached
                if c.parent_cluster_id is not None
            }
            frontier = set(parent_ids) - set(known_cluster_parents.keys())
            for _ in range(10):
                if not frontier:
                    break
                rows = (
                    await session.execute(
                        select(
                            NewsCluster.id,
                            NewsCluster.developing_event_id,
                            NewsCluster.parent_cluster_id,
                            NewsCluster.event_membership_locked,
                        ).where(NewsCluster.id.in_(frontier))
                    )
                ).all()
                next_frontier: set[UUID] = set()
                for cid, dev_id, pid, is_locked in rows:
                    known_cluster_events[cid] = dev_id
                    known_cluster_parents[cid] = pid
                    known_cluster_locked[cid] = bool(is_locked)
                    if pid is not None and pid not in known_cluster_parents:
                        next_frontier.add(pid)
                frontier = next_frontier

        def resolve_active_ancestor_event(cluster: NewsCluster) -> UUID | None:
            curr: UUID | None = cluster.parent_cluster_id
            seen: set[UUID] = {cluster.id}
            for _ in range(10):
                if curr is None or curr in seen:
                    return None
                seen.add(curr)
                ev_id = known_cluster_events.get(curr)
                if ev_id is not None and ev_id in active_by_id:
                    return ev_id
                if known_cluster_locked.get(curr) and ev_id is None:
                    return None
                curr = known_cluster_parents.get(curr)
            return None

        def propagate_step_a1_lineage() -> None:
            if not eligible_unattached or not active_by_id:
                return
            changed = True
            while changed:
                changed = False
                for c in eligible_unattached:
                    if c.developing_event_id is not None:
                        continue
                    ev_id = resolve_active_ancestor_event(c)
                    if ev_id is not None:
                        c.developing_event_id = ev_id
                        known_cluster_events[c.id] = ev_id
                        attached_event_ids.add(ev_id)
                        stats["attached_clusters"] += 1
                        changed = True

        propagate_step_a1_lineage()

        # Step A2: Event-centroid & entity-anchor attachment (pre-filter before lazy vec fetch)
        active_centroid_events = [
            ev
            for ev in active_events
            if ev.centroid_embedding is not None
            and _ensure_utc(ev.last_development_at) >= archive_cutoff
        ]
        unattached_candidates = [
            (idx, c)
            for idx, c in enumerate(eligible_unattached)
            if c.developing_event_id is None
        ]
        if unattached_candidates and active_centroid_events:
            cluster_meta = [
                (
                    idx,
                    {
                        d
                        for d in [c.district_id, *(c.mentioned_district_ids or [])]
                        if d
                    },
                    (c.location_precision == "National")
                    or (c.district_id == DHAKA_DISTRICT_ID),
                    c.headline_en or "",
                    c.headline_bn or "",
                    c.summary_en or "",
                    c.summary_bn or "",
                    c.subcategory or "",
                    c.category or "",
                )
                for idx, c in unattached_candidates
            ]
            event_meta = [
                (
                    set(ev.affected_district_ids or []),
                    set(ev.entity_anchors or []),
                    ev.sensitivity_tier or "",
                    ev.primary_category or "",
                )
                for ev in active_centroid_events
            ]
            qualifying_indices = await asyncio.to_thread(
                _filter_step_a2_candidates_sync,
                cluster_meta,
                event_meta,
            )
            if qualifying_indices:
                qual_cids = [eligible_unattached[idx].id for idx in qualifying_indices]
                root_cids = [
                    ev.root_cluster_id
                    for ev in active_centroid_events
                    if ev.root_cluster_id is not None
                ]
                await _fetch_cluster_centroids(
                    session, [*qual_cids, *root_cids], centroid_by_cluster_id
                )
                cluster_snapshots = [
                    (
                        idx,
                        centroid_by_cluster_id[c.id],
                        {
                            d
                            for d in [c.district_id, *(c.mentioned_district_ids or [])]
                            if d
                        },
                        (c.location_precision == "National")
                        or (c.district_id == DHAKA_DISTRICT_ID),
                        c.headline_en or "",
                        c.headline_bn or "",
                        c.summary_en or "",
                        c.summary_bn or "",
                        c.subcategory or "",
                        c.category or "",
                        c.event_time,
                        c.district_id,
                        tuple(c.mentioned_district_ids or ()),
                    )
                    for idx in qualifying_indices
                    if (c := eligible_unattached[idx]).id in centroid_by_cluster_id
                ]
                if cluster_snapshots:
                    event_snapshots = [
                        (
                            ev_idx,
                            ev.centroid_embedding,
                            set(ev.affected_district_ids or []),
                            set(ev.entity_anchors or []),
                            ev.sensitivity_tier or "",
                            ev.primary_category or "",
                            ev.last_development_at,
                            (
                                centroid_by_cluster_id.get(ev.root_cluster_id)
                                if ev.root_cluster_id is not None
                                else None
                            ),
                            ev.title_en or "",
                            ev.title_bn or "",
                            ev.situation_summary_en or "",
                            ev.situation_summary_bn or "",
                            ev.primary_district_id,
                        )
                        for ev_idx, ev in enumerate(active_centroid_events)
                    ]
                    matched_pairs = await asyncio.to_thread(
                        _match_unattached_clusters_to_events_sync,
                        cluster_snapshots,
                        event_snapshots,
                    )
                    if matched_pairs:
                        for c_idx, ev_idx in matched_pairs:
                            c = eligible_unattached[c_idx]
                            best_ev = active_centroid_events[ev_idx]
                            c.developing_event_id = best_ev.id
                            known_cluster_events[c.id] = best_ev.id
                            attached_event_ids.add(best_ev.id)
                            stats["attached_clusters"] += 1
                        # Re-run Step A1 so children of Step A2-attached parents attach too
                        propagate_step_a1_lineage()

        if stats["attached_clusters"] > 0:
            await session.flush()

        emit(
            StageEvent(
                stage="developing_events",
                status="progress",
                current=1,
                total=3,
                detail=f"attached={stats['attached_clusters']}",
                elapsed_s=time.monotonic() - dev_t0,
            )
        )

        # Step B: Evaluate remaining unattached components for Two-Tier promotion
        def _has_blocked_external_ancestor(cluster: NewsCluster) -> bool:
            curr: UUID | None = cluster.parent_cluster_id
            seen: set[UUID] = {cluster.id}
            for _ in range(10):
                if curr is None or curr in seen:
                    return False
                seen.add(curr)
                if known_cluster_locked.get(curr):
                    return True
                ev_id = known_cluster_events.get(curr)
                if ev_id is not None and ev_id not in active_by_id:
                    return True
                curr = known_cluster_parents.get(curr)
            return False

        remaining_unattached = [
            c
            for c in eligible_unattached
            if c.developing_event_id is None and not _has_blocked_external_ancestor(c)
        ]
        all_components = _connected_unattached_components(remaining_unattached)
        candidate_components = [
            comp for comp in all_components if _component_can_possibly_promote(comp)
        ]
        candidate_cids = [c.id for comp in candidate_components for c in comp]
        candidate_articles_by_cid = (
            await list_clusters_articles_bulk(
                session,
                candidate_cids,
                include_wire_duplicates=True,
                include_embeddings=False,
                include_body=False,
            )
            if candidate_cids
            else {}
        )

        qualifying_promotions: list[
            tuple[
                str,
                str | None,
                list[NewsCluster],
                tuple[dict[str, int], dict[UUID, list[str]], list[dict[str, Any]]],
            ]
        ] = []
        for component in candidate_components:
            comp_rows = [
                pair for c in component for pair in candidate_articles_by_cid.get(c.id, ())
            ]
            source_stats = _aggregate_cluster_source_stats(component, comp_rows)
            breakdown, _, _ = source_stats
            eligibility = classify_event_cluster_eligibility(
                component,
                unique_original_sources_count=int(breakdown.get("unique_original_count", 0) or 0),
            )
            if eligibility is None:
                continue
            tier, alert_cat = eligibility
            ordered_comp = sorted(component, key=_cluster_sort_key)
            qualifying_promotions.append((tier, alert_cat, ordered_comp, source_stats))

        if qualifying_promotions:
            promoted_cids = [
                c.id
                for _t, _ac, ordered_comp, _ss in qualifying_promotions
                for c in ordered_comp
            ]
            await _fetch_cluster_centroids(session, promoted_cids, centroid_by_cluster_id)

        for tier, alert_cat, ordered_comp, source_stats in qualifying_promotions:
            ev = DevelopingEvent(
                id=uuid4(),
                status="developing",
                sensitivity_tier=tier,
                primary_category=ordered_comp[-1].category,
                alert_category=alert_cat,
                title_en="",
                title_bn="",
                situation_summary_en="",
                situation_summary_bn="",
                fact_attributions=[],
                affected_district_ids=[],
                started_at=ordered_comp[0].event_time,
                last_development_at=ordered_comp[-1].event_time,
                entity_anchors=[],
                is_approved=False,
            )
            promoted_event_ids.add(ev.id)
            promoted_source_stats_by_ev[ev.id] = source_stats
            if use_batch_concurrent:
                promoted_pairs.append((ev, ordered_comp))
            else:
                session.add(ev)
                await session.flush()
                for c in ordered_comp:
                    c.developing_event_id = ev.id
                await session.flush()
                await recompute_event_aggregates(
                    session,
                    ev,
                    now_utc=now,
                    allow_llm=allow_llm,
                    preloaded_clusters=ordered_comp,
                    preloaded_source_stats=source_stats,
                    centroid_by_cluster_id=centroid_by_cluster_id,
                )
                _, _, sources = source_stats
                promo_policy = await get_developing_event_policy(session)
                promo_auto_ids = await get_auto_live_event_ids(session, promo_policy)
                ev_is_public = (
                    bool(ev.is_approved)
                    or promo_policy.mode == "open"
                    or (promo_policy.mode == "autopilot" and ev.id in promo_auto_ids)
                )
                await _emit_event_outbox(
                    session,
                    ev,
                    ordered_comp,
                    sources,
                    retired=False,
                    is_public=ev_is_public,
                )
                if ev_is_public:
                    emitted_upserted_ids.add(ev.id)
                stats["promoted_events"] += 1
    else:
        emit(
            StageEvent(
                stage="developing_events",
                status="progress",
                current=1,
                total=3,
                detail="lifecycle_only",
                elapsed_s=time.monotonic() - dev_t0,
            )
        )

    existing_events = all_open_events

    non_promoted_ev_ids = [ev.id for ev in existing_events if ev.id not in promoted_event_ids]
    clusters_by_event_id: dict[UUID, list[NewsCluster]] = {
        ev_id: [] for ev_id in non_promoted_ev_ids
    }
    if non_promoted_ev_ids:
        existing_member_clusters = (
            (
                await session.execute(
                    select(NewsCluster)
                    .options(*_DEFERRED_CLUSTER_COLS)
                    .where(NewsCluster.developing_event_id.in_(non_promoted_ev_ids))
                )
            )
            .scalars()
            .all()
        )
        for cl in existing_member_clusters:
            if (
                cl.developing_event_id is not None
                and cl.developing_event_id in clusters_by_event_id
            ):
                clusters_by_event_id[cl.developing_event_id].append(cl)

    all_member_cids = [
        cl.id for cl_list in clusters_by_event_id.values() for cl in cl_list
    ]
    existing_articles_by_cid = (
        await list_clusters_articles_bulk(
            session,
            all_member_cids,
            include_wire_duplicates=True,
            include_embeddings=False,
            include_body=False,
        )
        if all_member_cids
        else {}
    )
    existing_source_stats_by_ev: dict[
        UUID, tuple[dict[str, int], dict[UUID, list[str]], list[dict[str, Any]]]
    ] = {}
    for ev_id, ev_clusters in clusters_by_event_id.items():
        ordered_ev_clusters = sorted(ev_clusters, key=_cluster_sort_key)
        clusters_by_event_id[ev_id] = ordered_ev_clusters
        ev_rows = [
            pair for cl in ordered_ev_clusters for pair in existing_articles_by_cid.get(cl.id, ())
        ]
        existing_source_stats_by_ev[ev_id] = _aggregate_cluster_source_stats(
            ordered_ev_clusters, ev_rows
        )

    # Pre-fetch centroid embeddings ONLY for member clusters of events needing centroid recompute.
    centroid_needed_cids: list[UUID] = []
    for ev in existing_events:
        if ev.id in promoted_event_ids:
            continue
        ordered_c = clusters_by_event_id.get(ev.id, [])
        if not ordered_c:
            continue
        old_count = int(ev.cluster_count or 0)
        old_last = _ensure_utc(ev.last_development_at) if ev.last_development_at else None
        old_upd = _ensure_utc(ev.updated_at) if ev.updated_at else now
        last_dev_t = ordered_c[-1].event_time
        upd_newer = any(
            _ensure_utc(c.updated_at) > old_upd
            for c in ordered_c
            if getattr(c, "updated_at", None) is not None
        )
        if (
            ev.id in attached_event_ids
            or ev.centroid_embedding is None
            or old_count != len(ordered_c)
            or old_last != _ensure_utc(last_dev_t)
            or ev.root_cluster_id != ordered_c[0].id
            or ev.latest_cluster_id != ordered_c[-1].id
            or upd_newer
        ):
            centroid_needed_cids.extend(c.id for c in ordered_c)
    if centroid_needed_cids:
        await _fetch_cluster_centroids(session, centroid_needed_cids, centroid_by_cluster_id)

    all_outbox_dist_ids: set[str] = set()
    for ev in existing_events:
        if ev.primary_district_id:
            all_outbox_dist_ids.add(ev.primary_district_id)
    for cl_list in clusters_by_event_id.values():
        for cl in cl_list:
            if cl.district_id:
                all_outbox_dist_ids.add(cl.district_id)
    for _ev, ordered_comp in promoted_pairs:
        for cl in ordered_comp:
            if cl.district_id:
                all_outbox_dist_ids.add(cl.district_id)
    shared_districts_by_id: dict[str, District] = {}
    if all_outbox_dist_ids:
        dist_rows = (
            (
                await session.execute(
                    select(District).where(District.id.in_(all_outbox_dist_ids))
                )
            )
            .scalars()
            .all()
        )
        shared_districts_by_id = {d.id: d for d in dist_rows}

    precomputed_dossiers: dict[UUID, tuple[str, str, str, str, list[dict[str, Any]]]] = {}
    attempted_event_ids: set[UUID] = set()
    batch_llm_skipped = False
    promoted_comp_ids: dict[UUID, list[UUID]] = {
        ev.id: [c.id for c in ordered_comp] for ev, ordered_comp in promoted_pairs
    }

    if use_batch_concurrent:
        budget_ok = True
        if active_profile.enforce_usd_budget:
            today_spend = await get_today_llm_spend_usd(session)
            if today_spend >= settings.DAILY_LLM_BUDGET_USD:
                budget_ok = False
                batch_llm_skipped = True
                emit(
                    LlmCallEvent(
                        caller="developing_events",
                        model=lead_model,
                        status="budget_skip",
                        items=max(1, len(promoted_pairs)),
                        detail=f"${today_spend:.4f} >= ${settings.DAILY_LLM_BUDGET_USD:.2f}",
                    )
                )

        if budget_ok:
            dirty_event_clusters: list[
                tuple[DevelopingEvent, list[NewsCluster], list[dict[str, Any]]]
            ] = []
            for ev, ordered_comp in promoted_pairs:
                if not ev.is_manual_title or not ev.is_manual_summary:
                    _, _, sources = promoted_source_stats_by_ev[ev.id]
                    dirty_event_clusters.append((ev, ordered_comp, sources))

            for ev in existing_events:
                if ev.id in promoted_event_ids:
                    continue
                if ev.is_force_retired or ev.status in ("resolved", "archived"):
                    continue
                if ev.is_manual_title and ev.is_manual_summary:
                    continue
                ordered = clusters_by_event_id.get(ev.id, [])
                if not ordered:
                    continue
                last_dev = ordered[-1].event_time
                if (now - _ensure_utc(last_dev)) > timedelta(
                    days=settings.EVENT_ARCHIVE_AFTER_DAYS
                ):
                    continue
                old_cluster_count = int(ev.cluster_count)
                old_last_dev = (
                    _ensure_utc(ev.last_development_at) if ev.last_development_at else None
                )
                old_updated_at = _ensure_utc(ev.updated_at) if ev.updated_at else now
                cluster_updated_newer = any(
                    _ensure_utc(c.updated_at) > old_updated_at
                    for c in ordered
                    if getattr(c, "updated_at", None) is not None
                )
                missing_title = not ev.is_manual_title and (
                    not (ev.title_en or "").strip() or not (ev.title_bn or "").strip()
                )
                missing_summary = not ev.is_manual_summary and (
                    not (ev.situation_summary_en or "").strip()
                    or not (ev.situation_summary_bn or "").strip()
                )
                is_dirty = (
                    missing_title
                    or missing_summary
                    or old_cluster_count != len(ordered)
                    or old_last_dev != _ensure_utc(last_dev)
                    or cluster_updated_newer
                )
                if is_dirty:
                    _, _, sources = existing_source_stats_by_ev[ev.id]
                    dirty_event_clusters.append((ev, ordered, sources))

            if dirty_event_clusters:
                district_names: dict[str, str] = {
                    did: d.name_en for did, d in shared_districts_by_id.items()
                }

                dossier_inputs: list[EventDossierInput] = []
                for ev, ordered_c, sources in dirty_event_clusters:
                    attempted_event_ids.add(ev.id)
                    dossier_inputs.append(
                        EventDossierInput(
                            event_id=ev.id,
                            sensitivity_tier=ev.sensitivity_tier,
                            primary_category=ev.primary_category,
                            steps=_build_event_dossier_snapshots(ordered_c, district_names),
                            sources=sources,
                            latest_headline_en=ordered_c[-1].headline_en,
                            latest_headline_bn=ordered_c[-1].headline_bn,
                        )
                    )

                ev_batches = slice_event_dossier_batches(
                    dossier_inputs,
                    max_items=event_batch_items,
                    max_chars=batch_chars,
                )
                sem = asyncio.Semaphore(concurrency)

                async def _run_ev_batch(
                    batch: list[EventDossierInput],
                ) -> tuple[
                    dict[UUID, tuple[str, str, str, str, list[dict[str, Any]]]],
                    list[LlmUsageRecord],
                    list[tuple[str, datetime]],
                ]:
                    async with sem:
                        return await synthesize_event_dossier_batch_llm(
                            batch,
                            profile=active_profile,
                            api_key=api_key,
                            cooldown_wait_cap_s=active_profile.summary_cooldown_wait_cap_s,
                        )

                if commit_before_llm and hasattr(session, "commit"):
                    await session.commit()

                batch_outputs = await asyncio.gather(
                    *(_run_ev_batch(b) for b in ev_batches),
                    return_exceptions=True,
                )
                all_usage_recs: list[LlmUsageRecord] = []
                all_exh_list: list[tuple[str, datetime]] = []
                for out in batch_outputs:
                    if isinstance(out, Exception):
                        logger.warning("Concurrent event dossier batch failed: %s", out)
                        continue
                    res_map, usage_recs, exh_list = out
                    precomputed_dossiers.update(res_map)
                    all_usage_recs.extend(usage_recs)
                    all_exh_list.extend(exh_list)

                if all_usage_recs or all_exh_list:
                    try:
                        async with _maybe_savepoint(session):
                            for u in all_usage_recs:
                                await persist_model_usage_safe(
                                    session,
                                    profile_name=active_profile.name,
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
                            for exh_model, until_utc in all_exh_list:
                                await persist_model_exhausted_safe(
                                    session,
                                    profile_name=active_profile.name,
                                    api_key=api_key,
                                    model=exh_model,
                                    exhausted_until=until_utc,
                                )
                        if commit_before_llm and hasattr(session, "commit"):
                            await session.commit()
                    except Exception as ledger_exc:
                        if not commit_before_llm and not getattr(session, "is_active", True):
                            logger.warning(
                                "Developing-event batch LLM ledger write invalidated caller "
                                "transaction: %s",
                                ledger_exc,
                            )
                            raise
                        did_rollback = False
                        if (
                            not getattr(session, "is_active", True)
                            or (
                                commit_before_llm
                                and callable(getattr(session, "in_transaction", None))
                                and session.in_transaction()
                            )
                        ) and hasattr(session, "rollback"):
                            await session.rollback()
                            did_rollback = True
                        logger.warning(
                            "Failed to persist developing-event batch LLM usage: %s",
                            ledger_exc,
                        )
                        if did_rollback:
                            if all_outbox_dist_ids:
                                dist_rows = (
                                    (
                                        await session.execute(
                                            select(District).where(
                                                District.id.in_(all_outbox_dist_ids)
                                            )
                                        )
                                    )
                                    .scalars()
                                    .all()
                                )
                                shared_districts_by_id = {d.id: d for d in dist_rows}
                            if non_promoted_ev_ids:
                                refreshed_existing = (
                                    (
                                        await session.execute(
                                            select(NewsCluster)
                                            .options(*_DEFERRED_CLUSTER_COLS)
                                            .where(
                                                NewsCluster.developing_event_id.in_(
                                                    non_promoted_ev_ids
                                                )
                                            )
                                        )
                                    )
                                    .scalars()
                                    .all()
                                )
                                clusters_by_event_id = {
                                    ev_id: [] for ev_id in non_promoted_ev_ids
                                }
                                for cl in refreshed_existing:
                                    if (
                                        cl.developing_event_id is not None
                                        and cl.developing_event_id in clusters_by_event_id
                                    ):
                                        clusters_by_event_id[cl.developing_event_id].append(cl)
                                for ev_id, ev_clusters in clusters_by_event_id.items():
                                    clusters_by_event_id[ev_id] = sorted(
                                        ev_clusters, key=_cluster_sort_key
                                    )
                            all_promoted_cids = [
                                cid
                                for cid_list in promoted_comp_ids.values()
                                for cid in cid_list
                            ]
                            if all_promoted_cids:
                                reloaded_promoted = {
                                    cl.id: cl
                                    for cl in (
                                        await session.execute(
                                            select(NewsCluster)
                                            .options(*_DEFERRED_CLUSTER_COLS)
                                            .where(NewsCluster.id.in_(all_promoted_cids))
                                        )
                                    )
                                    .scalars()
                                    .all()
                                }
                                reloaded_pairs = [
                                    (
                                        ev,
                                        sorted(
                                            [
                                                reloaded_promoted[cid]
                                                for cid in promoted_comp_ids.get(ev.id, ())
                                                if cid in reloaded_promoted
                                            ],
                                            key=_cluster_sort_key,
                                        ),
                                    )
                                    for ev, _old_comp in promoted_pairs
                                ]
                                promoted_pairs = [
                                    (ev, comp) for ev, comp in reloaded_pairs if comp
                                ]

                if commit_before_llm and hasattr(session, "commit"):
                    policy_after_commit = await get_developing_event_policy(session)
                    auto_step_c_before = await get_auto_live_event_ids(
                        session, policy_after_commit
                    )

        for ev, ordered_comp in promoted_pairs:
            session.add(ev)
            await session.flush()
            for c in ordered_comp:
                c.developing_event_id = ev.id
            await session.flush()
            source_stats = promoted_source_stats_by_ev[ev.id]
            await recompute_event_aggregates(
                session,
                ev,
                now_utc=now,
                allow_llm=allow_llm,
                batch_llm_attempted=batch_llm_skipped or ev.id in attempted_event_ids,
                precomputed_synthesis=precomputed_dossiers.get(ev.id),
                preloaded_clusters=ordered_comp,
                preloaded_source_stats=source_stats,
                centroid_by_cluster_id=centroid_by_cluster_id,
            )
            _, _, sources = source_stats
            promo_policy = await get_developing_event_policy(session)
            promo_auto_ids = await get_auto_live_event_ids(session, promo_policy)
            ev_is_public = (
                bool(ev.is_approved)
                or promo_policy.mode == "open"
                or (promo_policy.mode == "autopilot" and ev.id in promo_auto_ids)
            )
            await _emit_event_outbox(
                session,
                ev,
                ordered_comp,
                sources,
                retired=False,
                districts_by_id=shared_districts_by_id,
                is_public=ev_is_public,
            )
            if ev_is_public:
                emitted_upserted_ids.add(ev.id)
            stats["promoted_events"] += 1

    emit(
        StageEvent(
            stage="developing_events",
            status="progress",
            current=2,
            total=3,
            detail=f"promoted={stats['promoted_events']}",
            elapsed_s=time.monotonic() - dev_t0,
        )
    )

    # Step C: Refresh all existing non-archived events
    step_c_policy = await get_developing_event_policy(session)
    step_c_auto_before = await get_auto_live_event_ids(session, step_c_policy)
    auto_step_c_before |= step_c_auto_before
    for ev_id in non_promoted_ev_ids:
        fresh_ev = (
            await session.execute(
                select(DevelopingEvent)
                .where(DevelopingEvent.id == ev_id)
                .execution_options(populate_existing=True)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if fresh_ev is None:
            continue
        ev = fresh_ev
        if ev.is_force_retired or ev.status in ("resolved", "archived"):
            continue

        was_public_before = (
            bool(ev.is_approved)
            or step_c_policy.mode == "open"
            or (step_c_policy.mode == "autopilot" and ev.id in step_c_auto_before)
        )
        prev_status = ev.status
        prev_tier = ev.sensitivity_tier
        prev_rev = int(ev.current_revision_no or 1)
        prev_count = int(ev.cluster_count)
        prev_last = _ensure_utc(ev.last_development_at)

        member_clusters = clusters_by_event_id.get(ev.id, [])
        ev_source_stats = existing_source_stats_by_ev.get(ev.id)
        await recompute_event_aggregates(
            session,
            ev,
            now_utc=now,
            allow_llm=allow_llm,
            batch_llm_attempted=(
                use_batch_concurrent or batch_llm_skipped or ev.id in attempted_event_ids
            ),
            precomputed_synthesis=precomputed_dossiers.get(ev.id),
            preloaded_clusters=member_clusters,
            preloaded_source_stats=ev_source_stats,
            flush=False,
            centroid_by_cluster_id=centroid_by_cluster_id,
        )

        retired_now = ev.status in ("resolved", "archived") and prev_status in (
            "developing",
            "monitoring",
        )
        updated_now = (
            ev.id in attached_event_ids
            or ev.sensitivity_tier != prev_tier
            or int(ev.current_revision_no or 1) != prev_rev
            or int(ev.cluster_count) != prev_count
            or _ensure_utc(ev.last_development_at) != prev_last
            or (prev_status != ev.status and ev.status in ("developing", "monitoring"))
        )
        if not retired_now and not updated_now:
            continue

        await session.flush()
        _, _, sources = ev_source_stats or ({}, {}, [])
        if retired_now:
            emit_public = was_public_before
        else:
            step_c_auto_now = await get_auto_live_event_ids(session, step_c_policy)
            emit_public = (
                bool(ev.is_approved)
                or step_c_policy.mode == "open"
                or (step_c_policy.mode == "autopilot" and ev.id in step_c_auto_now)
            )
        await _emit_event_outbox(
            session,
            ev,
            member_clusters,
            sources,
            retired=retired_now,
            districts_by_id=shared_districts_by_id,
            is_public=emit_public,
        )
        if emit_public:
            if retired_now:
                emitted_retired_ids.add(ev.id)
            else:
                emitted_upserted_ids.add(ev.id)
        if retired_now:
            stats["retired_events"] += 1
        else:
            stats["updated_events"] += 1

    await session.flush()

    policy_after = await get_developing_event_policy(session)
    auto_after = await get_auto_live_event_ids(session, policy_after)
    auto_seen_before = auto_before | auto_step_c_before

    evicted_ids = [
        ev_id
        for ev_id in (auto_seen_before - auto_after)
        if ev_id not in emitted_retired_ids
    ]
    for ev_id in evicted_ids:
        ev_row = await session.get(DevelopingEvent, ev_id, populate_existing=True)
        if ev_row is None:
            continue
        still_public = (
            not ev_row.is_force_retired
            and ev_row.status in ("developing", "monitoring")
            and (
                bool(ev_row.is_approved)
                or policy_after.mode == "open"
                or (policy_after.mode == "autopilot" and ev_row.id in auto_after)
            )
        )
        if still_public:
            continue
        ev_clusters = clusters_by_event_id.get(ev_id)
        if ev_clusters is None:
            ev_clusters = list(
                (
                    await session.execute(
                        select(NewsCluster)
                        .options(*_DEFERRED_CLUSTER_COLS)
                        .where(NewsCluster.developing_event_id == ev_id)
                    )
                )
                .scalars()
                .all()
            )
        await retire_incident_alerts_for_refs(
            session,
            [f"event:{ev_id}"],
            now_utc=now,
        )
        await _emit_event_outbox(
            session,
            ev_row,
            ev_clusters,
            [],
            retired=True,
            districts_by_id=shared_districts_by_id,
            is_public=True,
        )
        emitted_retired_ids.add(ev_id)

    backfilled_ids = [
        ev_id
        for ev_id in (auto_after - auto_seen_before)
        if ev_id not in emitted_upserted_ids
    ]
    for ev_id in backfilled_ids:
        ev_row = await session.get(DevelopingEvent, ev_id, populate_existing=True)
        if (
            ev_row is None
            or ev_row.is_force_retired
            or ev_row.status not in ("developing", "monitoring")
        ):
            continue
        ev_clusters = clusters_by_event_id.get(ev_id)
        if ev_clusters is None:
            ev_clusters = sorted(
                (
                    await session.execute(
                        select(NewsCluster)
                        .options(*_DEFERRED_CLUSTER_COLS)
                        .where(NewsCluster.developing_event_id == ev_id)
                    )
                )
                .scalars()
                .all(),
                key=_cluster_sort_key,
            )
        if ev_id in existing_source_stats_by_ev:
            _, _, ev_sources = existing_source_stats_by_ev[ev_id]
        elif ev_id in promoted_source_stats_by_ev:
            _, _, ev_sources = promoted_source_stats_by_ev[ev_id]
        else:
            ev_cids = [c.id for c in ev_clusters]
            art_map = (
                await list_clusters_articles_bulk(
                    session,
                    ev_cids,
                    include_wire_duplicates=True,
                    include_embeddings=False,
                    include_body=False,
                )
                if ev_cids
                else {}
            )
            ev_rows = [pair for c in ev_clusters for pair in art_map.get(c.id, ())]
            _, _, ev_sources = _aggregate_cluster_source_stats(ev_clusters, ev_rows)
        await _emit_event_outbox(
            session,
            ev_row,
            ev_clusters,
            ev_sources,
            retired=False,
            districts_by_id=shared_districts_by_id,
            is_public=True,
        )
        emitted_upserted_ids.add(ev_id)

    await session.flush()

    emit(
        StageEvent(
            stage="developing_events",
            status="progress",
            current=3,
            total=3,
            detail=f"updated={stats['updated_events']} retired={stats['retired_events']}",
            elapsed_s=time.monotonic() - dev_t0,
        )
    )
    return stats
