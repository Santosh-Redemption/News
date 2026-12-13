"""Fact-diff-gated bilingual summarizer, citation verifier, and outbox emitter."""

from __future__ import annotations

import asyncio  # noqa: F401  # retained for test monkeypatch compatibility
import inspect
import logging
import re
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import instructor
import litellm
from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db.models import (
    ClusterRevision,
    District,
    NewsArticle,
    NewsCluster,
    Outlet,
    Upazila,
)
from app.db.repositories import (
    get_today_llm_spend_usd,
    insert_outbox_event,
    list_cluster_articles,
    list_cluster_revisions,
    record_llm_usage,
)
from app.pipeline.classifier import NEWS_CATEGORIES
from app.pipeline.ingest import minhash_from_bytes
from app.pipeline.llm_profiles import get_llm_profile, get_model_spec
from app.pipeline.llm_utils import (
    acquire_model_slot,
    build_instructor_client,
    build_llm_request_kwargs,
    estimate_messages_tokens,
    get_model_daily_exhausted_until,
    persist_model_exhausted_safe,
    persist_model_usage_safe,
    record_model_error,
    record_model_success,
    resolve_instructor_mode,
    select_candidates_for_task,
)
from app.pipeline.pair_verifier import extract_significant_numbers
from app.pipeline.corroboration import count_original_outlets_and_breakdown
from app.worker_telemetry import LlmCallEvent, emit

logger = logging.getLogger(__name__)
litellm.drop_params = True
BST = ZoneInfo("Asia/Dhaka")
_VALID_NEWS_CATEGORIES = frozenset(NEWS_CATEGORIES)

_FALLBACK_INPUT_PRICE_PER_1M = 0.15
_FALLBACK_OUTPUT_PRICE_PER_1M = 0.60
_BRACKET_TAG_RE = re.compile(r"\[([^\[\]]+)\]")
_SENTENCE_SPLIT_RE = re.compile(r"(?<=[।.!?])\s+")

_LLM_FAILURE_THRESHOLD = 3
_LLM_COOLDOWN_SECONDS = 60.0
_llm_consecutive_failures = 0
_llm_cooldown_until = 0.0


class _LlmClaimItem(BaseModel):
    claim_en: str
    claim_bn: str
    outlet_ids: list[str] = Field(default_factory=list)
    supporting_quotes: dict[str, str] = Field(default_factory=dict)


class _LlmClusterSummary(BaseModel):
    headline_en: str
    headline_bn: str
    summary_en: str
    summary_bn: str
    what_changed_en: str
    what_changed_bn: str
    claims: list[_LlmClaimItem] = Field(default_factory=list)
    suggested_category: str | None = None
    suggested_subcategory: str | None = None
    event_time_phrase: str | None = None
    location_phrase: str | None = None


@dataclass(slots=True)
class SummarySynthesisResult:
    """Structured summary, revision delta, and citation-verified attributions."""

    headline_en: str
    headline_bn: str
    summary_en: str
    summary_bn: str
    what_changed_en: str
    what_changed_bn: str
    fact_attributions: list[dict[str, Any]]
    used_llm: bool
    suggested_category: str | None = None
    suggested_subcategory: str | None = None
    event_time_phrase: str | None = None
    location_phrase: str | None = None


def _clean_optional_text(value: str | None) -> str | None:
    """Strip optional LLM text field and coerce blank values to None."""
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned or None


def _normalize_llm_suggestions(
    parsed: _LlmClusterSummary,
) -> tuple[str | None, str | None, str | None, str | None]:
    """Validate optional LLM verification fields against closed enums without inventing data."""
    raw_cat = _clean_optional_text(parsed.suggested_category)
    suggested_category = (
        raw_cat.lower()
        if raw_cat is not None and raw_cat.lower() in _VALID_NEWS_CATEGORIES
        else None
    )
    raw_sub = _clean_optional_text(parsed.suggested_subcategory)
    suggested_subcategory = raw_sub.lower()[:32] if raw_sub is not None else None
    event_time_phrase = _clean_optional_text(parsed.event_time_phrase)
    location_phrase = _clean_optional_text(parsed.location_phrase)
    return suggested_category, suggested_subcategory, event_time_phrase, location_phrase


def compute_affected_dates(
    *timestamps: datetime | None,
) -> list[str]:
    """Compute Asia/Dhaka affected dates, adding D+1 whenever hour >= 22."""
    dates: list[str] = []
    seen: set[str] = set()
    for ts in timestamps:
        if ts is None:
            continue
        dt_bst = ts.astimezone(BST) if ts.tzinfo else ts.replace(tzinfo=BST)
        d_str = dt_bst.strftime("%Y-%m-%d")
        if d_str not in seen:
            seen.add(d_str)
            dates.append(d_str)
        if dt_bst.hour >= 22:
            next_str = (dt_bst.date() + timedelta(days=1)).strftime("%Y-%m-%d")
            if next_str not in seen:
                seen.add(next_str)
                dates.append(next_str)
    return dates


def normalize_citation_brackets(
    text: str, valid_outlet_names: set[str] | None = None
) -> str:
    """Split comma-joined citations '[A, B]' -> '[A] [B]' and validate bracketed tags."""

    def _replace(match: re.Match[str]) -> str:
        inner = match.group(1).strip()
        parts = [p.strip() for p in inner.split(",") if p.strip()]
        if valid_outlet_names is None:
            return " ".join(f"[{p}]" for p in parts) if parts else ""
        kept = [f"[{p}]" for p in parts if p in valid_outlet_names]
        return " ".join(kept)

    normalized = _BRACKET_TAG_RE.sub(_replace, text)
    return re.sub(r"\s{2,}", " ", normalized).strip()


def extract_bracket_citations(text: str) -> list[str]:
    """Return all bracketed citation tags in text."""
    return [m.group(1).strip() for m in _BRACKET_TAG_RE.finditer(text) if m.group(1).strip()]


def _first_lead_sentence(raw_body: str, fallback_title: str) -> str:
    """Extract untouched lead sentence from raw article.body (preserving Bangla digits)."""
    cleaned = raw_body.strip()
    if not cleaned:
        return fallback_title.strip()
    parts = _SENTENCE_SPLIT_RE.split(cleaned)
    first = parts[0].strip() if parts else cleaned
    if len(first) > 280:
        first = first[:277].rstrip() + "..."
    return first or fallback_title.strip()


def _select_verbatim_quote(raw_body: str, candidate_quote: str, fallback_title: str) -> str:
    """Return verbatim substring from raw_body so digits/characters are never altered."""
    if candidate_quote and candidate_quote in raw_body:
        return candidate_quote
    return _first_lead_sentence(raw_body, fallback_title)


def _append_citation(sentence: str, outlet_name: str) -> str:
    """Append '[outlet_name]' neatly before trailing punctuation if needed."""
    stripped = sentence.strip()
    if not stripped:
        return f"[{outlet_name}]"
    if f"[{outlet_name}]" in stripped:
        return stripped
    if stripped[-1] in ".।!?":
        return f"{stripped[:-1]} [{outlet_name}]{stripped[-1]}"
    return f"{stripped} [{outlet_name}]."


def _normalize_bst(ts: datetime) -> datetime:
    """Ensure datetime is timezone-aware in Asia/Dhaka for safe comparisons."""
    return ts.astimezone(BST) if ts.tzinfo else ts.replace(tzinfo=BST)


def _article_recency_key(art: NewsArticle) -> tuple[datetime, int, datetime]:
    """Order articles by effective update timestamp, update_count, and published_time."""
    updated_at = getattr(art, "content_updated_at", None)
    eff = updated_at if isinstance(updated_at, datetime) else art.published_time
    return (
        _normalize_bst(eff),
        int(getattr(art, "update_count", 0) or 0),
        _normalize_bst(art.published_time),
    )


def _select_summary_sources(
    originals: Sequence[tuple[NewsArticle, Outlet]],
    *,
    max_items: int,
    is_update: bool = False,
) -> list[tuple[NewsArticle, Outlet]]:
    """Select up to max_items originals balancing latest update, scope/lang diversity, and time."""
    if not originals:
        return []
    chronological = sorted(
        originals,
        key=lambda pair: (_normalize_bst(pair[0].published_time), str(pair[0].id)),
    )
    if len(chronological) <= max_items:
        return chronological

    selected: list[tuple[NewsArticle, Outlet]] = []
    selected_ids: set[UUID] = set()
    seen_outlets: set[str] = set()
    seen_scopes: set[str] = set()
    seen_langs: set[str] = set()

    latest_pair = max(originals, key=lambda pair: _article_recency_key(pair[0]))
    if is_update or int(getattr(latest_pair[0], "update_count", 0) or 0) > 0:
        selected.append(latest_pair)
        selected_ids.add(latest_pair[0].id)
        seen_outlets.add(latest_pair[1].id)
        seen_scopes.add(str(getattr(latest_pair[1], "scope", "national")))
        if latest_pair[0].language:
            seen_langs.add(str(latest_pair[0].language))

    # First pass: prioritize distinct outlets bringing unseen scope or language diversity.
    for pair in chronological:
        if len(selected) >= max_items:
            break
        art, outlet = pair
        if art.id in selected_ids or outlet.id in seen_outlets:
            continue
        scope = str(getattr(outlet, "scope", "national"))
        lang = str(art.language or "")
        if scope not in seen_scopes or (lang and lang not in seen_langs):
            selected.append(pair)
            selected_ids.add(art.id)
            seen_outlets.add(outlet.id)
            seen_scopes.add(scope)
            if lang:
                seen_langs.add(lang)

    # Second pass: fill remaining distinct outlets in chronological order.
    for pair in chronological:
        if len(selected) >= max_items:
            break
        art, outlet = pair
        if art.id in selected_ids or outlet.id in seen_outlets:
            continue
        selected.append(pair)
        selected_ids.add(art.id)
        seen_outlets.add(outlet.id)

    # Third pass: fill remaining slots with most recent remaining updates first.
    if len(selected) < max_items:
        by_recency = sorted(
            originals,
            key=lambda pair: _article_recency_key(pair[0]),
            reverse=True,
        )
        for pair in by_recency:
            if len(selected) >= max_items:
                break
            if pair[0].id in selected_ids:
                continue
            selected.append(pair)
            selected_ids.add(pair[0].id)

    return sorted(
        selected,
        key=lambda pair: (_normalize_bst(pair[0].published_time), str(pair[0].id)),
    )


def _pick_extractive_headline(
    pairs: Sequence[tuple[NewsArticle, Outlet]],
    *,
    is_update: bool,
) -> str:
    """Pick headline from latest update when updating, or earliest full-body original."""
    if not pairs:
        return ""
    if is_update:
        latest = max(pairs, key=lambda pair: _article_recency_key(pair[0]))
        return latest[0].title
    full_body = [
        pair for pair in pairs if getattr(pair[0], "body_quality", "full") == "full"
    ]
    return (full_body[0] if full_body else pairs[0])[0].title


def _safe_minhash_jaccard(sig_a: bytes | None, sig_b: bytes | None) -> float | None:
    """Compute MinHash Jaccard similarity safely, returning None on missing/invalid bytes."""
    if not sig_a or not sig_b:
        return None
    try:
        mh_a = minhash_from_bytes(sig_a)
        mh_b = minhash_from_bytes(sig_b)
        return float(mh_a.jaccard(mh_b))
    except Exception:
        return None


def _clean_title_key(art: NewsArticle) -> str:
    """Return normalized headline key for change comparison."""
    raw = (
        getattr(art, "title_clean_norm", None)
        or getattr(art, "title_norm", None)
        or art.title
        or ""
    )
    return " ".join(str(raw).strip().lower().split())


def synthesize_extractive_fallback(
    articles_with_outlets: Sequence[tuple[NewsArticle, Outlet]],
    *,
    is_update: bool = False,
) -> SummarySynthesisResult:
    """Zero-crash deterministic offline summary preserving valid [Outlet] citations & raw quotes."""
    originals = [
        (art, outlet)
        for art, outlet in articles_with_outlets
        if not art.is_wire_duplicate
    ]
    if not originals:
        originals = list(articles_with_outlets)

    selected = _select_summary_sources(originals, max_items=3, is_update=is_update)
    en_articles = _select_summary_sources(
        [(a, o) for a, o in originals if a.language == "en"],
        max_items=3,
        is_update=is_update,
    )
    bn_articles = _select_summary_sources(
        [(a, o) for a, o in originals if a.language == "bn"],
        max_items=3,
        is_update=is_update,
    )

    # Headline selection (monolingual-safe: fall back to other language if cluster is single-lang)
    headline_en = _pick_extractive_headline(
        en_articles if en_articles else selected, is_update=is_update
    )
    headline_bn = _pick_extractive_headline(
        bn_articles if bn_articles else selected, is_update=is_update
    )

    # Summary EN: English originals first; if Bangla-only, keep original + [outlet.name_en]
    en_source_pairs = en_articles if en_articles else selected
    en_sentences = [
        _append_citation(
            _first_lead_sentence(art.body, art.title),
            outlet.name_en,
        )
        for art, outlet in en_source_pairs
    ]
    summary_en = " ".join(en_sentences)

    # Summary BN: Bangla originals first; if English-only, keep original + [outlet.name_bn]
    bn_source_pairs = bn_articles if bn_articles else selected
    bn_sentences = [
        _append_citation(
            _first_lead_sentence(art.body, art.title),
            outlet.name_bn,
        )
        for art, outlet in bn_source_pairs
    ]
    summary_bn = " ".join(bn_sentences)

    valid_en = {o.name_en for _, o in originals}
    valid_bn = {o.name_bn for _, o in originals}
    summary_en = normalize_citation_brackets(summary_en, valid_en)
    summary_bn = normalize_citation_brackets(summary_bn, valid_bn)

    fact_attributions: list[dict[str, Any]] = []
    for art, outlet in selected:
        verbatim = _first_lead_sentence(art.body, art.title)
        pub_bst = _normalize_bst(art.published_time)
        fact_attributions.append(
            {
                "claim_en": verbatim,
                "claim_bn": verbatim,
                "outlet_ids": [outlet.id],
                "evidence": [
                    {
                        "article_id": str(art.id),
                        "outlet_id": outlet.id,
                        "outlet_name_en": outlet.name_en,
                        "outlet_name_bn": outlet.name_bn,
                        "outlet_scope": outlet.scope,
                        "verbatim_quote": verbatim,
                        "article_url": art.url,
                        "published_time": pub_bst.isoformat(),
                    }
                ],
            }
        )

    outlet_count = len({o.id for _, o in originals})
    if not is_update:
        what_changed_en = f"Initial report captured from {selected[0][1].name_en}."
        what_changed_bn = (
            f"{selected[0][1].name_bn}-এর প্রাথমিক প্রতিবেদনের ভিত্তিতে ঘটনাটি নথিভুক্ত হয়েছে।"
        )
    elif outlet_count >= 2:
        what_changed_en = (
            f"Updated summary incorporating {outlet_count} original reporting outlets."
        )
        what_changed_bn = (
            f"{outlet_count}টি মূল সংবাদমাধ্যমের তথ্য সমন্বয় করে প্রতিবেদন হালনাগাদ করা হয়েছে।"
        )
    elif len(originals) >= 2:
        what_changed_en = (
            f"Updated summary incorporating {len(originals)} reports from {selected[0][1].name_en}."
        )
        what_changed_bn = (
            f"{selected[0][1].name_bn}-এর {len(originals)}টি হালনাগাদ প্রতিবেদনের তথ্য "
            "সমন্বয় করে সারসংক্ষেপ হালনাগাদ করা হয়েছে।"
        )
    else:
        what_changed_en = f"Updated report following in-place edit from {selected[0][1].name_en}."
        what_changed_bn = (
            f"{selected[0][1].name_bn}-এর প্রতিবেদনে নতুন তথ্য যুক্ত হওয়ায় "
            "সারসংক্ষেপ হালনাগাদ করা হয়েছে।"
        )

    return SummarySynthesisResult(
        headline_en=headline_en,
        headline_bn=headline_bn,
        summary_en=summary_en,
        summary_bn=summary_bn,
        what_changed_en=what_changed_en,
        what_changed_bn=what_changed_bn,
        fact_attributions=fact_attributions,
        used_llm=False,
    )


def has_material_fact_diff(
    cluster: NewsCluster,
    articles_with_outlets: Sequence[tuple[NewsArticle, Outlet]],
    new_breakdown: dict[str, int],
    *,
    trigger_article_ids: Sequence[UUID] | None = None,
    existing_revs: Sequence[ClusterRevision] | None = None,
) -> bool:
    """Return True if cluster needs a new revision (new outlet, in-place edit, or follow-up)."""
    if cluster.current_revision_no < 1 or not cluster.summary_en:
        return True

    old_breakdown = cluster.coverage_breakdown or {}
    if int(old_breakdown.get("unique_original_count", 0)) != int(
        new_breakdown.get("unique_original_count", 0)
    ):
        return True

    cited_outlets: set[str] = set()
    for item in cluster.fact_attributions or []:
        for oid in item.get("outlet_ids", []):
            cited_outlets.add(str(oid))

    originals = [
        art for art, _ in articles_with_outlets if not art.is_wire_duplicate
    ]
    original_outlets = {art.outlet_id for art in originals}
    if original_outlets - cited_outlets:
        return True

    recorded_trigger_ids: set[UUID] = set()
    if existing_revs:
        for rev in existing_revs:
            for tid in rev.trigger_article_ids or ():
                recorded_trigger_ids.add(tid)

    originals_by_id = {art.id: art for art in originals}
    if trigger_article_ids is not None:
        candidates = [
            originals_by_id[tid]
            for tid in trigger_article_ids
            if tid in originals_by_id
        ]
    else:
        candidates = [
            art
            for art in originals
            if art.id not in recorded_trigger_ids
            or int(getattr(art, "update_count", 0) or 0) > 0
        ]

    for cand in candidates:
        # (a) Same-URL in-place edit detected during ingest.
        if int(getattr(cand, "update_count", 0) or 0) > 0:
            return True

        # (b) Second+ non-wire article from an already-present outlet not yet in revisions.
        if cand.id in recorded_trigger_ids:
            continue
        same_outlet_priors = [
            prior
            for prior in originals
            if prior.id != cand.id and prior.outlet_id == cand.outlet_id
        ]
        if not same_outlet_priors:
            continue

        sims = [
            sim
            for prior in same_outlet_priors
            if (sim := _safe_minhash_jaccard(cand.minhash_sig, prior.minhash_sig))
            is not None
        ]
        if sims and max(sims) < 0.88:
            return True

        latest_prior = max(same_outlet_priors, key=_article_recency_key)
        if _clean_title_key(cand) != _clean_title_key(latest_prior):
            return True
        if extract_significant_numbers(cand.title) != extract_significant_numbers(
            latest_prior.title
        ):
            return True

    return False


async def _call_llm_summarizer(
    session: AsyncSession,
    articles_with_outlets: Sequence[tuple[NewsArticle, Outlet]],
    *,
    existing_summary_en: str | None = None,
    is_update: bool = False,
) -> SummarySynthesisResult | None:
    """Call Instructor + LiteLLM with explicit api_key, budget guard, and cost logging."""
    api_key = settings.LLM_API_KEY.strip()
    if not api_key:
        return None

    global _llm_consecutive_failures, _llm_cooldown_until
    if time.monotonic() < _llm_cooldown_until:
        return None

    originals = [
        (a, o) for a, o in articles_with_outlets if not a.is_wire_duplicate
    ]
    effective_update = is_update or bool(existing_summary_en)
    distinct_outlets = {a.outlet_id for a, _ in originals}
    if len(distinct_outlets) < 2 and not (effective_update and len(originals) >= 2):
        return None

    originals = _select_summary_sources(
        originals, max_items=6, is_update=effective_update
    )

    source_blocks = []
    articles_by_outlet: dict[str, list[tuple[NewsArticle, Outlet]]] = {}
    for art, outlet in originals:
        articles_by_outlet.setdefault(outlet.id, []).append((art, outlet))
        pub_str = _normalize_bst(art.published_time).isoformat()
        upd_count = int(getattr(art, "update_count", 0) or 0)
        source_blocks.append(
            f"- outlet_id: {outlet.id} | article_id: {art.id} | name_en: {outlet.name_en} "
            f"| name_bn: {outlet.name_bn} | scope: {outlet.scope} | lang: {art.language} "
            f"| published: {pub_str} | updates: {upd_count}\n"
            f"  title: {art.title}\n"
            f"  body: {art.body[:1200]}"
        )

    categories_csv = ", ".join(NEWS_CATEGORIES)
    prompt = (
        "Synthesize a neutral, factual bilingual (English & Bangla) news cluster summary.\n"
        "Rules:\n"
        "1. In summary_en, cite every factual sentence with inline [outlet_name_en] brackets "
        "(separate multiple outlets as [Outlet A] [Outlet B], never comma-joined).\n"
        "2. In summary_bn, cite every factual sentence with inline [outlet_name_bn] brackets.\n"
        "3. Provide structured claims with outlet_ids and supporting verbatim quotes copied "
        "character-for-character from the source bodies.\n"
        "4. Optionally populate suggested_category strictly from this closed list: "
        f"[{categories_csv}] (or null if unsure), and optional suggested_subcategory slug.\n"
        "5. Optionally populate event_time_phrase and location_phrase ONLY as short verbatim "
        "phrases copied directly from the source text (never invent timestamps, coordinates, "
        "or P-codes; return null if not explicitly stated).\n"
        f"{'Previous summary_en: ' + existing_summary_en if existing_summary_en else ''}\n\n"
        "Sources:\n" + "\n".join(source_blocks)
    )

    messages = [
        {
            "role": "system",
            "content": (
                "You are a precise bilingual Bangladeshi news "
                "intelligence editor."
            ),
        },
        {"role": "user", "content": prompt},
    ]
    estimated_tokens = estimate_messages_tokens(messages)
    profile = get_llm_profile(
        settings.LLM_PROFILE,
        settings.CLOUD_LLM_MODEL,
        task_models=settings.llm_task_models,
    )
    candidate_models = select_candidates_for_task(
        "summarizer",
        profile=profile,
        estimated_tokens=estimated_tokens,
    )
    if not candidate_models:
        return None

    if profile.enforce_usd_budget:
        today_spend = await get_today_llm_spend_usd(session)
        if today_spend >= settings.DAILY_LLM_BUDGET_USD:
            logger.info(
                "Daily LLM budget reached (%.4f >= %.4f); using extractive fallback.",
                today_spend,
                settings.DAILY_LLM_BUDGET_USD,
            )
            emit(
                LlmCallEvent(
                    caller="summarizer",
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
    parsed: _LlmClusterSummary | None = None
    raw_completion: Any = None
    last_exc: Exception | None = None
    used_model: str = ""

    for candidate_model in candidate_models:
        spec = get_model_spec(candidate_model, profile)
        if not await acquire_model_slot(
            candidate_model,
            spec=spec,
            estimated_tokens=estimated_tokens,
        ):
            continue

        llm_kwargs = build_llm_request_kwargs(
            candidate_model,
            spec=spec,
            api_key=api_key,
            messages=messages,
            default_timeout=12,
            temperature=0.1,
            api_base=api_base,
            extra={"response_model": _LlmClusterSummary},
        )
        try:
            candidate_parsed, raw_completion = (
                await client.chat.completions.create_with_completion(**llm_kwargs)
            )
        except Exception as exc:
            last_exc = exc
            classified = record_model_error(
                candidate_model,
                exc,
                spec=spec,
                allow_daily_parking=profile.allow_daily_parking,
            )
            if profile.allow_daily_parking and classified.kind == "daily_quota":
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
                    caller="summarizer",
                    model=candidate_model,
                    status="error",
                    items=len(originals),
                    detail=str(exc) or type(exc).__name__,
                )
            )
            continue

        if candidate_parsed is not None:
            parsed = candidate_parsed
            used_model = candidate_model
            break

    if parsed is None:
        logger.warning(
            "LLM summarization failed across candidate models; falling back offline: %s",
            last_exc,
        )
        return None

    usage = getattr(raw_completion, "usage", None)
    prompt_tokens = int(getattr(usage, "prompt_tokens", 0) or 0)
    completion_tokens = int(getattr(usage, "completion_tokens", 0) or 0)

    active_model = used_model or candidate_models[0]
    record_model_success(
        active_model,
        prompt_tokens=prompt_tokens,
        completion_tokens=completion_tokens,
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
            caller="summarizer",
            model=active_model,
            status="ok",
            items=len(originals),
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            cost_usd=cost_usd,
        )
    )

    valid_en = {o.name_en for _, o in originals}
    valid_bn = {o.name_bn for _, o in originals}
    summary_en = normalize_citation_brackets(parsed.summary_en, valid_en)
    summary_bn = normalize_citation_brackets(parsed.summary_bn, valid_bn)

    # Guarantee non-empty valid citation tags even if LLM omitted them
    if not extract_bracket_citations(summary_en):
        summary_en = _append_citation(summary_en or parsed.headline_en, originals[0][1].name_en)
    if not extract_bracket_citations(summary_bn):
        summary_bn = _append_citation(summary_bn or parsed.headline_bn, originals[0][1].name_bn)

    fact_attributions: list[dict[str, Any]] = []
    for claim in parsed.claims:
        valid_oids = list(
            dict.fromkeys(
                oid for oid in claim.outlet_ids if oid in articles_by_outlet
            )
        )
        if not valid_oids:
            valid_oids = [originals[0][1].id]
        evidence: list[dict[str, Any]] = []
        for oid in valid_oids:
            outlet_articles = articles_by_outlet[oid]
            raw_quote = claim.supporting_quotes.get(oid, "")
            chosen_pair: tuple[NewsArticle, Outlet] | None = None
            if raw_quote:
                for cand_art, cand_outlet in reversed(outlet_articles):
                    if raw_quote in cand_art.body:
                        chosen_pair = (cand_art, cand_outlet)
                        break
            if chosen_pair is None:
                chosen_pair = (
                    max(outlet_articles, key=lambda pair: _article_recency_key(pair[0]))
                    if effective_update
                    else outlet_articles[0]
                )
            art, outlet = chosen_pair
            verbatim = _select_verbatim_quote(art.body, raw_quote, art.title)
            pub_bst = _normalize_bst(art.published_time)
            evidence.append(
                {
                    "article_id": str(art.id),
                    "outlet_id": outlet.id,
                    "outlet_name_en": outlet.name_en,
                    "outlet_name_bn": outlet.name_bn,
                    "outlet_scope": outlet.scope,
                    "verbatim_quote": verbatim,
                    "article_url": art.url,
                    "published_time": pub_bst.isoformat(),
                }
            )
        fact_attributions.append(
            {
                "claim_en": claim.claim_en,
                "claim_bn": claim.claim_bn,
                "outlet_ids": valid_oids,
                "evidence": evidence,
            }
        )

    if not fact_attributions:
        fallback = synthesize_extractive_fallback(originals, is_update=effective_update)
        fact_attributions = fallback.fact_attributions

    (
        suggested_category,
        suggested_subcategory,
        event_time_phrase,
        location_phrase,
    ) = _normalize_llm_suggestions(parsed)

    return SummarySynthesisResult(
        headline_en=parsed.headline_en.strip() or originals[0][0].title,
        headline_bn=parsed.headline_bn.strip() or originals[0][0].title,
        summary_en=summary_en,
        summary_bn=summary_bn,
        what_changed_en=parsed.what_changed_en.strip(),
        what_changed_bn=parsed.what_changed_bn.strip(),
        fact_attributions=fact_attributions,
        used_llm=True,
        suggested_category=suggested_category,
        suggested_subcategory=suggested_subcategory,
        event_time_phrase=event_time_phrase,
        location_phrase=location_phrase,
    )


async def synthesize_cluster_summary(
    session: AsyncSession,
    articles_with_outlets: Sequence[tuple[NewsArticle, Outlet]],
    *,
    is_update: bool = False,
    existing_summary_en: str | None = None,
    allow_llm: bool = True,
) -> SummarySynthesisResult:
    """Synthesize bilingual summary via LLM if allowed & healthy, else offline fallback."""
    if allow_llm:
        llm_result = await _call_llm_summarizer(
            session,
            articles_with_outlets,
            existing_summary_en=existing_summary_en,
            is_update=is_update,
        )
        if llm_result is not None:
            return llm_result
    return synthesize_extractive_fallback(articles_with_outlets, is_update=is_update)


def _strip_evidence(fact_attributions: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Strip internal evidence[] when building NewsPinDetail contract payloads."""
    return [
        {
            "claim_en": item["claim_en"],
            "claim_bn": item["claim_bn"],
            "outlet_ids": list(item.get("outlet_ids", [])),
        }
        for item in fact_attributions
    ]


async def _build_outbox_payload(
    session: AsyncSession,
    cluster: NewsCluster,
    articles_with_outlets: Sequence[tuple[NewsArticle, Outlet]],
) -> tuple[str, dict[str, Any]]:
    """Build contract-compliant SSE payload for cluster_upserted or national_cluster_upserted."""
    evt_bst = (
        cluster.event_time.astimezone(BST)
        if cluster.event_time.tzinfo
        else cluster.event_time.replace(tzinfo=BST)
    )
    pub_bst = (
        cluster.published_time.astimezone(BST)
        if cluster.published_time.tzinfo
        else cluster.published_time.replace(tzinfo=BST)
    )

    if cluster.location_precision != "National" and cluster.district_id is not None:
        coord_res = await session.execute(
            select(func.ST_X(NewsCluster.geom), func.ST_Y(NewsCluster.geom)).where(
                NewsCluster.id == cluster.id
            )
        )
        row = coord_res.first()
        lon = float(row[0]) if row and row[0] is not None else 90.4125
        lat = float(row[1]) if row and row[1] is not None else 23.8103
        feature_payload = {
            "type": "Feature",
            "id": str(cluster.id),
            "geometry": {"type": "Point", "coordinates": [lon, lat]},
            "properties": {
                "id": str(cluster.id),
                "pin_type": "news",
                "district_id": cluster.district_id,
                "upazila_id": cluster.upazila_id,
                "location_precision": cluster.location_precision,
                "corroboration_index": float(cluster.corroboration_index),
                "category": cluster.category,
                "is_travel_alert": bool(cluster.is_travel_alert),
                "event_time": evt_bst.isoformat(),
                "event_time_epoch": int(evt_bst.timestamp()),
                "headline_en": cluster.headline_en,
                "headline_bn": cluster.headline_bn,
            },
        }
        return "cluster_upserted", feature_payload

    dist_row = (
        await session.get(District, cluster.district_id)
        if cluster.district_id
        else None
    )
    upz_row = (
        await session.get(Upazila, cluster.upazila_id)
        if cluster.upazila_id
        else None
    )
    originals = sorted(
        [(a, o) for a, o in articles_with_outlets if not a.is_wire_duplicate],
        key=lambda pair: (_normalize_bst(pair[0].published_time), str(pair[0].id)),
    )
    sources = [
        {
            "outlet_id": outlet.id,
            "outlet_name_en": outlet.name_en,
            "outlet_name_bn": outlet.name_bn,
            "outlet_scope": outlet.scope,
            "language": art.language,
            "is_wire_duplicate": False,
            "title": art.title,
            "url": art.url,
            "published_time": (
                art.published_time.astimezone(BST)
                if art.published_time.tzinfo
                else art.published_time.replace(tzinfo=BST)
            ).isoformat(),
        }
        for art, outlet in originals
    ]
    portal_base = settings.NEWS_PORTAL_BASE_URL.rstrip("/")
    detail_payload = {
        "id": str(cluster.id),
        "pin_type": "news",
        "district_id": cluster.district_id,
        "district_name_en": dist_row.name_en if dist_row else None,
        "district_name_bn": dist_row.name_bn if dist_row else None,
        "upazila_id": cluster.upazila_id,
        "upazila_name_en": upz_row.name_en if upz_row else None,
        "upazila_name_bn": upz_row.name_bn if upz_row else None,
        "locality_name_en": getattr(cluster, "locality_name_en", None),
        "locality_name_bn": getattr(cluster, "locality_name_bn", None),
        "location_precision": cluster.location_precision,
        "resolved_landmark": cluster.resolved_landmark,
        "coordinates": None,
        "category": cluster.category,
        "subcategory": getattr(cluster, "subcategory", None),
        "is_travel_alert": bool(cluster.is_travel_alert),
        "event_time": evt_bst.isoformat(),
        "event_time_epoch": int(evt_bst.timestamp()),
        "event_time_confidence": cluster.event_time_confidence,
        "event_time_evidence": getattr(cluster, "event_time_evidence", None),
        "published_time": pub_bst.isoformat(),
        "headline_en": cluster.headline_en,
        "headline_bn": cluster.headline_bn,
        "summary_en": cluster.summary_en,
        "summary_bn": cluster.summary_bn,
        "corroboration_index": float(cluster.corroboration_index),
        "coverage_breakdown": cluster.coverage_breakdown,
        "fact_attributions": _strip_evidence(cluster.fact_attributions),
        "sources": sources,
        "portal_url": f"{portal_base}/cluster/{cluster.id}",
    }
    return "national_cluster_upserted", detail_payload


async def apply_cluster_summary_and_emit(
    session: AsyncSession,
    cluster: NewsCluster,
    *,
    trigger_article_ids: list[UUID],
    previous_event_time: datetime | None = None,
    previous_location_precision: str | None = None,
    previous_district_id: str | None = None,
    force_revision: bool = False,
    allow_llm: bool = True,
    require_llm: bool = False,
    on_synthesis: Callable[[SummarySynthesisResult], Awaitable[None] | None] | None = None,
) -> bool:
    """Recompute corroboration index, synthesize summary on fact-diff, append revision, emit outbox.

    Returns True if a new revision was appended.
    """
    articles_with_outlets = await list_cluster_articles(
        session, cluster.id, include_wire_duplicates=True
    )
    if not articles_with_outlets:
        return False

    breakdown, corroboration_index = count_original_outlets_and_breakdown(
        articles_with_outlets
    )
    existing_revs = await list_cluster_revisions(session, cluster.id)
    is_new_cluster = len(existing_revs) == 0

    diff_detected = (
        force_revision
        or is_new_cluster
        or has_material_fact_diff(
            cluster,
            articles_with_outlets,
            breakdown,
            trigger_article_ids=trigger_article_ids,
            existing_revs=existing_revs,
        )
    )

    synth: SummarySynthesisResult | None = None
    if diff_detected:
        synth = await synthesize_cluster_summary(
            session,
            articles_with_outlets,
            is_update=not is_new_cluster,
            existing_summary_en=cluster.summary_en if not is_new_cluster else None,
            allow_llm=allow_llm,
        )
        if require_llm and not synth.used_llm:
            return False
    elif require_llm:
        return False

    cluster.coverage_breakdown = breakdown
    cluster.corroboration_index = Decimal(str(corroboration_index))

    if diff_detected and synth is not None:
        cluster.headline_en = synth.headline_en
        cluster.headline_bn = synth.headline_bn
        cluster.summary_en = synth.summary_en
        cluster.summary_bn = synth.summary_bn
        cluster.fact_attributions = synth.fact_attributions

        if on_synthesis is not None:
            maybe_coro = on_synthesis(synth)
            if inspect.isawaitable(maybe_coro):
                await maybe_coro

        next_rev_no = (existing_revs[-1].revision_no + 1) if existing_revs else 1
        cluster.current_revision_no = next_rev_no

        rev = ClusterRevision(
            id=uuid4(),
            cluster_id=cluster.id,
            revision_no=next_rev_no,
            trigger_article_ids=trigger_article_ids,
            what_changed_en=synth.what_changed_en,
            what_changed_bn=synth.what_changed_bn,
            headline_en=synth.headline_en,
            headline_bn=synth.headline_bn,
            summary_en=synth.summary_en,
            summary_bn=synth.summary_bn,
            corroboration_index=Decimal(str(corroboration_index)),
            coverage_breakdown=breakdown,
            fact_attributions=synth.fact_attributions,
        )
        session.add(rev)

    await session.flush()

    affected_dates = compute_affected_dates(previous_event_time, cluster.event_time)

    # Ghost-pin guard (Contract v2.1 §2.5): emit cluster_removed FIRST if a localized cluster
    # transitioned to National, became non-news, OR moved to a different BST event_time date.
    was_localized = (
        previous_location_precision is not None
        and previous_location_precision != "National"
        and previous_district_id is not None
    )
    curr_evt_bst = (
        cluster.event_time.astimezone(BST)
        if cluster.event_time.tzinfo
        else cluster.event_time.replace(tzinfo=BST)
    )
    prev_evt_bst = (
        (
            previous_event_time.astimezone(BST)
            if previous_event_time.tzinfo
            else previous_event_time.replace(tzinfo=BST)
        )
        if previous_event_time is not None
        else curr_evt_bst
    )
    date_changed = (
        previous_event_time is not None
        and prev_evt_bst.date() != curr_evt_bst.date()
    )
    is_news_event = getattr(cluster, "content_type", "news") == "news"
    if was_localized and (
        cluster.location_precision == "National" or date_changed or not is_news_event
    ):
        await insert_outbox_event(
            session,
            event_type="cluster_removed",
            district_id=previous_district_id,
            affected_dates=affected_dates,
            payload={
                "id": str(cluster.id),
                "merged_into_id": None,
                "date": prev_evt_bst.strftime("%Y-%m-%d"),
            },
        )

    # Contract v2.1 §2: Map SSE emits factual news only (opinion/editorial stay portal-only).
    if not is_news_event:
        return diff_detected

    event_type, payload = await _build_outbox_payload(
        session, cluster, articles_with_outlets
    )
    await insert_outbox_event(
        session,
        event_type=event_type,
        district_id=cluster.district_id,
        affected_dates=affected_dates,
        payload=payload,
    )
    return diff_detected
