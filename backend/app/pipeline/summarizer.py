"""Fact-diff-gated bilingual summarizer, citation verifier, and outbox emitter."""

from __future__ import annotations

import asyncio  # noqa: F401  # retained for test monkeypatch compatibility
import inspect
import logging
import re
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextvars import ContextVar, Token
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import instructor
import litellm
from pydantic import BaseModel, ConfigDict, Field, model_validator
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
from app.pipeline.corroboration import count_original_outlets_and_breakdown
from app.pipeline.ingest import minhash_from_bytes
from app.pipeline.llm_profiles import LlmProfile, get_llm_profile, get_model_spec
from app.pipeline.llm_utils import (
    ClassifiedLlmError,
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
from app.pipeline.pair_verifier import extract_significant_numbers
from app.worker_telemetry import LlmCallEvent, emit

logger = logging.getLogger(__name__)

_BATCH_DEFERRED_CLUSTER_IDS_CV: ContextVar[set[UUID] | None] = ContextVar(
    "_batch_deferred_cluster_ids",
    default=None,
)


def begin_batch_deferred_tracking(deferred_ids: set[UUID]) -> Token[set[UUID] | None]:
    """Bind a per-task set that records cluster IDs skipped due to LLM cooldown."""
    return _BATCH_DEFERRED_CLUSTER_IDS_CV.set(deferred_ids)


def end_batch_deferred_tracking(token: Token[set[UUID] | None]) -> None:
    """Restore previous cooldown-deferred cluster tracking context."""
    _BATCH_DEFERRED_CLUSTER_IDS_CV.reset(token)


def _record_batch_deferred_ids(cluster_ids: Sequence[UUID]) -> None:
    target = _BATCH_DEFERRED_CLUSTER_IDS_CV.get()
    if target is not None:
        target.update(cluster_ids)


def _format_llm_exc(exc: BaseException | None) -> str:
    if exc is None:
        return "no candidates"
    msg = str(exc).strip()
    return f"{type(exc).__name__}: {msg}" if msg else type(exc).__name__
litellm.drop_params = True
BST = ZoneInfo("Asia/Dhaka")
_VALID_NEWS_CATEGORIES = frozenset(NEWS_CATEGORIES)

_FALLBACK_INPUT_PRICE_PER_1M = 0.15
_FALLBACK_OUTPUT_PRICE_PER_1M = 0.60
_BRACKET_TAG_RE = re.compile(r"\[([^\[\]]+)\]")
_CITATION_SPLIT_RE = re.compile(r"[,;&]+")
_PUNCT_SPACE_RE = re.compile(r"\s+([।.,!?;:])")
_BN_DIGIT_TRANS = str.maketrans("০১২৩৪৫৬৭৮৯", "0123456789")
_SENTENCE_SPLIT_RE = re.compile(
    r"(?<!\bDr\.)(?<!\bMr\.)(?<!\bMrs\.)(?<!\bMs\.)(?<!মো\.)(?<!ড\.)(?<!মি\.)(?<=[।.!?])\s+"
)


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

    @model_validator(mode="before")
    @classmethod
    def _unwrap_single_item_list(cls, value: Any) -> Any:
        """Unwrap a 1-element JSON array of an object (e.g. from Gemini Flash-Lite)."""
        if isinstance(value, list) and len(value) == 1 and isinstance(value[0], dict):
            return value[0]
        return value


class _LlmBatchClusterSummaryItem(_LlmClusterSummary):
    cluster_id: str


class _LlmClusterSummaryBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[_LlmBatchClusterSummaryItem] = Field(min_length=1)

    @model_validator(mode="before")
    @classmethod
    def _coerce_bare_list(cls, value: Any) -> Any:
        """Accept a bare JSON array by wrapping it into {'items': value}."""
        if isinstance(value, list):
            return {"items": value}
        return value


@dataclass(frozen=True, slots=True)
class SummarySourceSnapshot:
    """Detached, immutable article+outlet snapshot safe for concurrent LLM batching."""

    id: UUID
    outlet_id: str
    outlet_name_en: str
    outlet_name_bn: str
    outlet_scope: str
    language: str
    title: str
    body: str
    url: str
    published_time: datetime
    content_updated_at: datetime | None = None
    update_count: int = 0
    is_wire_duplicate: bool = False
    body_quality: str = "full"


@dataclass(slots=True)
class ClusterSummaryInput:
    """Detached input payload for one cluster's LLM synthesis."""

    cluster_id: UUID
    sources: list[SummarySourceSnapshot]
    existing_summary_en: str | None = None
    is_update: bool = False
    allow_single_outlet_multi_article: bool = False


@dataclass(slots=True)
class LlmUsageRecord:
    """Token and USD usage metadata returned from a pure-Python LLM batch call."""

    model: str
    prompt_tokens: int
    completion_tokens: int
    cost_usd: float
    items: int
    caller: str = "summarizer"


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


def _batch_cluster_key(cluster_id: UUID) -> str:
    return f"c_{cluster_id.hex[:8]}"


def _build_outlet_alias_map(
    sources: Sequence[SummarySourceSnapshot | Mapping[str, Any]],
    target_lang: str,
) -> dict[str, str]:
    """Map outlet_id, EN name, and normalized BN name (incl. nuktas) to canonical tag."""
    alias_map: dict[str, str] = {}
    want_bn = target_lang.lower().startswith("bn")
    for src in sources:
        if isinstance(src, Mapping):
            oid = str(src.get("outlet_id") or "").strip()
            name_en = str(src.get("outlet_name_en") or "").strip()
            name_bn = str(src.get("outlet_name_bn") or "").strip()
        else:
            oid = str(src.outlet_id or "").strip()
            name_en = str(src.outlet_name_en or "").strip()
            name_bn = str(src.outlet_name_bn or "").strip()
        canonical = (name_bn or name_en or oid) if want_bn else (name_en or name_bn or oid)
        if not canonical:
            continue
        for raw_alias in (oid, name_en, name_bn):
            if not raw_alias:
                continue
            norm_alias = normalize_bangla(raw_alias).casefold()
            if norm_alias:
                alias_map.setdefault(norm_alias, canonical)
            raw_cf = raw_alias.strip().casefold()
            if raw_cf:
                alias_map.setdefault(raw_cf, canonical)
    return alias_map


def _build_outlet_id_alias_map(
    sources: Sequence[SummarySourceSnapshot],
) -> dict[str, str]:
    """Map outlet_id, EN name, and normalized BN name (incl. nuktas) to canonical outlet_id."""
    alias_map: dict[str, str] = {}
    for src in sources:
        oid = str(src.outlet_id or "").strip()
        if not oid:
            continue
        for raw_alias in (oid, src.outlet_name_en, src.outlet_name_bn):
            if not raw_alias:
                continue
            norm_alias = normalize_bangla(raw_alias).casefold()
            if norm_alias:
                alias_map.setdefault(norm_alias, oid)
            raw_cf = raw_alias.strip().casefold()
            if raw_cf:
                alias_map.setdefault(raw_cf, oid)
    return alias_map


def normalize_citation_brackets(
    text: str,
    valid_outlet_names: set[str] | None = None,
    *,
    sources: Sequence[SummarySourceSnapshot | Mapping[str, Any]] | None = None,
    target_lang: str = "en",
) -> str:
    """Split multi-outlet citations ('[A, B; C & D]' -> '[A] [B] [C] [D]') and canonicalize tags."""
    alias_map = _build_outlet_alias_map(sources, target_lang) if sources is not None else None
    valid_norm: dict[str, str] | None = None
    if valid_outlet_names is not None:
        valid_norm = {
            normalize_bangla(name).casefold(): name
            for name in valid_outlet_names
            if name and name.strip()
        }

    def _resolve_part(part: str) -> str | None:
        key = normalize_bangla(part).casefold()
        if not key:
            return None
        if alias_map is not None:
            canonical = alias_map.get(key)
            if canonical is not None:
                if valid_outlet_names is None or canonical in valid_outlet_names:
                    return canonical
                if valid_norm is not None:
                    canon_key = normalize_bangla(canonical).casefold()
                    if canon_key in valid_norm:
                        return valid_norm[canon_key]
            if valid_norm is not None:
                return valid_norm.get(key)
            return None
        if valid_norm is None:
            return part
        return valid_norm.get(key)

    def _replace(match: re.Match[str]) -> str:
        inner = match.group(1).strip()
        parts = [p.strip() for p in _CITATION_SPLIT_RE.split(inner) if p.strip()]
        kept: list[str] = []
        seen: set[str] = set()
        for p in parts:
            resolved = _resolve_part(p)
            if resolved and resolved not in seen:
                seen.add(resolved)
                kept.append(f"[{resolved}]")
        return " ".join(kept)

    normalized = _BRACKET_TAG_RE.sub(_replace, text)
    normalized = re.sub(r"\s{2,}", " ", normalized)
    normalized = _PUNCT_SPACE_RE.sub(r"\1", normalized)
    return normalized.strip()


def extract_bracket_citations(text: str) -> list[str]:
    """Return all bracketed citation tags in text."""
    return [m.group(1).strip() for m in _BRACKET_TAG_RE.finditer(text) if m.group(1).strip()]


def _normalize_quote_text(text: str) -> str:
    """Normalize Bangla nuktas/whitespace and fold Bangla digits to ASCII for quote matching."""
    return normalize_bangla(text).translate(_BN_DIGIT_TRANS)


def _find_verbatim_quote_span(raw_body: str, candidate_quote: str) -> str | None:
    """Return verbatim substring from raw_body matching candidate_quote after normalization."""
    if not raw_body or not candidate_quote:
        return None
    if candidate_quote in raw_body:
        return candidate_quote
    norm_quote = _normalize_quote_text(candidate_quote)
    if not norm_quote:
        return None

    chunks: list[tuple[int, int, int, int]] = []
    norm_parts: list[str] = []
    norm_pos = 0
    for match in re.finditer(r"\S+", raw_body):
        norm_tok = _normalize_quote_text(match.group(0))
        if not norm_tok:
            continue
        if norm_parts:
            norm_parts.append(" ")
            norm_pos += 1
        norm_end = norm_pos + len(norm_tok)
        chunks.append((norm_pos, norm_end, match.start(), match.end()))
        norm_parts.append(norm_tok)
        norm_pos = norm_end

    if not chunks:
        return None
    norm_body = "".join(norm_parts)
    hit = norm_body.find(norm_quote)
    if hit < 0:
        return None
    hit_end = hit + len(norm_quote)

    orig_start: int | None = None
    orig_end: int | None = None
    for n_start, n_end, o_start, o_end in chunks:
        if orig_start is None and n_end > hit:
            orig_start = o_start
        if n_start < hit_end:
            orig_end = o_end
        if n_start >= hit_end:
            break
    if orig_start is None or orig_end is None:
        return None
    return raw_body[orig_start:orig_end].strip() or None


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
    matched = _find_verbatim_quote_span(raw_body, candidate_quote)
    if matched is not None:
        return matched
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


def snapshot_cluster_sources(
    articles_with_outlets: Sequence[tuple[Any, Any]],
) -> list[SummarySourceSnapshot]:
    """Copy ORM/stub ``(article, outlet)`` pairs into detached immutable snapshots."""
    snapshots: list[SummarySourceSnapshot] = []
    for art, outlet in articles_with_outlets:
        snapshots.append(
            SummarySourceSnapshot(
                id=art.id,
                outlet_id=str(getattr(outlet, "id", None) or getattr(art, "outlet_id", "")),
                outlet_name_en=str(getattr(outlet, "name_en", "")),
                outlet_name_bn=str(getattr(outlet, "name_bn", "")),
                outlet_scope=str(getattr(outlet, "scope", "national") or "national"),
                language=str(getattr(art, "language", "bn") or "bn"),
                title=str(getattr(art, "title", "") or ""),
                body=str(getattr(art, "body", "") or ""),
                url=str(getattr(art, "url", "") or ""),
                published_time=art.published_time,
                content_updated_at=getattr(art, "content_updated_at", None),
                update_count=int(getattr(art, "update_count", 0) or 0),
                is_wire_duplicate=bool(getattr(art, "is_wire_duplicate", False)),
                body_quality=str(getattr(art, "body_quality", "full") or "full"),
            )
        )
    return snapshots


def _select_summary_sources(
    originals: Sequence[tuple[Any, Any]],
    *,
    max_items: int,
    is_update: bool = False,
) -> list[tuple[Any, Any]]:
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

    outlet_sources = [
        {"outlet_id": o.id, "outlet_name_en": o.name_en, "outlet_name_bn": o.name_bn}
        for _, o in originals
    ]
    summary_en = normalize_citation_brackets(summary_en, sources=outlet_sources, target_lang="en")
    summary_bn = normalize_citation_brackets(summary_bn, sources=outlet_sources, target_lang="bn")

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
    original_outlets = {str(art.outlet_id) for art in originals}
    originals_by_id = {art.id: art for art in originals}

    recorded_trigger_ids: set[UUID] = set()
    prior_rev_outlets: set[str] = set()
    if existing_revs:
        for rev in existing_revs:
            for tid in rev.trigger_article_ids or ():
                recorded_trigger_ids.add(tid)
            for item in rev.fact_attributions or ():
                for oid in item.get("outlet_ids", []):
                    prior_rev_outlets.add(str(oid))
    for tid in recorded_trigger_ids:
        if tid in originals_by_id:
            prior_rev_outlets.add(str(originals_by_id[tid].outlet_id))

    last_revised_max_upd = int(
        getattr(cluster, "last_revised_max_update_count", 0) or 0
    )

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
            or int(getattr(art, "update_count", 0) or 0) > last_revised_max_upd
        ]

    # Synthesis caps prompts at 6 outlets (3 in fallback), so >=7-outlet clusters
    # always have uncited outlets; only re-revise while <6 outlets are cited and
    # an uncited outlet hasn't been covered by prior revisions or this trigger.
    uncited_outlets = original_outlets - cited_outlets
    if len(cited_outlets) < min(len(original_outlets), 6):
        has_unrepresented_uncited = bool(uncited_outlets - prior_rev_outlets)
        trigger_introduces_uncited = trigger_article_ids is not None and any(
            str(cand.outlet_id) not in cited_outlets and cand.id not in recorded_trigger_ids
            for cand in candidates
        )
        if has_unrepresented_uncited or trigger_introduces_uncited:
            return True

    for cand in candidates:
        # (a) Same-URL in-place edit detected since last revision.
        if int(getattr(cand, "update_count", 0) or 0) > last_revised_max_upd:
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


def _select_snapshot_sources(
    originals: Sequence[SummarySourceSnapshot],
    *,
    max_items: int,
    is_update: bool = False,
) -> list[SummarySourceSnapshot]:
    """Select up to max_items original snapshots balancing latest update, scope/lang, and time."""
    if not originals:
        return []
    chronological = sorted(
        originals,
        key=lambda snap: (_normalize_bst(snap.published_time), str(snap.id)),
    )
    if len(chronological) <= max_items:
        return chronological

    selected: list[SummarySourceSnapshot] = []
    selected_ids: set[UUID] = set()
    seen_outlets: set[str] = set()
    seen_scopes: set[str] = set()
    seen_langs: set[str] = set()

    latest_snap = max(originals, key=_article_recency_key)
    if is_update or latest_snap.update_count > 0:
        selected.append(latest_snap)
        selected_ids.add(latest_snap.id)
        seen_outlets.add(latest_snap.outlet_id)
        seen_scopes.add(latest_snap.outlet_scope)
        if latest_snap.language:
            seen_langs.add(latest_snap.language)

    for snap in chronological:
        if len(selected) >= max_items:
            break
        if snap.id in selected_ids or snap.outlet_id in seen_outlets:
            continue
        if snap.outlet_scope not in seen_scopes or (
            snap.language and snap.language not in seen_langs
        ):
            selected.append(snap)
            selected_ids.add(snap.id)
            seen_outlets.add(snap.outlet_id)
            seen_scopes.add(snap.outlet_scope)
            if snap.language:
                seen_langs.add(snap.language)

    for snap in chronological:
        if len(selected) >= max_items:
            break
        if snap.id in selected_ids or snap.outlet_id in seen_outlets:
            continue
        selected.append(snap)
        selected_ids.add(snap.id)
        seen_outlets.add(snap.outlet_id)

    if len(selected) < max_items:
        by_recency = sorted(originals, key=_article_recency_key, reverse=True)
        for snap in by_recency:
            if len(selected) >= max_items:
                break
            if snap.id in selected_ids:
                continue
            selected.append(snap)
            selected_ids.add(snap.id)

    return sorted(
        selected,
        key=lambda snap: (_normalize_bst(snap.published_time), str(snap.id)),
    )


def _format_source_blocks(
    originals: Sequence[SummarySourceSnapshot],
) -> tuple[str, dict[str, list[SummarySourceSnapshot]]]:
    """Format prompt source blocks (omitting unused UUIDs) and index by outlet_id."""
    source_blocks: list[str] = []
    articles_by_outlet: dict[str, list[SummarySourceSnapshot]] = {}
    for snap in originals:
        articles_by_outlet.setdefault(snap.outlet_id, []).append(snap)
        pub_str = _normalize_bst(snap.published_time).isoformat()
        source_blocks.append(
            f"- outlet_id: {snap.outlet_id} | name_en: {snap.outlet_name_en} "
            f"| name_bn: {snap.outlet_name_bn} | scope: {snap.outlet_scope} "
            f"| lang: {snap.language} | published: {pub_str} | updates: {snap.update_count}\n"
            f"  title: {snap.title}\n"
            f"  body: {snap.body[:1200]}"
        )
    return "\n".join(source_blocks), articles_by_outlet


def _build_single_cluster_prompt(
    sources_text: str,
    *,
    existing_summary_en: str | None = None,
) -> str:
    categories_csv = ", ".join(NEWS_CATEGORIES)
    prev_line = f"Previous summary_en: {existing_summary_en}\n" if existing_summary_en else ""
    return (
        "Synthesize a neutral, factual bilingual (English & Bangla) news cluster summary.\n"
        "Rules:\n"
        "1. In summary_en, cite every factual sentence with inline [outlet_name_en] brackets "
        "(separate multiple outlets as [Outlet A] [Outlet B], never comma-joined).\n"
        "2. In summary_bn, cite every factual sentence with inline [outlet_name_bn] brackets.\n"
        "3. Provide structured claims with outlet_ids and supporting_quotes keyed by "
        "outlet_id (matching the outlet_id values listed in Sources), with verbatim quotes "
        "copied character-for-character from the source bodies.\n"
        "4. Optionally populate suggested_category strictly from this closed list: "
        f"[{categories_csv}] (or null if unsure), and optional suggested_subcategory slug.\n"
        "5. Optionally populate event_time_phrase and location_phrase ONLY as short verbatim "
        "phrases copied directly from the source text (never invent timestamps, coordinates, "
        "or P-codes; return null if not explicitly stated).\n"
        f"{prev_line}\n"
        f"Sources:\n{sources_text}"
    )


def _build_batch_cluster_prompt(
    entries: Sequence[tuple[str, str, str | None]],
) -> str:
    """Build multi-cluster prompt keyed by short hex cluster_id strings ('c_<hex8>')."""
    categories_csv = ", ".join(NEWS_CATEGORIES)
    cluster_sections: list[str] = []
    for short_id, sources_text, existing_summary_en in entries:
        prev_line = (
            f"Previous summary_en: {existing_summary_en}\n" if existing_summary_en else ""
        )
        cluster_sections.append(
            f"=== CLUSTER cluster_id={short_id} ===\n"
            f"{prev_line}"
            f"Sources:\n{sources_text}"
        )
    return (
        "Synthesize neutral, factual bilingual (English & Bangla) summaries for EACH "
        "news cluster below.\n"
        "Rules:\n"
        "1. Return one entry in `items` for EVERY cluster_id listed below, copying "
        "`cluster_id` verbatim (e.g. 'c_a1b2c3d4'). Never merge or mix facts, outlets, or "
        "quotes across different clusters.\n"
        "2. For each cluster, cite every factual sentence in summary_en with inline "
        "[outlet_name_en] brackets (separate multiple outlets as [Outlet A] [Outlet B], "
        "never comma-joined), and in summary_bn with inline [outlet_name_bn] brackets, "
        "using ONLY outlets from that cluster.\n"
        "3. Provide structured claims with outlet_ids and supporting_quotes keyed by "
        "outlet_id (matching that cluster's outlet_id values), with verbatim quotes copied "
        "character-for-character from that cluster's source bodies.\n"
        "4. Optionally populate suggested_category strictly from this closed list: "
        f"[{categories_csv}] (or null if unsure), and optional suggested_subcategory slug.\n"
        "5. Optionally populate event_time_phrase and location_phrase ONLY as short verbatim "
        "phrases copied directly from that cluster's source text (never invent timestamps, "
        "coordinates, or P-codes; return null if not explicitly stated).\n\n"
        + "\n\n".join(cluster_sections)
    )


def _build_extractive_attributions_from_snapshots(
    originals: Sequence[SummarySourceSnapshot],
    *,
    is_update: bool,
) -> list[dict[str, Any]]:
    selected = _select_snapshot_sources(originals, max_items=3, is_update=is_update)
    attributions: list[dict[str, Any]] = []
    for snap in selected:
        verbatim = _first_lead_sentence(snap.body, snap.title)
        pub_bst = _normalize_bst(snap.published_time)
        attributions.append(
            {
                "claim_en": verbatim,
                "claim_bn": verbatim,
                "outlet_ids": [snap.outlet_id],
                "evidence": [
                    {
                        "article_id": str(snap.id),
                        "outlet_id": snap.outlet_id,
                        "outlet_name_en": snap.outlet_name_en,
                        "outlet_name_bn": snap.outlet_name_bn,
                        "outlet_scope": snap.outlet_scope,
                        "verbatim_quote": verbatim,
                        "article_url": snap.url,
                        "published_time": pub_bst.isoformat(),
                    }
                ],
            }
        )
    return attributions


def _build_synthesis_result_from_parsed(
    parsed: _LlmClusterSummary,
    *,
    originals: Sequence[SummarySourceSnapshot],
    articles_by_outlet: dict[str, list[SummarySourceSnapshot]],
    effective_update: bool,
) -> SummarySynthesisResult:
    """Validate citations & quotes strictly against ``originals`` for one cluster."""
    summary_en = normalize_citation_brackets(
        parsed.summary_en, sources=originals, target_lang="en"
    )
    summary_bn = normalize_citation_brackets(
        parsed.summary_bn, sources=originals, target_lang="bn"
    )
    alias_to_outlet_id = _build_outlet_id_alias_map(originals)

    if not extract_bracket_citations(summary_en):
        summary_en = _append_citation(summary_en or parsed.headline_en, originals[0].outlet_name_en)
    if not extract_bracket_citations(summary_bn):
        summary_bn = _append_citation(summary_bn or parsed.headline_bn, originals[0].outlet_name_bn)

    fact_attributions: list[dict[str, Any]] = []
    for claim in parsed.claims:
        resolved_oids: list[str] = []
        for raw_oid in claim.outlet_ids:
            if raw_oid in articles_by_outlet:
                resolved_oids.append(raw_oid)
            else:
                mapped_oid = alias_to_outlet_id.get(normalize_bangla(raw_oid).casefold())
                if mapped_oid and mapped_oid in articles_by_outlet:
                    resolved_oids.append(mapped_oid)
        valid_oids = list(dict.fromkeys(resolved_oids))
        if not valid_oids:
            valid_oids = [originals[0].outlet_id]
        evidence: list[dict[str, Any]] = []
        for oid in valid_oids:
            outlet_articles = articles_by_outlet[oid]
            raw_quote = claim.supporting_quotes.get(oid, "")
            if not raw_quote and claim.supporting_quotes:
                for q_key, q_val in claim.supporting_quotes.items():
                    if not q_val:
                        continue
                    q_norm = normalize_bangla(q_key).casefold()
                    if alias_to_outlet_id.get(q_norm) == oid:
                        raw_quote = q_val
                        break
            chosen: SummarySourceSnapshot | None = None
            if raw_quote:
                for cand in reversed(outlet_articles):
                    if _find_verbatim_quote_span(cand.body, raw_quote) is not None:
                        chosen = cand
                        break
            if chosen is None:
                chosen = (
                    max(outlet_articles, key=_article_recency_key)
                    if effective_update
                    else outlet_articles[0]
                )
            verbatim = _select_verbatim_quote(chosen.body, raw_quote, chosen.title)
            pub_bst = _normalize_bst(chosen.published_time)
            evidence.append(
                {
                    "article_id": str(chosen.id),
                    "outlet_id": chosen.outlet_id,
                    "outlet_name_en": chosen.outlet_name_en,
                    "outlet_name_bn": chosen.outlet_name_bn,
                    "outlet_scope": chosen.outlet_scope,
                    "verbatim_quote": verbatim,
                    "article_url": chosen.url,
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
        fact_attributions = _build_extractive_attributions_from_snapshots(
            originals, is_update=effective_update
        )

    (
        suggested_category,
        suggested_subcategory,
        event_time_phrase,
        location_phrase,
    ) = _normalize_llm_suggestions(parsed)

    return SummarySynthesisResult(
        headline_en=parsed.headline_en.strip() or originals[0].title,
        headline_bn=parsed.headline_bn.strip() or originals[0].title,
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


def _estimate_cluster_input_chars(item: ClusterSummaryInput) -> int:
    originals = [s for s in item.sources if not s.is_wire_duplicate]
    effective_update = item.is_update or bool(item.existing_summary_en)
    selected = _select_snapshot_sources(originals, max_items=6, is_update=effective_update)
    total = 300 + len(item.existing_summary_en or "")
    for snap in selected:
        total += 180 + len(snap.title) + min(len(snap.body), 1200)
    return total


def slice_summary_batches(
    items: Sequence[ClusterSummaryInput],
    *,
    max_items: int,
    max_chars: int,
) -> list[list[ClusterSummaryInput]]:
    """Greedily pack ``ClusterSummaryInput`` items into batches bounded by item and char caps."""
    if not items:
        return []
    cap_items = max(1, int(max_items))
    cap_chars = max(0, int(max_chars))
    batches: list[list[ClusterSummaryInput]] = []
    current: list[ClusterSummaryInput] = []
    current_chars = 0

    for item in items:
        item_chars = _estimate_cluster_input_chars(item)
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


async def synthesize_cluster_batch_llm(
    items: Sequence[ClusterSummaryInput],
    *,
    profile: LlmProfile | None = None,
    api_key: str | None = None,
    cooldown_wait_cap_s: float | None = None,
    _allow_missing_retry: bool = True,
) -> tuple[dict[UUID, SummarySynthesisResult], list[LlmUsageRecord], list[tuple[str, datetime]]]:
    """Synthesize 1..N clusters in one LLM call (pure Python, zero DB session access).

    Automatically bisects failing multi-cluster batches and retries missing items once.
    """
    resolved_key = (api_key if api_key is not None else settings.LLM_API_KEY).strip()
    if not resolved_key or not items:
        return {}, [], []

    prepared: list[
        tuple[
            ClusterSummaryInput,
            list[SummarySourceSnapshot],
            str,
            dict[str, list[SummarySourceSnapshot]],
            bool,
        ]
    ] = []
    for item in items:
        originals = [s for s in item.sources if not s.is_wire_duplicate]
        effective_update = item.is_update or bool(item.existing_summary_en)
        distinct_outlets = {s.outlet_id for s in originals}
        eligible_for_llm = len(distinct_outlets) >= 2 or (
            len(originals) >= 2
            and (effective_update or item.allow_single_outlet_multi_article)
        )
        if not eligible_for_llm:
            continue
        selected = _select_snapshot_sources(
            originals, max_items=6, is_update=effective_update
        )
        if not selected:
            continue
        sources_text, articles_by_outlet = _format_source_blocks(selected)
        prepared.append((item, selected, sources_text, articles_by_outlet, effective_update))

    if not prepared:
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
    batch_entries: list[
        tuple[
            str,
            tuple[
                ClusterSummaryInput,
                list[SummarySourceSnapshot],
                str,
                dict[str, list[SummarySourceSnapshot]],
                bool,
            ],
        ]
    ] = []
    if is_batch:
        seen_keys: set[str] = set()
        for idx, entry in enumerate(prepared):
            key = _batch_cluster_key(entry[0].cluster_id)
            if key in seen_keys:
                key = f"{key}_{idx}"
            seen_keys.add(key)
            batch_entries.append((key, entry))
        prompt_entries = [
            (key, entry[2], entry[0].existing_summary_en) for key, entry in batch_entries
        ]
        prompt = _build_batch_cluster_prompt(prompt_entries)
        response_model: type[BaseModel] = _LlmClusterSummaryBatch
    else:
        only_item, _sel, sources_text, _by_out, _upd = prepared[0]
        prompt = _build_single_cluster_prompt(
            sources_text, existing_summary_en=only_item.existing_summary_en
        )
        response_model = _LlmClusterSummary

    messages = [
        {
            "role": "system",
            "content": "You are a precise bilingual Bangladeshi news intelligence editor.",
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
        _record_batch_deferred_ids([item.cluster_id for item, *_ in prepared])
        return {}, [], []

    client = build_instructor_client(
        instructor,
        litellm.acompletion,
        mode_name=resolve_instructor_mode(settings.LLM_INSTRUCTOR_MODE, active_profile),
    )
    api_base = settings.effective_llm_api_base
    parsed: Any = None
    raw_completion: Any = None
    last_exc: Exception | None = None
    last_classified: ClassifiedLlmError | None = None
    used_model = ""
    used_slot_id: str | None = None
    used_req_started_at: float | None = None
    exhausted_models: list[tuple[str, datetime]] = []
    attempted_any = False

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
            default_timeout=15.0 if is_batch else 12.0,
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
                    caller="summarizer",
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
        if not attempted_any:
            _record_batch_deferred_ids([item.cluster_id for item, *_ in prepared])
            return {}, [], exhausted_models
        should_bisect = is_batch and _should_bisect_batch_error(last_classified, last_exc)
        if should_bisect:
            mid = len(prepared) // 2
            left_items = [entry[0] for entry in prepared[:mid]]
            right_items = [entry[0] for entry in prepared[mid:]]
            logger.info(
                "Batch summarization failed for %d clusters (%s); bisecting into %d + %d.",
                len(prepared),
                last_exc,
                len(left_items),
                len(right_items),
            )
            l_res, l_usage, l_exh = await synthesize_cluster_batch_llm(
                left_items,
                profile=active_profile,
                api_key=resolved_key,
                cooldown_wait_cap_s=wait_cap,
                _allow_missing_retry=_allow_missing_retry,
            )
            r_res, r_usage, r_exh = await synthesize_cluster_batch_llm(
                right_items,
                profile=active_profile,
                api_key=resolved_key,
                cooldown_wait_cap_s=wait_cap,
                _allow_missing_retry=_allow_missing_retry,
            )
            merged_res = {**l_res, **r_res}
            return merged_res, [*l_usage, *r_usage], [*exhausted_models, *l_exh, *r_exh]

        logger.warning(
            "LLM summarization failed across candidate models; falling back offline: %s",
            _format_llm_exc(last_exc),
        )
        if last_classified is not None and last_classified.kind in (
            "transient",
            "rate_limit",
            "daily_quota",
            "not_found",
        ):
            _record_batch_deferred_ids([item.cluster_id for item, *_ in prepared])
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
            caller="summarizer",
            model=active_model,
            status="ok",
            items=len(prepared),
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            cost_usd=cost_usd,
        )
    )

    results: dict[UUID, SummarySynthesisResult] = {}
    if not is_batch:
        only_item, selected, _txt, articles_by_outlet, effective_update = prepared[0]
        results[only_item.cluster_id] = _build_synthesis_result_from_parsed(
            parsed,
            originals=selected,
            articles_by_outlet=articles_by_outlet,
            effective_update=effective_update,
        )
        return results, usage_records, exhausted_models

    key_to_entry: dict[str, Any] = {}
    for key, entry in batch_entries:
        key_to_entry[key] = entry
        key_to_entry.setdefault(entry[0].cluster_id.hex[:8], entry)
        key_to_entry.setdefault(str(entry[0].cluster_id), entry)
    for b_item in getattr(parsed, "items", []) or ():
        key = str(getattr(b_item, "cluster_id", "") or "").strip()
        entry = key_to_entry.get(key)
        if entry is None:
            continue
        item, selected, _txt, articles_by_outlet, effective_update = entry
        if item.cluster_id in results:
            continue
        results[item.cluster_id] = _build_synthesis_result_from_parsed(
            b_item,
            originals=selected,
            articles_by_outlet=articles_by_outlet,
            effective_update=effective_update,
        )

    missing_inputs = [entry[0] for entry in prepared if entry[0].cluster_id not in results]
    if missing_inputs and _allow_missing_retry:
        logger.info(
            "Batch summary omitted %d/%d clusters; retrying missing items.",
            len(missing_inputs),
            len(prepared),
        )
        m_res, m_usage, m_exh = await synthesize_cluster_batch_llm(
            missing_inputs,
            profile=active_profile,
            api_key=resolved_key,
            cooldown_wait_cap_s=wait_cap,
            _allow_missing_retry=False,
        )
        results.update(m_res)
        usage_records.extend(m_usage)
        exhausted_models.extend(m_exh)

    return results, usage_records, exhausted_models


async def _call_llm_summarizer(
    session: AsyncSession,
    articles_with_outlets: Sequence[tuple[NewsArticle, Outlet]],
    *,
    existing_summary_en: str | None = None,
    is_update: bool = False,
    allow_single_outlet_multi_article: bool = False,
) -> SummarySynthesisResult | None:
    """Call Instructor + LiteLLM with explicit api_key, budget guard, and cost logging."""
    api_key = settings.LLM_API_KEY.strip()
    if not api_key:
        return None

    snapshots = snapshot_cluster_sources(articles_with_outlets)
    originals = [s for s in snapshots if not s.is_wire_duplicate]
    effective_update = is_update or bool(existing_summary_en)
    distinct_outlets = {s.outlet_id for s in originals}
    eligible_for_llm = len(distinct_outlets) >= 2 or (
        len(originals) >= 2
        and (effective_update or allow_single_outlet_multi_article)
    )
    if not eligible_for_llm:
        return None

    selected = _select_snapshot_sources(
        originals, max_items=6, is_update=effective_update
    )
    sources_text, articles_by_outlet = _format_source_blocks(selected)
    prompt = _build_single_cluster_prompt(
        sources_text, existing_summary_en=existing_summary_en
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
            default_timeout=12,
            temperature=0.1,
            max_tokens=settings.effective_summary_max_tokens(spec, batch_size=1),
            api_base=api_base,
            extra={"response_model": _LlmClusterSummary},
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
                    caller="summarizer",
                    model=candidate_model,
                    status="error",
                    items=len(selected),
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
        logger.warning(
            "LLM summarization failed across candidate models; falling back offline: %s",
            _format_llm_exc(last_exc),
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
            caller="summarizer",
            model=active_model,
            status="ok",
            items=len(selected),
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            cost_usd=cost_usd,
        )
    )

    return _build_synthesis_result_from_parsed(
        parsed,
        originals=selected,
        articles_by_outlet=articles_by_outlet,
        effective_update=effective_update,
    )


_should_bisect_batch_error = should_bisect_batch_error


async def synthesize_cluster_summary(
    session: AsyncSession,
    articles_with_outlets: Sequence[tuple[NewsArticle, Outlet]],
    *,
    is_update: bool = False,
    existing_summary_en: str | None = None,
    allow_llm: bool = True,
    allow_single_outlet_multi_article: bool = False,
) -> SummarySynthesisResult:
    """Synthesize bilingual summary via LLM if allowed & healthy, else offline fallback."""
    if allow_llm:
        llm_result = await _call_llm_summarizer(
            session,
            articles_with_outlets,
            existing_summary_en=existing_summary_en,
            is_update=is_update,
            allow_single_outlet_multi_article=allow_single_outlet_multi_article,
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


def _extract_coords_from_geom_wkt(geom: Any) -> tuple[float, float] | None:
    """Parse (lon, lat) from an EWKT/WKT POINT string when available."""
    if not isinstance(geom, str):
        return None
    idx = geom.find("POINT(")
    if idx == -1:
        return None
    inner = geom[idx + len("POINT(") :].split(")", 1)[0]
    parts = inner.split()
    if len(parts) < 2:
        return None
    try:
        return (float(parts[0]), float(parts[1]))
    except ValueError:
        return None


async def _build_outbox_payload(
    session: AsyncSession,
    cluster: NewsCluster,
    articles_with_outlets: Sequence[tuple[Any, Any]],
    *,
    precomputed_coords: tuple[float, float] | None = None,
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
        wkt_coords = _extract_coords_from_geom_wkt(getattr(cluster, "geom", None))
        if wkt_coords is not None:
            lon, lat = wkt_coords
        elif precomputed_coords is not None:
            lon, lat = float(precomputed_coords[0]), float(precomputed_coords[1])
        else:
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
    precomputed_synthesis: SummarySynthesisResult | None = None,
    preloaded_articles: Sequence[tuple[Any, Any]] | None = None,
    preloaded_revisions: Sequence[ClusterRevision] | None = None,
    precomputed_coords: tuple[float, float] | None = None,
    replace_initial_revision: bool = False,
    defer_llm_revision: bool = False,
    preserve_pending_llm: bool = False,
    emit_outbox: bool = True,
) -> bool:
    """Recompute corroboration index, synthesize summary on fact-diff, append revision, emit outbox.

    When ``replace_initial_revision`` is True and the cluster currently has only
    ``revision_no == 1``, updates that initial revision in place instead of
    appending revision 2 (keeping ``cluster.current_revision_no == 1``).

    When ``defer_llm_revision`` is True and the cluster already has a revision
    that is not being replaced in place, updates coverage/corroboration metrics
    and marks ``summary_status='pending_llm'`` without inserting an intermediate
    extractive ``ClusterRevision`` or overwriting existing summary text.

    Returns True if a revision was appended, updated, or deferred for LLM synthesis.
    """
    articles_with_outlets = (
        list(preloaded_articles)
        if preloaded_articles is not None
        else await list_cluster_articles(
            session,
            cluster.id,
            include_wire_duplicates=True,
            include_embeddings=False,
        )
    )
    if not articles_with_outlets:
        return False

    breakdown, corroboration_index = count_original_outlets_and_breakdown(
        articles_with_outlets
    )
    existing_revs = (
        list(preloaded_revisions)
        if preloaded_revisions is not None
        else await list_cluster_revisions(session, cluster.id)
    )
    is_new_cluster = len(existing_revs) == 0
    should_replace_initial = (
        replace_initial_revision
        and len(existing_revs) == 1
        and int(existing_revs[0].revision_no) == 1
    )
    treat_as_initial = is_new_cluster or should_replace_initial

    diff_detected = (
        precomputed_synthesis is not None
        or force_revision
        or is_new_cluster
        or has_material_fact_diff(
            cluster,
            articles_with_outlets,
            breakdown,
            trigger_article_ids=trigger_article_ids,
            existing_revs=existing_revs,
        )
    )
    should_defer_revision = (
        defer_llm_revision
        and precomputed_synthesis is None
        and not treat_as_initial
        and getattr(cluster, "content_type", "news") == "news"
    )

    synth: SummarySynthesisResult | None = None
    if diff_detected and not should_defer_revision:
        if precomputed_synthesis is not None:
            synth = precomputed_synthesis
        else:
            originals_for_elig = [
                art for art, _ in articles_with_outlets if not art.is_wire_duplicate
            ]
            distinct_outlets_for_elig = {str(art.outlet_id) for art in originals_for_elig}
            extra_synth_kwargs: dict[str, Any] = {}
            if (
                should_replace_initial
                and len(distinct_outlets_for_elig) < 2
                and len(originals_for_elig) >= 2
            ):
                extra_synth_kwargs["allow_single_outlet_multi_article"] = True
            synth = await synthesize_cluster_summary(
                session,
                articles_with_outlets,
                is_update=not treat_as_initial,
                existing_summary_en=None if treat_as_initial else cluster.summary_en,
                allow_llm=allow_llm,
                **extra_synth_kwargs,
            )
        if require_llm and not synth.used_llm:
            return False
    elif require_llm:
        return False

    old_breakdown = cluster.coverage_breakdown or {}
    breakdown_changed = any(
        int(old_breakdown.get(k, 0) or 0) != int(breakdown.get(k, 0) or 0)
        for k in (
            "international_count",
            "national_count",
            "local_count",
            "unique_original_count",
        )
    )
    new_corroboration = Decimal(str(corroboration_index))
    corroboration_changed = (
        cluster.corroboration_index is None
        or Decimal(str(cluster.corroboration_index)) != new_corroboration
    )

    cluster.coverage_breakdown = breakdown
    cluster.corroboration_index = new_corroboration
    if diff_detected or breakdown_changed or corroboration_changed:
        cluster.updated_at = datetime.now(UTC)

    if should_defer_revision and diff_detected:
        prior_status = getattr(cluster, "summary_status", None)
        cluster.summary_status = "pending_llm"
        if prior_status not in ("pending_llm", "in_progress"):
            cluster.summary_attempts = 0
            cluster.summary_last_error_at = None
    elif diff_detected and synth is not None:
        cluster.headline_en = synth.headline_en
        cluster.headline_bn = synth.headline_bn
        cluster.summary_en = synth.summary_en
        cluster.summary_bn = synth.summary_bn
        cluster.fact_attributions = synth.fact_attributions

        current_max_upd = max(
            (
                int(getattr(art, "update_count", 0) or 0)
                for art, _ in articles_with_outlets
                if not getattr(art, "is_wire_duplicate", False)
            ),
            default=0,
        )
        cluster.last_revised_max_update_count = max(
            int(getattr(cluster, "last_revised_max_update_count", 0) or 0),
            current_max_upd,
        )
        if synth.used_llm and not (
            preserve_pending_llm
            and getattr(cluster, "summary_status", None) == "pending_llm"
        ):
            cluster.summary_status = "llm_ready"
            cluster.summary_attempts = 0
            cluster.summary_last_error_at = None

        if on_synthesis is not None:
            maybe_coro = on_synthesis(synth)
            if inspect.isawaitable(maybe_coro):
                await maybe_coro

        db_max_rev: int | None = None
        if isinstance(session, AsyncSession):
            await session.execute(
                select(NewsCluster.id)
                .where(NewsCluster.id == cluster.id)
                .with_for_update()
            )
            db_max_rev = int(
                (
                    await session.execute(
                        select(func.coalesce(func.max(ClusterRevision.revision_no), 0)).where(
                            ClusterRevision.cluster_id == cluster.id
                        )
                    )
                ).scalar_one()
                or 0
            )
            if should_replace_initial and db_max_rev > 1:
                should_replace_initial = False

        if should_replace_initial:
            initial_rev = existing_revs[0]
            merged_triggers: list[UUID] = []
            seen_triggers: set[UUID] = set()
            for tid in (*(initial_rev.trigger_article_ids or ()), *trigger_article_ids):
                if tid not in seen_triggers:
                    seen_triggers.add(tid)
                    merged_triggers.append(tid)
            initial_rev.trigger_article_ids = merged_triggers
            initial_rev.what_changed_en = synth.what_changed_en
            initial_rev.what_changed_bn = synth.what_changed_bn
            initial_rev.headline_en = synth.headline_en
            initial_rev.headline_bn = synth.headline_bn
            initial_rev.summary_en = synth.summary_en
            initial_rev.summary_bn = synth.summary_bn
            initial_rev.corroboration_index = Decimal(str(corroboration_index))
            initial_rev.coverage_breakdown = breakdown
            initial_rev.fact_attributions = synth.fact_attributions
            cluster.current_revision_no = 1
        else:
            if db_max_rev is not None:
                base_rev = max(
                    db_max_rev,
                    existing_revs[-1].revision_no if existing_revs else 0,
                )
                next_rev_no = base_rev + 1
            else:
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

    # Contract v2.1 §2: Map SSE emits factual news only (opinion/editorial stay portal-only).
    is_news_event = getattr(cluster, "content_type", "news") == "news"
    if not emit_outbox:
        return diff_detected

    # Ghost-pin guard (Contract v2.1 §2.5): emit cluster_removed FIRST if a localized cluster
    # transitioned to National, moved to a different district, became non-news,
    # OR dropped any affected BST date (including D+1 lookback for 22:00-23:59 BST).
    was_localized = (
        previous_location_precision is not None
        and previous_location_precision != "National"
        and previous_district_id is not None
    )
    district_changed = (
        previous_district_id is not None
        and previous_district_id != cluster.district_id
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
    old_dates = (
        set(compute_affected_dates(previous_event_time))
        if previous_event_time is not None
        else set()
    )
    new_dates = set(compute_affected_dates(cluster.event_time))
    removed_dates = sorted(old_dates - new_dates)
    location_or_scope_removed = (
        was_localized
        and (
            cluster.location_precision == "National"
            or district_changed
            or not is_news_event
        )
    ) or (district_changed and previous_location_precision != "National")

    emitted_removed_dates: set[str] = set()
    if location_or_scope_removed:
        remove_targets = (
            sorted(old_dates) if old_dates else [prev_evt_bst.strftime("%Y-%m-%d")]
        )
        for d_str in remove_targets:
            await insert_outbox_event(
                session,
                event_type="cluster_removed",
                district_id=previous_district_id,
                affected_dates=affected_dates,
                payload={
                    "id": str(cluster.id),
                    "merged_into_id": None,
                    "date": d_str,
                },
            )
            emitted_removed_dates.add(d_str)

    if was_localized and removed_dates:
        remove_district = (
            previous_district_id
            if previous_district_id is not None
            else cluster.district_id
        )
        for d_str in removed_dates:
            if d_str in emitted_removed_dates:
                continue
            await insert_outbox_event(
                session,
                event_type="cluster_removed",
                district_id=remove_district,
                affected_dates=affected_dates,
                payload={
                    "id": str(cluster.id),
                    "merged_into_id": None,
                    "date": d_str,
                },
            )
            emitted_removed_dates.add(d_str)

    if not is_news_event:
        return diff_detected

    event_type, payload = await _build_outbox_payload(
        session,
        cluster,
        articles_with_outlets,
        precomputed_coords=precomputed_coords,
    )
    await insert_outbox_event(
        session,
        event_type=event_type,
        district_id=cluster.district_id,
        affected_dates=affected_dates,
        payload=payload,
    )
    return diff_detected
