"""Equal-weight, breadth-aware Corroboration Index and outlet coverage helpers."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from math import exp
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.repositories import list_cluster_articles

VALID_OUTLET_SCOPES = frozenset({"international", "national", "local"})


def compute_corroboration_index(
    n_international: int,
    n_national: int,
    n_local: int,
    *,
    distinct_languages: int = 1,
) -> float:
    """Compute equal-weight, breadth-aware Corroboration Index (0-100)."""
    n_intl = max(0, int(n_international))
    n_nat = max(0, int(n_national))
    n_loc = max(0, int(n_local))
    n = n_intl + n_nat + n_loc
    if n == 0:
        return 0.0

    base = 100.0 * (1.0 - exp(-0.36 * n))
    scopes_present = int(n_intl > 0) + int(n_nat > 0) + int(n_loc > 0)
    scope_bonus = (
        9.0
        if (n >= 2 and scopes_present >= 3)
        else (6.0 if (n >= 2 and scopes_present == 2) else 0.0)
    )
    lang_bonus = 4.0 if (n >= 2 and int(distinct_languages) >= 2) else 0.0
    return min(98.0, round(base + scope_bonus + lang_bonus, 1))


def _normalize_scope(raw_scope: Any) -> str:
    """Normalize an outlet scope string, falling back unknown values to 'local'."""
    if raw_scope is None:
        return "local"
    scope = str(raw_scope).strip().lower()
    return scope if scope in VALID_OUTLET_SCOPES else "local"


def _extract_article_fields(
    item: Any, outlet_scopes: Mapping[str, str] | None = None
) -> tuple[str, str, str | None, bool]:
    """Extract (outlet_id, scope, language, is_wire_duplicate) from ORM pairs, objects, or dicts."""
    if not isinstance(item, (str, bytes, Mapping)) and hasattr(item, "__len__") and len(item) == 2:
        article, outlet = item[0], item[1]
        outlet_id = str(getattr(article, "outlet_id", outlet.id))
        raw_scope = getattr(outlet, "scope", None)
        if raw_scope is None and outlet_scopes is not None:
            raw_scope = outlet_scopes.get(outlet_id)
        raw_lang = getattr(article, "language", None) or getattr(outlet, "language", None)
        is_dup = bool(getattr(article, "is_wire_duplicate", False))
        lang = str(raw_lang).strip().lower() if raw_lang else None
        return outlet_id, _normalize_scope(raw_scope), lang, is_dup

    if isinstance(item, Mapping):
        outlet_id = str(item["outlet_id"])
        is_dup = bool(item.get("is_wire_duplicate", False))
        raw_scope = item.get("scope")
        if raw_scope is None:
            raw_scope = item.get("outlet_scope")
        if raw_scope is None and outlet_scopes is not None:
            raw_scope = outlet_scopes.get(outlet_id)
        raw_lang = item.get("language")
        lang = str(raw_lang).strip().lower() if raw_lang else None
        return outlet_id, _normalize_scope(raw_scope), lang, is_dup

    outlet_id = str(item.outlet_id)
    is_dup = bool(getattr(item, "is_wire_duplicate", False))
    raw_scope = getattr(item, "scope", None)
    if raw_scope is None:
        raw_scope = getattr(item, "outlet_scope", None)
    if raw_scope is None and outlet_scopes is not None:
        raw_scope = outlet_scopes.get(outlet_id)
    raw_lang = getattr(item, "language", None)
    lang = str(raw_lang).strip().lower() if raw_lang else None
    return outlet_id, _normalize_scope(raw_scope), lang, is_dup


def count_original_outlets_and_breakdown(
    articles: Iterable[Any],
    outlet_scopes: Mapping[str, str] | None = None,
) -> tuple[dict[str, int], float]:
    """Count distinct original outlet_ids (is_wire_duplicate=False) by scope and compute index.

    Wire duplicates contribute only to ``syndicated_duplicate_count`` and never
    inflate scope counts, ``unique_original_count``, or ``corroboration_index``.
    """
    original_by_scope: dict[str, set[str]] = {
        "international": set(),
        "national": set(),
        "local": set(),
    }
    languages: set[str] = set()
    syndicated_duplicate_count = 0

    for item in articles:
        outlet_id, scope, lang, is_wire_duplicate = _extract_article_fields(
            item, outlet_scopes
        )
        if is_wire_duplicate:
            syndicated_duplicate_count += 1
            continue
        original_by_scope[scope].add(outlet_id)
        if lang:
            languages.add(lang)

    n_intl = len(original_by_scope["international"])
    n_nat = len(original_by_scope["national"])
    n_loc = len(original_by_scope["local"])
    breakdown = {
        "international_count": n_intl,
        "national_count": n_nat,
        "local_count": n_loc,
        "unique_original_count": n_intl + n_nat + n_loc,
        "syndicated_duplicate_count": syndicated_duplicate_count,
    }
    distinct_languages = max(1, len(languages))
    return breakdown, compute_corroboration_index(
        n_intl,
        n_nat,
        n_loc,
        distinct_languages=distinct_languages,
    )


async def recompute_cluster_corroboration(
    session: AsyncSession, cluster_id: UUID
) -> tuple[dict[str, int], float]:
    """Load cluster articles joined with outlets and compute breakdown + corroboration index."""
    rows = await list_cluster_articles(
        session, cluster_id, include_wire_duplicates=True
    )
    return count_original_outlets_and_breakdown(rows)
