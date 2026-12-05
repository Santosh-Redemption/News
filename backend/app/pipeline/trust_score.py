"""Deterministic tier-weighted Trust Score and outlet breakdown helpers."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from math import exp
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from app.db.repositories import list_cluster_articles


def compute_trust_score(n_tier1: int, n_tier2: int, n_tier3: int) -> float:
    """Compute deterministic Trust Score (0-100) matching News_Spec.md §7.

    Formula:
        W = 3.5 * n_tier1 + 1.8 * n_tier2 + 0.4 * n_tier3
        S = min(98.0, round(100.0 * (1.0 - exp(-0.24 * W)), 1))
        If n_tier1 == 0 and n_tier2 == 0, clamp S <= 45.0.
    """
    n1 = max(0, int(n_tier1))
    n2 = max(0, int(n_tier2))
    n3 = max(0, int(n_tier3))
    weighted = (3.5 * n1) + (1.8 * n2) + (0.4 * n3)
    score = round(100.0 * (1.0 - exp(-0.24 * weighted)), 1)
    if n1 == 0 and n2 == 0:
        return min(score, 45.0)
    return min(score, 98.0)


def _extract_article_fields(
    item: Any, outlet_tiers: Mapping[str, int] | None = None
) -> tuple[str, int, bool]:
    """Extract (outlet_id, tier, is_wire_duplicate) from ORM pairs, objects, or dicts."""
    if not isinstance(item, (str, bytes, Mapping)) and hasattr(item, "__len__") and len(item) == 2:
        article, outlet = item[0], item[1]
        outlet_id = str(getattr(article, "outlet_id", outlet.id))
        tier = int(outlet.tier)
        is_dup = bool(getattr(article, "is_wire_duplicate", False))
        return outlet_id, tier, is_dup

    if isinstance(item, Mapping):
        outlet_id = str(item["outlet_id"])
        is_dup = bool(item.get("is_wire_duplicate", False))
        raw_tier = item.get("tier")
        if raw_tier is None and outlet_tiers is not None:
            raw_tier = outlet_tiers.get(outlet_id, 3)
        tier = int(raw_tier if raw_tier is not None else 3)
        return outlet_id, tier, is_dup

    outlet_id = str(item.outlet_id)
    is_dup = bool(getattr(item, "is_wire_duplicate", False))
    raw_tier = getattr(item, "tier", None)
    if raw_tier is None and outlet_tiers is not None:
        raw_tier = outlet_tiers.get(outlet_id, 3)
    tier = int(raw_tier if raw_tier is not None else 3)
    return outlet_id, tier, is_dup


def count_original_outlets_and_breakdown(
    articles: Iterable[Any],
    outlet_tiers: Mapping[str, int] | None = None,
) -> tuple[dict[str, int], float]:
    """Count distinct original outlet_ids (is_wire_duplicate=False) by tier and score.

    Wire duplicates contribute only to ``syndicated_duplicate_count`` and never
    inflate ``tier*_count``, ``unique_original_count``, or ``trust_score``.
    """
    original_by_tier: dict[int, set[str]] = {1: set(), 2: set(), 3: set()}
    syndicated_duplicate_count = 0

    for item in articles:
        outlet_id, tier, is_wire_duplicate = _extract_article_fields(item, outlet_tiers)
        if is_wire_duplicate:
            syndicated_duplicate_count += 1
            continue
        bucket = tier if tier in (1, 2, 3) else 3
        original_by_tier[bucket].add(outlet_id)

    n1 = len(original_by_tier[1])
    n2 = len(original_by_tier[2])
    n3 = len(original_by_tier[3])
    breakdown = {
        "tier1_count": n1,
        "tier2_count": n2,
        "tier3_count": n3,
        "unique_original_count": n1 + n2 + n3,
        "syndicated_duplicate_count": syndicated_duplicate_count,
    }
    return breakdown, compute_trust_score(n1, n2, n3)


async def recompute_cluster_trust(
    session: AsyncSession, cluster_id: UUID
) -> tuple[dict[str, int], float]:
    """Load cluster articles joined with outlets and compute breakdown + trust score."""
    rows = await list_cluster_articles(
        session, cluster_id, include_wire_duplicates=True
    )
    return count_original_outlets_and_breakdown(rows)
