"""Unit tests for deterministic Trust Score and wire-duplicate immunity."""

from datetime import UTC, datetime
from math import exp

from app.pipeline.trust_score import (
    compute_trust_score,
    count_original_outlets_and_breakdown,
)


def test_exact_trust_score_formula_values() -> None:
    """Verify compute_trust_score matches News_Spec.md §7 formula."""
    # 3 Tier-1 + 1 Tier-2 -> W = 3.5*3 + 1.8*1 = 12.3
    expected = min(98.0, round(100.0 * (1.0 - exp(-0.24 * 12.3)), 1))
    assert compute_trust_score(3, 1, 0) == expected
    assert compute_trust_score(0, 0, 0) == 0.0
    # Very high tier counts cap at 98.0
    assert compute_trust_score(10, 5, 5) == 98.0


def test_tier3_only_capped_at_45() -> None:
    """Tier-3-only clusters must stay clamped at <= 45.0 regardless of count."""
    assert compute_trust_score(0, 0, 1) <= 45.0
    assert compute_trust_score(0, 0, 3) <= 45.0
    assert compute_trust_score(0, 0, 20) == 45.0
    # Adding even a single Tier-2 or Tier-1 lifts the 45.0 cap
    assert compute_trust_score(0, 1, 10) > 45.0
    assert compute_trust_score(1, 0, 0) > 45.0


def test_strict_monotonicity_across_tiers() -> None:
    """Adding an original Tier-1, Tier-2, or Tier-3 outlet strictly increases score until cap."""
    s0 = compute_trust_score(0, 0, 1)
    s1 = compute_trust_score(0, 0, 2)
    s2 = compute_trust_score(0, 1, 0)
    s3 = compute_trust_score(1, 0, 0)
    s4 = compute_trust_score(1, 1, 0)
    s5 = compute_trust_score(2, 1, 0)
    assert s0 < s1 < s2 < s3 < s4 < s5


def test_wire_duplicate_immunity_and_distinct_outlet_counting() -> None:
    """Wire duplicates and duplicate outlet articles must not inflate trust score."""
    now = datetime(2026, 11, 26, 9, 0, tzinfo=UTC)
    base_articles = [
        {"outlet_id": "prothom-alo", "tier": 1, "is_wire_duplicate": False, "ts": now},
        {"outlet_id": "somoy-news", "tier": 2, "is_wire_duplicate": False, "ts": now},
    ]
    breakdown_base, score_base = count_original_outlets_and_breakdown(base_articles)
    assert breakdown_base == {
        "tier1_count": 1,
        "tier2_count": 1,
        "tier3_count": 0,
        "unique_original_count": 2,
        "syndicated_duplicate_count": 0,
    }

    with_wire_dups = [
        *base_articles,
        {"outlet_id": "jugantor", "tier": 1, "is_wire_duplicate": True, "ts": now},
        {"outlet_id": "risingbd", "tier": 3, "is_wire_duplicate": True, "ts": now},
        {"outlet_id": "bdnews24-bn", "tier": 1, "is_wire_duplicate": True, "ts": now},
        # Same original outlet appearing twice should still count once
        {"outlet_id": "prothom-alo", "tier": 1, "is_wire_duplicate": False, "ts": now},
    ]
    breakdown_dups, score_dups = count_original_outlets_and_breakdown(with_wire_dups)
    assert score_dups == score_base
    assert breakdown_dups == {
        "tier1_count": 1,
        "tier2_count": 1,
        "tier3_count": 0,
        "unique_original_count": 2,
        "syndicated_duplicate_count": 3,
    }
