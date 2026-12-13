"""Unit tests for equal-weight Corroboration Index and wire-duplicate immunity."""

from datetime import UTC, datetime
from types import SimpleNamespace

from app.pipeline.corroboration import (
    compute_corroboration_index,
    count_original_outlets_and_breakdown,
)


def test_zero_and_negative_counts_clamp_cleanly() -> None:
    """Zero outlets returns 0.0 and negative counts clamp to 0."""
    assert compute_corroboration_index(0, 0, 0) == 0.0
    assert compute_corroboration_index(-3, 0, 0) == 0.0
    assert compute_corroboration_index(-1, -2, -5, distinct_languages=3) == 0.0
    assert compute_corroboration_index(-2, 1, 0) == 30.2


def test_equal_dignity_for_single_outlet_and_no_bonus_under_two() -> None:
    """Any single outlet yields 30.2 regardless of scope or distinct_languages."""
    assert compute_corroboration_index(1, 0, 0) == 30.2
    assert compute_corroboration_index(0, 1, 0) == 30.2
    assert compute_corroboration_index(0, 0, 1) == 30.2
    assert compute_corroboration_index(0, 0, 1, distinct_languages=2) == 30.2
    assert compute_corroboration_index(1, 0, 0, distinct_languages=3) == 30.2


def test_no_local_cap_for_multiple_independent_local_outlets() -> None:
    """Independent local outlets corroborate identically to national outlets."""
    assert compute_corroboration_index(0, 0, 4, distinct_languages=1) == 76.3
    assert compute_corroboration_index(0, 4, 0, distinct_languages=1) == 76.3
    assert compute_corroboration_index(0, 0, 6, distinct_languages=1) == 88.5
    assert compute_corroboration_index(0, 6, 0, distinct_languages=1) == 88.5


def test_exact_reference_table_and_breadth_bonuses() -> None:
    """Verify exact spec reference values for cross-scope and bilingual bonuses."""
    assert compute_corroboration_index(0, 2, 0, distinct_languages=1) == 51.3
    assert compute_corroboration_index(0, 2, 0, distinct_languages=2) == 55.3
    assert compute_corroboration_index(0, 1, 1, distinct_languages=1) == 57.3
    assert compute_corroboration_index(0, 1, 1, distinct_languages=2) == 61.3
    assert compute_corroboration_index(0, 3, 1, distinct_languages=2) == 86.3
    assert compute_corroboration_index(1, 1, 1, distinct_languages=2) == 79.0
    assert compute_corroboration_index(0, 10, 0, distinct_languages=2) == 98.0


def test_wire_duplicate_immunity_and_distinct_outlet_counting() -> None:
    """1 original local + 9 wire dups stays 30.2; duplicate outlet articles count once."""
    now = datetime(2026, 12, 13, 9, 0, tzinfo=UTC)
    articles = [
        {
            "outlet_id": "dainik-azadi",
            "scope": "local",
            "language": "bn",
            "is_wire_duplicate": False,
            "ts": now,
        },
        # Duplicate original article from same outlet_id counts once
        {
            "outlet_id": "dainik-azadi",
            "scope": "local",
            "language": "bn",
            "is_wire_duplicate": False,
            "ts": now,
        },
        *[
            {
                "outlet_id": f"wire-copy-{i}",
                "scope": "national",
                "language": "en" if i % 2 == 0 else "bn",
                "is_wire_duplicate": True,
                "ts": now,
            }
            for i in range(9)
        ],
    ]
    breakdown, score = count_original_outlets_and_breakdown(articles)
    assert breakdown == {
        "international_count": 0,
        "national_count": 0,
        "local_count": 1,
        "unique_original_count": 1,
        "syndicated_duplicate_count": 9,
    }
    assert score == 30.2


def test_supports_orm_pairs_objects_lookup_and_unknown_scope_fallback() -> None:
    """Supports (article, outlet) pairs, SimpleNamespace objects, outlet_scopes map, and unknown fallback."""
    pair_articles = [
        (
            SimpleNamespace(outlet_id="bbc-bangla", language="bn", is_wire_duplicate=False),
            SimpleNamespace(id="bbc-bangla", scope="international", language="bn"),
        ),
        (
            SimpleNamespace(outlet_id="the-daily-star", language="en", is_wire_duplicate=False),
            SimpleNamespace(id="the-daily-star", scope="national", language="en"),
        ),
        SimpleNamespace(outlet_id="custom-paper", outlet_scope="regional-unknown", language="bn", is_wire_duplicate=False),
    ]
    breakdown, score = count_original_outlets_and_breakdown(pair_articles)
    assert breakdown == {
        "international_count": 1,
        "national_count": 1,
        "local_count": 1,
        "unique_original_count": 3,
        "syndicated_duplicate_count": 0,
    }
    assert score == 79.0

    # Using outlet_scopes mapping fallback when dict/object omits scope
    mapped_articles = [
        {"outlet_id": "prothom-alo", "language": "bn", "is_wire_duplicate": False},
        SimpleNamespace(outlet_id="daily-karatoa", language="bn", is_wire_duplicate=False),
    ]
    breakdown2, score2 = count_original_outlets_and_breakdown(
        mapped_articles,
        outlet_scopes={"prothom-alo": "national", "daily-karatoa": "local"},
    )
    assert breakdown2 == {
        "international_count": 0,
        "national_count": 1,
        "local_count": 1,
        "unique_original_count": 2,
        "syndicated_duplicate_count": 0,
    }
    assert score2 == 57.3
