"""Offline unit tests for gold dataset export targeting, split isolation, and CLI filtering."""

import json
from pathlib import Path
from typing import Any

import pytest

from app.pipeline.geocoder import GeoGazetteer
from app.scripts.eval_pipeline import _infer_body_quality, main, select_targeted_records


def _make_record(
    article_id: str,
    *,
    outlet_id: str = "thedailystar",
    language: str = "en",
    url: str = "https://www.thedailystar.net/news/bangladesh/story",
    title: str = "Local update in Dhaka",
    body: str = "A long enough article body about events in Bangladesh " * 4,
    body_quality: str = "full",
    rss_categories: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "article_id": article_id,
        "outlet_id": outlet_id,
        "language": language,
        "url": url,
        "title": title,
        "body": body,
        "published_time": "2026-11-26T12:00:00+06:00",
        "body_quality": body_quality,
        "rss_categories": rss_categories or [],
        "gold_event_time": None,
        "gold_district_id": None,
        "gold_upazila_id": None,
        "gold_category": None,
        "gold_content_type": None,
    }


def test_infer_body_quality_marks_gnews_and_short_bodies_as_snippet() -> None:
    """Google News proxy URLs and short bodies (< 120 chars) are downgraded to snippet."""
    assert (
        _infer_body_quality(
            "full",
            "https://news.google.com/rss/articles/CBMi123",
            "Very long text " * 20,
        )
        == "snippet"
    )
    assert (
        _infer_body_quality(
            "full",
            "https://www.thedailystar.net/news/story",
            "Short summary.",
        )
        == "snippet"
    )
    assert (
        _infer_body_quality(
            "full",
            "https://www.thedailystar.net/news/story",
            "Detailed investigative report " * 10,
        )
        == "full"
    )
    assert (
        _infer_body_quality(
            "snippet",
            "https://www.thedailystar.net/news/story",
            "Detailed investigative report " * 10,
        )
        == "snippet"
    )


def test_select_targeted_records_skips_junk_and_splits_deterministically() -> None:
    """Targeted selector filters junk, keeps dev/test counts exact, and prioritizes rare/full."""
    gz = GeoGazetteer.from_json()
    records: list[dict[str, Any]] = [
        # Should be filtered as a junk section/navigation page
        _make_record(
            "junk-1",
            outlet_id="bd-pratidin",
            language="bn",
            title="জাতীয় - bd-pratidin.com",
            body="জাতীয় bd-pratidin.com — জাতীয় - bd-pratidin.com",
        ),
    ]
    # Add ordinary snippet 'other' records
    for i in range(8):
        records.append(
            _make_record(
                f"other-snip-{i}",
                outlet_id=f"outlet-{i % 3}",
                language="bn" if i % 2 == 0 else "en",
                url=f"https://news.google.com/rss/articles/{i}",
                title=f"General announcement number {i}",
                body=f"General announcement number {i}",
                body_quality="snippet",
            )
        )
    # Add rare-category full-body records (health / education)
    for i in range(4):
        records.append(
            _make_record(
                f"rare-full-{i}",
                outlet_id=f"outlet-{i % 2}",
                url=f"https://www.thedailystar.net/health/story-{i}",
                title=f"Dengue hospital patients rise at clinic {i}",
                body=("Doctors treated dengue fever patients at the medical hospital. " * 4),
                body_quality="full",
                rss_categories=["Health"],
            )
        )

    selected_a = select_targeted_records(records, limit=8, holdout=3, seed=42, gazetteer=gz)
    selected_b = select_targeted_records(records, limit=8, holdout=3, seed=42, gazetteer=gz)

    assert [r["article_id"] for r in selected_a] == [r["article_id"] for r in selected_b]
    assert len(selected_a) == 8
    ids = [r["article_id"] for r in selected_a]
    assert len(set(ids)) == 8
    assert "junk-1" not in ids

    dev_rows = [r for r in selected_a if r["split"] == "dev"]
    test_rows = [r for r in selected_a if r["split"] == "test"]
    assert len(test_rows) == 3
    assert len(dev_rows) == 5

    # All remaining rare-full rows not placed in test must appear in dev before fallback snippets.
    test_ids = {r["article_id"] for r in test_rows}
    expected_dev_rare = {f"rare-full-{i}" for i in range(4)} - test_ids
    dev_ids = {r["article_id"] for r in dev_rows}
    assert expected_dev_rare.issubset(dev_ids)


def test_eval_cli_split_filter(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """`--eval --split test` evaluates only the records matching that split."""
    jsonl_path = tmp_path / "split_gold.jsonl"
    rows = [
        {
            "article_id": "r-dev",
            "outlet_id": "thedailystar",
            "language": "en",
            "url": "https://www.thedailystar.net/health/r-dev",
            "title": "Dengue outbreak in Chattogram",
            "body": "Dengue patients admitted at 2:30 PM in Chattogram hospital.",
            "published_time": "2026-11-26T17:00:00+06:00",
            "body_quality": "full",
            "rss_categories": ["Health"],
            "split": "dev",
            "gold_event_time": "2026-11-26T14:30:00+06:00",
            "gold_district_id": "BD2015",
            "gold_upazila_id": "NONE",
            "gold_category": "health",
            "gold_content_type": "news",
        },
        {
            "article_id": "r-test",
            "outlet_id": "tbs",
            "language": "en",
            "url": "https://www.tbsnews.net/economy/r-test",
            "title": "Bangladesh Bank updates policy rate",
            "body": "Staff Correspondent, Dhaka: Central bank raises policy rate for inflation.",
            "published_time": "2026-11-26T15:00:00+06:00",
            "body_quality": "full",
            "rss_categories": ["Economy"],
            "split": "test",
            "gold_event_time": "fallback",
            "gold_district_id": "National",
            "gold_upazila_id": "NONE",
            "gold_category": "economy",
            "gold_content_type": "news",
        },
    ]
    jsonl_path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

    rc = main(["--eval", str(jsonl_path), "--split", "test"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "records=1" in out
    assert "category    (n=  1): acc=1.000" in out
