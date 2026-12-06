"""Tests for seed/outlets.json direct feeds and per-outlet section_map classification."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from app.pipeline.classifier import (
    CONTENT_TYPES,
    NEWS_CATEGORIES,
    _load_outlet_section_maps,
    classify_article,
    classify_from_url_and_sections,
)

_SEED_OUTLETS_PATH = Path(__file__).resolve().parents[1] / "seed" / "outlets.json"

_REQUIRED_SECTION_MAP_OUTLETS = (
    "prothom-alo",
    "tbs",
    "bdnews24-en",
    "bdnews24-bn",
    "dhaka-tribune",
    "jagonews24",
    "new-age",
    "bbc-bangla",
    "the-daily-star",
    "samakal",
    "bangla-tribune",
    "jamuna-tv",
    "dhaka-post",
    "risingbd",
    "bss-news",
)


class TestOutletsSeedAndSectionMaps:
    """Validate seed/outlets.json feed types, URLs, and section_map schemas."""

    def test_outlets_json_schema_and_feed_counts(self) -> None:
        outlets = json.loads(_SEED_OUTLETS_PATH.read_text(encoding="utf-8"))
        assert len(outlets) == 31

        seen_ids: set[str] = set()
        counts: dict[str, int] = {"rss": 0, "sitemap": 0, "gnews_rss": 0}
        for outlet in outlets:
            oid = outlet["id"]
            assert oid not in seen_ids
            seen_ids.add(oid)

            ft = outlet["feed_type"]
            assert ft in counts
            counts[ft] += 1

            feed_url = outlet["feed_url"]
            assert feed_url.startswith("https://")
            if ft == "gnews_rss":
                assert "news.google.com" in feed_url
            else:
                assert "news.google.com" not in feed_url

            assert outlet["language"] in ("bn", "en")
            assert outlet["tier"] in (1, 2, 3)

        assert counts == {"rss": 11, "sitemap": 9, "gnews_rss": 11}

    def test_section_map_entries_are_valid_regex_and_labels(self) -> None:
        outlets = json.loads(_SEED_OUTLETS_PATH.read_text(encoding="utf-8"))
        by_id = {o["id"]: o for o in outlets}

        for oid in _REQUIRED_SECTION_MAP_OUTLETS:
            assert oid in by_id, f"Missing outlet {oid}"
            assert isinstance(by_id[oid].get("section_map"), dict)
            assert len(by_id[oid]["section_map"]) > 0

        for outlet in outlets:
            smap = outlet.get("section_map")
            if smap is None:
                continue
            assert isinstance(smap, dict)
            for pattern, mapping in smap.items():
                re.compile(pattern)
                assert isinstance(mapping, list) and len(mapping) == 3
                cat, sub, ct = mapping
                assert cat is None or cat in NEWS_CATEGORIES
                assert sub is None or isinstance(sub, str)
                assert ct in CONTENT_TYPES

    def test_lazy_loader_caches_compiled_rules(self) -> None:
        loaded_first = _load_outlet_section_maps()
        loaded_second = _load_outlet_section_maps()
        assert loaded_first is loaded_second
        for oid in _REQUIRED_SECTION_MAP_OUTLETS:
            assert oid in loaded_first
            assert len(loaded_first[oid]) > 0


class TestPerOutletSectionClassification:
    """Verify per-outlet section_map integration and backward compatibility."""

    @pytest.mark.parametrize(
        ("outlet_id", "url", "expected"),
        [
            (
                "prothom-alo",
                "https://www.prothomalo.com/politics/abc123def",
                ("politics", None, "news"),
            ),
            (
                "prothom-alo",
                "https://www.prothomalo.com/opinion/editorial/abc123",
                (None, "opinion", "editorial"),
            ),
            (
                "the-daily-star",
                "https://www.thedailystar.net/news/crime-justice/news/case-4353891",
                ("crime", None, "news"),
            ),
            (
                "the-daily-star",
                "https://www.thedailystar.net/slow-reads/focus/news/story-4177626",
                (None, None, "feature"),
            ),
            (
                "tbs",
                "https://www.tbsnews.net/bangladesh/infrastructure/bridge-123",
                ("transport", None, "news"),
            ),
            (
                "dhaka-tribune",
                "https://www.dhakatribune.com/bangladesh/foreign-affairs/426700/talks",
                ("politics", None, "news"),
            ),
            (
                "new-age",
                "https://www.newagebd.net/post/law-order/12345",
                ("crime", None, "news"),
            ),
            (
                "new-age",
                "https://www.newagebd.net/post/fifa-world-cup-2026/12345",
                ("other", "sports", "news"),
            ),
            (
                "new-age",
                "https://www.newagebd.net/post/asia/12345",
                ("other", "international", "news"),
            ),
            (
                "bdnews24-bn",
                "https://bangla.bdnews24.com/arts/z0ztcyna8b",
                ("other", "entertainment", "news"),
            ),
            (
                "bdnews24-bn",
                "https://bangla.bdnews24.com/tube/l0fcknpgfk",
                (None, None, "news"),
            ),
            (
                "samakal",
                "https://samakal.com/politics/article/386800/slug",
                ("politics", None, "news"),
            ),
            (
                "bangla-tribune",
                "https://www.banglatribune.com/columns/985399/slug",
                (None, "opinion", "opinion"),
            ),
            (
                "jamuna-tv",
                "https://www.jamuna.tv/economy/669257",
                ("economy", None, "news"),
            ),
            (
                "dhaka-post",
                "https://www.dhakapost.com/weather/503300",
                ("weather_disaster", None, "news"),
            ),
            (
                "risingbd",
                "https://www.risingbd.com/law-crime/news/674260",
                ("crime", None, "news"),
            ),
            (
                "bss-news",
                "https://www.bssnews.net/sports/453781",
                ("other", "sports", "news"),
            ),
        ],
    )
    def test_outlet_section_map_url_routing(
        self,
        outlet_id: str,
        url: str,
        expected: tuple[str | None, str | None, str],
    ) -> None:
        assert classify_from_url_and_sections(url, outlet_id=outlet_id) == expected

    def test_outlet_section_map_precedence_and_world_non_short_circuit(self) -> None:
        # bdnews24-bn /tube/ overrides shared _SECTION_CONTENT_TYPE_MAP ('feature') so
        # straight crime video-news stays content_type='news' and classifies via keywords.
        tube_res = classify_article(
            "পল্লবীতে ককটেল উদ্ধার, গ্রেপ্তার ২",
            "পুলিশ অভিযান চালিয়ে দুইজনকে গ্রেপ্তার করেছে।",
            url="https://bangla.bdnews24.com/tube/l0fcknpgfk",
            outlet_id="bdnews24-bn",
        )
        assert tube_res.category == "crime"
        assert tube_res.content_type == "news"

        # /world/, /international/, and outlet international paths never short-circuit.
        intl_pol = classify_article(
            "Middle East summit discusses ceasefire talks",
            "Foreign ministers and parliament leaders met for diplomatic talks.",
            url="https://www.newagebd.net/post/middle-east/99999",
            outlet_id="new-age",
        )
        assert intl_pol.category == "politics"

        intl_other = classify_article(
            "Museum opens rare manuscript exhibition in Paris",
            "Curators displayed historic artifacts for visitors.",
            url="https://www.newagebd.net/post/europe/99998",
            outlet_id="new-age",
        )
        assert intl_other.category == "other"
        assert intl_other.subcategory == "international"

    def test_gnews_url_ignores_outlet_section_map_and_keeps_compat(self) -> None:
        gnews_url = "https://news.google.com/rss/articles/CBMiSWh0dHBzOi8vd3d3LnByb3Rob21hbG8uY29t"
        assert classify_from_url_and_sections(gnews_url, outlet_id="prothom-alo") == (
            None,
            None,
            "news",
        )
        res = classify_article("যমুনা সেতুতে যানজট", "মহাসড়কে ট্রাক বিকল হওয়ায় যানজট।")
        assert res.category == "transport"
