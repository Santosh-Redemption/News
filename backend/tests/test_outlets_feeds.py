"""Tests for curated source parsing, rebuilt seed/outlets.json, and section_map rules."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import select

from app.config import settings
from app.db.models import NewsArticle, Outlet
from app.db.session import AsyncSessionLocal, engine
from app.pipeline.classifier import (
    CONTENT_TYPES,
    NEWS_CATEGORIES,
    _load_outlet_section_maps,
    classify_article,
    classify_from_url_and_sections,
)
from app.scripts.seed_all import seed_geo_codes, seed_outlets

_BACKEND_DIR = Path(__file__).resolve().parents[1]
_SEED_OUTLETS_PATH = _BACKEND_DIR / "seed" / "outlets.json"
_CURATED_LIST_PATH = _BACKEND_DIR.parent / "curatedList.md"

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
    "dhaka-post",
    "bss-news",
)


class TestOutletsSeedAndSectionMaps:
    """Validate rebuilt seed/outlets.json schema, P-codes, feeds, and section_map rules."""

    def test_outlets_json_schema_scope_and_district_pcodes(self) -> None:
        outlets = json.loads(_SEED_OUTLETS_PATH.read_text(encoding="utf-8"))
        geo = json.loads((settings.CONTRACT_DIR / "geo_codes.json").read_text(encoding="utf-8"))
        valid_districts = {d["id"]: d["division_id"] for d in geo["districts"]}

        assert len(outlets) == 135
        scopes = {"international": 0, "national": 0, "local": 0}
        seen_ids: set[str] = set()
        for outlet in outlets:
            oid = outlet["id"]
            assert oid not in seen_ids
            seen_ids.add(oid)
            assert "tier" not in outlet
            assert outlet["scope"] in scopes
            scopes[outlet["scope"]] += 1

            ft = outlet["feed_type"]
            assert ft in ("rss", "sitemap", "gnews_rss")
            feed_url = outlet["feed_url"]
            assert feed_url.startswith("https://")
            if ft == "gnews_rss":
                assert "news.google.com" in feed_url
            else:
                assert "news.google.com" not in feed_url

            assert outlet["language"] in ("bn", "en")
            assert isinstance(outlet["poll_interval_minutes"], int)
            assert outlet["poll_interval_minutes"] > 0
            assert isinstance(outlet["rate_limit_rpm"], int)
            assert outlet["rate_limit_rpm"] > 0
            assert isinstance(outlet["is_active"], bool)

            if outlet["scope"] in ("international", "national"):
                assert outlet.get("district_id") is None
                assert outlet.get("division_id") is None
            else:
                dist_id = outlet.get("district_id")
                assert dist_id in valid_districts
                assert outlet.get("division_id") == valid_districts[dist_id]
                assert outlet["domain"] and "." in outlet["domain"]

        # Legacy mock-only IDs must not live in curated outlets.json.
        assert "somoy-news" not in seen_ids
        assert "risingbd" not in seen_ids

        assert {
            o["id"] for o in outlets if o["scope"] == "international"
        } == {"bbc-bangla", "dw-bengali", "bss-news", "unb"}
        assert scopes["international"] == 4
        assert scopes["national"] == 50
        assert scopes["local"] == 81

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


class TestCuratedSourceParserAndProbe:
    """Offline tests for parsing curatedList.md, district exonyms, and feed probing."""

    def test_parse_curated_markdown_handles_national_and_district_exonyms(self) -> None:
        from app.scripts.probe_curated_sources import (
            parse_curated_outlets_markdown,
            resolve_district_record,
        )

        geo = json.loads((settings.CONTRACT_DIR / "geo_codes.json").read_text(encoding="utf-8"))

        # Verify all tricky spelling variants against geo_codes.json.
        exonyms = {
            "Chattogram": "BD2015",
            "Chittagong": "BD2015",
            "Cumilla": "BD2019",
            "Comilla": "BD2019",
            "Barishal": "BD1006",
            "Barisal": "BD1006",
            "Jashore": "BD4041",
            "Jessore": "BD4041",
            "Bogura": "BD5010",
            "Bogra": "BD5010",
            "Cox's Bazar": "BD2022",
            "Chapainawabganj": "BD5070",
            "Nawabganj": "BD5070",
            "Jhalokati": "BD1042",
            "Jhalakathi": "BD1042",
            "Netrokona": "BD4572",
            "Netrakona": "BD4572",
        }
        for raw_name, expected_id in exonyms.items():
            dist = resolve_district_record(raw_name, geo)
            assert dist is not None, f"Failed to resolve district {raw_name}"
            assert dist["id"] == expected_id

        candidates = parse_curated_outlets_markdown(
            _CURATED_LIST_PATH.read_text(encoding="utf-8"),
            geo,
        )
        assert len(candidates) >= 40
        national = [c for c in candidates if c.scope == "national"]
        local = [c for c in candidates if c.scope == "local"]
        assert len(national) >= 20
        assert len(local) >= 20
        assert len({c.id for c in candidates}) == len(candidates)
        assert all(c.district_id and c.division_id for c in local)
        # Dhaka has zero print-only backticked local domains so none should appear as Dhaka local.
        assert not any(c.district_id == "BD3026" for c in local)
        # Chapainawabganj and Sylhet local sites must resolve properly.
        assert any(c.district_id == "BD5070" for c in local)
        assert any(c.district_id == "BD6091" for c in local)

    async def test_probe_outlet_feed_detects_rss_sitemap_and_gnews_fallback(self) -> None:
        from app.scripts.probe_curated_sources import (
            CuratedOutletCandidate,
            probe_outlet_feed,
        )

        rss_xml = (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b"<rss version=\"2.0\"><channel><title>Local</title>"
            b"<item><title>Test News</title><link>https://rss.example.com/1</link></item>"
            b"</channel></rss>"
        )
        sitemap_xml = (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
            b"<url><loc>https://site.example.com/news/1</loc></url>"
            b"</urlset>"
        )

        def handler(request: httpx.Request) -> httpx.Response:
            host = request.url.host
            path = request.url.path
            if host == "rss.example.com" and path == "/feed":
                return httpx.Response(
                    200, content=rss_xml, headers={"content-type": "application/xml"}
                )
            if host == "site.example.com" and path == "/sitemap.xml":
                return httpx.Response(
                    200, content=sitemap_xml, headers={"content-type": "application/xml"}
                )
            if host == "gnews.example.com":
                return httpx.Response(
                    200, text="<html>Not XML</html>", headers={"content-type": "text/html"}
                )
            return httpx.Response(404)

        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport, follow_redirects=True) as client:
            c_rss = CuratedOutletCandidate(
                id="rss-local",
                name_en="RSS Local",
                name_bn="RSS Local",
                domain="rss.example.com",
                alternate_domains=(),
                scope="local",
                district_id="BD3093",
                division_id="BD30",
                language="bn",
                tier=3,
                poll_interval_minutes=45,
                rate_limit_rpm=6,
                section_map={"^/crime(/|$)": ["crime", None, "news"]},
            )
            res_rss = await probe_outlet_feed(client, c_rss)
            assert res_rss["feed_type"] == "rss"
            assert res_rss["feed_url"] == "https://rss.example.com/feed"
            assert res_rss["section_map"] == {"^/crime(/|$)": ["crime", None, "news"]}

            c_sitemap = CuratedOutletCandidate(
                id="site-local",
                name_en="Site Local",
                name_bn="Site Local",
                domain="site.example.com",
                alternate_domains=(),
                scope="local",
                district_id="BD6091",
                division_id="BD60",
                language="bn",
                tier=3,
                poll_interval_minutes=45,
                rate_limit_rpm=6,
            )
            res_sitemap = await probe_outlet_feed(client, c_sitemap)
            assert res_sitemap["feed_type"] == "sitemap"
            assert res_sitemap["feed_url"] == "https://site.example.com/sitemap.xml"

            c_gnews = CuratedOutletCandidate(
                id="gnews-en",
                name_en="GNews EN",
                name_bn="GNews EN",
                domain="gnews.example.com",
                alternate_domains=(),
                scope="national",
                district_id=None,
                division_id=None,
                language="en",
                tier=2,
                poll_interval_minutes=20,
                rate_limit_rpm=8,
            )
            res_gnews = await probe_outlet_feed(client, c_gnews)
            assert res_gnews["feed_type"] == "gnews_rss"
            assert res_gnews["feed_url"].startswith(
                "https://news.google.com/rss/search?q=site:gnews.example.com+when:3d"
            )
            assert "hl=en-US&gl=BD&ceid=BD:en" in res_gnews["feed_url"]


class TestSeedOutletsSyncBehavior:
    """Verify seed_outlets persists scope, deactivates omitted rows, and keeps mock outlets."""

    async def test_seed_outlets_deactivates_removed_rows_and_preserves_mock_outlets(self) -> None:
        omitted_id = f"removed-outlet-{uuid4().hex[:8]}"
        article_id = uuid4()
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    await seed_geo_codes(session, settings.CONTRACT_DIR)

                    # Insert a legacy outlet referenced by news_articles (absent from outlets.json).
                    session.add(
                        Outlet(
                            id=omitted_id,
                            name_en="Removed Outlet",
                            name_bn="বাতিল মাধ্যম",
                            domain="removed.example.com",
                            feed_url="https://removed.example.com/feed",
                            feed_type="rss",
                            language="bn",
                            scope="local",
                            district_id="BD3093",
                            division_id="BD30",
                            is_active=True,
                        )
                    )
                    await session.flush()
                    session.add(
                        NewsArticle(
                            id=article_id,
                            outlet_id=omitted_id,
                            url=f"https://removed.example.com/news/{article_id}",
                            title="Test article",
                            title_norm="Test article",
                            body="Test body",
                            body_norm="Test body",
                            language="bn",
                            published_time=datetime.now(UTC),
                            minhash_sig=b"\x00" * 1024,
                            pipeline_status="completed",
                        )
                    )
                    await session.flush()

                    outlet_map = await seed_outlets(session)

                    # Omitted outlet is kept for FK safety, with is_active flipped to False.
                    omitted_row = (
                        await session.execute(select(Outlet).where(Outlet.id == omitted_id))
                    ).scalar_one()
                    assert omitted_row.is_active is False

                    # Contract mock legacy outlets exist with is_active=False and scope='national'.
                    for legacy_id in ("somoy-news", "risingbd"):
                        assert legacy_id in outlet_map
                        legacy_row = (
                            await session.execute(select(Outlet).where(Outlet.id == legacy_id))
                        ).scalar_one()
                        assert legacy_row.is_active is False
                        assert legacy_row.scope == "national"

                    # International outlet persists scope='international'.
                    bbc_row = (
                        await session.execute(select(Outlet).where(Outlet.id == "bbc-bangla"))
                    ).scalar_one()
                    assert bbc_row.scope == "international"

                    # Curated local outlet persists district_id & division_id.
                    local_sample = next(
                        item for item in outlet_map.values() if item.get("scope") == "local"
                    )
                    local_row = (
                        await session.execute(
                            select(Outlet).where(Outlet.id == local_sample["id"])
                        )
                    ).scalar_one()
                    assert local_row.scope == "local"
                    assert local_row.district_id == local_sample["district_id"]
                    assert local_row.division_id == local_sample["division_id"]

                    await session.rollback()
        finally:
            await engine.dispose()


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
                "dhaka-post",
                "https://www.dhakapost.com/weather/503300",
                ("weather_disaster", None, "news"),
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
