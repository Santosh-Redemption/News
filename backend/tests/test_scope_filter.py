"""Tests for two-gate ingestion scope filtering and out-of-scope DB cleanup."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4
from zoneinfo import ZoneInfo

import httpx
import pytest
from sqlalchemy import delete, select

from app.db.models import NewsArticle, NewsCluster, Outlet, RealtimeOutbox
from app.db.session import AsyncSessionLocal, engine
from app.pipeline import ingest
from app.pipeline.ingest import (
    _DomainRateLimiter,
    _FeedCandidate,
    _fetch_and_build_article,
    _fetch_outlet_articles,
    _find_editable_existing_candidates,
    _OutletFeedFetch,
    compute_minhash_bytes,
    poll_due_outlets,
)
from app.pipeline.normalize import (
    is_junk_section_page,
    normalize_bangla,
    strip_article_boilerplate,
)
from app.pipeline.scope_filter import (
    check_article_scope,
    check_candidate_scope,
    check_cluster_scope,
)
from app.scripts.cleanup_out_of_scope import run_cleanup

BST = ZoneInfo("Asia/Dhaka")


def _make_outlet(
    *,
    outlet_id: str = "prothom-alo",
    feed_type: str = "rss",
    language: str = "bn",
) -> Outlet:
    return Outlet(
        id=outlet_id,
        name_en="Prothom Alo",
        name_bn="প্রথম আলো",
        domain="prothomalo.com",
        feed_url="https://www.prothomalo.com/feed",
        feed_type=feed_type,
        language=language,
        scope="national",
        poll_interval_minutes=15,
        rate_limit_rpm=600,
        consecutive_failures=0,
        is_active=True,
    )


# ---------------------------------------------------------------------------
# 1. Pure unit tests for check_candidate_scope / check_article_scope / check_cluster_scope
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("url", "title", "rss_categories", "expected_in_scope"),
    [
        # Dropped content types and vertical sections
        (
            "https://www.thedailystar.net/opinion/views/news/urban-plan",
            "Urban plan",
            [],
            False,
        ),
        (
            "https://www.dhakatribune.com/opinion/editorial/426949/roads",
            "Addressing carnage",
            [],
            False,
        ),
        ("https://www.tbsnews.net/features/special-report/123", "Special report", [], False),
        ("https://www.prothomalo.com/special-news/abc123", "বিশেষ সংবাদ", [], False),
        ("https://www.prothomalo.com/lifestyle/l7qdkhy8ka", "সুস্থ থাকতে ১০ টিপস", [], False),
        ("https://www.thedailystar.net/slow-reads/focus/news/1971", "Slow read", [], False),
        ("https://www.tbsnews.net/analysis/budget-explainer", "Analysis: Budget", [], False),
        ("https://www.dhakatribune.com/bangladesh/health/426900/test", "Health story", [], False),
        ("https://bdnews24.com/health/h00yyn9sfx", "Dhaka leads measles", [], False),
        ("https://bangla.bdnews24.com/glitz/jciit5xph0", "প্রভাসের পাতে ৬০ পদ", [], False),
        (
            "https://www.prothomalo.com/entertainment/bollywood/zcooerpbb1",
            "বলিউড খবর",
            [],
            False,
        ),
        (
            "https://www.banglatribune.com/tech-and-gadget/tricks/985885/ig",
            "ইনস্টাগ্রাম ক্যাশ",
            [],
            False,
        ),
        ("https://bdnews24.com/technology/8ae06342jd", "Nvidia chips", [], False),
        (
            "https://www.thedailystar.net/news/world/europe/news/uk-police",
            "UK police probe",
            [],
            False,
        ),
        (
            "https://samakal.com/international/article/387126/nipah",
            "তেলেঙ্গানায় নিপাহ ভাইরাস",
            [],
            False,
        ),
        (
            "https://news.google.com/rss/articles/opaque123",
            "ক্যানসারের ঝুঁকি কমায় যে সবজি",
            [],
            False,
        ),
        (
            "https://news.google.com/rss/articles/opaque124",
            "আজকের রাশিফল: মেষ রাশির দিন",
            [],
            False,
        ),
        (
            "https://www.prothomalo.com/onnoalo/poem/is1wx52bok",
            "শরতের কবিতা",
            ["অন্য আলো", "কবিতা", "poem"],
            False,
        ),
        (
            "https://www.kishoralo.com/comics/b52rdtlna9",
            "কমিকস কিআ: নতুন পর্ব",
            ["আরও কিআ", "কমিকস কিআ", "কমিকস", "comics"],
            False,
        ),
        (
            "https://www.banglatribune.com/journey/986274/cambodia-temple",
            "৮০০ বছরেরও বেশি পুরোনো বিশ্বের বৃহত্তম মন্দির, কোথায় এই ধর্মীয় স্থাপনা?",
            ["জার্নি", "ভ্রমণ", "কম্বোডিয়া", "ইতিহাস", "ঐতিহ্য"],
            False,
        ),
        (
            "https://observerbd.com/news/612218",
            "HBO unveils final trailer for Harry Potter series",
            [],
            False,
        ),
        (
            "https://observerbd.com/news/612222",
            "Salman Khan films removes ‘Madirapan’ song from Maatrubhumi",
            [],
            False,
        ),
        # Kept: core Bangladesh news, sports, travel, and Bangladesh-nexus international
        ("https://www.prothomalo.com/bangladesh/crime/xyz123", "ঢাকায় ছিনতাইকারী আটক", [], True),
        (
            "https://www.tbsnews.net/bangladesh/transport/highway-jam",
            "Highway gridlock in Gazipur",
            [],
            True,
        ),
        (
            "https://www.thedailystar.net/sports/cricket/news/tigers-win",
            "Bangladesh beat Sri Lanka",
            [],
            True,
        ),
        (
            "https://bangla.bdnews24.com/sport/abc123",
            "বিসিবির নতুন স্কোয়াড ঘোষণা",
            [],
            True,
        ),
        (
            "https://www.prothomalo.com/lifestyle/travel/st-martin",
            "সেন্টমার্টিনে পর্যটক যাতায়াত",
            [],
            True,
        ),
        (
            "https://www.tbsnews.net/features/travel/sajek-tour",
            "Sajek travel advisory issued",
            [],
            True,
        ),
        (
            "https://www.thedailystar.net/news/world/asia/news/bd-workers",
            "Bangladeshi workers in Malaysia",
            [],
            True,
        ),
        (
            "https://bdnews24.com/world/c5jamb8z8i",
            "জাতিসংঘে রোহিঙ্গা প্রস্তাব পাস",
            [],
            True,
        ),
    ],
)
def test_check_candidate_scope_matrix(
    url: str,
    title: str,
    rss_categories: list[str],
    expected_in_scope: bool,
) -> None:
    """Gate 1 filters off-scope sections/titles while keeping BD news, sports, and travel."""
    decision = check_candidate_scope(url, title, rss_categories)
    assert decision.in_scope is expected_in_scope, f"Unexpected {decision} for {url} / {title}"


def test_check_article_scope_handles_opaque_urls_and_overrides() -> None:
    """Gate 2 catches opaque URLs by body/title classification while keeping travel & sports."""
    health_tip = check_article_scope(
        "যে ৮টি কাজ করলে পায়ে দুর্গন্ধ হওয়ার সম্ভাবনা কমে",
        "স্বাস্থ্যকর জীবনযাপনের জন্য প্রতিদিন পা ধোয়া উচিত এবং চিকিৎসকের পরামর্শ নিন।",
        url="https://news.google.com/rss/articles/CBMi123",
    )
    assert health_tip.in_scope is False

    health_section = check_article_scope(
        "ঢাকায় রোগী বেড়েছে",
        "স্বাস্থ্য অধিদপ্তর জানিয়েছে হাসপাতালে রোগীর সংখ্যা বেড়েছে।",
        url="https://bdnews24.com/health/h00yyn9sfx",
        outlet_id="bdnews24-en",
    )
    assert health_section.in_scope is False

    # /world/ URL overridden to crime by keyword classifier still gets rejected if non-BD
    foreign_crime = check_article_scope(
        "Killing of chef sparks anger in New York",
        "Police arrested a suspect in Manhattan after an investigation.",
        url="https://www.thedailystar.net/news/world/united-states/news/killing-chef",
        outlet_id="the-daily-star",
    )
    assert foreign_crime.in_scope is False
    assert foreign_crime.reason == "section:international_non_bd"

    # Travel alert even inside /lifestyle/ stays in scope
    travel_alert = check_article_scope(
        "কুয়াশায় আরিচা ফেরি চলাচল বন্ধ",
        "ঘন কুয়াশার কারণে ভোর থেকে ফেরি চলাচল বন্ধ রয়েছে।",
        url="https://www.example.com/travel/ferry-halt",
    )
    assert travel_alert.in_scope is True
    assert travel_alert.reason == "travel"

    # Sports kept
    sports = check_article_scope(
        "মিরপুরে দ্বিতীয় টেস্টে বাংলাদেশ দলের জয়",
        "ক্রিকেট ম্যাচে বাংলাদেশ দল সহজ জয় পেয়েছে।",
        url="https://news.google.com/rss/articles/CBMisports",
    )
    assert sports.in_scope is True
    assert sports.reason == "sports"


def test_epaper_hyphenated_junk_rejection() -> None:
    """Hyphenated ই-পেপার titles with short bodies are rejected while long articles stay."""
    assert (
        is_junk_section_page(
            "দৈনিক আমাদের সময় ই-পেপার [ ০৯ ডিসেম্বর ২০২৬ ] পাতা ৮ | 08-102",
            "পাতা ৮ | 08-102",
        )
        is True
    )
    assert (
        is_junk_section_page(
            "দৈনিক আমাদের সময় ই-পেপার [ ০৯ ডিসেম্বর ২০২৬ ] পাতা ১২ | 12-105",
            "",
        )
        is True
    )
    assert is_junk_section_page("Daily Star E-paper Edition Today", "Page 1") is True

    long_body = "বাংলাদেশের সংবাদপত্র শিল্পে ডিজিটাল ই-পেপার সংস্করণ পাঠকদের কাছে জনপ্রিয় হচ্ছে। " * 10
    assert (
        is_junk_section_page("বাংলাদেশে ই-পেপার পাঠক সংখ্যা বেড়েছে", long_body) is False
    )

    cleaned = strip_article_boilerplate(
        "দৈনিক আমাদের সময় ই-পেপার [ ০৯ ডিসেম্বর ২০২৬ ] পাতা ৮ | 08-102\nমূল সংবাদ প্রতিবেদন এখানে।"
    )
    assert cleaned == "মূল সংবাদ প্রতিবেদন এখানে।"

    epaper_cand = check_candidate_scope(
        "https://www.amadershomoy.com/epaper/page-8",
        "দৈনিক আমাদের সময় ই-পেপার [ ০৯ ডিসেম্বর ২০২৬ ] পাতা ৮ | 08-102",
    )
    assert epaper_cand.in_scope is False
    assert epaper_cand.reason == "junk_section_page"

    epaper_art = check_article_scope(
        "দৈনিক আমাদের সময় ই-পেপার [ ০৯ ডিসেম্বর ২০২৬ ] পাতা ৮ | 08-102",
        "দৈনিক আমাদের সময় ই-পেপার [ ০৯ ডিসেম্বর ২০২৬ ] পাতা ৮ | 08-102",
        url="https://www.amadershomoy.com/epaper/page-8",
    )
    assert epaper_art.in_scope is False
    assert epaper_art.reason == "junk_section_page"


def test_scope_filter_poems_comics_travel_nexus_and_slugless_entertainment() -> None:
    """Rejects poems, comics, non-BD travel, and slugless entertainment; keeps BD travel."""
    poem_dec = check_article_scope(
        "নদীর পাড়ে বিকেল",
        "কবিতার কয়েকটি চরণ এখানে দেওয়া হলো।",
        url="https://www.prothomalo.com/onnoalo/poem/is1wx52bok",
        rss_categories=["অন্য আলো", "কবিতা", "poem"],
        outlet_id="prothom-alo",
    )
    assert poem_dec.in_scope is False
    assert poem_dec.reason == "content_type:feature"

    comics_dec = check_article_scope(
        "নতুন কমিকস সংখ্যা",
        "কিশোর আলোর কমিকস বিভাগে প্রকাশিত হয়েছে।",
        url="https://www.kishoralo.com/comics/b52rdtlna9",
        rss_categories=["আরও কিআ", "কমিকস কিআ", "কমিকস", "comics"],
    )
    assert comics_dec.in_scope is False
    assert comics_dec.reason == "content_type:feature"

    foreign_travel = check_article_scope(
        "৮০০ বছরেরও বেশি পুরোনো বিশ্বের বৃহত্তম মন্দির, কোথায় এই ধর্মীয় স্থাপনা?",
        "কম্বোডিয়ার আংকর ভাট মন্দির বিশ্বের বৃহত্তম ধর্মীয় স্থাপনা হিসেবে পরিচিত।",
        url="https://www.banglatribune.com/journey/986274/cambodia-temple",
        rss_categories=["জার্নি", "ভ্রমণ", "কম্বোডিয়া", "ইতিহাস", "ঐতিহ্য"],
    )
    assert foreign_travel.in_scope is False
    assert foreign_travel.reason == "travel:non_bd"

    bd_travel_st_martin = check_article_scope(
        "সেন্টমার্টিনে পর্যটক যাতায়াত",
        "পর্যটকদের জন্য নতুন নির্দেশনা জারি করা হয়েছে।",
        url="https://www.prothomalo.com/lifestyle/travel/st-martin",
    )
    assert bd_travel_st_martin.in_scope is True
    assert bd_travel_st_martin.reason == "travel"

    bd_travel_sajek = check_article_scope(
        "Sajek tour update for visitors",
        "Hill tracts tourism officials shared new guidelines.",
        url="https://www.tbsnews.net/features/travel/sajek-tour",
    )
    assert bd_travel_sajek.in_scope is True
    assert bd_travel_sajek.reason == "travel"

    transit_alert = check_article_scope(
        "ঘন কুয়াশায় ফেরি চলাচল বন্ধ",
        "দৃশ্যমানতা কমে যাওয়ায় ভোর থেকে ফেরি চলাচল বন্ধ রয়েছে।",
        url="https://www.example.com/news/12345",
    )
    assert transit_alert.in_scope is True
    assert transit_alert.reason == "travel"

    ent_hp = check_article_scope(
        "HBO unveils final trailer for Harry Potter series",
        "The upcoming television adaptation trailer drew fan reactions online.",
        url="https://observerbd.com/news/612218",
    )
    assert ent_hp.in_scope is False
    assert ent_hp.reason == "subcategory:entertainment"

    ent_sk = check_article_scope(
        "Salman Khan films removes ‘Madirapan’ song from Maatrubhumi",
        (
            "Salman Khan Films announced the removal of the song Madirapan from the "
            "upcoming film Maatrubhumi after petitions were filed before the High Court "
            "and Supreme Court challenging the release."
        ),
        url="https://observerbd.com/news/612222",
    )
    assert ent_sk.in_scope is False
    assert ent_sk.reason == "subcategory:entertainment"

    now = datetime.now(UTC)
    foreign_cluster = NewsCluster(
        id=uuid4(),
        district_id="BD3026",
        upazila_id=None,
        location_precision="District-wide",
        resolved_landmark=None,
        geom="SRID=4326;POINT(90.4125 23.8103)",
        category="other",
        subcategory="travel",
        content_type="news",
        is_travel_alert=False,
        event_time=now,
        event_time_confidence="high",
        published_time=now,
        headline_en="800-year-old largest temple in Cambodia",
        headline_bn="কম্বোডিয়ার বৃহত্তম মন্দির",
        summary_en="Travel feature on Angkor Wat temple.",
        summary_bn="আংকর ভাট নিয়ে ভ্রমণ ফিচার।",
        corroboration_index=Decimal("70.00"),
        coverage_breakdown={},
        fact_attributions=[],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    assert check_cluster_scope(foreign_cluster) == check_cluster_scope(foreign_cluster, articles=[])
    assert check_cluster_scope(foreign_cluster).in_scope is False
    assert check_cluster_scope(foreign_cluster).reason == "travel:non_bd"

    bd_cluster = NewsCluster(
        id=uuid4(),
        district_id="BD2022",
        upazila_id=None,
        location_precision="District-wide",
        resolved_landmark=None,
        geom="SRID=4326;POINT(92.0 21.4)",
        category="other",
        subcategory="travel",
        content_type="news",
        is_travel_alert=False,
        event_time=now,
        event_time_confidence="high",
        published_time=now,
        headline_en="Tourist arrivals rise in Cox's Bazar and Saint Martin",
        headline_bn="সেন্টমার্টিনে পর্যটক বেড়েছে",
        summary_en="Tourists visit Saint Martin island.",
        summary_bn="সেন্টমার্টিনে পর্যটকদের ভিড়।",
        corroboration_index=Decimal("70.00"),
        coverage_breakdown={},
        fact_attributions=[],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    assert check_cluster_scope(bd_cluster).in_scope is True
    assert check_cluster_scope(bd_cluster).reason == "travel"

    ent_cluster = NewsCluster(
        id=uuid4(),
        district_id="BD3026",
        upazila_id=None,
        location_precision="District-wide",
        resolved_landmark=None,
        geom="SRID=4326;POINT(90.4125 23.8103)",
        category="crime",
        subcategory=None,
        content_type="news",
        is_travel_alert=False,
        event_time=now,
        event_time_confidence="high",
        published_time=now,
        headline_en="Salman Khan films removes ‘Madirapan’ song from Maatrubhumi",
        headline_bn=None,
        summary_en="High Court and Supreme Court petitions were mentioned in the report.",
        summary_bn=None,
        corroboration_index=Decimal("70.00"),
        coverage_breakdown={},
        fact_attributions=[],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    assert check_cluster_scope(ent_cluster).in_scope is False
    assert check_cluster_scope(ent_cluster).reason == "subcategory:entertainment"

    epaper_cluster = NewsCluster(
        id=uuid4(),
        district_id="BD3026",
        upazila_id=None,
        location_precision="District-wide",
        resolved_landmark=None,
        geom="SRID=4326;POINT(90.4125 23.8103)",
        category="other",
        subcategory=None,
        content_type="news",
        is_travel_alert=False,
        event_time=now,
        event_time_confidence="high",
        published_time=now,
        headline_en=None,
        headline_bn="দৈনিক আমাদের সময় ই-পেপার [ ০৯ ডিসেম্বর ২০২৬ ] পাতা ৮ | 08-102",
        summary_en=None,
        summary_bn="দৈনিক আমাদের সময় ই-পেপার [ ০৯ ডিসেম্বর ২০২৬ ] পাতা ৮ | 08-102",
        corroboration_index=Decimal("70.00"),
        coverage_breakdown={},
        fact_attributions=[],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    assert check_cluster_scope(epaper_cluster).in_scope is False
    assert check_cluster_scope(epaper_cluster).reason == "junk_section_page"


# ---------------------------------------------------------------------------
# 2. Gate 1 pre-fetch slot conservation & Gate 2 tombstone persistence
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_gate1_skips_off_scope_before_slot_cap_and_http_fetch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Gate 1 drops opinion/health URLs BEFORE max_articles_per_outlet slice and HTTP GETs."""
    fetched_urls: list[str] = []

    async def fake_fetch_and_build(_client, _limiter, outlet, cand, **_kw):
        fetched_urls.append(cand.url)
        return ingest._FetchedArticle(
            outlet_id=outlet.id,
            url=cand.url,
            title=cand.title,
            title_norm=normalize_bangla(cand.title),
            body="বিস্তারিত সংবাদ প্রতিবেদন।",
            body_norm="বিস্তারিত সংবাদ প্রতিবেদন।",
            raw_html_zstd=None,
            language="bn",
            published_time=cand.published_time,
            minhash_sig=b"\x01" * 16,
        )

    monkeypatch.setattr(ingest, "_fetch_and_build_article", fake_fetch_and_build)

    now = datetime.now(UTC)
    feed_res = _OutletFeedFetch(
        outlet=_make_outlet(),
        succeeded=True,
        new_etag=None,
        new_last_modified=None,
        candidates=[
            _FeedCandidate("https://www.prothomalo.com/opinion/column/op1", "মতামত: নগর", now, ""),
            _FeedCandidate("https://www.prothomalo.com/lifestyle/life1", "লাইফস্টাইল টিপস", now, ""),
            _FeedCandidate("https://www.prothomalo.com/bangladesh/crime/c1", "ঢাকায় আটক ২", now, ""),
            _FeedCandidate("https://www.prothomalo.com/sports/cricket/s1", "টাইগারদের জয়", now, ""),
        ],
    )

    res = await _fetch_outlet_articles(
        httpx.AsyncClient(),
        _DomainRateLimiter(),
        feed_res,
        existing_urls=set(),
        max_articles_per_outlet=2,
    )
    assert res.succeeded is True
    assert fetched_urls == [
        "https://www.prothomalo.com/bangladesh/crime/c1",
        "https://www.prothomalo.com/sports/cricket/s1",
    ]


@pytest.mark.asyncio
async def test_gate2_creates_lightweight_filtered_tombstone_and_blocks_edit_recheck(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Opaque URL failing Gate 2 inserts a 'filtered' tombstone excluded from edit checks."""
    tag = uuid4().hex[:8]
    opaque_url = f"https://news.google.com/rss/articles/test-filtered-{tag}"
    now = datetime.now(UTC)

    outlet = _make_outlet(outlet_id="prothom-alo", feed_type="gnews_rss")
    cand = _FeedCandidate(
        url=opaque_url,
        title="মতামত: শহরের ভবিষ্যৎ পরিকল্পনা",
        published_time=now,
        rss_snippet="লেখকের নিজস্ব মতামত।",
    )

    art = await _fetch_and_build_article(
        httpx.AsyncClient(),
        _DomainRateLimiter(),
        outlet,
        cand,
    )
    assert art is not None
    assert art.is_filtered is True
    assert art.body == ""
    assert art.raw_html_zstd is None
    assert art.minhash_sig == b""

    # Simulate poll_due_outlets writing tombstone & verifying edit re-check skips it
    try:
        async with AsyncSessionLocal() as session:
            db_outlet = await session.get(Outlet, "prothom-alo")
            assert db_outlet is not None

            async def fake_collect(_client, _limiter, out_obj, _cap, **_kw):
                if out_obj.id == "prothom-alo":
                    return True, None, None, [cand]
                return True, None, None, []

            monkeypatch.setattr(ingest, "_collect_outlet_candidates", fake_collect)
            # Bypass Gate 1 with opaque news title that turns out opinion at Gate 2
            opaque_cand = _FeedCandidate(
                url=opaque_url,
                title="নগর পরিকল্পনা নিয়ে কিছু কথা",
                published_time=now,
                rss_snippet=(
                    "মতামত: এই মতামত লেখকের নিজস্ব এবং শহরের দীর্ঘমেয়াদী নগর পরিকল্পনা নিয়ে বিশদ আলোচনা।"
                ),
            )

            async def fake_collect_opaque(_client, _limiter, out_obj, _cap, **_kw):
                if out_obj.id == "prothom-alo":
                    return True, None, None, [opaque_cand]
                return True, None, None, []

            monkeypatch.setattr(ingest, "_collect_outlet_candidates", fake_collect_opaque)
            inserted = await poll_due_outlets(session, force_all=True, max_articles_per_outlet=1)
            assert inserted == []
            await session.commit()

            row = (
                await session.execute(select(NewsArticle).where(NewsArticle.url == opaque_url))
            ).scalar_one_or_none()
            assert row is not None
            assert row.pipeline_status == "filtered"
            assert row.body == ""
            assert row.cluster_id is None

            # Phase 2b edit check must ignore filtered tombstones
            editable = await _find_editable_existing_candidates(
                session,
                [
                    _FeedCandidate(
                        url=opaque_url,
                        title="সম্পূর্ণ নতুন শিরোনাম",
                        published_time=now,
                        rss_snippet="",
                        lastmod=now + timedelta(hours=1),
                    )
                ],
                now_utc=now + timedelta(hours=1),
            )
            assert editable == []
    finally:
        async with AsyncSessionLocal() as session:
            await session.execute(delete(NewsArticle).where(NewsArticle.url == opaque_url))
            await session.commit()
        await engine.dispose()


# ---------------------------------------------------------------------------
# 3. DB cleanup script integration test
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cleanup_out_of_scope_purges_off_scope_and_keeps_sports_travel_and_mocks(
    seeded_db: None,
) -> None:
    """run_cleanup drops non-mock off-scope clusters and keeps sports, travel, & mocks."""
    tag = uuid4().hex[:8]
    now = datetime.now(BST)
    old_ts = now - timedelta(hours=120)

    c_health_id = uuid4()
    c_sports_id = uuid4()
    c_travel_id = uuid4()
    c_news_id = uuid4()

    a_health_id = uuid4()
    a_sports_id = uuid4()
    a_travel_id = uuid4()
    a_news_id = uuid4()

    def _make_cluster(
        cid,
        *,
        category: str,
        subcategory: str | None = None,
        content_type: str = "news",
        is_travel_alert: bool = False,
        headline: str = "Test",
    ) -> NewsCluster:
        return NewsCluster(
            id=cid,
            district_id="BD3026",
            upazila_id=None,
            location_precision="District-wide",
            resolved_landmark=None,
            geom="SRID=4326;POINT(90.4125 23.8103)",
            category=category,
            subcategory=subcategory,
            content_type=content_type,
            is_travel_alert=is_travel_alert,
            event_time=now,
            event_time_confidence="high",
            published_time=now,
            headline_en=headline,
            headline_bn=headline,
            summary_en=headline,
            summary_bn=headline,
            corroboration_index=Decimal("70.00"),
            coverage_breakdown={},
            fact_attributions=[],
            is_seeded_mock=False,
            current_revision_no=1,
        )

    def _make_art(aid, cid, url: str, title: str, body: str, pub: datetime) -> NewsArticle:
        return NewsArticle(
            id=aid,
            outlet_id="prothom-alo",
            url=url,
            title=title,
            title_norm=normalize_bangla(title),
            body=body,
            body_norm=normalize_bangla(body),
            language="bn",
            published_time=pub,
            minhash_sig=compute_minhash_bytes(title, body),
            cluster_id=cid,
            is_wire_duplicate=False,
            pipeline_status="completed",
        )

    all_cids = [c_health_id, c_sports_id, c_travel_id, c_news_id]
    all_aids = [a_health_id, a_sports_id, a_travel_id, a_news_id]

    try:
        async with AsyncSessionLocal() as session:
            session.add_all(
                [
                    _make_cluster(
                        c_health_id, category="health", headline="স্বাস্থ্য টিপস"
                    ),
                    _make_cluster(
                        c_sports_id,
                        category="other",
                        subcategory="sports",
                        headline="বাংলাদেশের ক্রিকেট জয়",
                    ),
                    _make_cluster(
                        c_travel_id,
                        category="transport",
                        is_travel_alert=True,
                        headline="মহাসড়কে যানজট",
                    ),
                    _make_cluster(c_news_id, category="crime", headline="ঢাকায় গ্রেপ্তার"),
                ]
            )
            await session.flush()
            session.add_all(
                [
                    _make_art(
                        a_health_id,
                        c_health_id,
                        f"https://www.prothomalo.com/health/test-{tag}",
                        "স্বাস্থ্য টিপস",
                        "সুস্থ থাকতে প্রতিদিন ব্যায়াম করুন।",
                        old_ts,
                    ),
                    _make_art(
                        a_sports_id,
                        c_sports_id,
                        f"https://www.prothomalo.com/sports/cricket/test-{tag}",
                        "বাংলাদেশের ক্রিকেট জয়",
                        "মিরপুরে ক্রিকেট ম্যাচে বাংলাদেশ জয়ী হয়েছে।",
                        now,
                    ),
                    _make_art(
                        a_travel_id,
                        c_travel_id,
                        f"https://www.prothomalo.com/bangladesh/test-travel-{tag}",
                        "মহাসড়কে যানজট",
                        "ঢাকা-চট্টগ্রাম মহাসড়কে যানজটের কারণে ভোগান্তি।",
                        now,
                    ),
                    _make_art(
                        a_news_id,
                        c_news_id,
                        f"https://www.prothomalo.com/bangladesh/crime/test-crime-{tag}",
                        "ঢাকায় গ্রেপ্তার",
                        "পুলিশ ঢাকার মিরপুর থেকে সন্দেহভাজনকে গ্রেপ্তার করেছে।",
                        now,
                    ),
                ]
            )
            await session.commit()

        async with AsyncSessionLocal() as session:
            summary = await run_cleanup(session, apply=True, tombstone_retention_hours=72)
            assert summary.applied is True
            assert summary.seeded_mock_clusters >= 7
            assert summary.clusters_to_delete >= 1
            assert summary.preserved_sports_clusters >= 1
            assert summary.preserved_travel_clusters >= 1

        async with AsyncSessionLocal() as session:
            assert await session.get(NewsCluster, c_health_id) is None
            assert await session.get(NewsCluster, c_sports_id) is not None
            assert await session.get(NewsCluster, c_travel_id) is not None
            assert await session.get(NewsCluster, c_news_id) is not None
            assert await session.get(NewsArticle, a_health_id) is None
    finally:
        async with AsyncSessionLocal() as session:
            await session.execute(
                delete(RealtimeOutbox).where(
                    RealtimeOutbox.payload["id"].astext.in_([str(c) for c in all_cids])
                )
            )
            await session.execute(delete(NewsArticle).where(NewsArticle.id.in_(all_aids)))
            await session.execute(delete(NewsCluster).where(NewsCluster.id.in_(all_cids)))
            await session.commit()
        await engine.dispose()
