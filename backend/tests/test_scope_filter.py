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
        "ঘন কুয়াশায় আরিচা-কাজিরহাট ফেরি চলাচল বন্ধ",
        "দৃশ্যমানতা কমে যাওয়ায় ভোর থেকে আরিচা রুটে ফেরি চলাচল বন্ধ রয়েছে।",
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


def test_tightened_scope_filter_drops_9_off_mission_buckets_and_keeps_bd_only_sports_and_civic() -> None:
    """Rejects foreign news/sports, gambling spam, job ads, sister domains, PR fluff, & stubs; keeps BD sports, civic Victory Day, & BD celebrity crime."""
    must_drop = [
        # 1. Foreign world news without /world/ slug
        ("https://observerbd.com/news/613877", "Turkey to ‘quickly receive’ F-35 fighter jets: Trump", "President Trump spoke about F-35 deliveries to Ankara."),
        ("https://www.example.com/news/1001", "Zelenskyy expresses readiness to resign to end war", "Talks continued in Europe over the Ukraine war."),
        ("https://www.example.com/news/1002", "UK inflation steady ahead of Bank of England decision", "Inflation held steady ahead of the rate vote."),
        ("https://www.example.com/news/1003", "টেক্সাসে স্পেসএক্সের স্টারবেস পরীক্ষাকেন্দ্রে আগুন", "টেক্সাসের পরীক্ষাকেন্দ্রে অগ্নিকাণ্ডের ঘটনা ঘটেছে।"),
        ("https://www.example.com/news/1004", "Death Toll Rises to 55 in Saudi-Led Coalition Airstrike on Yemen Prison", "Airstrikes hit a detention facility in Yemen."),
        ("https://www.example.com/news/1005", "যুক্তরাষ্ট্রসহ তিন দেশের বিরুদ্ধে পারমাণবিক শক্তি বাড়ানোর ঘোষণা কিমের", "পিয়ংইয়ংয়ের রাষ্ট্রীয় গণমাধ্যমে এ ঘোষণা দেওয়া হয়।"),
        # 2. Foreign-only sports
        ("https://www.dhakapost.com/sports/505824", "ইংল্যান্ডের বিপক্ষে দক্ষিণ আফ্রিকার একাদশ ঘোষণা", "কেপটাউনে টেস্ট ম্যাচের একাদশ ঘোষণা করেছে দক্ষিণ আফ্রিকা।"),
        ("https://observerbd.com/news/613869", "IPL 2027 schedule", "Fixtures for the upcoming Indian Premier League season."),
        ("https://www.prothomalo.com/sports/football/i15nuoqsdu", "১৩ বছর আগের সেই লাল কার্ড, শাস্তি থেকে মুক্ত মরিনিও", "ইউরোপীয় ফুটবলের পুরোনো ঘটনায় রায়।"),
        ("https://www.mzamin.com/article/70656/barca", "বাসে হামলার ধাক্কা সামলে শেষ ষোলোয় বার্সেলোনা", "চ্যাম্পিয়ন্স লিগে জয় পেয়েছে বার্সেলোনা।"),
        ("https://www.example.com/sports/99", "সৌদি লিগে রোনালদোর রেকর্ড ভাঙলেন টনি", "সৌদি প্রো লিগে নতুন রেকর্ড হয়েছে।"),
        # 3. Casino / gambling SEO spam
        ("https://thebangladeshtoday.com/bangladesh/2026/12/16/40", "Dragon Money Casino Review 2027: Playing From a Phone", "Slot game bonuses and mobile casino review."),
        # 4. Job circulars & recruitment ads
        ("https://mathabhanga.com/news/11", "নিয়োগ বিজ্ঞপ্তি", "আগ্রহী প্রার্থীদের আবেদন করতে বলা হয়েছে।"),
        ("https://www.example.com/news/22", "অভিজ্ঞতা ছাড়াই নিয়োগ দেবে নগদ, ১৯ বছর হলেই আবেদন", "স্নাতক পাসে আবেদন করা যাবে।"),
        ("https://www.example.com/news/23", "১০০ জনকে নিয়োগ দেবে গোল্ডেন হারভেস্ট, লাগবে না অভিজ্ঞতা", "অনলাইনে আবেদন গ্রহণ চলছে।"),
        ("https://www.example.com/news/24", "US-Bangla Airlines announces recruitment for Trainee Engineering Officers", "Apply online before deadline."),
        # 5. Sister domains & /fun/
        ("https://www.bigganchinta.com/physics/7fiogdir6v", "কাঁচ কি সবসময়ই স্বচ্ছ", "পদার্থবিজ্ঞানের দৃষ্টিতে কাঁচের গঠন।"),
        ("https://www.kishoralo.com/stories/abc", "কিশোরদের গল্প", "কিশোর আলোর গল্প।"),
        ("https://www.haal.fashion/style/abc", "শীতের ফ্যাশন ট্রেন্ড", "ফ্যাশন টিপস।"),
        ("https://www.prothomalo.com/fun/d7x9rg8gpi", "রিপলি’ স বিলিভ ইট অর নট!", "মজার তথ্য।"),
        # 6. Bollywood / showbiz
        ("https://news.google.com/rss/articles/CBMi1", "‘কিং’ ট্রেলারে খলনায়ক অভিষেকের চমক", "বলিউডের নতুন সিনেমার ট্রেলার প্রকাশ।"),
        # 7. Health clickbait, tech tips, Sehri-Iftar schedules
        ("https://www.dailyamardesh.com/video/amduzlo129fwo", "সবুজ রঙের আলু খাচ্ছেন? শরীরে কী হচ্ছে জানেন কি?", "খাদ্য ও স্বাস্থ্য তথ্য।"),
        ("https://www.dailyamardesh.com/video/amdysod3s4lg4", "ব্যান হতে পারে আপনার হোয়াটসঅ্যাপ অ্যাকাউন্ট, ফেরত আনবেন যেভাবে", "অ্যাকাউন্ট সুরক্ষার উপায়।"),
        ("https://www.banglatribune.com/others/987812/sehri", "ঈদের সম্ভাব্য তারিখসহ সেহরি-ইফতারের পূর্ণাঙ্গ সময়সূচি প্রকাশ", "রমজানের সময়সূচি।"),
        # 8. Junk stubs, category & utility pages
        ("https://www.example.com/news/30", "Caption", "Short caption."),
        ("https://pirojpurerkatha.com/privacy/", "Privacy Policy", "This privacy policy outlines how we collect and process cookies and user data across our digital platform in full detail. " * 6),
        ("https://pirojpurerkatha.com/affiliate/", "Affiliate Disclosure", "Disclosure of affiliate links across articles and product recommendations. " * 8),
        ("https://thefinancialexpress.com.bd/category/trade", "Trade", "Trade category listing."),
        ("https://news.google.com/rss/articles/CBMi2", "Business - United News of Bangladesh", "Section archive."),
        # 9. Corporate PR / fairs / staff notices
        ("https://www.example.com/news/40", "Winter Fiesta begins in Dhaka to celebrate the winter season", "Lifestyle fair stalls opened."),
        ("https://news.google.com/rss/articles/CBMi3", "শিশুদের সৃজনশীলতা উদ্‌যাপনে কাল শুরু হচ্ছে ‘কিডস টাইম ফেয়ার’", "শিশুমেলা শুরু হচ্ছে।"),
        ("https://somoyerprotyasha.com/123", "দৈনিক ভোরের চেতনার নির্বাহী সম্পাদক হলেন মোন্নাফ খান বায়েজিদ", "নির্বাহী সম্পাদক পদে যোগদান করেছেন।"),
    ]
    for url, title, body in must_drop:
        dec = check_article_scope(title, body, url=url)
        assert dec.in_scope is False, f"Expected DROP for {title!r} ({url}), got {dec}"

    must_keep = [
        # BD-only sports
        ("https://observerbd.com/news/613878", "BCB President Tamim Iqbal hopeful for Bangladeshi representation in IPL auction", "Tamim Iqbal spoke about Bangladeshi players in the auction."),
        ("https://www.deshrupantor.com/743071/era", "Bangladesh spinner Afia Ashima Era reported for suspect bowling action", "BCB confirmed the match officials report."),
        ("https://news.google.com/rss/articles/CBMi4", "মিরপুরে দ্বিতীয় টেস্টে বাংলাদেশ দলের জয়", "ক্রিকেট ম্যাচে বাংলাদেশ সহজ জয় পেয়েছে।"),
        # Official / civic Victory Day observances (kept!)
        ("https://karatoa.com.bd/article/195122", "বঙ্গভবনে বিজয় দিবসের অনুষ্ঠানে প্রধানমন্ত্রী", "মহান বিজয় দিবস উপলক্ষে বঙ্গভবনে সংবর্ধনা ও আলোচনা সভা অনুষ্ঠিত হয়েছে।"),
        ("https://patradoot.net/news/1", "সাতক্ষীরা প্রেসক্লাবে মহান বিজয় দিবসের আলোচনা সভা অনুষ্ঠিত", "মহান বিজয় দিবস উপলক্ষে আলোচনা সভায় বক্তারা মুক্তিযুদ্ধের চেতনার কথা বলেন।"),
        # BD celebrity crime / court (kept!)
        ("https://www.example.com/news/55", "অভিনেত্রী জ্যোতিকে কারাগারে আটকে রাখার আবেদন মঞ্জুর আদালতের", "ঢাকার আদালত পুলিশ হেফাজত শেষে কারাগারে পাঠানোর নির্দেশ দিয়েছেন।"),
        # Govt employment policy (kept!)
        ("https://www.deshrupantor.com/741370/govt-recruitment", "এক লাখ প্রাথমিক স্বাস্থ্যকর্মী নিয়োগ দেবে সরকার: স্বাস্থ্য প্রতিমন্ত্রী", "স্বাস্থ্য ও পরিবার কল্যাণ মন্ত্রণালয়ের পরিকল্পনা।"),
        # BD bilateral / expat story with foreign country
        ("https://www.dailyamardesh.com/world/amdrivr83qh05", "আমিরাতে ১০ লাখ দিরহামের লটারি জিতলেন বাংলাদেশি প্রবাসী সামির", "সংযুক্ত আরব আমিরাতে প্রবাসী বাংলাদেশি শ্রমিক।"),
        # Local district crime
        ("https://mathabhanga.com/news/99", "গাংনীর আদিল হত্যা মামলার দুই আসামী গ্রেফতার", "মেহেরপুরের গাংনী থানা পুলিশ দুই আসামিকে গ্রেফতার করেছে।"),
        # Gambling police crackdown (not spam!)
        ("https://www.example.com/crime/77", "অনলাইন ক্যাসিনো চক্রের ৩ সদস্য গ্রেফতার, র‍্যাবের অভিযান", "ঢাকায় র‍্যাব-৩ অভিযান চালিয়ে জুয়ার অ্যাপ পরিচালনাকারীদের আটক করেছে।"),
        # Tightened false-positive regressions (recruitment controversy, university launch, BD defense UAV)
        ("https://www.example.com/sports/78", "ছাত্রলীগ সংশ্লিষ্টতার অভিযোগে বিসিবিরঅফিসার নিয়োগ প্রক্রিয়া থেকে বাদ", "বাংলাদেশ ক্রিকেট বোর্ডের (বিসিবি) অফিসার নিয়োগ প্রক্রিয়া থেকে একজন প্রার্থীকে বাদ দেওয়া হয়েছে।"),
        ("https://www.example.com/national/79", "নওগাঁ বিশ্ববিদ্যালয়ের শিক্ষা কার্যক্রমের উদ্বোধন ও নবীনবরণ ১৮ জুলাই", "নওগাঁ বিশ্ববিদ্যালয়ে নতুন শিক্ষাবর্ষের শিক্ষা কার্যক্রমের উদ্বোধন অনুষ্ঠিত হতে যাচ্ছে।"),
        ("https://www.example.com/national/80", "ইসরাইলি প্রযুক্তিতে তৈরি ইউএভি দিয়ে বাংলাদেশকে টার্গেট করছে ভারত", "বাংলাদেশ-ভারত সীমান্ত এলাকায় ড্রোন ও ইউএভি নজরদারি নিয়ে নিরাপত্তা বিশ্লেষণ।"),
    ]
    for url, title, body in must_keep:
        dec = check_article_scope(title, body, url=url)
        assert dec.in_scope is True, f"Expected KEEP for {title!r} ({url}), got {dec}"


def test_scope_filter_keeps_bd_casualties_aqi_dengue_and_drops_foreign_without_taka_loophole():
    from app.pipeline.scope_filter import has_foreign_subject_title

    # Domestic casualty, epidemic, and hazardous AQI stories stay in scope.
    assert (
        check_article_scope(
            "5 workers burned in furnace explosion at Dhaka rod factory",
            "Five workers suffered burns in Shyampur...",
            url="https://example.com/bangladesh/1",
        ).in_scope
        is True
    )
    assert (
        check_article_scope(
            "ডেঙ্গু ও হাম উপসর্গে আরও ৬ মৃত্যু",
            "ঢাকায় হাসপাতালে ভর্তি রোগী...",
            url="https://example.com/health/2",
        ).in_scope
        is True
    )
    assert (
        check_article_scope(
            "ঢাকার বাতাস বিপজ্জনক, দূষিত শহরের তালিকায় দ্বিতীয়",
            "আজ ঢাকার এয়ার কোয়ালিটি ইনডেক্স...",
            url="https://example.com/bangladesh/3",
        ).in_scope
        is True
    )

    # Foreign geopolitics dropped without taka / generic court loopholes.
    assert (
        check_article_scope(
            "US-Iran secret talks stall over sanctions",
            "Losses estimated at 500 crore taka equivalent.",
            url="https://example.com/world/4",
        ).in_scope
        is False
    )
    assert (
        check_article_scope(
            "Strait of Hormuz oil tankers hit by strike",
            "Global crude rose...",
            url="https://example.com/5",
        ).in_scope
        is False
    )
    assert (
        check_article_scope(
            "দার্জিলিংয়ে ভূমিধসে সড়ক বন্ধ",
            "উদ্ধারকাজ চলছে।",
            url="https://example.com/6",
        ).in_scope
        is False
    )
    assert (
        check_article_scope(
            "ভারতের সুপ্রিম কোর্টে নতুন রায়",
            "দিল্লির আদালত নির্দেশ দিয়েছে।",
            url="https://example.com/7",
        ).in_scope
        is False
    )
    assert (
        check_article_scope(
            "IPL 2027 schedule announced",
            "Matches begin in March.",
            url="https://example.com/8",
        ).in_scope
        is False
    )
    # Junk cartoon/caption titles rejected.
    assert check_article_scope("আজকের কার্টুন", "কার্টুন", url="https://example.com/9").in_scope is False
    assert check_article_scope("Caption 1", "Photo", url="https://example.com/10").in_scope is False
    assert check_article_scope("Caption 2", "Photo", url="https://example.com/11").in_scope is False

    # Case-sensitive US guard avoids false positives on pronoun "us" or "US-Bangla".
    assert has_foreign_subject_title("Inflation hurts us all") is False
    assert has_foreign_subject_title("US-Bangla flight delayed") is False
    assert has_foreign_subject_title("US-Iran secret talks stall") is True
    assert has_foreign_subject_title("U.S. economy slows") is True
    assert has_foreign_subject_title("U.K. inflation") is True
    assert has_foreign_subject_title("U.S.-Iran talks stall") is True
    assert has_foreign_subject_title("দার্জিলিংয়ে নির্বাচন অনুষ্ঠিত") is True
    assert has_foreign_subject_title("বেইজিংয়ে বৈঠক") is True

    # হাম must not match হামলা or হামাস in _BD_HEALTH_HAZARD_EXEMPT_RE.
    from app.pipeline.scope_filter import _BD_HEALTH_HAZARD_EXEMPT_RE

    assert _BD_HEALTH_HAZARD_EXEMPT_RE.search("হামলা") is None
    assert _BD_HEALTH_HAZARD_EXEMPT_RE.search("হামাস") is None
    assert _BD_HEALTH_HAZARD_EXEMPT_RE.search("ডেঙ্গু ও হাম উপসর্গে") is not None
    assert _BD_HEALTH_HAZARD_EXEMPT_RE.search("হামের প্রাদুর্ভাব") is not None

    # latestnews URL path is unblocked.
    assert (
        check_article_scope(
            "ঢাকায় কারখানায় আগুন, আহত ৫",
            "ফায়ার সার্ভিসের ৬টি ইউনিট কাজ করছে।",
            url="https://www.example.com/latestnews/dhaka-fire",
        ).in_scope
        is True
    )
    assert (
        check_candidate_scope(
            "https://www.example.com/latestnews/dhaka-fire",
            "ঢাকায় কারখানায় আগুন, আহত ৫",
        ).in_scope
        is True
    )

    # Pre-exemption subcategory order keeps BD crime under /entertainment/ & defense under /tech/.
    assert (
        check_article_scope(
            "অভিনেত্রীকে কারাগারে পাঠানোর নির্দেশ আদালতের",
            "ঢাকার আদালত এই আদেশ দেন।",
            url="https://www.example.com/entertainment/actress-court",
        ).in_scope
        is True
    )
    assert (
        check_candidate_scope(
            "https://www.example.com/entertainment/actress-court",
            "ঢাকায় অভিনেত্রীকে কারাগারে পাঠানোর নির্দেশ আদালতের",
        ).in_scope
        is True
    )
    assert (
        check_article_scope(
            "সীমান্তে ড্রোন ও ইউএভি নজরদারি বাড়াচ্ছে বাংলাদেশ",
            "বাংলাদেশ-ভারত সীমান্তে নিরাপত্তা জোরদার।",
            url="https://www.example.com/technology/bd-uav",
        ).in_scope
        is True
    )

    # Travel alerts require BD nexus.
    non_bd_alert = check_article_scope(
        "Dense fog halts ferry service across river",
        "Visibility dropped early in the morning.",
        url="https://www.example.com/news/999",
    )
    assert non_bd_alert.in_scope is False
    assert non_bd_alert.reason == "travel:non_bd"
    non_bd_cand_alert = check_candidate_scope(
        "https://www.example.com/news/999",
        "Dense fog halts ferry service across river",
    )
    assert non_bd_cand_alert.in_scope is False
    assert non_bd_cand_alert.reason == "travel:non_bd"


def test_backtest_false_positive_regressions_and_negative_controls() -> None:
    """Verified backtest false positives stay in scope while foreign/health junk drops."""
    from app.pipeline.classifier import ClassificationResult

    # BD figures / bilateral terms in headline without literal 'বাংলাদেশ'
    for title in (
        "শেখ হাসিনাকে ভারতের অন্য রাজ্যে সরানোর পরিকল্পনা",
        "হাসিনা ও গঙ্গার পানি, আলোচনায় প্রধানমন্ত্রীর ভারত সফর",
        "এবার সেনাপ্রধান জে. ওয়াকারের পেছনে লেগেছে ভারত",
    ):
        dec = check_article_scope(
            title,
            "বিস্তারিত প্রতিবেদনে ভারতের প্রসঙ্গ এসেছে।",
            url="https://www.example.com/politics/123",
        )
        assert dec.in_scope is True, (title, dec)

    # Upazila-only highway blockade travel alert
    upazila_alert = check_article_scope(
        "চৌদ্দগ্রামে মহাসড়ক অবরোধের চেষ্টা, নিষিদ্ধ সংগঠনের ৬ নেতাকর্মী আটক",
        "স্থানীয় পুলিশ ঘটনাস্থলে উপস্থিত রয়েছে।",
        url="https://news.google.com/rss/articles/opaque-token",
    )
    assert upazila_alert.in_scope is True, upazila_alert

    # Post-embedding category='health' on political/civic stories
    health_cls = ClassificationResult(
        category="health",
        subcategory=None,
        content_type="news",
        confidence=0.6,
        is_travel_alert=False,
    )
    for title in (
        "দেশের উন্নয়নের স্বার্থে সকলকে ঐক্যবদ্ধ থাকতে হবে-ডাঃ তাহের",
        "আমীরে হেফাজতকে দেখতে হাসপাতালে প্রধানমন্ত্রী",
    ):
        dec = check_article_scope(
            title,
            "নেতাকর্মীরা উপস্থিত ছিলেন।",
            url="https://www.example.com/national/456",
            classification=health_cls,
        )
        assert dec.in_scope is True, (title, dec)

    # Negative controls must remain filtered
    foreign_pm = check_article_scope(
        "ভারতের প্রধানমন্ত্রী নরেন্দ্র মোদি নতুন নীতি ঘোষণা করেছেন",
        "নয়াদিল্লিতে এক সংবাদ সম্মেলনে তিনি এ কথা বলেন।",
        url="https://www.example.com/world/789",
    )
    assert foreign_pm.in_scope is False
    assert foreign_pm.reason in ("international:non_bd", "section:international_non_bd")

    crimea = check_article_scope(
        "Crimea bridge closed after attack, traffic halted",
        "Russian authorities suspended crossings across the strait.",
        url="https://www.example.com/world/crimea",
    )
    assert crimea.in_scope is False
    assert crimea.reason == "travel:non_bd"

    health_tips = check_article_scope(
        "ওজন কমাতে ও রোগ প্রতিরোধে ভিটামিন ডি এর উপকারিতা",
        "দৈনন্দিন ডায়েট ও স্বাস্থ্য টিপস।",
        url="https://www.example.com/national/tips",
        classification=health_cls,
    )
    assert health_tips.in_scope is False
    assert health_tips.reason == "category:health"

    health_section = check_article_scope(
        "আমীরে হেফাজতকে দেখতে হাসপাতালে প্রধানমন্ত্রী",
        "নেতাকর্মীরা উপস্থিত ছিলেন।",
        url="https://www.example.com/health/999",
        classification=health_cls,
    )
    assert health_section.in_scope is False
    assert health_section.reason == "section:health"


def test_scope_filter_adversarial_foreign_homonyms_and_titles_blocked() -> None:
    """Generic foreign titles and homonym upazilas/common words must never leak foreign news."""
    adversarial = [
        (
            "Dalai Lama visits Japan amid China protest",
            "The Tibetan spiritual leader met lawmakers in Tokyo.",
            "https://example.com/world/1",
        ),
        (
            "দালাই লামার জন্মদিনে চীনের তীব্র প্রতিবাদ",
            "তিব্বতি ধর্মগুরুকে নিয়ে বেইজিংয়ে উত্তেজনা।",
            "https://example.com/world/2",
        ),
        (
            "Srinagar highway blocked after heavy snowfall in Kashmir",
            "Indian authorities halted vehicles.",
            "https://example.com/world/3",
        ),
        (
            "শ্রীনগরে তুষারপাতে মহাসড়ক অবরোধ, কাশ্মীরে যান চলাচল বন্ধ",
            "ভারতীয় কর্তৃপক্ষ জানিয়েছে।",
            "https://example.com/world/4",
        ),
        (
            "Raipur police arrest 3 in Chhattisgarh fraud case",
            "Indian police raided offices.",
            "https://example.com/world/5",
        ),
        (
            "দুর্গাপুরে কারখানায় বিস্ফোরণ, পশ্চিমবঙ্গে নিহত ২",
            "ভারতের পশ্চিমবঙ্গে এই ঘটনা ঘটে।",
            "https://example.com/world/6",
        ),
        (
            "ভারতে বিরল সূর্যগ্রহণ দেখল লাখো মানুষ",
            "নয়াদিল্লি ও মুম্বাইয়ে মানুষের ভিড়।",
            "https://example.com/world/7",
        ),
        (
            "পাকিস্তানে বিরোধী দলের কার্যালয়ে তালা ঝুলিয়ে দিল পুলিশ",
            "ইসলামাবাদে বিক্ষোভ।",
            "https://example.com/world/8",
        ),
        (
            "লন্ডনে ঘুরে বেড়াচ্ছেন ব্রিটিশ অভিনেতা",
            "যুক্তরাজ্যে সিনেমার শুটিং চলছে।",
            "https://example.com/world/9",
        ),
        (
            "ইউক্রেনে ভাঙ্গা সেতু মেরামতে নতুন সংকট",
            "কিয়েভে যান চলাচল ব্যাহত।",
            "https://example.com/world/10",
        ),
        (
            "মার্কিন নির্বাচনে বাঘা বাঘা প্রার্থীর লড়াই",
            "ওয়াশিংটনে জমে উঠেছে প্রচারণা।",
            "https://example.com/world/11",
        ),
        (
            "পার্লামেন্টে ‘কাঠমোল্লা’ বললেন স্বরাষ্ট্রমন্ত্রী, ভারতে তীব্র রাজনৈতিক বিতর্ক",
            "লোকসভায় অমিত শাহের বক্তব্য নিয়ে বিতর্ক।",
            "https://example.com/world/12",
        ),
        (
            "ভারতের পররাষ্ট্রমন্ত্রী জয়শঙ্কর মস্কো সফরে যাচ্ছেন",
            "রাশিয়ার সঙ্গে বাণিজ্য নিয়ে আলোচনা।",
            "https://example.com/world/13",
        ),
        (
            "পাকিস্তানের সেনাপ্রধান আসিম মুনিরের ওয়াশিংটন সফর",
            "মার্কিন প্রতিরক্ষা কর্মকর্তাদের সঙ্গে বৈঠক।",
            "https://example.com/world/14",
        ),
        (
            "US jury convicts tech founder in California fraud trial",
            "Federal court in San Jose delivered the verdict.",
            "https://example.com/world/15",
        ),
        (
            "মির্জাপুরে ট্রেন দুর্ঘটনা, উত্তর প্রদেশে উদ্ধারকাজ চলছে",
            "ভারতের উত্তর প্রদেশে এই দুর্ঘটনা ঘটে।",
            "https://example.com/world/16",
        ),
        (
            "রাজারহাটে নতুন আইটি পার্ক উদ্বোধন করল পশ্চিমবঙ্গ সরকার",
            "কলকাতায় বিনিয়োগ সম্মেলন।",
            "https://example.com/world/17",
        ),
        (
            "UK PM Starmer announces new NHS hospital funding",
            "London officials confirmed the budget.",
            "https://example.com/world/18",
        ),
    ]
    for title, body, url in adversarial:
        dec = check_article_scope(title, body, url=url)
        assert dec.in_scope is False, (title, dec)
