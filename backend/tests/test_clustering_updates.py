"""Comprehensive offline tests for v2.2 clustering, updates, redirects, and eval harness."""

from __future__ import annotations

import json
import math
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import httpx
import pytest
from sqlalchemy import delete, select

from app.db.models import (
    ClusterMerge,
    ClusterRevision,
    NewsArticle,
    NewsCluster,
    Outlet,
    RealtimeOutbox,
)
from app.db.repositories import record_cluster_merge, resolve_merged_cluster_id
from app.db.session import AsyncSessionLocal, engine
from app.pipeline.dedup_cluster import (
    WireDedupIndex,
    find_matching_cluster_detailed,
    find_parent_cluster,
)
from app.pipeline.geocoder import GeoGazetteer, NullLocationNer
from app.pipeline.ingest import (
    _clean_rss_snippet,
    _DomainRateLimiter,
    _FeedCandidate,
    _fetch_and_build_article,
    _FetchedArticle,
    _find_editable_existing_candidates,
    _is_material_inplace_edit,
    compute_minhash_bytes,
)
from app.pipeline.normalize import (
    clean_headline_for_matching,
    is_junk_section_page,
    normalize_bangla,
)
from app.pipeline.pair_verifier import PairContext, RuleBasedPairVerifier
from app.pipeline.summarizer import (
    apply_cluster_summary_and_emit,
    has_material_fact_diff,
)
from app.scripts.eval_pipeline import compute_bcubed
from app.scripts.eval_pipeline import main as eval_main
from app.worker import consolidate_recent_clusters, run_pipeline_once

BST = ZoneInfo("Asia/Dhaka")


def _unit_vec(
    primary_idx: int,
    *,
    secondary_idx: int | None = None,
    cos_with_primary: float = 1.0,
) -> list[float]:
    """Construct a deterministic 1024-dim unit vector with exact target cosine to primary basis."""
    vec = [0.0] * 1024
    if secondary_idx is None or cos_with_primary >= 1.0:
        vec[primary_idx] = 1.0
        return vec
    c = max(-1.0, min(1.0, float(cos_with_primary)))
    s = math.sqrt(max(0.0, 1.0 - c * c))
    vec[primary_idx] = c
    vec[secondary_idx] = s
    return vec


def _make_cluster(
    *,
    published_time: datetime,
    headline_en: str,
    headline_bn: str,
    summary_en: str = "",
    summary_bn: str = "",
    district_id: str | None = None,
    upazila_id: str | None = None,
    centroid_embedding: list[float] | None = None,
    title_centroid_embedding: list[float] | None = None,
    cluster_languages: list[str] | None = None,
    mentioned_district_ids: list[str] | None = None,
    category: str = "crime",
    location_precision: str = "District-wide",
) -> NewsCluster:
    geom = (
        "SRID=4326;POINT(90.4125 23.8103)"
        if location_precision != "National"
        else None
    )
    return NewsCluster(
        id=uuid4(),
        district_id=district_id,
        upazila_id=upazila_id,
        location_precision=location_precision,
        geom=geom,
        category=category,
        content_type="news",
        is_travel_alert=False,
        event_time=published_time,
        event_time_confidence="high",
        published_time=published_time,
        last_article_time=published_time,
        headline_en=headline_en,
        headline_bn=headline_bn,
        summary_en=summary_en or headline_en,
        summary_bn=summary_bn or headline_bn,
        corroboration_index=Decimal("30.20"),
        coverage_breakdown={
            "international_count": 0,
            "national_count": 1,
            "local_count": 0,
            "unique_original_count": 1,
            "syndicated_duplicate_count": 0,
        },
        fact_attributions=[],
        centroid_embedding=centroid_embedding,
        title_centroid_embedding=title_centroid_embedding,
        cluster_languages=cluster_languages or ["bn"],
        mentioned_district_ids=mentioned_district_ids or ([district_id] if district_id else []),
        is_seeded_mock=False,
        current_revision_no=1,
    )


def _make_article(
    *,
    outlet_id: str,
    url: str,
    title: str,
    body: str,
    language: str,
    published_time: datetime,
    body_quality: str = "full",
    cluster_id: UUID | None = None,
    update_count: int = 0,
    dense_embedding: list[float] | None = None,
    title_embedding: list[float] | None = None,
) -> NewsArticle:
    title_norm = normalize_bangla(title)
    body_norm = normalize_bangla(body)
    title_clean = clean_headline_for_matching(title) or title_norm
    return NewsArticle(
        id=uuid4(),
        outlet_id=outlet_id,
        url=url,
        title=title,
        title_norm=title_norm,
        title_clean_norm=title_clean,
        body=body,
        body_norm=body_norm,
        body_quality=body_quality,
        rss_categories=[],
        language=language,
        published_time=published_time,
        minhash_sig=compute_minhash_bytes(title_norm, body_norm),
        dense_embedding=dense_embedding,
        title_embedding=title_embedding,
        cluster_id=cluster_id,
        update_count=update_count,
        pipeline_status="completed" if cluster_id is not None else "ingested",
    )


async def _cleanup_db(
    *,
    article_ids: list[UUID] = (),
    cluster_ids: list[UUID] = (),
) -> None:
    async with AsyncSessionLocal() as session:
        all_clusters = set(cluster_ids)
        if article_ids:
            c_rows = (
                await session.execute(
                    select(NewsArticle.cluster_id).where(
                        NewsArticle.id.in_(list(article_ids)),
                        NewsArticle.cluster_id.is_not(None),
                    )
                )
            ).scalars().all()
            all_clusters.update(c_rows)
        cid_list = list(all_clusters)
        if cid_list:
            str_ids = [str(cid) for cid in cid_list]
            await session.execute(
                delete(RealtimeOutbox).where(RealtimeOutbox.payload["id"].astext.in_(str_ids))
            )
            await session.execute(
                delete(ClusterMerge).where(
                    (ClusterMerge.absorbed_cluster_id.in_(cid_list))
                    | (ClusterMerge.survivor_cluster_id.in_(cid_list))
                )
            )
            await session.execute(
                delete(ClusterRevision).where(ClusterRevision.cluster_id.in_(cid_list))
            )
        if article_ids:
            await session.execute(delete(NewsArticle).where(NewsArticle.id.in_(list(article_ids))))
        if cid_list:
            await session.execute(delete(NewsCluster).where(NewsCluster.id.in_(cid_list)))
        await session.commit()


# ---------------------------------------------------------------------------
# 1. Title hygiene, expanded junk-page filter, and clean snippet fallback
# ---------------------------------------------------------------------------


def test_clean_headline_strips_mastheads_cms_ids_and_preserves_digits() -> None:
    """clean_headline_for_matching removes publisher mastheads/CMS IDs while keeping digits."""
    assert (
        clean_headline_for_matching(
            "বগুড়া ও গাইবান্ধা সফর করবেন প্রধানমন্ত্রী | চ্যানেল আই অনলাইন",
            outlet_name_en="Channel i",
            outlet_name_bn="চ্যানেল আই অনলাইন",
        )
        == normalize_bangla("বগুড়া ও গাইবান্ধা সফর করবেন প্রধানমন্ত্রী")
    )
    assert (
        clean_headline_for_matching(
            "কিশোরগঞ্জ-৩ উপনির্বাচনে বিএনপির প্রার্থী সুমন: Daily Naya Diganta (দৈনিক নয়া দিগন্ত)",
            outlet_name_en="Daily Naya Diganta",
            outlet_name_bn="দৈনিক নয়া দিগন্ত",
        )
        == normalize_bangla("কিশোরগঞ্জ-৩ উপনির্বাচনে বিএনপির প্রার্থী সুমন")
    )
    assert (
        clean_headline_for_matching(
            "সীমান্তে পাহারার দেয়াল গড়ে তোলা হবে: জহির উদ্দিন স্বপন|1334750",
            outlet_name_en="Bangladesh Pratidin",
            domain="bd-pratidin.com",
        )
        == normalize_bangla("সীমান্তে পাহারার দেয়াল গড়ে তোলা হবে: জহির উদ্দিন স্বপন")
    )
    assert (
        clean_headline_for_matching(
            "47 gold bars seized at Dhaka airport - daily-sun.com (Video)",
            outlet_name_en="Daily Sun",
            domain="daily-sun.com",
        )
        == "47 gold bars seized at Dhaka airport"
    )


def test_expanded_junk_section_page_filter_catches_epaper_date_archive_utility() -> None:
    """Expanded is_junk_section_page catches e-paper, bare dates, archive, and utility shells."""
    junk_cases = [
        ("পত্রিকা ২০২৬-১২-০৪", "সংস্করণ পাতা ১"),
        ("পত্রিকা 2026-12-04", "ই-পেপার সংস্করণ"),
        ("December 4, 2026", "December 4, 2026 archive"),
        ("সমকাল - আর্কাইভ", "পুরনো সংখ্যা দেখুন"),
        ("Video Gallery - Latest Clips", "Watch all videos"),
        ("Prayer Timings in Dhaka", "Fajr 5:10 AM, Maghrib 5:15 PM"),
        ("WEEKENDER Magazine", "Weekend supplement"),
        ("জাতীয় - bd-pratidin.com", "জাতীয় সংবাদ পাতা"),
    ]
    for title, body in junk_cases:
        assert is_junk_section_page(title, body) is True, f"Expected junk: {title!r}"

    # Real news article with substantive body is NEVER filtered.
    real_title = "বান্দরবানে কেএনএফের সঙ্গে সংঘর্ষে ৩ বিজিবি সদস্য নিহত"
    real_body = "বান্দরবানের রুমা উপজেলায় কেএনএফের সঙ্গে সংঘর্ষে তিন বিজিবি সদস্য নিহত হয়েছেন।"
    assert is_junk_section_page(real_title, real_body) is False


@pytest.mark.asyncio
async def test_gnews_snippet_fallback_never_prepends_publisher_name() -> None:
    """Google News snippet fallback sets body=title (never '<Publisher> — <Title>')."""
    outlet = Outlet(
        id="prothom-alo",
        name_en="Prothom Alo",
        name_bn="প্রথম আলো",
        domain="www.prothomalo.com",
        feed_url="https://news.google.com/rss/search?q=site:prothomalo.com",
        feed_type="gnews_rss",
        language="bn",
        scope="national",
        poll_interval_minutes=10,
        rate_limit_rpm=10,
    )
    title = "শাহজালালে সাড়ে ১০ কোটি টাকার ৪৭টি স্বর্ণের বার উদ্ধার"
    assert _clean_rss_snippet(f"{title}  Prothom Alo", title, outlet) == ""

    cand = _FeedCandidate(
        url="https://news.google.com/rss/articles/CBMiTestSnippetOnly123",
        title=f"{title} | প্রথম আলো",
        published_time=datetime(2026, 12, 6, 10, 0, tzinfo=UTC),
        rss_snippet=f"Prothom Alo — {title}",
        has_feed_date=True,
    )
    limiter = _DomainRateLimiter()
    async with httpx.AsyncClient() as http_client:
        fetched = await _fetch_and_build_article(http_client, limiter, outlet, cand)

    assert fetched is not None
    assert fetched.body_quality == "snippet"
    assert "Prothom Alo —" not in fetched.body
    assert fetched.body == cand.title
    assert fetched.title_clean_norm == normalize_bangla(title)


# ---------------------------------------------------------------------------
# 2. Snippet-vs-full & Cross-lingual (bn <-> en) dual-vector merging
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_snippet_vs_full_merges_via_title_embedding(seeded_db: None) -> None:
    """Snippet-only article merges into full-body cluster via title_centroid_embedding."""
    t1 = datetime(2026, 12, 5, 10, 0, tzinfo=BST)
    t2 = datetime(2026, 12, 5, 10, 30, tzinfo=BST)
    v_body = _unit_vec(101)
    v_title = _unit_vec(102)
    # Snippet has low body cosine (~0.55) against full-text centroid, high title cosine (0.87).
    v_snip = _unit_vec(102, secondary_idx=103, cos_with_primary=0.87)

    cluster = _make_cluster(
        published_time=t1,
        headline_en="47 gold bars seized at Dhaka airport",
        headline_bn="শাহজালালে ৪৭টি স্বর্ণের বার উদ্ধার",
        summary_bn="হযরত শাহজালাল আন্তর্জাতিক বিমানবন্দরে ৪৭টি স্বর্ণের বার জব্দ করেছে কাস্টমস।",
        district_id="BD3026",
        centroid_embedding=v_body,
        title_centroid_embedding=v_title,
        cluster_languages=["bn"],
    )

    try:
        async with AsyncSessionLocal() as session:
            session.add(cluster)
            await session.commit()

            match = await find_matching_cluster_detailed(
                session,
                v_snip,
                t2,
                primary_district_id="BD3026",
                primary_upazila_id=None,
                extracted_district_ids=["BD3026"],
                title_embedding=v_snip,
                article_title="শাহজালালে সাড়ে ১০ কোটি টাকার ৪৭টি স্বর্ণের বার উদ্ধার",
                article_body="শাহজালালে সাড়ে ১০ কোটি টাকার ৪৭টি স্বর্ণের বার উদ্ধার",
                article_language="bn",
                body_quality="snippet",
                verifier=RuleBasedPairVerifier(),
            )
            assert match.decision == "same_event"
            assert match.cluster is not None
            assert match.cluster.id == cluster.id
            assert match.cos_title >= 0.85
    finally:
        await _cleanup_db(cluster_ids=[cluster.id])
        await engine.dispose()


@pytest.mark.asyncio
async def test_cross_lingual_bn_en_merges_across_074_080_gap(seeded_db: None) -> None:
    """Cross-lingual en article at cos=0.77 merges into bn cluster (below 0.80 mono cutoff)."""
    t1 = datetime(2026, 12, 5, 11, 0, tzinfo=BST)
    t2 = datetime(2026, 12, 5, 11, 20, tzinfo=BST)
    v_bn = _unit_vec(110)
    v_en = _unit_vec(110, secondary_idx=111, cos_with_primary=0.77)

    cluster = _make_cluster(
        published_time=t1,
        headline_en="PM inaugurates Gobindaganj flyover",
        headline_bn="গোবিন্দগঞ্জ ফ্লাইওভার উদ্বোধন করলেন প্রধানমন্ত্রী",
        district_id="BD5532",
        centroid_embedding=v_bn,
        title_centroid_embedding=v_bn,
        cluster_languages=["bn"],
    )

    try:
        async with AsyncSessionLocal() as session:
            session.add(cluster)
            await session.commit()

            # Cross-lingual en -> bn at 0.77 auto-merges (>= 0.74).
            en_match = await find_matching_cluster_detailed(
                session,
                v_en,
                t2,
                primary_district_id="BD5532",
                primary_upazila_id=None,
                extracted_district_ids=["BD5532"],
                title_embedding=v_en,
                article_title="PM inaugurates Gobindaganj flyover in Gaibandha",
                article_body="The prime minister inaugurated the Gobindaganj flyover in Gaibandha.",
                article_language="en",
                body_quality="full",
                verifier=RuleBasedPairVerifier(),
            )
            assert en_match.decision == "same_event"
            assert en_match.cluster is not None
            assert en_match.cluster.id == cluster.id

            # Monolingual bn -> bn at 0.71 with unrelated headline does NOT merge.
            v_low = _unit_vec(110, secondary_idx=112, cos_with_primary=0.71)
            mono_miss = await find_matching_cluster_detailed(
                session,
                v_low,
                t2,
                primary_district_id="BD5532",
                primary_upazila_id=None,
                extracted_district_ids=["BD5532"],
                title_embedding=v_low,
                article_title="গাইবান্ধায় কৃষি কার্ড বিতরণ পরিদর্শন",
                article_body="গাইবান্ধায় কৃষি কার্ড বিতরণ কার্যক্রম পরিদর্শন করেন কৃষিমন্ত্রী।",
                article_language="bn",
                body_quality="full",
                verifier=RuleBasedPairVerifier(),
            )
            assert mono_miss.cluster is None
            assert mono_miss.decision == "different"
    finally:
        await _cleanup_db(cluster_ids=[cluster.id])
        await engine.dispose()


# ---------------------------------------------------------------------------
# 3. Reaction / protest veto + chronological & cross-district parent linking
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_reaction_protest_not_merged_linked_via_parent_cluster_id(seeded_db: None) -> None:
    """Protest article against an incident is NOT merged; returns verified_parent_id instead."""
    t_inc = datetime(2026, 12, 5, 9, 0, tzinfo=BST)
    t_protest = datetime(2026, 12, 5, 16, 0, tzinfo=BST)
    v_inc = _unit_vec(120)
    v_protest = _unit_vec(120, secondary_idx=121, cos_with_primary=0.84)

    incident = _make_cluster(
        published_time=t_inc,
        headline_en="3 BGB members killed in Bandarban KNF ambush",
        headline_bn="বান্দরবানে কেএনএফের হামলায় ৩ বিজিবি সদস্য নিহত",
        district_id="BD2003",
        centroid_embedding=v_inc,
        title_centroid_embedding=v_inc,
        cluster_languages=["bn"],
        mentioned_district_ids=["BD2003"],
    )

    try:
        async with AsyncSessionLocal() as session:
            session.add(incident)
            await session.commit()

            res = await find_matching_cluster_detailed(
                session,
                v_protest,
                t_protest,
                primary_district_id="BD3026",
                primary_upazila_id=None,
                extracted_district_ids=["BD3026", "BD2003"],
                title_embedding=v_protest,
                article_title="পাহাড়ে সেনা ও বিজিবি সদস্য নিহতের প্রতিবাদে ঢাকায় বিক্ষোভ",
                article_body=(
                    "বান্দরবানে সেনা ও বিজিবি সদস্য হত্যার প্রতিবাদে ঢাকার শাহবাগে বিক্ষোভ মিছিল হয়েছে।"
                ),
                article_language="bn",
                body_quality="full",
                verifier=RuleBasedPairVerifier(),
            )
            assert res.cluster is None
            assert res.decision == "followup"
            assert res.verified_parent_id == incident.id
    finally:
        await _cleanup_db(cluster_ids=[incident.id])
        await engine.dispose()


@pytest.mark.asyncio
async def test_find_parent_cluster_temporal_causality_and_cross_district_dmch(
    seeded_db: None,
) -> None:
    """find_parent_cluster blocks backward-in-time links and supports Bandarban -> Dhaka DMCH."""
    t_incident = datetime(2026, 12, 5, 8, 0, tzinfo=BST)
    t_earlier = datetime(2026, 12, 4, 20, 0, tzinfo=BST)
    t_dmch = datetime(2026, 12, 5, 19, 0, tzinfo=BST)

    v_inc = _unit_vec(130)
    v_dmch = _unit_vec(130, secondary_idx=131, cos_with_primary=0.80)

    bandarban_cluster = _make_cluster(
        published_time=t_incident,
        headline_en="Three BGB members killed in Bandarban KNF clash",
        headline_bn="বান্দরবানে কেএনএফের সঙ্গে সংঘর্ষে ৩ বিজিবি সদস্য নিহত",
        district_id="BD2003",
        centroid_embedding=v_inc,
        title_centroid_embedding=v_inc,
        cluster_languages=["bn"],
        mentioned_district_ids=["BD2003"],
    )

    try:
        async with AsyncSessionLocal() as session:
            session.add(bandarban_cluster)
            await session.commit()

            # 1. Temporal causality: an earlier article MUST NOT link to a future cluster!
            backward_parent = await find_parent_cluster(
                session,
                v_dmch,
                t_earlier,
                district_id="BD2003",
                title_embedding=v_dmch,
                extracted_district_ids=["BD2003"],
                article_title="বান্দরবানে কেএনএফের সঙ্গে সংঘর্ষে বিজিবি সদস্য নিখোঁজ",
                article_body="বান্দরবানে বিজিবি সদস্য নিখোঁজের খবর।",
                article_language="bn",
            )
            assert backward_parent is None

            # 2. Cross-district follow-up: Dhaka DMCH morgue article links to Bandarban incident!
            dmch_parent = await find_parent_cluster(
                session,
                v_dmch,
                t_dmch,
                district_id="BD3026",
                title_embedding=v_dmch,
                extracted_district_ids=["BD3026", "BD2003"],
                article_title="বান্দরবানে নিহত ৩ বিজিবি সদস্যের মরদেহ ঢামেক মর্গে",
                article_body="বান্দরবানে নিহত তিন বিজিবি সদস্যের মরদেহ ময়নাতদন্তের জন্য ঢামেকে আনা হয়েছে।",
                article_language="bn",
            )
            assert dmch_parent == bandarban_cluster.id

            # 3. Self-exclusion guard
            self_parent = await find_parent_cluster(
                session,
                v_inc,
                t_dmch,
                district_id="BD2003",
                title_embedding=v_inc,
                extracted_district_ids=["BD2003"],
                article_title="বান্দরবানে কেএনএফের সঙ্গে সংঘর্ষে ৩ বিজিবি সদস্য নিহত",
                article_language="bn",
                exclude_cluster_id=bandarban_cluster.id,
            )
            assert self_parent is None
    finally:
        await _cleanup_db(cluster_ids=[bandarban_cluster.id])
        await engine.dispose()


# ---------------------------------------------------------------------------
# 4. Same-outlet dedup (>=0.90) vs follow-up (~0.65) + ClusterRevision trigger
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_same_outlet_dup_vs_followup_and_cluster_revision_append(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Same-outlet Jaccard>=0.90 is collapsed; Jaccard~0.65 joins & appends ClusterRevision."""
    monkeypatch.setattr("app.pipeline.summarizer.settings.LLM_API_KEY", "")

    t1 = datetime(2026, 12, 5, 10, 0, tzinfo=BST)
    t2 = datetime(2026, 12, 5, 10, 30, tzinfo=BST)
    t3 = datetime(2026, 12, 5, 13, 0, tzinfo=BST)
    tag = uuid4().hex[:8]

    base_title = f"সিলেটে আল-হামরা শপিংমলে ভয়াবহ আগুন, আহত ৩ {tag}"
    base_body = (
        "সিলেট নগরীর আল-হামরা শপিংমলের তৃতীয় তলায় ভোর ৬টার দিকে অগ্নিকাণ্ডের ঘটনা ঘটে। "
        "ফায়ার সার্ভিসের আটটি ইউনিট ঘটনাস্থলে পৌঁছে আগুন নিয়ন্ত্রণে কাজ শুরু করে। "
        "প্রাথমিকভাবে শর্ট সার্কিট থেকে আগুনের সূত্রপাত বলে ধারণা করা হচ্ছে এবং তিনজন আহত হয়েছেন। "
        "ব্যবসায়ীরা জানান, মার্কেটের ভেতরে ধোঁয়া ছড়িয়ে পড়ায় অনেক দোকান ক্ষতিগ্রস্ত হয়েছে।"
    )
    # Near-identical same-outlet duplicate (redirect URL copy -> Jaccard >= 0.90)
    dup_body = base_body + " আগুন নিয়ন্ত্রণে কাজ চলছে।"
    # Substantive same-outlet developing update (new toll + probe committee -> Jaccard < 0.88)
    upd_title = f"সিলেটে আল-হামরা শপিংমলে আগুন: নিহত বেড়ে ২, সাত সদস্যের তদন্ত কমিটি {tag}"
    upd_body = (
        "সিলেট নগরীর আল-হামরা শপিংমলের তৃতীয় তলায় অগ্নিকাণ্ডের ঘটনায় মৃতের সংখ্যা বেড়ে দুইজনে দাঁড়িয়েছে। "
        "দগ্ধ অবস্থায় হাসপাতালে চিকিৎসাধীন আরও এক যুবক দুপুরে মারা গেছেন বলে চিকিৎসকরা নিশ্চিত করেছেন। "
        "জেলা প্রশাসন ঘটনা তদন্তে সাত সদস্যের তদন্ত কমিটি গঠন করে সাত দিনের মধ্যে প্রতিবেদন দিতে বলেছে। "
        "ফায়ার সার্ভিসের আটটি ইউনিট ঘটনাস্থলে পৌঁছে আগুন নিয়ন্ত্রণে কাজ শুরু করে এবং ক্ষয়ক্ষতি নিরূপণ চলছে।"
    )

    art1 = _make_article(
        outlet_id="prothom-alo",
        url=f"https://www.prothomalo.com/bangladesh/district/sylhet-fire-1-{tag}",
        title=base_title,
        body=base_body,
        language="bn",
        published_time=t1,
    )
    art_dup = _make_article(
        outlet_id="prothom-alo",
        url=f"https://www.prothomalo.com/bangladesh/district/sylhet-fire-dup-{tag}",
        title=base_title,
        body=dup_body,
        language="bn",
        published_time=t2,
    )
    art_upd = _make_article(
        outlet_id="prothom-alo",
        url=f"https://www.prothomalo.com/bangladesh/district/sylhet-fire-upd-{tag}",
        title=upd_title,
        body=upd_body,
        language="bn",
        published_time=t3,
    )

    idx = WireDedupIndex()
    idx.add_article(
        art1.id,
        art1.minhash_sig,
        art1.published_time,
        outlet_id=art1.outlet_id,
        title_clean_norm=art1.title_clean_norm or "",
        body_quality=art1.body_quality,
        body_norm=art1.body_norm,
    )
    assert idx.query(art_dup) == art1.id
    assert idx.query(art_upd) is None

    # Now verify summarizer appends a new ClusterRevision when art_upd joins the cluster!
    cluster = _make_cluster(
        published_time=t1,
        headline_en=base_title,
        headline_bn=base_title,
        summary_en=base_body[:200],
        summary_bn=base_body[:200],
        district_id="BD6091",
        centroid_embedding=_unit_vec(140),
        title_centroid_embedding=_unit_vec(140),
        cluster_languages=["bn"],
    )
    art1.cluster_id = cluster.id
    art_upd.cluster_id = cluster.id

    try:
        async with AsyncSessionLocal() as session:
            session.add(cluster)
            await session.flush()
            session.add(art1)
            await session.flush()

            # Initial revision 1
            await apply_cluster_summary_and_emit(
                session,
                cluster,
                force_revision=True,
                trigger_article_ids=[art1.id],
            )
            await session.commit()
            assert cluster.current_revision_no == 1

            # Same-outlet developing update joins the cluster
            session.add(art_upd)
            await session.flush()

            outlet = await session.get(Outlet, "prothom-alo")
            assert outlet is not None
            revs_before = (
                await session.execute(
                    select(ClusterRevision).where(ClusterRevision.cluster_id == cluster.id)
                )
            ).scalars().all()
            assert (
                has_material_fact_diff(
                    cluster,
                    [(art1, outlet), (art_upd, outlet)],
                    {
                        "international_count": 0,
                        "national_count": 1,
                        "local_count": 0,
                        "unique_original_count": 2,
                        "syndicated_duplicate_count": 0,
                    },
                    trigger_article_ids=[art_upd.id],
                    existing_revs=revs_before,
                )
                is True
            )

            await apply_cluster_summary_and_emit(
                session,
                cluster,
                force_revision=False,
                trigger_article_ids=[art_upd.id],
            )
            await session.commit()

            revs_after = (
                await session.execute(
                    select(ClusterRevision)
                    .where(ClusterRevision.cluster_id == cluster.id)
                    .order_by(ClusterRevision.revision_no.asc())
                )
            ).scalars().all()
            assert len(revs_after) == 2
            assert cluster.current_revision_no == 2
            assert any(
                "তদন্ত কমিটি" in (cluster.summary_bn or "")
                or "নিহত বেড়ে ২" in (cluster.headline_bn or "")
                or "মৃতের সংখ্যা" in (cluster.summary_bn or "")
                for _ in (0,)
            )
    finally:
        await _cleanup_db(article_ids=[art1.id, art_upd.id], cluster_ids=[cluster.id])
        await engine.dispose()


# ---------------------------------------------------------------------------
# 5. Same-URL in-place edit detection (<lastmod> / changed headline)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_same_url_inplace_edit_detection_and_materiality(seeded_db: None) -> None:
    """_find_editable_existing_candidates flags newer lastmod/changed headline; caps at 2/outlet."""
    now_utc = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
    pub_old = now_utc - timedelta(hours=3)
    tag = uuid4().hex[:8]

    url_lastmod = f"https://www.prothomalo.com/bangladesh/edit-lastmod-{tag}"
    url_headline = f"https://www.prothomalo.com/bangladesh/edit-headline-{tag}"
    url_unchanged = f"https://www.prothomalo.com/bangladesh/edit-same-{tag}"

    a1 = _make_article(
        outlet_id="prothom-alo",
        url=url_lastmod,
        title="বান্দরবানে সংঘর্ষে ২ জন নিহত",
        body="বান্দরবানে সংঘর্ষে দুইজন নিহত হওয়ার প্রাথমিক খবর পাওয়া গেছে।",
        language="bn",
        published_time=pub_old,
    )
    a2 = _make_article(
        outlet_id="prothom-alo",
        url=url_headline,
        title="গাজীপুরে কারখানায় আগুন, আহত ২",
        body="গাজীপুরে একটি কারখানায় অগ্নিকাণ্ডে দুইজন আহত হয়েছেন।",
        language="bn",
        published_time=pub_old,
    )
    a3 = _make_article(
        outlet_id="prothom-alo",
        url=url_unchanged,
        title="ঢাকায় যানজট পরিস্থিতি স্বাভাবিক",
        body="রাজধানীতে আজ সকাল থেকে যানজট পরিস্থিতি স্বাভাবিক রয়েছে।",
        language="bn",
        published_time=pub_old,
    )

    try:
        async with AsyncSessionLocal() as session:
            session.add_all([a1, a2, a3])
            await session.commit()

            cands = [
                _FeedCandidate(
                    url=url_lastmod,
                    title=a1.title,
                    published_time=pub_old,
                    rss_snippet="",
                    lastmod=pub_old + timedelta(minutes=45),
                ),
                _FeedCandidate(
                    url=url_headline,
                    title="গাজীপুরে কারখানায় আগুন, নিহত বেড়ে ৫",
                    published_time=pub_old,
                    rss_snippet="",
                ),
                _FeedCandidate(
                    url=url_unchanged,
                    title=a3.title,
                    published_time=pub_old,
                    rss_snippet="",
                    lastmod=pub_old + timedelta(minutes=2),  # < 10 min threshold -> skip
                ),
            ]
            editable = await _find_editable_existing_candidates(
                session,
                cands,
                now_utc=now_utc,
                max_per_outlet=2,
            )
            flagged_urls = {e.candidate.url for e in editable}
            assert flagged_urls == {url_lastmod, url_headline}

            # Numeric headline change (2 -> 5) is material even if body text is similar.
            ed_h = next(e for e in editable if e.candidate.url == url_headline)
            refetched_changed = _FetchedArticle(
                outlet_id="prothom-alo",
                url=url_headline,
                title="গাজীপুরে কারখানায় আগুন, নিহত বেড়ে ৫",
                title_norm=normalize_bangla("গাজীপুরে কারখানায় আগুন, নিহত বেড়ে ৫"),
                title_clean_norm=normalize_bangla("গাজীপুরে কারখানায় আগুন, নিহত বেড়ে ৫"),
                body=a2.body,
                body_norm=a2.body_norm,
                raw_html_zstd=None,
                language="bn",
                published_time=pub_old,
                minhash_sig=a2.minhash_sig,
                body_quality="full",
            )
            assert _is_material_inplace_edit(ed_h, refetched_changed) is True

            # Downgrading full -> snippet is never accepted as an in-place edit.
            refetched_snip = _FetchedArticle(
                outlet_id="prothom-alo",
                url=url_headline,
                title="গাজীপুরে কারখানায় আগুন, নিহত বেড়ে ৫",
                title_norm=normalize_bangla("গাজীপুরে কারখানায় আগুন, নিহত বেড়ে ৫"),
                title_clean_norm=normalize_bangla("গাজীপুরে কারখানায় আগুন, নিহত বেড়ে ৫"),
                body="গাজীপুরে কারখানায় আগুন, নিহত বেড়ে ৫",
                body_norm=normalize_bangla("গাজীপুরে কারখানায় আগুন, নিহত বেড়ে ৫"),
                raw_html_zstd=None,
                language="bn",
                published_time=pub_old,
                minhash_sig=compute_minhash_bytes("গাজীপুরে", "আগুন"),
                body_quality="snippet",
            )
            assert _is_material_inplace_edit(ed_h, refetched_snip) is False
    finally:
        await _cleanup_db(article_ids=[a1.id, a2.id, a3.id])
        await engine.dispose()


# ---------------------------------------------------------------------------
# 6. Cluster merge redirect lookup (repositories + trace/pin HTTP endpoints)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_merged_cluster_trace_and_pin_endpoints_resolve_to_survivor(
    client: httpx.AsyncClient,
) -> None:
    """GET /api/v1/news/clusters/{absorbed}/trace and /pins/news/{absorbed} resolve to survivor."""
    t_surv = datetime(2026, 12, 5, 10, 0, tzinfo=BST)
    absorbed_id = uuid4()
    survivor = _make_cluster(
        published_time=t_surv,
        headline_en="Gobindaganj flyover inaugurated",
        headline_bn="গোবিন্দগঞ্জ ফ্লাইওভার উদ্বোধন",
        summary_en="The Gobindaganj flyover was inaugurated in Gaibandha [Prothom Alo].",
        summary_bn="গাইবান্ধায় গোবিন্দগঞ্জ ফ্লাইওভার উদ্বোধন করা হয়েছে [প্রথম আলো]।",
        district_id="BD5532",
        centroid_embedding=_unit_vec(150),
        title_centroid_embedding=_unit_vec(150),
        cluster_languages=["bn"],
    )
    art = _make_article(
        outlet_id="prothom-alo",
        url=f"https://www.prothomalo.com/bangladesh/redirect-test-{uuid4().hex[:8]}",
        title="গোবিন্দগঞ্জ ফ্লাইওভার উদ্বোধন",
        body="গাইবান্ধায় গোবিন্দগঞ্জ ফ্লাইওভার উদ্বোধন করা হয়েছে।",
        language="bn",
        published_time=t_surv,
        cluster_id=survivor.id,
    )

    try:
        async with AsyncSessionLocal() as session:
            session.add(survivor)
            await session.flush()
            session.add(art)
            await record_cluster_merge(session, absorbed_id, survivor.id)
            await session.commit()

            resolved = await resolve_merged_cluster_id(session, absorbed_id)
            assert resolved == survivor.id

        trace_resp = await client.get(f"/api/v1/news/clusters/{absorbed_id}/trace")
        assert trace_resp.status_code == 200
        trace_data = trace_resp.json()
        assert trace_data["cluster"]["id"] == str(survivor.id)

        pin_resp = await client.get(f"/api/v1/pins/news/{absorbed_id}")
        assert pin_resp.status_code == 200
        pin_data = pin_resp.json()
        assert pin_data["id"] == str(survivor.id)
    finally:
        await _cleanup_db(article_ids=[art.id], cluster_ids=[survivor.id, absorbed_id])
        await engine.dispose()


# ---------------------------------------------------------------------------
# 7. RuleBasedPairVerifier & --eval-clustering offline harness checks
# ---------------------------------------------------------------------------


def test_rule_based_verifier_stage_shift_and_reaction_rules() -> None:
    """RuleBasedPairVerifier separates prospective->completed stage shifts & protest reactions."""
    verifier = RuleBasedPairVerifier()
    t1 = datetime(2026, 12, 5, 10, 0, tzinfo=BST)
    t2 = datetime(2026, 12, 6, 11, 0, tzinfo=BST)

    ctx_stage = PairContext(
        title_a="বগুড়ায় পৌঁছেছেন প্রধানমন্ত্রী তারেক রহমান",
        body_a="বগুড়ায় পৌঁছেছেন প্রধানমন্ত্রী তারেক রহমান।",
        lang_a="bn",
        pub_a=t2,
        district_a="BD5010",
        title_b="আগামীকাল বগুড়া ও গাইবান্ধা সফর করবেন প্রধানমন্ত্রী",
        body_b="আগামীকাল বগুড়া ও গাইবান্ধা সফর করবেন প্রধানমন্ত্রী।",
        lang_b="bn",
        pub_b=t1,
        district_b="BD5010",
        cos_title=0.77,
        cos_body=0.75,
        sem_score=0.76,
    )
    dec, _ = verifier.decide_with_confidence(ctx_stage)
    assert dec == "followup"


def test_pair_verifier_rejects_generic_nouns_and_small_counts() -> None:
    """Generic nouns, non-protest demands, small counts, and naive timestamps are handled safely."""
    from app.pipeline.pair_verifier import (
        detect_stage_shift,
        extract_entity_tokens,
        extract_significant_numbers,
        has_reaction_framing,
    )

    tokens_bn = extract_entity_tokens("সড়ক দুর্ঘটনায় আদালতে মামলা ও গ্রেপ্তার", "")
    assert not (tokens_bn & {"সড়ক", "দুর্ঘটনা", "আদালত", "মামলা", "গ্রেপ্তার"})
    tokens_en = extract_entity_tokens(
        "Two injured in Dhaka road accident, case filed in court", ""
    )
    assert not (tokens_en & {"road", "accident", "case", "court", "injured", "two"})

    assert has_reaction_framing("চাঁদা দাবি না দেওয়ায় ব্যবসায়ীর ওপর হামলা") is False
    assert has_reaction_framing("মুক্তিপণ দাবি করে শিশু অপহরণ") is False
    assert has_reaction_framing("Gas demand surges across Dhaka") is False
    assert has_reaction_framing("Power demand hits summer peak") is False
    assert has_reaction_framing("বিচারের দাবিতে মানববন্ধন") is True
    assert has_reaction_framing("Students demand justice after attack") is True

    assert "100000" in extract_significant_numbers("Compensation of Tk 1,00,000 announced")
    nums_small = extract_significant_numbers("2 killed in 24 hours")
    assert "2" not in nums_small
    assert "24" not in nums_small
    assert {"5", "3"} <= extract_significant_numbers("Tk 5 crore allocated for 3 years")

    t_aware = datetime(2026, 12, 5, 10, 0, tzinfo=UTC)
    t_naive = datetime(2026, 12, 5, 6, 0)
    assert detect_stage_shift("A", "", t_aware, "B", "", t_naive) is False

    verifier = RuleBasedPairVerifier()
    ctx = PairContext(
        title_a="Two injured in Dhaka road accident, case filed in court",
        title_b="Two hurt in Dhaka road crash, arrested sent to court",
        body_a="",
        body_b="",
        lang_a="en",
        lang_b="en",
        pub_a=t_aware,
        pub_b=t_naive,
        district_a="BD3026",
        district_b="BD3026",
        sem_score=0.75,
    )
    decision, is_ambiguous = verifier.decide_with_confidence(ctx)
    assert decision == "different" or is_ambiguous is True
    assert (decision, is_ambiguous) != ("same_event", False)

    # Even with >=2 rare anchors, sem_score < 0.78 must never emit ("same_event", False).
    ctx_low_sem = PairContext(
        title_a="Shahbagh protesters block Tk 1,00,000 relief convoy",
        title_b="Shahbagh marchers stop Tk 1,00,000 aid trucks",
        body_a="",
        body_b="",
        lang_a="en",
        lang_b="en",
        pub_a=t_aware,
        pub_b=t_naive,
        district_a="BD3026",
        district_b="BD3026",
        sem_score=0.77,
    )
    dec_low, amb_low = verifier.decide_with_confidence(ctx_low_sem)
    assert (dec_low, amb_low) != ("same_event", False)


@pytest.mark.asyncio
async def test_hybrid_pair_verifier_conservative_fallback_on_llm_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """HybridLlmPairVerifier falls back to different on LLM error when sem_score < 0.785."""
    from types import SimpleNamespace

    from app.pipeline import llm_utils, pair_verifier

    llm_utils.reset_model_cooldowns()
    pair_verifier.reset_pair_verifier_tick_counters()

    monkeypatch.setattr(pair_verifier.settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(pair_verifier.settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(pair_verifier.settings, "CLOUD_LLM_MODEL", "gemini/gemma-4-31b-it")
    monkeypatch.setattr(pair_verifier.settings, "GREY_ZONE_VERIFIER", "hybrid")
    monkeypatch.setattr(pair_verifier.settings, "GREY_ZONE_LLM_ENABLED", True)

    async def _boom(**_kwargs: object) -> tuple[object, object]:
        raise RuntimeError("boom")

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create_with_completion=_boom))
    )
    monkeypatch.setattr(pair_verifier.instructor, "from_litellm", lambda _fn, **_kw: fake_client)

    t = datetime(2026, 12, 5, 10, 0, tzinfo=UTC)
    verifier = pair_verifier.HybridLlmPairVerifier()
    ctx = PairContext(
        title_a="Protests erupt at Shahbagh over quota",
        title_b="Teachers rally at Shahbagh for pay scale",
        body_a="",
        body_b="",
        lang_a="en",
        lang_b="en",
        pub_a=t,
        pub_b=t - timedelta(hours=3),
        district_a="BD3026",
        district_b="BD3026",
        sem_score=0.77,
    )
    decision = await verifier.verify(None, ctx)
    assert decision == "different"
    assert pair_verifier._pair_verifier_gemma_calls_this_tick == 0


@pytest.mark.asyncio
async def test_hybrid_pair_verifier_proxy_limits_and_savepoint_wrapping(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Proxy pair_verifier sets timeout_s=15.0, max_tokens=120, max_retries=1, and savepoints."""
    from contextlib import asynccontextmanager
    from types import SimpleNamespace

    from app.pipeline import llm_profiles, llm_utils, pair_verifier

    llm_utils.reset_model_cooldowns()
    pair_verifier.reset_pair_verifier_tick_counters()

    prof = llm_profiles.get_llm_profile(
        "proxy",
        primary_model="auto:bangla",
        task_models={"pair_verifier": "auto:fast"},
    )
    assert prof.models["openai/auto:fast"].timeout_s == 15.0

    monkeypatch.setattr(pair_verifier.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(pair_verifier.settings, "LLM_API_BASE", "http://127.0.0.1:3010/v1")
    monkeypatch.setattr(pair_verifier.settings, "CLOUD_LLM_MODEL", "auto:bangla")
    monkeypatch.setattr(pair_verifier.settings, "LLM_VERIFIER_MODEL", "auto:fast")
    monkeypatch.setattr(pair_verifier.settings, "LLM_INSTRUCTOR_MODE", "auto")
    monkeypatch.setattr(pair_verifier.settings, "LLM_API_KEY", "proxy-test-key")
    monkeypatch.setattr(pair_verifier.settings, "GREY_ZONE_VERIFIER", "hybrid")
    monkeypatch.setattr(pair_verifier.settings, "GREY_ZONE_LLM_ENABLED", True)

    recorded_calls: list[dict[str, object]] = []

    async def _ok_completion(**kwargs: object) -> tuple[object, object]:
        recorded_calls.append(dict(kwargs))
        usage_resp = SimpleNamespace(
            usage=SimpleNamespace(prompt_tokens=20, completion_tokens=10),
        )
        return pair_verifier._LlmPairDecisionOutput(decision="different"), usage_resp

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create_with_completion=_ok_completion))
    )
    monkeypatch.setattr(pair_verifier.instructor, "from_litellm", lambda _fn, **_kw: fake_client)
    monkeypatch.setattr(pair_verifier.litellm, "completion_cost", lambda **_kw: 0.0)

    nested_events: list[str] = []
    in_nested = False

    class _FakeSession:
        @asynccontextmanager
        async def begin_nested(self):
            nonlocal in_nested
            nested_events.append("enter")
            in_nested = True
            try:
                yield
            finally:
                in_nested = False
                nested_events.append("exit")

    async def _fake_record_usage(_session: object, **_kw: object) -> None:
        nested_events.append(f"record_in_nested={in_nested}")

    monkeypatch.setattr(pair_verifier, "record_llm_usage", _fake_record_usage)

    t = datetime(2026, 12, 5, 10, 0, tzinfo=UTC)
    ctx = PairContext(
        title_a="Flood relief distributed in Dhaka",
        title_b="Emergency shelter opened in Dhaka",
        body_a="",
        body_b="",
        lang_a="en",
        lang_b="en",
        pub_a=t,
        pub_b=t,
        district_a="BD3026",
        district_b="BD3026",
        sem_score=0.76,
    )
    dec = await pair_verifier.HybridLlmPairVerifier().verify(_FakeSession(), ctx)  # type: ignore[arg-type]
    assert dec == "different"
    assert recorded_calls[0]["max_tokens"] == 120
    assert recorded_calls[0]["timeout"] == 15.0
    assert recorded_calls[0]["max_retries"] == 1
    assert "record_in_nested=True" in nested_events


def test_compute_bcubed_and_eval_clustering_cli_offline(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """B-Cubed metric math is exact and `--eval-clustering` runs cleanly offline."""
    b3_perfect = compute_bcubed(
        ["a", "b", "c", "d"],
        gold_edges=[("a", "b")],
        pred_edges=[("a", "b")],
    )
    assert b3_perfect["precision"] == pytest.approx(1.0)
    assert b3_perfect["recall"] == pytest.approx(1.0)
    assert b3_perfect["f1"] == pytest.approx(1.0)

    b3_overmerge = compute_bcubed(
        ["a", "b", "c"],
        gold_edges=[("a", "b")],
        pred_edges=[("a", "b"), ("b", "c")],
    )
    assert b3_overmerge["recall"] == pytest.approx(1.0)
    assert b3_overmerge["precision"] < 0.70

    pairs_path = tmp_path / "mini_pairs.jsonl"
    mini_pairs = [
        {
            "pair_id": "p1",
            "label": "SAME_EVENT",
            "is_cross_lingual": False,
            "is_snippet_vs_full": False,
            "dt_hours": 0.5,
            "a": {
                "article_id": "art-1",
                "outlet_id": "prothom-alo",
                "language": "bn",
                "title": "শাহজালালে ৪৭টি স্বর্ণের বার উদ্ধার",
                "body": "শাহজালালে ৪৭টি স্বর্ণের বার উদ্ধার করেছে কাস্টমস।",
                "published_time": "2026-12-05T10:00:00+06:00",
                "district_id": "BD3026",
                "upazila_id": None,
            },
            "b": {
                "article_id": "art-2",
                "outlet_id": "jugantor",
                "language": "bn",
                "title": "শাহজালালে ৪৭টি স্বর্ণের বার উদ্ধার",
                "body": "শাহজালালে ৪৭টি স্বর্ণের বার উদ্ধার করেছে কাস্টমস।",
                "published_time": "2026-12-05T10:30:00+06:00",
                "district_id": "BD3026",
                "upazila_id": None,
            },
        },
        {
            "pair_id": "p2",
            "label": "DIFFERENT",
            "is_cross_lingual": False,
            "is_snippet_vs_full": False,
            "dt_hours": 2.0,
            "a": {
                "article_id": "art-3",
                "outlet_id": "thedailystar",
                "language": "en",
                "title": "Heavy rainfall inundates Sylhet roads",
                "body": "Heavy rainfall flooded roads across Sylhet city.",
                "published_time": "2026-12-05T09:00:00+06:00",
                "district_id": "BD6091",
                "upazila_id": None,
            },
            "b": {
                "article_id": "art-4",
                "outlet_id": "tbs",
                "language": "en",
                "title": "Central bank maintains benchmark policy rate",
                "body": "Bangladesh Bank kept the benchmark policy rate unchanged.",
                "published_time": "2026-12-05T11:00:00+06:00",
                "district_id": None,
                "upazila_id": None,
            },
        },
    ]
    pairs_path.write_text(
        "\n".join(json.dumps(r, ensure_ascii=False) for r in mini_pairs) + "\n",
        encoding="utf-8",
    )

    rc = eval_main(["--eval-clustering", str(pairs_path)])
    assert rc == 0
    out = capsys.readouterr().out
    assert "SAME_EVENT overall" in out
    assert "FOLLOWUP threading" in out
    assert "backward_links=0/" in out
    assert "B-Cubed components" in out


# ---------------------------------------------------------------------------
# 8. Worker end-to-end: in-place edit revision & post-tick cluster consolidation
# ---------------------------------------------------------------------------


class _FixedVectorEmbedder:
    """Deterministic embedder returning a single chosen unit vector for every input."""

    def __init__(self, vector: list[float]) -> None:
        self._vec = vector

    def encode(self, texts: list[str]) -> list[list[float]]:
        return [list(self._vec) for _ in texts]


@pytest.mark.asyncio
async def test_worker_inplace_edit_reembeds_and_appends_cluster_revision(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """In-place edited article (cluster_id set, update_count>0) updates cluster + revision."""
    monkeypatch.setattr("app.pipeline.summarizer.settings.LLM_API_KEY", "")

    async def _no_poll(*args: object, **kwargs: object) -> list[UUID]:
        return []

    async def _no_prune(*args: object, **kwargs: object) -> dict[str, int]:
        return {}

    monkeypatch.setattr("app.worker.poll_due_outlets", _no_poll)
    monkeypatch.setattr("app.worker.prune_stale_storage", _no_prune)

    t1 = datetime(2026, 12, 5, 10, 0, tzinfo=BST)
    tag = uuid4().hex[:8]
    v_old = _unit_vec(170)
    v_new = _unit_vec(170, secondary_idx=171, cos_with_primary=0.95)

    cluster = _make_cluster(
        published_time=t1,
        headline_en=f"Factory fire injures 2 in Gazipur {tag}",
        headline_bn=f"গাজীপুরে কারখানায় আগুন, আহত ২ {tag}",
        summary_bn="গাজীপুরে একটি কারখানায় অগ্নিকাণ্ডে দুইজন আহত হয়েছেন [প্রথম আলো]।",
        district_id="BD3033",
        centroid_embedding=v_old,
        title_centroid_embedding=v_old,
        cluster_languages=["bn"],
    )
    art = _make_article(
        outlet_id="prothom-alo",
        url=f"https://www.prothomalo.com/bangladesh/inplace-edit-worker-{tag}",
        title=f"গাজীপুরে কারখানায় আগুন, নিহত বেড়ে ৫ {tag}",
        body=(
            "গাজীপুরের টঙ্গীতে কারখানায় অগ্নিকাণ্ডের ঘটনায় মৃতের সংখ্যা বেড়ে পাঁচজনে দাঁড়িয়েছে। "
            "ফায়ার সার্ভিসের ছয়টি ইউনিট আগুন নিয়ন্ত্রণে এনেছে এবং তদন্ত কমিটি গঠন করা হয়েছে।"
        ),
        language="bn",
        published_time=t1,
        cluster_id=cluster.id,
        update_count=1,
    )
    # Mark pending so worker re-processes the in-place edited article without creating a new cluster
    art.pipeline_status = "ingested"
    art.content_updated_at = t1 + timedelta(hours=1)

    try:
        async with AsyncSessionLocal() as session:
            session.add(cluster)
            await session.flush()
            session.add(art)
            await session.flush()
            # Seed initial revision 1
            session.add(
                ClusterRevision(
                    cluster_id=cluster.id,
                    revision_no=1,
                    headline_en=cluster.headline_en,
                    headline_bn=cluster.headline_bn,
                    summary_en=cluster.summary_en,
                    summary_bn=cluster.summary_bn,
                    what_changed_en="Initial report.",
                    what_changed_bn="প্রাথমিক প্রতিবেদন।",
                    corroboration_index=cluster.corroboration_index,
                    coverage_breakdown=cluster.coverage_breakdown,
                    fact_attributions=[],
                    trigger_article_ids=[art.id],
                )
            )
            await session.commit()

        stats = await run_pipeline_once(
            embedder=_FixedVectorEmbedder(v_new),
            ner=NullLocationNer(),
        )
        assert stats["failed"] == 0

        async with AsyncSessionLocal() as session:
            db_art = await session.get(NewsArticle, art.id)
            db_cl = await session.get(NewsCluster, cluster.id)
            assert db_art is not None and db_cl is not None
            assert db_art.pipeline_status == "completed"
            assert db_art.cluster_id == cluster.id
            assert db_art.update_count == 1
            assert db_art.dense_embedding is not None
            assert db_art.title_embedding is not None

            revs = (
                await session.execute(
                    select(ClusterRevision)
                    .where(ClusterRevision.cluster_id == cluster.id)
                    .order_by(ClusterRevision.revision_no.asc())
                )
            ).scalars().all()
            assert len(revs) == 2
            assert db_cl.current_revision_no == 2
    finally:
        await _cleanup_db(article_ids=[art.id], cluster_ids=[cluster.id])
        await engine.dispose()


@pytest.mark.asyncio
async def test_consolidate_recent_clusters_merges_splits_emits_order_and_redirects(
    client: httpx.AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """consolidate_recent_clusters merges splits, emits removed before upserted, and redirects."""
    monkeypatch.setattr("app.pipeline.summarizer.settings.LLM_API_KEY", "")

    t_older = datetime(2026, 12, 6, 9, 0, tzinfo=BST)
    t_newer = datetime(2026, 12, 6, 10, 0, tzinfo=BST)
    t_child = datetime(2026, 12, 6, 14, 0, tzinfo=BST)
    tag = uuid4().hex[:8]

    v_shared = _unit_vec(180)
    v_close = _unit_vec(180, secondary_idx=181, cos_with_primary=0.92)
    v_child = _unit_vec(182)

    older = _make_cluster(
        published_time=t_older,
        headline_en=f"47 gold bars seized at Dhaka airport {tag}",
        headline_bn=f"শাহজালালে ৪৭টি স্বর্ণের বার উদ্ধার {tag}",
        summary_bn="হযরত শাহজালাল আন্তর্জাতিক বিমানবন্দরে ৪৭টি স্বর্ণের বার জব্দ করা হয়েছে।",
        district_id="BD3026",
        centroid_embedding=v_shared,
        title_centroid_embedding=v_shared,
        cluster_languages=["bn"],
    )
    newer = _make_cluster(
        published_time=t_newer,
        headline_en=f"Customs seize 47 gold bars worth Tk 10.5cr at Dhaka airport {tag}",
        headline_bn=f"শাহজালাল বিমানবন্দরে সাড়ে ১০ কোটি টাকার ৪৭টি স্বর্ণের বার জব্দ {tag}",
        summary_en="Customs intelligence seized 47 gold bars weighing 5.49 kg at Dhaka airport.",
        district_id="BD3026",
        centroid_embedding=v_close,
        title_centroid_embedding=v_close,
        cluster_languages=["en"],
    )
    child = _make_cluster(
        published_time=t_child,
        headline_en=f"Case filed over 47 gold bars seizure at airport {tag}",
        headline_bn=f"বিমানবন্দরে ৪৭টি স্বর্ণের বার উদ্ধারের ঘটনায় মামলা {tag}",
        district_id="BD3026",
        centroid_embedding=v_child,
        title_centroid_embedding=v_child,
        cluster_languages=["bn"],
    )
    child.parent_cluster_id = newer.id

    art_older = _make_article(
        outlet_id="prothom-alo",
        url=f"https://www.prothomalo.com/bangladesh/cons-older-{tag}",
        title=f"শাহজালালে ৪৭টি স্বর্ণের বার উদ্ধার {tag}",
        body="ঢাকার হযরত শাহজালাল আন্তর্জাতিক বিমানবন্দরে ৪৭টি স্বর্ণের বার জব্দ করেছে কাস্টমস।",
        language="bn",
        published_time=t_older,
        cluster_id=older.id,
        dense_embedding=v_shared,
        title_embedding=v_shared,
    )
    art_newer = _make_article(
        outlet_id="tbs",
        url=f"https://www.tbsnews.net/bangladesh/cons-newer-{tag}",
        title=f"47 gold bars weighing 5.49kg seized at Dhaka airport {tag}",
        body="Customs intelligence officers seized 47 gold bars weighing 5.49 kg at Dhaka airport.",
        language="en",
        published_time=t_newer,
        cluster_id=newer.id,
        dense_embedding=v_close,
        title_embedding=v_close,
    )

    try:
        async with AsyncSessionLocal() as session:
            session.add_all([older, newer])
            await session.flush()
            session.add_all([child, art_older, art_newer])
            await session.commit()

            gazetteer = await GeoGazetteer.from_db(session)
            merged_count = await consolidate_recent_clusters(
                session,
                gazetteer=gazetteer,
                verifier=RuleBasedPairVerifier(),
                reference_time=t_child,
                anchor_cluster_ids={older.id, newer.id},
            )
            await session.commit()
            assert merged_count == 1

            # 1. Absorbed cluster deleted; articles & child reparented to survivor
            assert await session.get(NewsCluster, newer.id) is None
            db_older = await session.get(NewsCluster, older.id)
            db_art_newer = await session.get(NewsArticle, art_newer.id)
            db_child = await session.get(NewsCluster, child.id)
            assert db_older is not None
            assert db_art_newer is not None and db_art_newer.cluster_id == older.id
            assert db_child is not None and db_child.parent_cluster_id == older.id
            assert set(db_older.cluster_languages) == {"bn", "en"}

            # 2. Outbox emitted cluster_removed(newer) STRICTLY BEFORE cluster_upserted(older)
            outbox_rows = (
                await session.execute(
                    select(RealtimeOutbox)
                    .where(
                        RealtimeOutbox.payload["id"].astext.in_(
                            [str(older.id), str(newer.id)]
                        )
                    )
                    .order_by(RealtimeOutbox.seq.asc())
                )
            ).scalars().all()
            removed_rows = [
                r
                for r in outbox_rows
                if r.event_type == "cluster_removed" and r.payload["id"] == str(newer.id)
            ]
            upserted_rows = [
                r
                for r in outbox_rows
                if r.event_type == "cluster_upserted" and r.payload["id"] == str(older.id)
            ]
            assert removed_rows and upserted_rows
            assert removed_rows[0].seq < upserted_rows[-1].seq

        # 3. HTTP endpoints transparently resolve absorbed newer.id -> survivor older.id!
        trace_resp = await client.get(f"/api/v1/news/clusters/{newer.id}/trace")
        assert trace_resp.status_code == 200
        assert trace_resp.json()["cluster"]["id"] == str(older.id)

        pin_resp = await client.get(f"/api/v1/pins/news/{newer.id}")
        assert pin_resp.status_code == 200
        assert pin_resp.json()["id"] == str(older.id)
    finally:
        await _cleanup_db(
            article_ids=[art_older.id, art_newer.id],
            cluster_ids=[older.id, newer.id, child.id],
        )
        await engine.dispose()


@pytest.mark.asyncio
async def test_eight_outlet_cluster_wire_duplicate_join_no_revision_loop(
    seeded_db: None,
) -> None:
    """8-outlet cluster + wire-dup join: no diff, no rev, updated_at unchanged."""
    _ = seeded_db
    now = datetime(2026, 12, 10, 10, 0, tzinfo=UTC)
    tag = uuid4().hex[:8]
    created_article_ids: list[UUID] = []
    created_cluster_ids: list[UUID] = []

    try:
        async with AsyncSessionLocal() as session:
            outlets = (
                (
                    await session.execute(
                        select(Outlet)
                        .where(Outlet.is_active.is_(True))
                        .order_by(Outlet.id)
                        .limit(8)
                    )
                )
                .scalars()
                .all()
            )
            assert len(outlets) >= 8

            cluster = _make_cluster(
                published_time=now,
                headline_en=f"Port congestion update {tag}",
                headline_bn=f"বন্দর জট পরিস্থিতি {tag}",
                summary_en="",
                summary_bn="",
                district_id="BD2015",
            )
            cluster.current_revision_no = 0
            session.add(cluster)
            await session.flush()
            created_cluster_ids.append(cluster.id)

            originals: list[NewsArticle] = []
            for idx, outlet in enumerate(outlets[:8]):
                art = _make_article(
                    outlet_id=outlet.id,
                    url=f"https://example.org/8outlet-{tag}-{idx}",
                    title=f"Port traffic slows at jetty {idx} {tag}",
                    body=f"Containers waited outside jetty {idx} in Chattogram port.",
                    language="en",
                    published_time=now + timedelta(minutes=idx),
                    cluster_id=cluster.id,
                )
                originals.append(art)
                created_article_ids.append(art.id)
            session.add_all(originals)
            await session.flush()

            rev1_created = await apply_cluster_summary_and_emit(
                session,
                cluster,
                trigger_article_ids=[art.id for art in originals],
                allow_llm=False,
            )
            await session.commit()
            assert rev1_created is True
            assert cluster.current_revision_no == 1
            prev_updated_at = cluster.updated_at

            # Join a wire duplicate from the first outlet
            wire_dup = _make_article(
                outlet_id=outlets[0].id,
                url=f"https://example.org/8outlet-{tag}-wire",
                title=f"Port traffic slows at jetty 0 {tag}",
                body="Containers waited outside jetty 0 in Chattogram port.",
                language="en",
                published_time=now + timedelta(minutes=20),
                cluster_id=cluster.id,
            )
            wire_dup.is_wire_duplicate = True
            created_article_ids.append(wire_dup.id)
            session.add(wire_dup)
            await session.flush()

            revs_before = (
                await session.execute(
                    select(ClusterRevision).where(ClusterRevision.cluster_id == cluster.id)
                )
            ).scalars().all()
            pairs_with_wire = [
                *((art, outlets[idx]) for idx, art in enumerate(originals)),
                (wire_dup, outlets[0]),
            ]
            assert (
                has_material_fact_diff(
                    cluster,
                    pairs_with_wire,
                    dict(cluster.coverage_breakdown),
                    trigger_article_ids=[wire_dup.id],
                    existing_revs=revs_before,
                )
                is False
            )

            rev2_created = await apply_cluster_summary_and_emit(
                session,
                cluster,
                trigger_article_ids=[wire_dup.id],
                allow_llm=False,
            )
            await session.commit()
            assert rev2_created is False
            assert cluster.current_revision_no == 1
            assert cluster.updated_at == prev_updated_at

            revs_after = (
                await session.execute(
                    select(ClusterRevision).where(ClusterRevision.cluster_id == cluster.id)
                )
            ).scalars().all()
            assert len(revs_after) == 1
    finally:
        await _cleanup_db(
            article_ids=created_article_ids,
            cluster_ids=created_cluster_ids,
        )
        await engine.dispose()


async def test_reaction_mismatch_across_unrelated_districts_blocks_followup(
    seeded_db: None,
) -> None:
    """Cross-district protest does not hijack parent_cluster_id unless Dhaka/National linked."""
    _ = seeded_db
    now = datetime.now(UTC)
    created_cluster_ids: list[UUID] = []
    inc_vec = _unit_vec(140)
    protest_vec = _unit_vec(140, secondary_idx=141, cos_with_primary=0.90)

    try:
        async with AsyncSessionLocal() as session:
            incident = _make_cluster(
                published_time=now - timedelta(hours=4),
                headline_en="Factory fire kills 5 workers in Chattogram",
                headline_bn="চট্টগ্রামে কারখানায় অগ্নিকাণ্ডে ৫ শ্রমিক নিহত",
                summary_en="Five workers died after a fire broke out in a Chattogram factory.",
                summary_bn="চট্টগ্রামে কারখানায় আগুনে ৫ শ্রমিক নিহত হয়েছেন।",
                district_id="BD2015",
                centroid_embedding=inc_vec,
                title_centroid_embedding=inc_vec,
                cluster_languages=["en", "bn"],
                category="civic",
            )
            session.add(incident)
            await session.commit()
            created_cluster_ids.append(incident.id)

            # Unrelated district (Rajshahi BD5081) protest -> geo_ok=False and not Dhaka/National
            res_rajshahi = await find_matching_cluster_detailed(
                session,
                protest_vec,
                now,
                "BD5081",
                None,
                ["BD5081"],
                title_embedding=protest_vec,
                article_title="Students hold protest rally in Rajshahi",
                article_body="Demonstrators blocked roads in Rajshahi demanding justice.",
                article_language="en",
                verifier=RuleBasedPairVerifier(),
            )
            assert res_rajshahi.cluster is None
            assert res_rajshahi.decision == "different"
            assert res_rajshahi.verified_parent_id is None

            # Dhaka (BD3026) protest sharing entity/number anchor -> allowed as follow-up
            res_dhaka = await find_matching_cluster_detailed(
                session,
                protest_vec,
                now,
                "BD3026",
                None,
                ["BD3026"],
                title_embedding=protest_vec,
                article_title="Students stage protest in Dhaka over Chattogram factory fire",
                article_body="Protesters in Dhaka demanded compensation for Chattogram victims.",
                article_language="en",
                verifier=RuleBasedPairVerifier(),
            )
            assert res_dhaka.cluster is None
            assert res_dhaka.decision == "followup"
            assert res_dhaka.verified_parent_id == incident.id
    finally:
        await _cleanup_db(cluster_ids=created_cluster_ids)
        await engine.dispose()


async def test_mark_article_filtered_reparents_causal_child_on_middle_delete(
    seeded_db: None,
) -> None:
    """Deleting emptied middle cluster B in A -> B -> C reparents causal child C -> A."""
    from app.pipeline.classifier import ClassificationResult
    from app.worker import _mark_article_filtered

    _ = seeded_db
    now = datetime.now(UTC)
    created_article_ids: list[UUID] = []
    created_cluster_ids: list[UUID] = []

    try:
        async with AsyncSessionLocal() as session:
            outlet = (
                await session.execute(
                    select(Outlet).where(Outlet.is_active.is_(True)).limit(1)
                )
            ).scalar_one()

            cl_a = _make_cluster(
                published_time=now - timedelta(days=2),
                headline_en="Root incident A",
                headline_bn="মূল ঘটনা এ",
                district_id="BD3026",
            )
            cl_b = _make_cluster(
                published_time=now - timedelta(days=1),
                headline_en="Middle cluster B",
                headline_bn="মধ্যবর্তী ক্লাস্টার বি",
                district_id="BD3026",
            )
            cl_b.parent_cluster_id = cl_a.id
            cl_c = _make_cluster(
                published_time=now,
                headline_en="Causal child C",
                headline_bn="পরবর্তী ক্লাস্টার সি",
                district_id="BD3026",
            )
            cl_c.parent_cluster_id = cl_b.id
            cl_non_causal = _make_cluster(
                published_time=now - timedelta(days=3),
                headline_en="Non-causal older child D",
                headline_bn="অকারণ ক্লাস্টার ডি",
                district_id="BD3026",
            )
            cl_non_causal.parent_cluster_id = cl_b.id

            session.add_all([cl_a, cl_b, cl_c, cl_non_causal])
            await session.flush()
            created_cluster_ids.extend([cl_a.id, cl_b.id, cl_c.id, cl_non_causal.id])

            art_b = _make_article(
                outlet_id=outlet.id,
                url=f"https://example.org/filter-mid-{uuid4()}",
                title="Middle filtered article",
                body="Some sports article text.",
                language="en",
                published_time=now - timedelta(days=1),
                cluster_id=cl_b.id,
            )
            session.add(art_b)
            await session.flush()
            created_article_ids.append(art_b.id)

            await _mark_article_filtered(
                session,
                art_b,
                ClassificationResult(
                    content_type="opinion",
                    category="politics",
                    subcategory="politics",
                    is_travel_alert=False,
                    confidence=0.95,
                    source="rule",
                ),
            )
            await session.commit()

            b_after = await session.get(NewsCluster, cl_b.id)
            c_after = await session.get(NewsCluster, cl_c.id)
            d_after = await session.get(NewsCluster, cl_non_causal.id)
            assert b_after is None
            assert c_after is not None and c_after.parent_cluster_id == cl_a.id
            assert d_after is not None and d_after.parent_cluster_id is None
    finally:
        await _cleanup_db(
            article_ids=created_article_ids,
            cluster_ids=created_cluster_ids,
        )
        await engine.dispose()
