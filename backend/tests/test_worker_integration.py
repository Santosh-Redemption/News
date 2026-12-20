"""Phase B worker integration tests: B5 consensus, embedding skip, locality, LLM verification."""

from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import delete, select

from app.db.models import NewsArticle, NewsCluster, RealtimeOutbox
from app.db.session import AsyncSessionLocal, engine
from app.pipeline.geocoder import GeoGazetteer, NullLocationNer
from app.pipeline.ingest import compute_minhash_bytes
from app.pipeline.normalize import normalize_bangla
from app.pipeline.summarizer import SummarySynthesisResult
from app.worker import (
    _process_single_article,
    apply_llm_low_confidence_verification,
    run_pipeline_once,
)

BST = ZoneInfo("Asia/Dhaka")


class _CountingFakeEmbedder:
    """Deterministic unit-norm 1024-dim embedder tracking every encode() call."""

    def __init__(self, *, vector_index: int = 0) -> None:
        self.vector_index = vector_index
        self.calls: list[list[str]] = []

    def encode(self, texts: list[str]) -> list[list[float]]:
        self.calls.append(list(texts))
        vec = [0.0] * 1024
        vec[self.vector_index] = 1.0
        return [list(vec) for _ in texts]


def _make_article(
    *,
    outlet_id: str,
    url: str,
    title: str,
    body: str,
    language: str,
    published_time: datetime,
    body_quality: str = "full",
    rss_categories: list[str] | None = None,
) -> NewsArticle:
    title_norm = normalize_bangla(title)
    body_norm = normalize_bangla(body)
    return NewsArticle(
        id=uuid4(),
        outlet_id=outlet_id,
        url=url,
        title=title,
        title_norm=title_norm,
        body=body,
        body_norm=body_norm,
        body_quality=body_quality,
        rss_categories=rss_categories or [],
        language=language,
        published_time=published_time,
        minhash_sig=compute_minhash_bytes(title_norm, body_norm),
        pipeline_status="ingested",
    )


async def _cleanup_articles_and_clusters(
    article_ids: list[UUID], cluster_ids: list[UUID]
) -> None:
    async with AsyncSessionLocal() as session:
        discovered_clusters = set(cluster_ids)
        if article_ids:
            c_rows = (
                await session.execute(
                    select(NewsArticle.cluster_id).where(
                        NewsArticle.id.in_(article_ids),
                        NewsArticle.cluster_id.is_not(None),
                    )
                )
            ).scalars().all()
            discovered_clusters.update(c_rows)
        all_cluster_ids = list(discovered_clusters)
        if all_cluster_ids:
            str_ids = [str(cid) for cid in all_cluster_ids]
            await session.execute(
                delete(RealtimeOutbox).where(RealtimeOutbox.payload["id"].astext.in_(str_ids))
            )
        if article_ids:
            await session.execute(delete(NewsArticle).where(NewsArticle.id.in_(article_ids)))
        if all_cluster_ids:
            await session.execute(delete(NewsCluster).where(NewsCluster.id.in_(all_cluster_ids)))
        await session.commit()


def test_llm_low_confidence_verification_reparses_phrases_only_when_low_conf() -> None:
    """§5: LLM phrases re-parsed deterministically on low conf; high conf ignores LLM."""
    gazetteer = GeoGazetteer.from_json()
    pub = datetime(2026, 11, 26, 14, 0, tzinfo=BST)

    # 1. Low-confidence cluster adopts re-parsed event_time, re-geocoded location, and category.
    low_cluster = NewsCluster(
        id=uuid4(),
        district_id=None,
        upazila_id=None,
        locality_name_en=None,
        locality_name_bn=None,
        location_precision="National",
        resolved_landmark=None,
        geom=None,
        category="other",
        subcategory=None,
        content_type="news",
        is_travel_alert=False,
        event_time=pub,
        event_time_confidence="fallback",
        event_time_evidence=None,
        published_time=pub,
        headline_en="Incident",
        headline_bn="ঘটনা",
        summary_en="",
        summary_bn="",
        corroboration_index=Decimal("50.00"),
        coverage_breakdown={},
        fact_attributions=[],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    llm_synth = SummarySynthesisResult(
        headline_en="Bridge accident",
        headline_bn="সেতুতে দুর্ঘটনা",
        summary_en="Accident [Prothom Alo].",
        summary_bn="দুর্ঘটনা [প্রথম আলো]।",
        what_changed_en="Updated.",
        what_changed_bn="হালনাগাদ।",
        fact_attributions=[],
        used_llm=True,
        suggested_category="transport",
        suggested_subcategory="highway",
        event_time_phrase="সকাল সাড়ে ৮টার দিকে",
        location_phrase="টাঙ্গাইলের কালিহাতী উপজেলায়",
    )

    apply_llm_low_confidence_verification(
        low_cluster,
        llm_synth,
        gazetteer=gazetteer,
        cls_confidence=0.25,
        ambiguous_upazilas=[],
        language="bn",
    )
    assert low_cluster.event_time.hour == 8
    assert low_cluster.event_time.minute == 30
    assert low_cluster.event_time_confidence == "high"
    assert low_cluster.event_time_evidence is not None
    assert low_cluster.location_precision == "Upazila"
    assert low_cluster.district_id == "BD3093"
    assert low_cluster.upazila_id == "BD30930047"
    assert low_cluster.geom is not None
    assert low_cluster.category == "transport"
    assert low_cluster.subcategory == "highway"

    # 2. High-confidence cluster ignores LLM suggestions completely.
    high_time = datetime(2026, 11, 26, 10, 0, tzinfo=BST)
    high_cluster = NewsCluster(
        id=uuid4(),
        district_id="BD6091",
        upazila_id=None,
        locality_name_en=None,
        locality_name_bn=None,
        location_precision="District-wide",
        resolved_landmark=None,
        geom="SRID=4326;POINT(91.8687 24.8949)",
        category="weather_disaster",
        subcategory=None,
        content_type="news",
        is_travel_alert=False,
        event_time=high_time,
        event_time_confidence="high",
        event_time_evidence="সকাল ১০টায়",
        published_time=pub,
        headline_en="Flood",
        headline_bn="বন্যা",
        summary_en="",
        summary_bn="",
        corroboration_index=Decimal("80.00"),
        coverage_breakdown={},
        fact_attributions=[],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    apply_llm_low_confidence_verification(
        high_cluster,
        llm_synth,
        gazetteer=gazetteer,
        cls_confidence=0.85,
        ambiguous_upazilas=[],
        language="bn",
    )
    assert high_cluster.event_time == high_time
    assert high_cluster.district_id == "BD6091"
    assert high_cluster.category == "weather_disaster"

    # 3. Unparseable / invented LLM phrases never produce fake timestamps or P-codes.
    bogus_cluster = NewsCluster(
        id=uuid4(),
        district_id=None,
        upazila_id=None,
        location_precision="National",
        resolved_landmark=None,
        geom=None,
        category="other",
        content_type="news",
        is_travel_alert=False,
        event_time=pub,
        event_time_confidence="fallback",
        event_time_evidence=None,
        published_time=pub,
        headline_en="Report",
        headline_bn="প্রতিবেদন",
        summary_en="",
        summary_bn="",
        corroboration_index=Decimal("50.00"),
        coverage_breakdown={},
        fact_attributions=[],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    bogus_synth = SummarySynthesisResult(
        headline_en="Report",
        headline_bn="প্রতিবেদন",
        summary_en="Text [Prothom Alo].",
        summary_bn="তথ্য [প্রথম আলো]।",
        what_changed_en="Init.",
        what_changed_bn="প্রাথমিক।",
        fact_attributions=[],
        used_llm=True,
        suggested_category="invalid_cat",
        event_time_phrase="sometime soon maybe",
        location_phrase="Atlantis Imaginary Zone 999",
    )
    apply_llm_low_confidence_verification(
        bogus_cluster,
        bogus_synth,
        gazetteer=gazetteer,
        cls_confidence=0.1,
        ambiguous_upazilas=[],
        language="en",
    )
    assert bogus_cluster.event_time == pub
    assert bogus_cluster.event_time_confidence == "fallback"
    assert bogus_cluster.location_precision == "National"
    assert bogus_cluster.district_id is None
    assert bogus_cluster.category == "other"


def test_llm_verification_settles_ambiguous_upazila_by_name_over_conflicting_district() -> None:
    """Regression: ambiguous_upazilas holds place names (e.g. 'Kaliganj'), not P-codes."""
    gazetteer = GeoGazetteer.from_json()
    pub = datetime(2026, 11, 26, 14, 0, tzinfo=BST)
    cluster = NewsCluster(
        id=uuid4(),
        district_id="BD3026",
        upazila_id=None,
        locality_name_en=None,
        locality_name_bn=None,
        location_precision="District-wide",
        resolved_landmark=None,
        geom="SRID=4326;POINT(90.4125 23.8103)",
        category="crime",
        content_type="news",
        is_travel_alert=False,
        event_time=pub,
        event_time_confidence="high",
        event_time_evidence="2:00 PM",
        published_time=pub,
        headline_en="Incident in Kaliganj",
        headline_bn="কালীগঞ্জে ঘটনা",
        summary_en="",
        summary_bn="",
        corroboration_index=Decimal("60.00"),
        coverage_breakdown={},
        fact_attributions=[],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    llm_synth = SummarySynthesisResult(
        headline_en="Incident in Kaliganj, Gazipur",
        headline_bn="গাজীপুরের কালীগঞ্জে ঘটনা",
        summary_en="Summary [Prothom Alo].",
        summary_bn="সারসংক্ষেপ [প্রথম আলো]।",
        what_changed_en="Updated.",
        what_changed_bn="হালনাগাদ।",
        fact_attributions=[],
        used_llm=True,
        location_phrase="Kaliganj, Gazipur",
    )
    apply_llm_low_confidence_verification(
        cluster,
        llm_synth,
        gazetteer=gazetteer,
        cls_confidence=0.9,
        ambiguous_upazilas=["Kaliganj"],
        language="en",
    )
    assert cluster.location_precision == "Upazila"
    assert cluster.district_id == "BD3033"
    assert cluster.upazila_id == "BD30330034"


@pytest.mark.asyncio
async def test_pending_duplicates_do_not_shadow_completed_original_in_lsh(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Regression: pending A (10:00) & B (10:01) both match completed C (10:05) and skip encode."""
    monkeypatch.setattr("app.pipeline.summarizer.settings.LLM_API_KEY", "")

    async def _no_poll(*args: object, **kwargs: object) -> list[UUID]:
        return []

    async def _no_prune(*args: object, **kwargs: object) -> dict[str, int]:
        return {}

    monkeypatch.setattr("app.worker.poll_due_outlets", _no_poll)
    monkeypatch.setattr("app.worker.prune_stale_storage", _no_prune)

    tag = uuid4().hex[:8]
    now_bst = datetime.now(BST).replace(second=0, microsecond=0) - timedelta(hours=1)
    t_a = now_bst
    t_b = now_bst + timedelta(minutes=1)
    t_c = now_bst + timedelta(minutes=5)
    shared_title = f"চট্টগ্রামে বন্দরে কনটেইনার জট কমেছে {tag}"
    shared_body = (
        "চট্টগ্রাম বন্দরে নতুন স্ক্যানার চালু হওয়ায় পণ্য খালাস দ্রুত হয়েছে এবং "
        "আমদানি-রপ্তানি কার্যক্রমে গতি ফিরেছে বলে ব্যবসায়ীরা জানিয়েছেন।"
    )

    art_c = _make_article(
        outlet_id="prothom-alo",
        url=f"https://www.prothomalo.com/business/test-lsh-c-{tag}",
        title=shared_title,
        body=shared_body,
        language="bn",
        published_time=t_c,
    )
    art_a = _make_article(
        outlet_id="jugantor",
        url=f"https://www.jugantor.com/economy/test-lsh-a-{tag}",
        title=shared_title,
        body=shared_body,
        language="bn",
        published_time=t_a,
    )
    art_b = _make_article(
        outlet_id="tbs",
        url=f"https://www.tbsnews.net/economy/test-lsh-b-{tag}",
        title=shared_title,
        body=shared_body,
        language="bn",
        published_time=t_b,
    )

    article_ids = [art_c.id, art_a.id, art_b.id]
    cluster_ids: list[UUID] = []
    seed_embedder = _CountingFakeEmbedder(vector_index=31)
    run_embedder = _CountingFakeEmbedder(vector_index=31)

    try:
        # First complete C (10:05) so it is already completed in DB
        async with AsyncSessionLocal() as session:
            gazetteer = await GeoGazetteer.from_db(session)
            session.add(art_c)
            await session.flush()
            await _process_single_article(
                session,
                art_c,
                gazetteer,
                seed_embedder,
                ner=NullLocationNer(),
            )
            await session.commit()
            assert art_c.cluster_id is not None
            cluster_ids.append(art_c.cluster_id)

        # Now insert pending A (10:00) and B (10:01) and run worker pass
        async with AsyncSessionLocal() as session:
            session.add_all([art_a, art_b])
            await session.commit()

        stats = await run_pipeline_once(embedder=run_embedder, ner=NullLocationNer())
        assert stats["failed"] == 0
        # Neither A nor B should be encoded: both must match completed C!
        assert run_embedder.calls == []

        async with AsyncSessionLocal() as session:
            db_a = await session.get(NewsArticle, art_a.id)
            db_b = await session.get(NewsArticle, art_b.id)
            assert db_a is not None and db_b is not None
            assert db_a.is_wire_duplicate is True
            assert db_a.duplicate_of_article_id == art_c.id
            assert db_a.cluster_id == art_c.cluster_id
            assert db_b.is_wire_duplicate is True
            assert db_b.duplicate_of_article_id == art_c.id
            assert db_b.cluster_id == art_c.cluster_id
    finally:
        await _cleanup_articles_and_clusters(article_ids, cluster_ids)
        await engine.dispose()


@pytest.mark.asyncio
async def test_worker_skips_embedding_for_opinion_and_wire_duplicates_and_persists_locality(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """run_pipeline_once skips bge-m3 encoding for opinion & wire dups; persists thana locality."""
    monkeypatch.setattr("app.pipeline.summarizer.settings.LLM_API_KEY", "")

    async def _no_poll(*args: object, **kwargs: object) -> list[UUID]:
        return []

    async def _no_prune(*args: object, **kwargs: object) -> dict[str, int]:
        return {}

    monkeypatch.setattr("app.worker.poll_due_outlets", _no_poll)
    monkeypatch.setattr("app.worker.prune_stale_storage", _no_prune)

    t1 = datetime(2026, 11, 20, 10, 0, tzinfo=BST)
    t2 = datetime(2026, 11, 20, 10, 5, tzinfo=BST)
    t3 = datetime(2026, 11, 20, 10, 10, tzinfo=BST)
    tag = uuid4().hex[:8]

    # 1. Original factual news in Mirpur, Dhaka (should be encoded + persist Mirpur locality)
    orig_body = (
        "ঢাকার মিরপুর এলাকায় আজ সকাল ৯টার দিকে সড়কে বাস দুর্ঘটনায় যানজট তৈরি হয়েছে। "
        "পুলিশ ঘটনাস্থলে পৌঁছে পরিস্থিতি নিয়ন্ত্রণে এনেছে এবং যান চলাচল স্বাভাবিক করছে।"
    )
    art_orig = _make_article(
        outlet_id="prothom-alo",
        url=f"https://www.prothomalo.com/bangladesh/capital/test-orig-{tag}",
        title=f"মিরপুরে সড়কে বাস দুর্ঘটনা {tag}",
        body=orig_body,
        language="bn",
        published_time=t1,
    )
    # 2. Wire duplicate of art_orig (identical text -> MinHashLSH catches it -> skip encoding!)
    art_wire = _make_article(
        outlet_id="jugantor",
        url=f"https://www.jugantor.com/national/test-wire-{tag}",
        title=f"মিরপুরে সড়কে বাস দুর্ঘটনা {tag}",
        body=orig_body,
        language="bn",
        published_time=t2,
    )
    # 3. Opinion piece (content_type='opinion' -> skip encoding, standalone National cluster!)
    art_opinion = _make_article(
        outlet_id="tbs",
        url=f"https://www.tbsnews.net/thoughts/opinion/test-op-{tag}",
        title=f"Opinion: Rethinking urban drainage in Dhaka {tag}",
        body="The writer is an urban planner discussing long-term civic priorities.",
        language="en",
        published_time=t3,
        rss_categories=["Opinion"],
    )
    # 4. Snippet-only news where body == title -> dual-vector reuses a SINGLE encode!
    t4 = datetime(2026, 11, 20, 10, 15, tzinfo=BST)
    snip_title = f"সিলেটে বৃষ্টির কারণে নিচু এলাকায় জলাবদ্ধতা {tag}"
    art_snippet = _make_article(
        outlet_id="samakal",
        url=f"https://news.google.com/rss/articles/test-snip-{tag}",
        title=snip_title,
        body=snip_title,
        language="bn",
        published_time=t4,
        body_quality="snippet",
    )

    article_ids = [art_orig.id, art_wire.id, art_opinion.id, art_snippet.id]
    cluster_ids: list[UUID] = []
    embedder = _CountingFakeEmbedder(vector_index=7)

    try:
        async with AsyncSessionLocal() as session:
            session.add_all([art_orig, art_wire, art_opinion, art_snippet])
            await session.commit()

        stats = await run_pipeline_once(embedder=embedder, ner=NullLocationNer())
        assert stats["processed"] >= 3
        assert stats["filtered"] >= 1
        assert stats["failed"] == 0

        # Full-body original news encodes [title_clean, title+body] (2 encodes);
        # snippet-only news where body == title reuses 1 encode; wire dup & opinion do 0 encodes!
        encoded_texts = [t for batch in embedder.calls for t in batch]
        assert len(encoded_texts) == 3
        assert sum(1 for t in encoded_texts if art_orig.title_norm in t) == 2
        assert sum(1 for t in encoded_texts if art_snippet.title_norm in t) == 1
        assert all(art_opinion.title_norm not in t for t in encoded_texts)

        async with AsyncSessionLocal() as session:
            db_orig = await session.get(NewsArticle, art_orig.id)
            db_wire = await session.get(NewsArticle, art_wire.id)
            db_op = await session.get(NewsArticle, art_opinion.id)
            db_snip = await session.get(NewsArticle, art_snippet.id)
            assert (
                db_orig is not None
                and db_wire is not None
                and db_op is not None
                and db_snip is not None
            )

            # Original news persisted thana locality + evidence + dual embeddings
            assert db_orig.is_wire_duplicate is False
            assert db_orig.dense_embedding is not None
            assert db_orig.title_embedding is not None
            assert db_orig.extracted_locality_en == "Mirpur"
            assert db_orig.extracted_locality_bn == "মিরপুর"
            assert db_orig.extracted_event_time_evidence is not None
            assert db_orig.cluster_id is not None
            cluster_ids.append(db_orig.cluster_id)

            # Snippet-only news reused its single encode for both embeddings
            assert db_snip.is_wire_duplicate is False
            assert db_snip.dense_embedding is not None
            assert db_snip.title_embedding is not None
            assert db_snip.cluster_id is not None
            cluster_ids.append(db_snip.cluster_id)

            news_cluster = await session.get(NewsCluster, db_orig.cluster_id)
            assert news_cluster is not None
            assert news_cluster.content_type == "news"
            assert news_cluster.locality_name_en == "Mirpur"
            assert news_cluster.locality_name_bn == "মিরপুর"
            assert news_cluster.event_time_evidence is not None
            assert news_cluster.last_article_time == t1

            # Wire duplicate attached to original cluster with NO embedding
            assert db_wire.is_wire_duplicate is True
            assert db_wire.duplicate_of_article_id == art_orig.id
            assert db_wire.dense_embedding is None
            assert db_wire.cluster_id == db_orig.cluster_id

            # Opinion filtered as lightweight tombstone with NO cluster, embedding, or outbox event
            assert db_op.content_type == "opinion"
            assert db_op.pipeline_status == "filtered"
            assert db_op.body == ""
            assert db_op.dense_embedding is None
            assert db_op.cluster_id is None
    finally:
        await _cleanup_articles_and_clusters(article_ids, cluster_ids)
        await engine.dispose()


@pytest.mark.asyncio
async def test_b5_cluster_consensus_recomputes_time_category_locality_and_emits_date_shift(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B5: joining article upgrades event_time (emitting cluster_removed), category, & locality."""
    monkeypatch.setattr("app.pipeline.summarizer.settings.LLM_API_KEY", "")

    t_first = datetime(2026, 11, 21, 12, 0, tzinfo=BST)
    t_second = datetime(2026, 11, 22, 10, 30, tzinfo=BST)
    tag = uuid4().hex[:8]

    # Article 1: snippet-only, fallback time (Nov 21), District-wide Dhaka, weak category ('other')
    art1 = _make_article(
        outlet_id="jugantor",
        url=f"https://www.jugantor.com/news/test-b5-a1-{tag}",
        title=f"ঢাকায় পরিস্থিতি পর্যবেক্ষণ {tag}",
        body="ঢাকা জেলায় স্থানীয়রা জড়ো হয়ে বিষয়টি দেখছেন।",
        language="bn",
        published_time=t_first,
        body_quality="snippet",
    )
    # Article 2: full article from Tier-1 outlet joining same cluster, explicit Nov 22 9:00 AM,
    # explicit transport URL section, and Mirpur thana locality!
    art2 = _make_article(
        outlet_id="prothom-alo",
        url=f"https://www.prothomalo.com/bangladesh/district/test-b5-a2-{tag}",
        title=f"মিরপুরে মহাসড়কে বাস দুর্ঘটনায় তীব্র যানজট {tag}",
        body="ঢাকার মিরপুর এলাকায় আজ সকাল ৯টায় বাস দুর্ঘটনার ফলে দীর্ঘ যানজট সৃষ্টি হয়।",
        language="bn",
        published_time=t_second,
        body_quality="full",
        rss_categories=["Transport"],
    )

    article_ids = [art1.id, art2.id]
    cluster_ids: list[UUID] = []
    embedder = _CountingFakeEmbedder(vector_index=19)
    vec = embedder.encode(["shared"])[0]

    try:
        async with AsyncSessionLocal() as session:
            gazetteer = await GeoGazetteer.from_db(session)
            session.add_all([art1, art2])
            await session.flush()

            await _process_single_article(
                session,
                art1,
                gazetteer,
                embedder,
                precomputed_vec=vec,
                ner=NullLocationNer(),
            )
            await session.commit()

            assert art1.cluster_id is not None
            cid = art1.cluster_id
            cluster_ids.append(cid)

            cl_before = await session.get(NewsCluster, cid)
            assert cl_before is not None
            assert cl_before.event_time_confidence == "fallback"
            assert cl_before.event_time.astimezone(BST).strftime("%Y-%m-%d") == "2026-11-21"
            assert cl_before.location_precision == "District-wide"
            assert cl_before.locality_name_en is None

            await _process_single_article(
                session,
                art2,
                gazetteer,
                embedder,
                precomputed_vec=vec,
                ner=NullLocationNer(),
            )
            await session.commit()

            assert art2.cluster_id == cid
            cl_after = await session.get(NewsCluster, cid)
            assert cl_after is not None
            # B5 consensus updated time, confidence, evidence, last_article_time, cat & locality
            assert cl_after.event_time_confidence == "high"
            assert cl_after.event_time.astimezone(BST).strftime("%Y-%m-%d") == "2026-11-22"
            assert cl_after.event_time.astimezone(BST).hour == 9
            assert cl_after.event_time_evidence is not None
            assert cl_after.last_article_time == t_second
            assert cl_after.category == "transport"
            assert cl_after.location_precision == "Upazila"
            assert cl_after.locality_name_en == "Mirpur"
            assert cl_after.locality_name_bn == "মিরপুর"

            # Contract v2.1 §2.5: BST date change emits cluster_removed for 2026-11-21 first
            outbox_rows = (
                await session.execute(
                    select(RealtimeOutbox)
                    .where(RealtimeOutbox.payload["id"].astext == str(cid))
                    .order_by(RealtimeOutbox.seq.asc())
                )
            ).scalars().all()
            events = [row.event_type for row in outbox_rows]
            assert events == ["cluster_upserted", "cluster_removed", "cluster_upserted"]
            assert outbox_rows[1].payload["date"] == "2026-11-21"
    finally:
        await _cleanup_articles_and_clusters(article_ids, cluster_ids)
        await engine.dispose()


@pytest.mark.asyncio
async def test_on_synthesis_district_change_emits_cluster_removed_and_respects_national_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """on_synthesis enforces geo/category/time invariants and evicts old district pins."""
    from types import SimpleNamespace

    from app.pipeline import summarizer as summarizer_mod

    gazetteer = GeoGazetteer.from_json()
    pub_day1 = datetime(2026, 11, 25, 10, 0, tzinfo=BST)
    pub_day3 = datetime(2026, 11, 27, 12, 0, tzinfo=BST)

    emitted_events: list[dict[str, object]] = []

    async def _fake_insert_outbox_event(
        _session: object,
        *,
        event_type: str,
        district_id: str | None,
        affected_dates: list[str],
        payload: dict[str, object],
    ) -> None:
        emitted_events.append(
            {
                "event_type": event_type,
                "district_id": district_id,
                "affected_dates": list(affected_dates),
                "payload": dict(payload),
            }
        )

    class _FakeSession:
        def add(self, _obj: object) -> None:
            return None

        async def flush(self) -> None:
            return None

    monkeypatch.setattr(summarizer_mod, "insert_outbox_event", _fake_insert_outbox_event)

    # 1. Moving district_id BD3026 -> BD3033 emits cluster_removed for BD3026 before upsert
    #    and updates mentioned_district_ids.
    moved_cluster = NewsCluster(
        id=uuid4(),
        district_id="BD3026",
        upazila_id=None,
        locality_name_en=None,
        locality_name_bn=None,
        location_precision="District-wide",
        resolved_landmark=None,
        geom="SRID=4326;POINT(90.4125 23.8103)",
        category="crime",
        content_type="news",
        is_travel_alert=False,
        event_time=pub_day1,
        event_time_confidence="high",
        event_time_evidence="10:00 AM",
        published_time=pub_day1,
        headline_en="Incident in Kaliganj",
        headline_bn="কালীগঞ্জে ঘটনা",
        summary_en="",
        summary_bn="",
        corroboration_index=Decimal("60.00"),
        coverage_breakdown={},
        fact_attributions=[],
        mentioned_district_ids=["BD3026"],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    art_stub = SimpleNamespace(
        id=uuid4(),
        outlet_id="prothom-alo",
        url="https://example.com/kaliganj",
        title="Incident in Kaliganj",
        body="Incident reported in Kaliganj, Gazipur.",
        language="en",
        published_time=pub_day1,
        is_wire_duplicate=False,
        update_count=0,
        body_quality="full",
        rss_categories=[],
    )
    outlet_stub = SimpleNamespace(
        id="prothom-alo",
        name_en="Prothom Alo",
        name_bn="প্রথম আলো",
        scope="national",
    )
    move_synth = SummarySynthesisResult(
        headline_en="Incident in Kaliganj, Gazipur",
        headline_bn="গাজীপুরের কালীগঞ্জে ঘটনা",
        summary_en="Summary [Prothom Alo].",
        summary_bn="সারসংক্ষেপ [প্রথম আলো]।",
        what_changed_en="Updated.",
        what_changed_bn="হালনাগাদ।",
        fact_attributions=[],
        used_llm=True,
        location_phrase="Kaliganj, Gazipur",
    )

    await summarizer_mod.apply_cluster_summary_and_emit(
        _FakeSession(),  # type: ignore[arg-type]
        moved_cluster,
        trigger_article_ids=[art_stub.id],
        previous_event_time=pub_day1,
        previous_location_precision="District-wide",
        previous_district_id="BD3026",
        force_revision=True,
        precomputed_synthesis=move_synth,
        preloaded_articles=[(art_stub, outlet_stub)],
        preloaded_revisions=[],
        on_synthesis=lambda s: apply_llm_low_confidence_verification(
            moved_cluster,
            s,
            gazetteer=gazetteer,
            cls_confidence=0.9,
            ambiguous_upazilas=["Kaliganj"],
            language="en",
        ),
    )

    assert moved_cluster.district_id == "BD3033"
    assert moved_cluster.upazila_id == "BD30330034"
    assert moved_cluster.location_precision == "Upazila"
    assert "BD3033" in moved_cluster.mentioned_district_ids
    assert [ev["event_type"] for ev in emitted_events] == [
        "cluster_removed",
        "cluster_upserted",
    ]
    assert emitted_events[0]["district_id"] == "BD3026"
    assert emitted_events[0]["payload"]["id"] == str(moved_cluster.id)  # type: ignore[index]
    assert emitted_events[1]["district_id"] == "BD3033"

    # 2a. >=3-district generalized National cluster must NOT re-localize.
    nat_multi_cluster = NewsCluster(
        id=uuid4(),
        district_id=None,
        upazila_id=None,
        location_precision="National",
        resolved_landmark=None,
        geom=None,
        category="politics",
        content_type="news",
        is_travel_alert=False,
        event_time=pub_day1,
        event_time_confidence="fallback",
        published_time=pub_day1,
        headline_en="Nationwide strike",
        headline_bn="দেশব্যাপী হরতাল",
        summary_en="",
        summary_bn="",
        corroboration_index=Decimal("70.00"),
        coverage_breakdown={},
        fact_attributions=[],
        mentioned_district_ids=["BD3026", "BD2015", "BD6091"],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    reloc_synth = SummarySynthesisResult(
        headline_en="Strike update",
        headline_bn="হরতাল হালনাগাদ",
        summary_en="Text [Prothom Alo].",
        summary_bn="তথ্য [প্রথম আলো]।",
        what_changed_en="Updated.",
        what_changed_bn="হালনাগাদ।",
        fact_attributions=[],
        used_llm=True,
        location_phrase="টাঙ্গাইলের কালিহাতী উপজেলায়",
    )
    apply_llm_low_confidence_verification(
        nat_multi_cluster,
        reloc_synth,
        gazetteer=gazetteer,
        cls_confidence=0.9,
        ambiguous_upazilas=[],
        language="bn",
    )
    assert nat_multi_cluster.location_precision == "National"
    assert nat_multi_cluster.district_id is None

    # 2b. Foreign-subject cluster must NOT re-localize even with a BD location_phrase.
    foreign_cluster = NewsCluster(
        id=uuid4(),
        district_id=None,
        upazila_id=None,
        location_precision="National",
        resolved_landmark=None,
        geom=None,
        category="politics",
        content_type="news",
        is_travel_alert=False,
        event_time=pub_day1,
        event_time_confidence="fallback",
        published_time=pub_day1,
        headline_en="US-Iran talks resume in Geneva",
        headline_bn="জেনেভায় যুক্তরাষ্ট্র-ইরান আলোচনা",
        summary_en="",
        summary_bn="",
        corroboration_index=Decimal("70.00"),
        coverage_breakdown={},
        fact_attributions=[],
        mentioned_district_ids=[],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    foreign_synth = SummarySynthesisResult(
        headline_en="US-Iran talks resume in Geneva",
        headline_bn="জেনেভায় যুক্তরাষ্ট্র-ইরান আলোচনা",
        summary_en="Foreign ministry commented in Dhaka [Prothom Alo].",
        summary_bn="ঢাকায় পররাষ্ট্র মন্ত্রণালয়ের প্রতিক্রিয়া [প্রথম আলো]।",
        what_changed_en="Updated.",
        what_changed_bn="হালনাগাদ।",
        fact_attributions=[],
        used_llm=True,
        location_phrase="Dhaka",
    )
    apply_llm_low_confidence_verification(
        foreign_cluster,
        foreign_synth,
        gazetteer=gazetteer,
        cls_confidence=0.9,
        ambiguous_upazilas=[],
        language="en",
        is_foreign_subject=True,
    )
    assert foreign_cluster.location_precision == "National"
    assert foreign_cluster.district_id is None

    # Also verify headline-based foreign guard when caller omits is_foreign_subject.
    apply_llm_low_confidence_verification(
        foreign_cluster,
        foreign_synth,
        gazetteer=gazetteer,
        cls_confidence=0.9,
        ambiguous_upazilas=[],
        language="en",
    )
    assert foreign_cluster.location_precision == "National"
    assert foreign_cluster.district_id is None

    # 2c. Mixed domestic+foreign originals must NOT be blocked by one foreign article.
    art_dom = SimpleNamespace(
        id=uuid4(),
        outlet_id="prothom-alo",
        url="https://example.com/bangladesh/kalihati-bridge",
        title="Bridge repair completed in Kalihati",
        body="Repair completed on bridge in Kalihati, Tangail.",
        language="en",
        published_time=pub_day1,
        is_wire_duplicate=False,
        body_quality="full",
        rss_categories=["Bangladesh"],
    )
    art_for = SimpleNamespace(
        id=uuid4(),
        outlet_id="bdnews24",
        url="https://example.com/world/us-iran-talks",
        title="US-Iran talks resume in Geneva",
        body="Talks resumed in Geneva.",
        language="en",
        published_time=pub_day1,
        is_wire_duplicate=False,
        body_quality="full",
        rss_categories=["World"],
    )
    mixed_originals = [(art_dom, outlet_stub), (art_for, outlet_stub)]
    mixed_cluster = NewsCluster(
        id=uuid4(),
        district_id=None,
        upazila_id=None,
        location_precision="National",
        resolved_landmark=None,
        geom=None,
        category="transport",
        content_type="news",
        is_travel_alert=False,
        event_time=pub_day1,
        event_time_confidence="fallback",
        published_time=pub_day1,
        headline_en="Bridge repair update",
        headline_bn="সেতু সংস্কারের হালনাগাদ",
        summary_en="",
        summary_bn="",
        corroboration_index=Decimal("70.00"),
        coverage_breakdown={},
        fact_attributions=[],
        mentioned_district_ids=[],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    # Mirrors _verify_on_join / _verify_on_inplace_edit: single-article flag is suppressed
    # whenever originals is non-empty so all(...) evaluates cluster-level provenance.
    single_art_is_foreign = True
    apply_llm_low_confidence_verification(
        mixed_cluster,
        reloc_synth,
        gazetteer=gazetteer,
        cls_confidence=0.9,
        ambiguous_upazilas=[],
        language="bn",
        is_foreign_subject=bool(single_art_is_foreign and not mixed_originals),
        source_articles=mixed_originals,
    )
    assert mixed_cluster.location_precision == "Upazila"
    assert mixed_cluster.district_id == "BD3093"

    # All-foreign originals still block re-geocoding even with neutral cluster headline.
    all_foreign_cluster = NewsCluster(
        id=uuid4(),
        district_id=None,
        upazila_id=None,
        location_precision="National",
        resolved_landmark=None,
        geom=None,
        category="politics",
        content_type="news",
        is_travel_alert=False,
        event_time=pub_day1,
        event_time_confidence="fallback",
        published_time=pub_day1,
        headline_en="Diplomatic update",
        headline_bn="কূটনৈতিক হালনাগাদ",
        summary_en="",
        summary_bn="",
        corroboration_index=Decimal("70.00"),
        coverage_breakdown={},
        fact_attributions=[],
        mentioned_district_ids=[],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    apply_llm_low_confidence_verification(
        all_foreign_cluster,
        foreign_synth,
        gazetteer=gazetteer,
        cls_confidence=0.9,
        ambiguous_upazilas=[],
        language="en",
        is_foreign_subject=False,
        source_articles=[(art_for, outlet_stub)],
    )
    assert all_foreign_cluster.location_precision == "National"
    assert all_foreign_cluster.district_id is None

    # 3. Exact precision cluster must NOT downgrade via ambiguous_upazilas.
    exact_cluster = NewsCluster(
        id=uuid4(),
        district_id="BD3026",
        upazila_id="BD30260008",
        locality_name_en="Shahbagh",
        locality_name_bn="শাহবাগ",
        location_precision="Exact",
        resolved_landmark="Dhaka Medical College",
        geom="SRID=4326;POINT(90.3976 23.7258)",
        category="crime",
        content_type="news",
        is_travel_alert=False,
        event_time=pub_day1,
        event_time_confidence="high",
        published_time=pub_day1,
        headline_en="Incident at Dhaka Medical College",
        headline_bn="ঢাকা মেডিকেল কলেজে ঘটনা",
        summary_en="",
        summary_bn="",
        corroboration_index=Decimal("70.00"),
        coverage_breakdown={},
        fact_attributions=[],
        mentioned_district_ids=["BD3026"],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    apply_llm_low_confidence_verification(
        exact_cluster,
        move_synth,
        gazetteer=gazetteer,
        cls_confidence=0.9,
        ambiguous_upazilas=["Kaliganj"],
        language="en",
    )
    assert exact_cluster.location_precision == "Exact"
    assert exact_cluster.district_id == "BD3026"
    assert exact_cluster.resolved_landmark == "Dhaka Medical College"

    # 4. "health" LLM category override must NOT overwrite existing category.
    health_cluster = NewsCluster(
        id=uuid4(),
        district_id="BD3026",
        upazila_id=None,
        location_precision="District-wide",
        resolved_landmark=None,
        geom="SRID=4326;POINT(90.4125 23.8103)",
        category="civic",
        subcategory=None,
        content_type="news",
        is_travel_alert=False,
        event_time=pub_day1,
        event_time_confidence="high",
        published_time=pub_day1,
        headline_en="Hospital protest in Dhaka",
        headline_bn="ঢাকায় হাসপাতালে বিক্ষোভ",
        summary_en="",
        summary_bn="",
        corroboration_index=Decimal("55.00"),
        coverage_breakdown={},
        fact_attributions=[],
        mentioned_district_ids=["BD3026"],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    health_synth = SummarySynthesisResult(
        headline_en="Hospital protest in Dhaka",
        headline_bn="ঢাকায় হাসপাতালে বিক্ষোভ",
        summary_en="Text [Prothom Alo].",
        summary_bn="তথ্য [প্রথম আলো]।",
        what_changed_en="Init.",
        what_changed_bn="প্রাথমিক।",
        fact_attributions=[],
        used_llm=True,
        suggested_category="health",
        suggested_subcategory="dengue",
    )
    apply_llm_low_confidence_verification(
        health_cluster,
        health_synth,
        gazetteer=gazetteer,
        cls_confidence=0.2,
        ambiguous_upazilas=[],
        language="en",
    )
    assert health_cluster.category == "civic"

    # 5. Category change refreshes is_travel_alert.
    travel_cluster = NewsCluster(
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
        event_time=pub_day1,
        event_time_confidence="high",
        published_time=pub_day1,
        headline_en="Update on Dhaka road",
        headline_bn="ঢাকার সড়কের খবর",
        summary_en="",
        summary_bn="",
        corroboration_index=Decimal("55.00"),
        coverage_breakdown={},
        fact_attributions=[],
        mentioned_district_ids=["BD3026"],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    travel_synth = SummarySynthesisResult(
        headline_en="Highway blockade halts Dhaka-Chattogram traffic",
        headline_bn="ঢাকা-চট্টগ্রাম মহাসড়ক অবরোধে যান চলাচল বন্ধ",
        summary_en="Commuters stranded after blockade [Prothom Alo].",
        summary_bn="অবরোধে যাত্রীরা আটকা পড়েছেন [প্রথম আলো]।",
        what_changed_en="Updated.",
        what_changed_bn="হালনাগাদ।",
        fact_attributions=[],
        used_llm=True,
        suggested_category="transport",
        suggested_subcategory="highway",
    )
    apply_llm_low_confidence_verification(
        travel_cluster,
        travel_synth,
        gazetteer=gazetteer,
        cls_confidence=0.2,
        ambiguous_upazilas=[],
        language="en",
    )
    assert travel_cluster.category == "transport"
    assert travel_cluster.is_travel_alert is True

    # 6. Citing article's published_time & body_quality snippet cap used for relative time phrase.
    art_old = SimpleNamespace(
        id=uuid4(),
        outlet_id="prothom-alo",
        url="https://example.com/old",
        title="Initial incident report",
        body="Initial report without time.",
        language="bn",
        published_time=pub_day1,
        is_wire_duplicate=False,
        body_quality="full",
        rss_categories=[],
    )
    art_citing = SimpleNamespace(
        id=uuid4(),
        outlet_id="bdnews24",
        url="https://example.com/citing",
        title="Follow-up report",
        body="গতকাল রাত ৯টার দিকে এই ঘটনা ঘটে।",
        language="bn",
        published_time=pub_day3,
        is_wire_duplicate=False,
        body_quality="snippet",
        rss_categories=[],
    )
    time_cluster = NewsCluster(
        id=uuid4(),
        district_id="BD3026",
        upazila_id=None,
        location_precision="District-wide",
        resolved_landmark=None,
        geom="SRID=4326;POINT(90.4125 23.8103)",
        category="crime",
        content_type="news",
        is_travel_alert=False,
        event_time=pub_day1,
        event_time_confidence="fallback",
        event_time_evidence=None,
        published_time=pub_day1,
        headline_en="Incident",
        headline_bn="ঘটনা",
        summary_en="",
        summary_bn="",
        corroboration_index=Decimal("60.00"),
        coverage_breakdown={},
        fact_attributions=[],
        mentioned_district_ids=["BD3026"],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    time_synth = SummarySynthesisResult(
        headline_en="Incident",
        headline_bn="ঘটনা",
        summary_en="Occurred last night [bdnews24].",
        summary_bn="গতকাল রাত ৯টার দিকে ঘটে [বিডিনিউজ২৪]।",
        what_changed_en="Updated.",
        what_changed_bn="হালনাগাদ।",
        fact_attributions=[
            {
                "claim_en": "Occurred last night at 9 pm.",
                "claim_bn": "গতকাল রাত ৯টার দিকে ঘটে।",
                "outlet_ids": ["bdnews24"],
                "evidence": [
                    {
                        "article_id": str(art_citing.id),
                        "outlet_id": "bdnews24",
                        "verbatim_quote": "গতকাল রাত ৯টার দিকে এই ঘটনা ঘটে।",
                        "published_time": pub_day3.isoformat(),
                    }
                ],
            }
        ],
        used_llm=True,
        event_time_phrase="গতকাল রাত ৯টার দিকে",
    )
    apply_llm_low_confidence_verification(
        time_cluster,
        time_synth,
        gazetteer=gazetteer,
        cls_confidence=0.9,
        ambiguous_upazilas=[],
        language="bn",
        source_articles=[(art_old, outlet_stub), (art_citing, outlet_stub)],
    )
    assert time_cluster.event_time.astimezone(BST).day == 26
    assert time_cluster.event_time.astimezone(BST).hour == 21
    assert time_cluster.event_time_confidence == "medium"
