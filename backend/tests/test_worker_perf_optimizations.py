from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import numpy as np
import pytest
from geoalchemy2.shape import from_shape
from shapely.geometry import Point
from sqlalchemy import delete, func, select

from app import worker
from app.db import repositories as repo
from app.db.models import (
    Alert,
    AlertSource,
    ClusterRevision,
    DevelopingEvent,
    District,
    NewsArticle,
    NewsCluster,
    NewsClusterVector,
    Outlet,
    RealtimeOutbox,
)
from app.db.session import AsyncSessionLocal
from app.pipeline.alerts import AdapterFetchResult, RawAlertItem
from app.pipeline.alerts import poller as alert_poller
from app.pipeline.classifier import ClassificationResult
from app.pipeline.dedup_cluster import (
    ClusterVectorIndex,
    find_matching_cluster_detailed,
    find_parent_cluster,
    vector_index_cache_path,
)
from app.pipeline.developing_events import (
    _aggregate_cluster_source_stats,
    _component_can_possibly_promote,
    classify_event_cluster_eligibility,
    sync_developing_events,
)
from app.pipeline.geocoder import DistrictEntry, GeoGazetteer, NullLocationNer
from app.pipeline.ingest import compute_minhash_bytes
from app.pipeline.summarizer import (
    SummarySynthesisResult,
    _build_outbox_payload,
    _extract_coords_from_geom_wkt,
)


def _unit_vec(
    dim: int,
    idx: int,
    *,
    second_idx: int | None = None,
    second_weight: float = 0.0,
) -> list[float]:
    arr = np.zeros(dim, dtype=np.float32)
    arr[idx] = 1.0
    if second_idx is not None and second_weight != 0.0:
        arr[second_idx] = float(second_weight)
    norm = float(np.linalg.norm(arr))
    return (arr / norm).tolist()


def _make_outlet(name: str = "Test Outlet") -> Outlet:
    slug = f"{name.lower().replace(' ', '-')}-{uuid4().hex[:8]}"
    return Outlet(
        id=f"test-outlet-{uuid4().hex[:8]}",
        name_en=name,
        name_bn="পরীক্ষা আউটলেট",
        domain=f"{slug}.example.com",
        feed_url=f"https://{slug}.example.com/rss.xml",
        feed_type="rss",
        language="en",
        scope="national",
    )


def _make_cluster(
    *,
    now: datetime,
    embedding: list[float],
    title_embedding: list[float] | None = None,
    headline_en: str = "Test headline",
    summary_en: str = "Test summary",
    category: str = "crime",
    subcategory: str | None = None,
    corroboration_index: Decimal = Decimal("50.00"),
    location_precision: str = "National",
    is_travel_alert: bool = False,
    district_id: str | None = None,
) -> NewsCluster:
    return NewsCluster(
        id=uuid4(),
        district_id=district_id,
        location_precision=location_precision,
        category=category,
        subcategory=subcategory,
        content_type="news",
        is_travel_alert=is_travel_alert,
        event_time=now,
        event_time_confidence="high",
        published_time=now,
        last_article_time=now,
        headline_en=headline_en,
        headline_bn="পরীক্ষা শিরোনাম",
        summary_en=summary_en,
        summary_bn="পরীক্ষা সারাংশ",
        corroboration_index=corroboration_index,
        coverage_breakdown={},
        fact_attributions=[],
        centroid_embedding=embedding,
        title_centroid_embedding=title_embedding,
    )


def _make_article(
    *,
    outlet_id: str,
    cluster_id: UUID,
    embedding: list[float],
    now: datetime,
    title: str = "Article title",
) -> NewsArticle:
    body = "Article body text for testing."
    return NewsArticle(
        id=uuid4(),
        outlet_id=outlet_id,
        cluster_id=cluster_id,
        title=title,
        title_norm=title.lower(),
        body=body,
        body_norm=body.lower(),
        url=f"https://example.com/{uuid4().hex}",
        language="en",
        published_time=now,
        minhash_sig=b"\x00" * 16,
        extracted_district_ids=[],
        dense_embedding=embedding,
        title_embedding=embedding,
        pipeline_status="completed",
    )


def test_cluster_vector_index_operations_and_filters() -> None:
    now = datetime(2026, 5, 1, 12, 0, tzinfo=UTC)
    emb_a = _unit_vec(8, 0)
    emb_a_title = _unit_vec(8, 1)
    emb_b = _unit_vec(8, 0, second_idx=2, second_weight=0.25)
    emb_c = _unit_vec(8, 4)

    c_a = SimpleNamespace(
        id=uuid4(),
        centroid_embedding=emb_a,
        title_centroid_embedding=emb_a_title,
        published_time=now - timedelta(hours=2),
        last_article_time=now - timedelta(hours=1),
        created_at=now - timedelta(hours=2),
        content_type="news",
        is_seeded_mock=False,
    )
    c_b = SimpleNamespace(
        id=uuid4(),
        centroid_embedding=emb_b,
        title_centroid_embedding=None,
        published_time=now - timedelta(hours=3),
        last_article_time=now - timedelta(hours=2),
        created_at=now - timedelta(hours=3),
        content_type="news",
        is_seeded_mock=False,
    )
    c_c = SimpleNamespace(
        id=uuid4(),
        centroid_embedding=emb_c,
        title_centroid_embedding=None,
        published_time=now - timedelta(hours=1),
        last_article_time=now - timedelta(hours=1),
        created_at=now - timedelta(hours=1),
        content_type="news",
        is_seeded_mock=False,
    )

    idx = ClusterVectorIndex()
    idx.upsert(c_a)
    idx.upsert(c_b)
    idx.upsert(c_c)

    matches = idx.search_matching_candidates(
        emb_a,
        emb_a_title,
        now - timedelta(hours=6),
        now + timedelta(hours=1),
        max_dist=0.5,
        limit=10,
    )
    match_ids = [entry.id for entry, _, _ in matches]
    assert match_ids[0] == c_a.id
    assert c_b.id in match_ids
    assert c_c.id not in match_ids
    # Missing title_centroid_embedding on cluster entry masks title_dist to 1.0 (SQL coalesce)
    # and reports cos_title == cos_body when matched via body.
    emb_ortho = _unit_vec(8, 5)
    matches_no_cluster_title = idx.search_matching_candidates(
        emb_ortho,
        emb_b,  # matches c_b's body vector, but c_b has title_centroid_embedding=None
        now - timedelta(hours=6),
        now + timedelta(hours=1),
        max_dist=0.5,
        limit=10,
    )
    assert c_b.id not in [entry.id for entry, _, _ in matches_no_cluster_title]

    matches_with_query_title = idx.search_matching_candidates(
        emb_b,
        emb_a_title,
        now - timedelta(hours=6),
        now + timedelta(hours=1),
        max_dist=0.5,
        limit=10,
    )
    b_scores = next(
        (cb, ct) for entry, cb, ct in matches_with_query_title if entry.id == c_b.id
    )
    assert b_scores[0] == pytest.approx(b_scores[1], abs=1e-6)

    # Query title_embedding=None falls back to body vector for all entries.
    matches_no_title = idx.search_matching_candidates(
        emb_a,
        None,
        now - timedelta(hours=6),
        now + timedelta(hours=1),
        max_dist=0.5,
        limit=10,
    )
    entry_a_dists = next((bd, td) for entry, bd, td in matches_no_title if entry.id == c_a.id)
    assert entry_a_dists[0] == pytest.approx(entry_a_dists[1], abs=1e-6)

    # NaN / Inf vectors and non-news / seeded-mock entries are safely handled/filtered.
    c_nan = SimpleNamespace(
        id=uuid4(),
        centroid_embedding=[float("nan")] + [0.0] * 7,
        title_centroid_embedding=None,
        published_time=now - timedelta(hours=1),
        last_article_time=now - timedelta(hours=1),
        created_at=now - timedelta(hours=1),
        content_type="news",
        is_seeded_mock=False,
    )
    c_mock = SimpleNamespace(
        id=uuid4(),
        centroid_embedding=emb_a,
        title_centroid_embedding=None,
        published_time=now - timedelta(hours=1),
        last_article_time=now - timedelta(hours=1),
        created_at=now - timedelta(hours=1),
        content_type="news",
        is_seeded_mock=True,
    )
    c_opinion = SimpleNamespace(
        id=uuid4(),
        centroid_embedding=emb_a,
        title_centroid_embedding=None,
        published_time=now - timedelta(hours=1),
        last_article_time=now - timedelta(hours=1),
        created_at=now - timedelta(hours=1),
        content_type="opinion",
        is_seeded_mock=False,
    )
    idx.upsert(c_nan)
    idx.upsert(c_mock)
    idx.upsert(c_opinion)
    assert idx.get_entry(c_mock.id) is None
    assert idx.get_entry(c_opinion.id) is None
    assert idx.search_matching_candidates(
        [float("nan")] + [0.0] * 7,
        None,
        now - timedelta(hours=6),
        now + timedelta(hours=1),
        max_dist=0.5,
        limit=10,
    ) == []
    # Valid c_a still matches without being poisoned by c_nan.
    valid_after_nan = idx.search_matching_candidates(
        emb_a,
        emb_a_title,
        now - timedelta(hours=6),
        now + timedelta(hours=1),
        max_dist=0.5,
        limit=10,
    )
    assert any(entry.id == c_a.id for entry, _, _ in valid_after_nan)

    # Parent search respects exclude_cluster_id.
    parents = idx.search_parent_candidates(
        emb_a,
        emb_a_title,
        now - timedelta(hours=48),
        now,
        exclude_cluster_id=c_a.id,
        max_dist=0.5,
        limit=10,
    )
    parent_ids = [entry.id for entry, _, _ in parents]
    assert c_a.id not in parent_ids
    assert c_b.id in parent_ids

    # Consolidation candidate prefilter finds nearby b and excludes orthogonal c.
    cand_ids = idx.find_consolidation_candidate_ids(
        {c_a.id},
        min_ts=now - timedelta(hours=48),
        max_ts=now + timedelta(hours=1),
        lookback_hours=48,
        min_cos=0.65,
    )
    assert cand_ids == {c_a.id, c_b.id}

    # Remove evicts entry cleanly.
    idx.remove(c_b.id)
    assert idx.get_entry(c_b.id) is None
    assert (
        idx.find_consolidation_candidate_ids(
            {c_a.id},
            min_ts=now - timedelta(hours=48),
            max_ts=now + timedelta(hours=1),
            lookback_hours=48,
            min_cos=0.65,
        )
        == set()
    )


@pytest.mark.asyncio
async def test_cluster_vector_index_db_parity(seeded_db: None) -> None:
    now = datetime.now(UTC)
    emb_target = _unit_vec(1024, 3)
    emb_title = _unit_vec(1024, 5)
    emb_parent = _unit_vec(1024, 3, second_idx=7, second_weight=0.35)
    emb_parent_title = _unit_vec(1024, 5, second_idx=9, second_weight=0.35)

    emb_no_title_body = _unit_vec(1024, 15)
    emb_ortho_body = _unit_vec(1024, 16)
    emb_ortho_title = _unit_vec(1024, 17)

    c_match = _make_cluster(
        now=now - timedelta(hours=1),
        embedding=emb_target,
        title_embedding=emb_title,
        headline_en="Exact match cluster",
    )
    c_parent = _make_cluster(
        now=now - timedelta(hours=20),
        embedding=emb_parent,
        title_embedding=emb_parent_title,
        headline_en="Earlier parent cluster",
    )
    c_no_title = _make_cluster(
        now=now - timedelta(hours=2),
        embedding=emb_no_title_body,
        title_embedding=None,
        headline_en="Cluster without title centroid",
    )

    async with AsyncSessionLocal() as session:
        session.add_all([c_match, c_parent, c_no_title])
        await session.flush()
        session.add_all(
            [
                NewsClusterVector(
                    cluster_id=cl.id,
                    centroid_embedding=cl.centroid_embedding,
                    title_centroid_embedding=cl.title_centroid_embedding,
                )
                for cl in (c_match, c_parent, c_no_title)
            ]
        )
        await session.flush()

        idx = await ClusterVectorIndex.load_recent(session, cutoff=now - timedelta(days=3))

        sql_match = await find_matching_cluster_detailed(
            session,
            emb_target,
            now,
            None,
            None,
            [],
            title_embedding=emb_title,
        )
        idx_match = await find_matching_cluster_detailed(
            session,
            emb_target,
            now,
            None,
            None,
            [],
            title_embedding=emb_title,
            cluster_index=idx,
        )
        assert sql_match.cluster is not None
        assert idx_match.cluster is not None
        assert sql_match.cluster.id == idx_match.cluster.id == c_match.id

        # NULL title_centroid_embedding parity: query title matching cluster's body vector
        # must NOT match when query body is orthogonal (SQL coalesce(title_dist, 1.0)).
        sql_no_title_miss = await find_matching_cluster_detailed(
            session,
            emb_ortho_body,
            now,
            None,
            None,
            [],
            title_embedding=emb_no_title_body,
        )
        idx_no_title_miss = await find_matching_cluster_detailed(
            session,
            emb_ortho_body,
            now,
            None,
            None,
            [],
            title_embedding=emb_no_title_body,
            cluster_index=idx,
        )
        assert sql_no_title_miss.cluster is None
        assert idx_no_title_miss.cluster is None

        # When matched via body vector, cos_title falls back to cos_body in both paths.
        sql_no_title_hit = await find_matching_cluster_detailed(
            session,
            emb_no_title_body,
            now,
            None,
            None,
            [],
            title_embedding=emb_ortho_title,
        )
        idx_no_title_hit = await find_matching_cluster_detailed(
            session,
            emb_no_title_body,
            now,
            None,
            None,
            [],
            title_embedding=emb_ortho_title,
            cluster_index=idx,
        )
        assert sql_no_title_hit.cluster is not None and idx_no_title_hit.cluster is not None
        assert sql_no_title_hit.cluster.id == idx_no_title_hit.cluster.id == c_no_title.id
        assert idx_no_title_hit.cos_title == pytest.approx(idx_no_title_hit.cos_body, abs=1e-5)
        assert sql_no_title_hit.score == pytest.approx(idx_no_title_hit.score, abs=1e-5)

        sql_parent = await find_parent_cluster(
            session,
            emb_parent,
            now,
            None,
            title_embedding=emb_parent_title,
            exclude_cluster_id=c_match.id,
        )
        idx_parent = await find_parent_cluster(
            session,
            emb_parent,
            now,
            None,
            title_embedding=emb_parent_title,
            exclude_cluster_id=c_match.id,
            cluster_index=idx,
        )
        assert sql_parent == idx_parent == c_parent.id

        # Parent search parity with title_centroid_embedding=None.
        sql_parent_nt = await find_parent_cluster(
            session,
            emb_ortho_body,
            now,
            None,
            title_embedding=emb_no_title_body,
        )
        idx_parent_nt = await find_parent_cluster(
            session,
            emb_ortho_body,
            now,
            None,
            title_embedding=emb_no_title_body,
            cluster_index=idx,
        )
        assert sql_parent_nt is None and idx_parent_nt is None
        await session.rollback()


def test_component_can_possibly_promote_parity() -> None:
    now = datetime.now(UTC)
    cases = [
        ("crime", "Major clash and gunfire erupt in capital", 40.0, False),
        ("crime", "Major clash and curfew imposed after deadly arson", 75.0, True),
        ("weather_disaster", "Routine rain forecast", 69.0, False),
        (
            "weather_disaster",
            "Deadly cyclone leaves 12 killed and highway blocked in coast",
            78.0,
            True,
        ),
        ("politics", "Parliament holds budget session", 85.0, False),
    ]
    for category, headline, corr, expect_eligible in cases:
        cluster = _make_cluster(
            now=now,
            embedding=_unit_vec(8, 0),
            category=category,
            headline_en=headline,
            summary_en=headline,
            corroboration_index=Decimal(str(corr)),
        )
        eligible = classify_event_cluster_eligibility(
            [cluster],
            unique_original_sources_count=4,
        )
        can_promote = _component_can_possibly_promote([cluster])
        if expect_eligible:
            assert eligible is not None, (category, headline, corr)
        if eligible is not None:
            assert can_promote is True, (category, headline, corr)

    attached_cluster = _make_cluster(
        now=now,
        embedding=_unit_vec(8, 0),
        category="politics",
        corroboration_index=Decimal("10.00"),
    )
    attached_cluster.developing_event_id = uuid4()
    assert _component_can_possibly_promote([attached_cluster]) is False
    assert (
        classify_event_cluster_eligibility(
            [attached_cluster],
            unique_original_sources_count=4,
        )
        is None
    )

    assert (
        _component_can_possibly_promote(
            [
                _make_cluster(
                    now=now,
                    embedding=_unit_vec(8, 0),
                    category="politics",
                    headline_en="Parliament holds budget session",
                    summary_en="Parliament holds budget session",
                    corroboration_index=Decimal("85.00"),
                )
            ]
        )
        is False
    )
    assert (
        _component_can_possibly_promote(
            [
                _make_cluster(
                    now=now,
                    embedding=_unit_vec(8, 0),
                    category="weather_disaster",
                    headline_en="Deadly cyclone leaves 12 killed and highway blocked",
                    summary_en="Cyclone kills residents along coast",
                    corroboration_index=Decimal("69.00"),
                )
            ]
        )
        is False
    )
    assert (
        _component_can_possibly_promote(
            [
                _make_cluster(
                    now=now,
                    embedding=_unit_vec(8, 0),
                    category="weather_disaster",
                    headline_en="Deadly cyclone leaves 12 killed and highway blocked",
                    summary_en="Cyclone kills residents along coast",
                    corroboration_index=Decimal("78.00"),
                )
            ]
        )
        is True
    )
    assert (
        _component_can_possibly_promote(
            [
                _make_cluster(
                    now=now,
                    embedding=_unit_vec(8, 0),
                    category="politics",
                    corroboration_index=Decimal("10.00"),
                ),
                _make_cluster(
                    now=now,
                    embedding=_unit_vec(8, 1),
                    category="politics",
                    corroboration_index=Decimal("10.00"),
                ),
            ]
        )
        is True
    )


@pytest.mark.asyncio
async def test_sync_developing_events_skips_ineligible_singletons_and_promotes_eligible(
    seeded_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = datetime.now(UTC)
    outlets = [_make_outlet(f"Dev Outlet {i}") for i in range(4)]
    ineligible_singleton = _make_cluster(
        now=now - timedelta(minutes=30),
        embedding=_unit_vec(1024, 10),
        category="politics",
        corroboration_index=Decimal("40.00"),
        headline_en="Routine political briefing",
        summary_en="Leaders hold routine meeting in Dhaka",
    )
    eligible_singleton = _make_cluster(
        now=now - timedelta(minutes=20),
        embedding=_unit_vec(1024, 20),
        category="weather_disaster",
        corroboration_index=Decimal("78.00"),
        headline_en="Deadly cyclone leaves 12 killed in coastal Bangladesh",
        summary_en="Cyclone kills 12 and highway blocked along Chattogram coast",
    )
    articles = [
        _make_article(
            outlet_id=outlets[0].id,
            cluster_id=ineligible_singleton.id,
            embedding=_unit_vec(1024, 10),
            now=now - timedelta(minutes=30),
            title="Briefing report",
        ),
        *[
            _make_article(
                outlet_id=outlets[i].id,
                cluster_id=eligible_singleton.id,
                embedding=_unit_vec(1024, 20),
                now=now - timedelta(minutes=20 - i),
                title=f"Cyclone alert update {i}",
            )
            for i in range(4)
        ],
    ]

    max_outbox_seq = 0
    promoted_event_id: UUID | None = None
    try:
        async with AsyncSessionLocal() as session:
            max_outbox_seq = (
                await session.execute(select(func.coalesce(func.max(RealtimeOutbox.seq), 0)))
            ).scalar_one()
            session.add_all(outlets)
            await session.flush()
            session.add_all([ineligible_singleton, eligible_singleton])
            await session.flush()
            session.add_all(articles)
            await session.commit()

        async with AsyncSessionLocal() as session:
            query_sql_log: list[str] = []
            original_execute = session.execute

            async def _recording_execute(statement, *args, **kwargs):
                query_sql_log.append(str(statement))
                return await original_execute(statement, *args, **kwargs)

            monkeypatch.setattr(session, "execute", _recording_execute)
            dev_stats = await sync_developing_events(session, now_utc=now, allow_llm=False)
            assert dev_stats["promoted_events"] >= 1

            article_selects = [s for s in query_sql_log if "FROM news_articles" in s]
            assert len(article_selects) <= 2

            refreshed_inelig = await session.get(NewsCluster, ineligible_singleton.id)
            refreshed_elig = await session.get(NewsCluster, eligible_singleton.id)
            assert refreshed_inelig is not None and refreshed_inelig.developing_event_id is None
            assert refreshed_elig is not None and refreshed_elig.developing_event_id is not None
            promoted_event_id = refreshed_elig.developing_event_id
            await session.commit()
    finally:
        async with AsyncSessionLocal() as cleanup:
            if promoted_event_id is not None:
                await cleanup.execute(
                    delete(DevelopingEvent).where(DevelopingEvent.id == promoted_event_id)
                )
            await cleanup.execute(
                delete(NewsArticle).where(NewsArticle.id.in_([a.id for a in articles]))
            )
            await cleanup.execute(
                delete(NewsCluster).where(
                    NewsCluster.id.in_([ineligible_singleton.id, eligible_singleton.id])
                )
            )
            await cleanup.execute(delete(Outlet).where(Outlet.id.in_([o.id for o in outlets])))
            await cleanup.execute(delete(RealtimeOutbox).where(RealtimeOutbox.seq > max_outbox_seq))
            await cleanup.commit()


def test_developing_events_cross_cluster_source_stats_ordering() -> None:
    now = datetime(2026, 5, 1, 12, 0, tzinfo=UTC)
    shared_outlet = _make_outlet("Shared Outlet")
    other_outlet = _make_outlet("Other Outlet")
    c_early_evt = _make_cluster(
        now=now - timedelta(hours=3),
        embedding=_unit_vec(8, 0),
        headline_en="Early event cluster",
    )
    c_late_evt = _make_cluster(
        now=now - timedelta(hours=1),
        embedding=_unit_vec(8, 1),
        headline_en="Late event cluster",
    )
    later_art = _make_article(
        outlet_id=shared_outlet.id,
        cluster_id=c_early_evt.id,
        embedding=_unit_vec(8, 0),
        now=now - timedelta(minutes=10),
        title="Later shared report",
    )
    earlier_art = _make_article(
        outlet_id=shared_outlet.id,
        cluster_id=c_late_evt.id,
        embedding=_unit_vec(8, 1),
        now=now - timedelta(minutes=50),
        title="Earlier shared report",
    )
    middle_art = _make_article(
        outlet_id=other_outlet.id,
        cluster_id=c_early_evt.id,
        embedding=_unit_vec(8, 0),
        now=now - timedelta(minutes=30),
        title="Middle other report",
    )

    # Deliberately pass rows grouped by c_early_evt first (later_art before earlier_art).
    breakdown, _, dedup_sources = _aggregate_cluster_source_stats(
        [c_early_evt, c_late_evt],
        [(later_art, shared_outlet), (middle_art, other_outlet), (earlier_art, shared_outlet)],
    )
    assert breakdown["unique_original_count"] == 2
    assert [s["title"] for s in dedup_sources] == ["Earlier shared report", "Middle other report"]


@pytest.mark.asyncio
async def test_bulk_repositories_and_upsert_alert_existing(seeded_db: None) -> None:
    now = datetime.now(UTC)
    outlet = _make_outlet("Bulk Repo Outlet")
    c1 = _make_cluster(now=now, embedding=_unit_vec(1024, 1), headline_en="Cluster One")
    c2 = _make_cluster(now=now, embedding=_unit_vec(1024, 2), headline_en="Cluster Two")
    art1_early = _make_article(
        outlet_id=outlet.id,
        cluster_id=c1.id,
        embedding=_unit_vec(1024, 1),
        now=now - timedelta(minutes=10),
        title="A1 Early",
    )
    art1_late = _make_article(
        outlet_id=outlet.id,
        cluster_id=c1.id,
        embedding=_unit_vec(1024, 1),
        now=now,
        title="A1 Late",
    )
    art1_dup = _make_article(
        outlet_id=outlet.id,
        cluster_id=c1.id,
        embedding=_unit_vec(1024, 1),
        now=now - timedelta(minutes=5),
        title="A1 Wire Dup",
    )
    art1_dup.is_wire_duplicate = True
    art2 = _make_article(
        outlet_id=outlet.id, cluster_id=c2.id, embedding=_unit_vec(1024, 2), now=now, title="A2"
    )
    rev1 = ClusterRevision(
        id=uuid4(),
        cluster_id=c1.id,
        revision_no=1,
        trigger_article_ids=[art1_early.id],
        what_changed_en="Initial report",
        what_changed_bn="প্রাথমিক প্রতিবেদন",
        headline_en="Cluster One",
        headline_bn="ক্লাস্টার এক",
        summary_en="Initial",
        summary_bn="প্রাথমিক",
        corroboration_index=Decimal("50.00"),
        coverage_breakdown={},
        fact_attributions=[],
    )
    rev2 = ClusterRevision(
        id=uuid4(),
        cluster_id=c1.id,
        revision_no=2,
        trigger_article_ids=[art1_late.id],
        what_changed_en="Update report",
        what_changed_bn="আপডেট প্রতিবেদন",
        headline_en="Cluster One",
        headline_bn="ক্লাস্টার এক",
        summary_en="Updated",
        summary_bn="হালনাগাদ",
        corroboration_index=Decimal("55.00"),
        coverage_breakdown={},
        fact_attributions=[],
    )
    source = AlertSource(
        id=f"test-alert-src-{uuid4().hex[:8]}",
        name_en="Test Source",
        name_bn="টেস্ট সোর্স",
        agency_en="Test Agency",
        agency_bn="টেস্ট এজেন্সি",
        domain="test-alert.example.com",
        source_url="https://test-alert.example.com/feed",
        adapter_type="html_bulletin",
        alert_category="weather_cyclone",
        priority_tier=1,
        default_severity="moderate",
        language="en",
    )

    try:
        async with AsyncSessionLocal() as session:
            session.add(outlet)
            await session.flush()
            session.add_all([c1, c2, source])
            await session.flush()
            session.add_all([art1_late, art1_dup, art1_early, art2, rev2, rev1])
            await session.commit()

        async with AsyncSessionLocal() as session:
            articles_map = await repo.list_clusters_articles_bulk(
                session,
                [c1.id, c2.id],
                include_wire_duplicates=False,
                include_embeddings=False,
            )
            assert set(articles_map.keys()) == {c1.id, c2.id}
            assert [a.id for a, _ in articles_map[c1.id]] == [art1_early.id, art1_late.id]
            assert articles_map[c2.id][0][0].id == art2.id

            revs_map = await repo.list_clusters_revisions_bulk(session, [c1.id, c2.id])
            assert [r.revision_no for r in revs_map[c1.id]] == [1, 2]
            assert revs_map.get(c2.id, []) == []

            payload_new = {
                "source_id": source.id,
                "external_id": "ext-1",
                "alert_category": "weather_cyclone",
                "severity": "moderate",
                "urgency": "expected",
                "certainty": "likely",
                "is_high_priority": False,
                "headline_en": "Initial Alert",
                "headline_bn": "প্রাথমিক সতর্কতা",
                "summary_en": "Summary",
                "summary_bn": "সারাংশ",
                "source_url": "https://test-alert.example.com/1",
                "affected_district_ids": [],
                "primary_district_id": None,
                "location_precision": "National",
                "issued_at": now,
                "expires_at": now + timedelta(hours=6),
            }
            created_alert, changed1 = await repo.upsert_alert(session, payload_new, existing=None)
            assert changed1 is True

            payload_update = {**payload_new, "severity": "severe", "headline_en": "Updated Alert"}
            updated_alert, changed2 = await repo.upsert_alert(
                session, payload_update, existing=created_alert
            )
            assert changed2 is True
            assert updated_alert.id == created_alert.id
            assert updated_alert.severity == "severe"
            assert updated_alert.headline_en == "Updated Alert"

            noop_alert, changed3 = await repo.upsert_alert(
                session, payload_update, existing=updated_alert
            )
            assert changed3 is False
            assert noop_alert.id == updated_alert.id
            await session.rollback()
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(delete(Alert).where(Alert.source_id == source.id))
            await cleanup.execute(delete(AlertSource).where(AlertSource.id == source.id))
            await cleanup.execute(
                delete(ClusterRevision).where(ClusterRevision.id.in_([rev1.id, rev2.id]))
            )
            await cleanup.execute(
                delete(NewsArticle).where(
                    NewsArticle.id.in_([art1_early.id, art1_late.id, art1_dup.id, art2.id])
                )
            )
            await cleanup.execute(delete(NewsCluster).where(NewsCluster.id.in_([c1.id, c2.id])))
            await cleanup.execute(delete(Outlet).where(Outlet.id == outlet.id))
            await cleanup.commit()


@pytest.mark.asyncio
async def test_build_outbox_payload_prefers_refined_wkt_over_stale_precomputed_coords(
    seeded_db: None,
) -> None:
    now = datetime.now(UTC)
    outlet = _make_outlet("Outbox Outlet")
    async with AsyncSessionLocal() as session:
        district = (await session.execute(select(District).limit(1))).scalar_one_or_none()
        refined_lng, refined_lat = 90.4125, 23.8103
        cluster = SimpleNamespace(
            id=uuid4(),
            event_time=now,
            published_time=now,
            location_precision="District-wide",
            district_id=district.id if district else None,
            upazila_id=None,
            geom=f"SRID=4326;POINT({refined_lng} {refined_lat})",
            corroboration_index=1.0,
            category="crime",
            is_travel_alert=False,
            headline_en="Refined Headline",
            headline_bn="শিরোনাম",
            locality_name_en="Gulshan",
            locality_name_bn=None,
            resolved_landmark=None,
            subcategory=None,
            event_time_confidence="high",
            event_time_evidence=None,
            summary_en="Summary",
            summary_bn="সারাংশ",
            coverage_breakdown={},
            fact_attributions=[],
        )
        article = SimpleNamespace(
            id=uuid4(), published_at=now, title="Art", url="https://example.com/a", language="en"
        )
        stale_coords = (89.1234, 22.5678)

        assert _extract_coords_from_geom_wkt(cluster.geom) == pytest.approx(
            (refined_lng, refined_lat)
        )

        _, payload = await _build_outbox_payload(
            session,
            cluster,  # type: ignore[arg-type]
            [(article, outlet)],
            precomputed_coords=stale_coords,
        )
        assert payload["geometry"]["coordinates"] == pytest.approx([refined_lng, refined_lat])

        # WKBElement (non-str) and geom=None both fall back to precomputed_coords.
        wkb_geom = from_shape(Point(90.5555, 23.9999), srid=4326)
        assert _extract_coords_from_geom_wkt(wkb_geom) is None
        cluster.geom = wkb_geom
        _, payload_wkb = await _build_outbox_payload(
            session,
            cluster,  # type: ignore[arg-type]
            [(article, outlet)],
            precomputed_coords=stale_coords,
        )
        assert payload_wkb["geometry"]["coordinates"] == pytest.approx(list(stale_coords))

        cluster.geom = None
        _, payload_none = await _build_outbox_payload(
            session,
            cluster,  # type: ignore[arg-type]
            [(article, outlet)],
            precomputed_coords=stale_coords,
        )
        assert payload_none["geometry"]["coordinates"] == pytest.approx(list(stale_coords))


@pytest.mark.asyncio
async def test_poll_due_alert_sources_fetches_concurrently_and_isolates_failures(
    seeded_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(alert_poller.settings, "LLM_API_KEY", "")
    s1 = AlertSource(
        id=f"test-src-1-{uuid4().hex[:8]}",
        name_en="Alert Source 1",
        name_bn="উৎস ১",
        agency_en="Agency 1",
        agency_bn="এজেন্সি ১",
        domain="s1.example.com",
        source_url="https://s1.example.com/feed",
        adapter_type="html_bulletin",
        alert_category="weather_cyclone",
        priority_tier=1,
        default_severity="moderate",
        language="en",
        is_active=True,
        poll_interval_minutes=15,
    )
    s2 = AlertSource(
        id=f"test-src-2-{uuid4().hex[:8]}",
        name_en="Alert Source 2",
        name_bn="উৎস ২",
        agency_en="Agency 2",
        agency_bn="এজেন্সি ২",
        domain="s2.example.com",
        source_url="https://s2.example.com/feed",
        adapter_type="html_bulletin",
        alert_category="weather_cyclone",
        priority_tier=1,
        default_severity="moderate",
        language="en",
        is_active=True,
        poll_interval_minutes=15,
    )
    s3_fail = AlertSource(
        id=f"test-src-3-{uuid4().hex[:8]}",
        name_en="Alert Source 3 Failing",
        name_bn="উৎস ৩",
        agency_en="Agency 3",
        agency_bn="এজেন্সি ৩",
        domain="s3.example.com",
        source_url="https://s3.example.com/feed",
        adapter_type="html_bulletin",
        alert_category="weather_cyclone",
        priority_tier=1,
        default_severity="moderate",
        language="en",
        is_active=True,
        poll_interval_minutes=15,
    )
    src_ids = [s1.id, s2.id, s3_fail.id]

    active_fetches = 0
    max_concurrent_fetches = 0
    both_started = asyncio.Event()

    class _FakeAdapter:
        async def fetch(self, client, source) -> list[RawAlertItem]:
            nonlocal active_fetches, max_concurrent_fetches
            if source.id == s3_fail.id:
                raise RuntimeError("simulated network error")
            if source.id not in {s1.id, s2.id}:
                return []
            active_fetches += 1
            max_concurrent_fetches = max(max_concurrent_fetches, active_fetches)
            try:
                if active_fetches >= 2:
                    both_started.set()
                else:
                    await asyncio.wait_for(both_started.wait(), timeout=2.0)
                now = datetime.now(UTC)
                return [
                    RawAlertItem(
                        external_id=f"dup-{source.domain}",
                        title=f"Headline {source.domain} v1",
                        summary="Body 1",
                        source_url=f"https://{source.domain}/1",
                        issued_at=now,
                        expires_at=now + timedelta(hours=3),
                    ),
                    RawAlertItem(
                        external_id=f"dup-{source.domain}",
                        title=f"Headline {source.domain} v2",
                        summary="Body 2",
                        source_url=f"https://{source.domain}/2",
                        issued_at=now,
                        expires_at=now + timedelta(hours=4),
                    ),
                ]
            finally:
                active_fetches -= 1

    class _DummyAsyncClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

    orig_list_sources = alert_poller.list_active_alert_sources

    async def _scoped_list_sources(sess):
        return [s for s in await orig_list_sources(sess) if s.id in set(src_ids)]

    async def _no_expire(_sess, _now):
        return []

    monkeypatch.setattr(alert_poller, "get_adapter", lambda adapter_type: _FakeAdapter())
    monkeypatch.setattr(alert_poller, "list_active_alert_sources", _scoped_list_sources)
    monkeypatch.setattr(alert_poller, "expire_stale_alerts", _no_expire)

    max_outbox_seq = 0
    try:
        async with AsyncSessionLocal() as session:
            max_outbox_seq = (
                await session.execute(select(func.coalesce(func.max(RealtimeOutbox.seq), 0)))
            ).scalar_one()
            session.add_all([s1, s2, s3_fail])
            await session.commit()

        async with AsyncSessionLocal() as session:
            summary = await alert_poller.poll_due_alert_sources(
                session,
                gazetteer=None,
                force_all=True,
                client_factory=lambda: _DummyAsyncClient(),
            )
            assert max_concurrent_fetches >= 2
            assert summary["polled_sources"] == 3
            assert summary["succeeded_sources"] == 2
            assert summary["failed_sources"] == 1
            assert summary["upserted_alerts"] == 4
            assert summary["changed_alerts"] == 4
            assert summary["expired_alerts"] == 0

            rows = (
                await session.execute(select(Alert).where(Alert.source_id.in_(src_ids)))
            ).scalars().all()
            assert len(rows) == 2
            assert {r.headline_en for r in rows} == {
                "Headline s1.example.com v2",
                "Headline s2.example.com v2",
            }

            refreshed_sources = {
                src.id: src
                for src in (
                    await session.execute(select(AlertSource).where(AlertSource.id.in_(src_ids)))
                )
                .scalars()
                .all()
            }
            assert refreshed_sources[s3_fail.id].consecutive_failures >= 1
            assert refreshed_sources[s1.id].consecutive_failures == 0
            assert refreshed_sources[s2.id].consecutive_failures == 0
            assert all(src.last_polled_at is not None for src in refreshed_sources.values())

            outbox_rows = (
                await session.execute(
                    select(RealtimeOutbox)
                    .where(RealtimeOutbox.seq > max_outbox_seq)
                    .order_by(RealtimeOutbox.seq.asc())
                )
            ).scalars().all()
            assert len(outbox_rows) == 4
            assert all(r.event_type == "alert_upserted" for r in outbox_rows)
            assert {r.payload["headline_en"] for r in outbox_rows} == {
                "Headline s1.example.com v1",
                "Headline s1.example.com v2",
                "Headline s2.example.com v1",
                "Headline s2.example.com v2",
            }
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(delete(Alert).where(Alert.source_id.in_(src_ids)))
            await cleanup.execute(delete(AlertSource).where(AlertSource.id.in_(src_ids)))
            await cleanup.execute(delete(RealtimeOutbox).where(RealtimeOutbox.seq > max_outbox_seq))
            await cleanup.commit()


@pytest.mark.asyncio
async def test_poll_due_alert_sources_bulk_preload_verify_ssl_gating_and_expiry(
    seeded_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = datetime.now(UTC)
    s_verify_a = AlertSource(
        id=f"test-v-a-{uuid4().hex[:8]}",
        name_en="Verify True A",
        name_bn="উৎস ক",
        agency_en="Agency A",
        agency_bn="এজেন্সি ক",
        domain="va.example.com",
        source_url="https://va.example.com/feed",
        adapter_type="html_bulletin",
        alert_category="weather_cyclone",
        priority_tier=1,
        default_severity="moderate",
        language="en",
        is_active=True,
        poll_interval_minutes=15,
        adapter_config={"verify_ssl": True},
    )
    s_verify_b = AlertSource(
        id=f"test-v-b-{uuid4().hex[:8]}",
        name_en="Verify True B",
        name_bn="উৎস খ",
        agency_en="Agency B",
        agency_bn="এজেন্সি খ",
        domain="vb.example.com",
        source_url="https://vb.example.com/feed",
        adapter_type="html_bulletin",
        alert_category="weather_cyclone",
        priority_tier=1,
        default_severity="moderate",
        language="en",
        is_active=True,
        poll_interval_minutes=15,
        adapter_config={"verify_ssl": True},
    )
    s_noverify = AlertSource(
        id=f"test-nv-{uuid4().hex[:8]}",
        name_en="Verify False C",
        name_bn="উৎস গ",
        agency_en="Agency C",
        agency_bn="এজেন্সি গ",
        domain="vc.example.com",
        source_url="https://vc.example.com/feed",
        adapter_type="html_bulletin",
        alert_category="weather_cyclone",
        priority_tier=1,
        default_severity="moderate",
        language="en",
        is_active=True,
        poll_interval_minutes=15,
        adapter_config={"verify_ssl": False},
    )
    src_ids = [s_verify_a.id, s_verify_b.id, s_noverify.id]

    existing_reuse = Alert(
        id=uuid4(),
        source_id=s_verify_a.id,
        external_id="ext-reuse",
        alert_category="weather_cyclone",
        severity="moderate",
        urgency="expected",
        certainty="unknown",
        is_high_priority=True,
        headline_en="Cyclone warning",
        headline_bn="ঘূর্ণিঝড় সতর্কতা",
        summary_en="Coastal warning",
        summary_bn="উপকূলীয় সতর্কতা",
        source_url="https://va.example.com/reuse",
        affected_district_ids=[],
        primary_district_id=None,
        location_precision="National",
        issued_at=now - timedelta(hours=2),
        expires_at=now + timedelta(hours=6),
        is_active=True,
        raw_payload={},
    )
    existing_expire = Alert(
        id=uuid4(),
        source_id=s_verify_a.id,
        external_id="ext-expire",
        alert_category="weather_cyclone",
        severity="moderate",
        urgency="expected",
        certainty="unknown",
        is_high_priority=True,
        headline_en="Old active alert",
        headline_bn="পুরনো সতর্কতা",
        summary_en="Old active summary",
        summary_bn="পুরনো সারাংশ",
        source_url="https://va.example.com/expire",
        affected_district_ids=[],
        primary_district_id=None,
        location_precision="National",
        issued_at=now - timedelta(hours=4),
        expires_at=now + timedelta(hours=2),
        is_active=True,
        raw_payload={},
    )

    seen_verify_flags: list[bool] = []
    client_by_source: dict[str, object] = {}

    class _CountingClient:
        def __init__(self, verify: bool) -> None:
            self.verify = verify

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

    def _client_factory(*, verify: bool = True) -> _CountingClient:
        seen_verify_flags.append(verify)
        return _CountingClient(verify)

    class _Adapter:
        async def fetch_result(self, client, source) -> AdapterFetchResult:
            client_by_source[source.id] = client
            if source.id == s_verify_a.id:
                return AdapterFetchResult(
                    items=[
                        RawAlertItem(
                            external_id="ext-reuse",
                            title="Cyclone warning",
                            summary="Coastal warning",
                            source_url="https://va.example.com/reuse",
                            issued_at=existing_reuse.issued_at,
                            expires_at=existing_reuse.expires_at,
                        ),
                        RawAlertItem(
                            external_id="ext-expire",
                            title="Old active alert",
                            summary="Old active summary",
                            source_url="https://va.example.com/expire",
                            issued_at=existing_expire.issued_at,
                            expires_at=now - timedelta(minutes=5),
                        ),
                    ],
                    etag='"va-etag-1"',
                )
            if source.id == s_verify_b.id:
                return AdapterFetchResult(
                    items=[],
                    etag='"vb-etag-304"',
                    last_modified="Wed, 09 Dec 2026 00:00:00 GMT",
                    not_modified=True,
                )
            return AdapterFetchResult(items=[])

    translate_calls: list[list[str]] = []

    async def _fake_translate(_session, payloads, *, source_language: str = "en"):
        del source_language
        translate_calls.append([p["external_id"] for p in payloads])
        return payloads

    orig_list_sources = alert_poller.list_active_alert_sources

    async def _scoped_list_sources(sess):
        return [s for s in await orig_list_sources(sess) if s.id in set(src_ids)]

    async def _no_expire(_sess, _now):
        return []

    monkeypatch.setattr(alert_poller.settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(alert_poller, "get_adapter", lambda _t: _Adapter())
    monkeypatch.setattr(alert_poller, "maybe_translate_alert_batch", _fake_translate)
    monkeypatch.setattr(alert_poller, "list_active_alert_sources", _scoped_list_sources)
    monkeypatch.setattr(alert_poller, "expire_stale_alerts", _no_expire)

    max_outbox_seq = 0
    try:
        async with AsyncSessionLocal() as session:
            max_outbox_seq = (
                await session.execute(select(func.coalesce(func.max(RealtimeOutbox.seq), 0)))
            ).scalar_one()
            session.add_all([s_verify_a, s_verify_b, s_noverify])
            await session.flush()
            session.add_all([existing_reuse, existing_expire])
            await session.commit()

        async with AsyncSessionLocal() as session:
            summary = await alert_poller.poll_due_alert_sources(
                session,
                gazetteer=GeoGazetteer.from_json(),
                force_all=True,
                client_factory=_client_factory,  # type: ignore[arg-type]
            )
            assert set(seen_verify_flags) == {True, False}
            assert len(seen_verify_flags) == 2
            assert client_by_source[s_verify_a.id] is client_by_source[s_verify_b.id]
            assert client_by_source[s_noverify.id] is not client_by_source[s_verify_a.id]
            assert summary["not_modified_sources"] == 1
            assert summary["changed_alerts"] == 1
            assert summary["expired_alerts"] == 1
            # Existing translated alert was reused without LLM translation.
            assert translate_calls == []

            db_b = await session.get(AlertSource, s_verify_b.id)
            assert db_b is not None
            assert db_b.last_etag == '"vb-etag-304"'
            assert db_b.last_modified == "Wed, 09 Dec 2026 00:00:00 GMT"

            outbox_rows = (
                await session.execute(
                    select(RealtimeOutbox)
                    .where(RealtimeOutbox.seq > max_outbox_seq)
                    .order_by(RealtimeOutbox.seq.asc())
                )
            ).scalars().all()
            assert len(outbox_rows) == 1
            assert outbox_rows[0].event_type == "alert_expired"
            assert outbox_rows[0].payload["id"] == str(existing_expire.id)
            await session.rollback()

        # can_bulk_alert_db gating: monkeypatched 2-arg upsert_alert must NOT receive existing=.
        two_arg_calls: list[str] = []

        async def _two_arg_upsert(_sess, payload: dict[str, object]):
            two_arg_calls.append(str(payload["external_id"]))
            return (
                SimpleNamespace(
                    id=uuid4(),
                    source_id=payload["source_id"],
                    external_id=payload["external_id"],
                    alert_category=payload["alert_category"],
                    severity=payload["severity"],
                    urgency=payload["urgency"],
                    certainty=payload["certainty"],
                    is_high_priority=payload["is_high_priority"],
                    headline_en=payload["headline_en"],
                    headline_bn=payload["headline_bn"],
                    summary_en=payload["summary_en"],
                    summary_bn=payload["summary_bn"],
                    instruction_en=payload["instruction_en"],
                    instruction_bn=payload["instruction_bn"],
                    source_url=payload["source_url"],
                    primary_district_id=payload["primary_district_id"],
                    affected_district_ids=payload["affected_district_ids"],
                    location_precision=payload["location_precision"],
                    issued_at=payload["issued_at"],
                    expires_at=payload["expires_at"],
                    is_active=payload["is_active"],
                ),
                False,
            )

        monkeypatch.setattr(alert_poller, "upsert_alert", _two_arg_upsert)
        monkeypatch.setattr(alert_poller.settings, "LLM_API_KEY", "")
        async with AsyncSessionLocal() as session:
            prep, ex_map = await alert_poller._prepare_source_items_with_existing(
                session,
                s_verify_a,
                [
                    RawAlertItem(
                        external_id="ext-reuse",
                        title="Cyclone warning",
                        summary="Coastal warning",
                        issued_at=now,
                    )
                ],
                GeoGazetteer.from_json(),
            )
            assert ex_map is None
            stats_gated = {"upserted_alerts": 0, "changed_alerts": 0, "expired_alerts": 0}
            await alert_poller._upsert_prepared_source_items(
                session,
                prep,
                stats=stats_gated,
                existing_by_ext_id=ex_map,
            )
            assert two_arg_calls == ["ext-reuse"]
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(delete(Alert).where(Alert.source_id.in_(src_ids)))
            await cleanup.execute(delete(AlertSource).where(AlertSource.id.in_(src_ids)))
            await cleanup.execute(delete(RealtimeOutbox).where(RealtimeOutbox.seq > max_outbox_seq))
            await cleanup.commit()


@pytest.mark.asyncio
async def test_worker_standalone_non_news_flush_and_rollback_safety(
    seeded_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = datetime.now(UTC)
    monkeypatch.setattr("app.pipeline.summarizer.settings.LLM_API_KEY", "")
    gazetteer = GeoGazetteer.from_json()
    embedder = SimpleNamespace(encode=lambda texts: [_unit_vec(1024, 1) for _ in texts])

    outlet = _make_outlet("Standalone NonNews Outlet")
    title_non_news = f"Editorial opinion on Dhaka budget {uuid4().hex[:8]}"
    body_non_news = "Bangladesh columnists debate fiscal priorities and education spending."
    non_news_art = NewsArticle(
        id=uuid4(),
        outlet_id=outlet.id,
        url=f"https://example.com/{uuid4().hex}",
        title=title_non_news,
        title_norm=title_non_news.lower(),
        body=body_non_news,
        body_norm=body_non_news.lower(),
        body_quality="full",
        rss_categories=[],
        language="en",
        published_time=now,
        minhash_sig=compute_minhash_bytes(title_non_news.lower(), body_non_news.lower()),
        pipeline_status="ingested",
    )

    art_fail_title = f"Dhaka traffic bridge repair {uuid4().hex[:8]}"
    art_ok_title = f"Chattogram port cargo update {uuid4().hex[:8]}"
    body_news = "Officials reported steady progress in district operations today."
    art_fail = NewsArticle(
        id=uuid4(),
        outlet_id=outlet.id,
        url=f"https://example.com/{uuid4().hex}",
        title=art_fail_title,
        title_norm=art_fail_title.lower(),
        body=body_news,
        body_norm=body_news.lower(),
        body_quality="full",
        rss_categories=[],
        language="en",
        published_time=now - timedelta(minutes=5),
        minhash_sig=compute_minhash_bytes(art_fail_title.lower(), body_news.lower()),
        pipeline_status="ingested",
    )
    art_ok = NewsArticle(
        id=uuid4(),
        outlet_id=outlet.id,
        url=f"https://example.com/{uuid4().hex}",
        title=art_ok_title,
        title_norm=art_ok_title.lower(),
        body=body_news,
        body_norm=body_news.lower(),
        body_quality="full",
        rss_categories=[],
        language="en",
        published_time=now,
        minhash_sig=compute_minhash_bytes(art_ok_title.lower(), body_news.lower()),
        pipeline_status="ingested",
    )

    created_cluster_ids: list[UUID] = []
    max_outbox_seq = 0
    try:
        async with AsyncSessionLocal() as session:
            max_outbox_seq = (
                await session.execute(select(func.coalesce(func.max(RealtimeOutbox.seq), 0)))
            ).scalar_one()
            session.add(outlet)
            await session.flush()
            session.add(non_news_art)
            await session.commit()

        # 1) Standalone non-news article flushes cluster before setting article.cluster_id.
        async with AsyncSessionLocal() as session:
            db_art = await session.get(NewsArticle, non_news_art.id)
            assert db_art is not None
            await worker._process_single_article(
                session,
                db_art,
                gazetteer,
                embedder,  # type: ignore[arg-type]
                precomputed_cls=ClassificationResult(
                    category="transport",
                    is_travel_alert=True,
                    content_type="feature",
                    confidence=0.9,
                ),
                ner=NullLocationNer(),
                outlet=outlet,
                allow_llm_summary=False,
            )
            await session.commit()
            assert db_art.pipeline_status == "completed"
            assert db_art.cluster_id is not None
            created_cluster_ids.append(db_art.cluster_id)
            standalone_cl = await session.get(NewsCluster, db_art.cluster_id)
            assert standalone_cl is not None
            assert standalone_cl.content_type == "feature"

        # 2) Savepoint failure does NOT leave phantom cluster IDs in ClusterVectorIndex.
        idx = ClusterVectorIndex()
        staged_ops: list[tuple[str, object]] = []
        phantom_art = NewsArticle(
            id=uuid4(),
            outlet_id=outlet.id,
            url=f"https://example.com/{uuid4().hex}",
            title=f"Sylhet flood preparedness {uuid4().hex[:8]}",
            title_norm="sylhet flood preparedness",
            body="Officials inspected flood shelters in Sylhet.",
            body_norm="officials inspected flood shelters in sylhet.",
            body_quality="full",
            rss_categories=[],
            language="en",
            published_time=now,
            minhash_sig=b"\x01" * 16,
            pipeline_status="ingested",
        )
        async with AsyncSessionLocal() as session:
            session.add(phantom_art)
            await session.flush()
            with pytest.raises(RuntimeError, match="boom inside savepoint"):
                async with session.begin_nested():
                    await worker._process_single_article(
                        session,
                        phantom_art,
                        gazetteer,
                        embedder,  # type: ignore[arg-type]
                        precomputed_vec=_unit_vec(1024, 30),
                        precomputed_title_vec=_unit_vec(1024, 30),
                        precomputed_cls=ClassificationResult(
                            category="weather_disaster",
                            is_travel_alert=False,
                            content_type="news",
                            confidence=0.9,
                        ),
                        skip_dup_check=True,
                        ner=NullLocationNer(),
                        outlet=outlet,
                        allow_llm_summary=False,
                        cluster_index=idx,
                        staged_cluster_ops=staged_ops,
                    )
                    raise RuntimeError("boom inside savepoint")
            # Savepoint rolled back before worker loop could flush staged_ops into idx.
            assert len(staged_ops) >= 1
            phantom_cid = staged_ops[0][1][0].id  # type: ignore[index]
            assert len(idx) == 0
            assert await session.get(NewsCluster, phantom_cid) is None
            await session.rollback()

        # 3) Chunk commit failure rolls back session, invalidates cluster_index, and
        # detached outlet_by_id survives rollback for the next article without MissingGreenlet.
        async with AsyncSessionLocal() as session:
            session.add_all([art_fail, art_ok])
            await session.commit()

        async def _no_poll(*_a, **_kw):
            return []

        async def _no_prune(_sess):
            return {}

        async def _fake_from_db(_sess):
            return gazetteer

        orig_commit = AsyncSessionLocal().commit  # unbound class attr below
        del orig_commit
        from sqlalchemy.ext.asyncio import AsyncSession

        real_session_commit = AsyncSession.commit
        commit_calls = 0

        async def _fail_first_process_commit(self):
            nonlocal commit_calls
            commit_calls += 1
            # Call 1 is orphan recovery commit; call 2 is poll_due_outlets commit;
            # call 3 is first chunk commit (art_fail).
            if commit_calls == 3:
                raise RuntimeError("simulated chunk commit failure")
            return await real_session_commit(self)

        monkeypatch.setattr(worker, "poll_due_outlets", _no_poll)
        monkeypatch.setattr(worker, "prune_stale_storage", _no_prune)
        monkeypatch.setattr(
            worker.GeoGazetteer, "from_db", classmethod(lambda _c, s: _fake_from_db(s))
        )
        monkeypatch.setattr(worker, "_PROCESS_COMMIT_BATCH_SIZE", 1)
        monkeypatch.setattr(worker, "_VECTOR_INDEX_MIN_PENDING", 1)
        monkeypatch.setattr(AsyncSession, "commit", _fail_first_process_commit)

        # Restrict pending query to our two test articles by marking any others irrelevant?
        # Instead, verify art_fail and art_ok outcomes regardless of seeded pending count.
        stats = await worker.run_pipeline_once(
            embedder=embedder,  # type: ignore[arg-type]
            ner=NullLocationNer(),
            run_alerts=False,
        )
        assert stats["failed"] >= 1
        assert stats["processed"] >= 1

        async with AsyncSessionLocal() as session:
            db_fail = await session.get(NewsArticle, art_fail.id)
            db_ok = await session.get(NewsArticle, art_ok.id)
            assert db_fail is not None and db_fail.pipeline_status == "transient_error"
            assert db_fail.retry_count == 1
            assert db_ok is not None and db_ok.pipeline_status == "completed"
            if db_ok.cluster_id is not None:
                created_cluster_ids.append(db_ok.cluster_id)
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(
                delete(NewsArticle).where(
                    NewsArticle.id.in_([non_news_art.id, art_fail.id, art_ok.id])
                )
            )
            if created_cluster_ids:
                await cleanup.execute(
                    delete(ClusterRevision).where(
                        ClusterRevision.cluster_id.in_(created_cluster_ids)
                    )
                )
                await cleanup.execute(
                    delete(NewsCluster).where(NewsCluster.id.in_(created_cluster_ids))
                )
            await cleanup.execute(delete(Outlet).where(Outlet.id == outlet.id))
            await cleanup.execute(delete(RealtimeOutbox).where(RealtimeOutbox.seq > max_outbox_seq))
            await cleanup.commit()


@pytest.mark.asyncio
async def test_run_coalesced_llm_summaries_rollback_clears_bulk_caches(
    seeded_db: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = datetime.now(UTC)
    outlet_a = _make_outlet("Coalesce A")
    outlet_b = _make_outlet("Coalesce B")
    c1 = _make_cluster(now=now, embedding=_unit_vec(1024, 40), headline_en="Cluster One")
    c2 = _make_cluster(now=now, embedding=_unit_vec(1024, 41), headline_en="Cluster Two")
    arts = [
        _make_article(
            outlet_id=outlet_a.id, cluster_id=c1.id, embedding=_unit_vec(1024, 40), now=now
        ),
        _make_article(
            outlet_id=outlet_b.id, cluster_id=c1.id, embedding=_unit_vec(1024, 40), now=now
        ),
        _make_article(
            outlet_id=outlet_a.id, cluster_id=c2.id, embedding=_unit_vec(1024, 41), now=now
        ),
        _make_article(
            outlet_id=outlet_b.id, cluster_id=c2.id, embedding=_unit_vec(1024, 41), now=now
        ),
    ]
    max_outbox_seq = 0
    try:
        async with AsyncSessionLocal() as session:
            max_outbox_seq = (
                await session.execute(select(func.coalesce(func.max(RealtimeOutbox.seq), 0)))
            ).scalar_one()
            session.add_all([outlet_a, outlet_b])
            await session.flush()
            session.add_all([c1, c2])
            await session.flush()
            session.add_all(arts)
            await session.commit()

        async def _fake_batch_llm(batch, **_kwargs):
            res_map = {
                item.cluster_id: SummarySynthesisResult(
                    headline_en=f"Synth {item.cluster_id}",
                    headline_bn="সারাংশ শিরোনাম",
                    summary_en="Synthesized English summary.",
                    summary_bn="সমন্বিত বাংলা সারাংশ।",
                    what_changed_en="Initial report",
                    what_changed_bn="প্রাথমিক প্রতিবেদন",
                    fact_attributions=[],
                    used_llm=True,
                )
                for item in batch
            }
            return res_map, [], []

        monkeypatch.setattr(worker.settings, "LLM_API_KEY", "test-key")
        monkeypatch.setattr(
            type(worker.settings), "effective_summary_concurrency", lambda _self, _p: 1
        )
        monkeypatch.setattr(
            type(worker.settings),
            "effective_summary_batch_limits",
            lambda _self, _s: (2, 10),
        )
        monkeypatch.setattr(
            worker, "get_today_llm_spend_usd", lambda _sess: asyncio.sleep(0, result=0.0)
        )
        monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _fake_batch_llm)
        monkeypatch.setattr(
            worker, "apply_llm_low_confidence_verification", lambda *_a, **_kw: None
        )

        dirty = {
            c1.id: {"trigger_article_ids": [arts[0].id], "language": "en"},
            c2.id: {"trigger_article_ids": [arts[2].id], "language": "en"},
        }
        async with AsyncSessionLocal() as session:
            orig_commit = session.commit
            commits = 0

            async def _fail_first_batch_commit():
                nonlocal commits
                commits += 1
                if commits == 1:
                    raise RuntimeError("simulated summary batch commit failure")
                await orig_commit()

            monkeypatch.setattr(session, "commit", _fail_first_batch_commit)
            summarized = await worker._run_coalesced_llm_summaries(
                session,
                dirty,
                {},
                GeoGazetteer.from_json(),
            )
            assert summarized == 1
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(
                delete(ClusterRevision).where(ClusterRevision.cluster_id.in_([c1.id, c2.id]))
            )
            await cleanup.execute(
                delete(NewsArticle).where(NewsArticle.id.in_([a.id for a in arts]))
            )
            await cleanup.execute(delete(NewsCluster).where(NewsCluster.id.in_([c1.id, c2.id])))
            await cleanup.execute(
                delete(Outlet).where(Outlet.id.in_([outlet_a.id, outlet_b.id]))
            )
            await cleanup.execute(delete(RealtimeOutbox).where(RealtimeOutbox.seq > max_outbox_seq))
            await cleanup.commit()


@pytest.mark.asyncio
async def test_run_pipeline_once_shared_gazetteer_and_empty_db_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FakeSession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def execute(self, _stmt):
            return SimpleNamespace(
                all=lambda: [],
                scalars=lambda: SimpleNamespace(all=lambda: []),
            )

        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

    async def _no_poll(*_a, **_kw):
        return []

    async def _no_hydrate(*_a, **_kw):
        return None

    async def _no_prune(_sess):
        return {}

    async def _zero_spend(_sess):
        return 0.0

    monkeypatch.setattr(worker, "AsyncSessionLocal", lambda: _FakeSession())
    monkeypatch.setattr(worker, "poll_due_outlets", _no_poll)
    monkeypatch.setattr(worker, "hydrate_model_quota_state", _no_hydrate)
    monkeypatch.setattr(worker, "reset_pair_verifier_tick_counters", lambda: None)
    monkeypatch.setattr(worker, "prune_stale_storage", _no_prune)
    monkeypatch.setattr(worker, "get_today_llm_spend_usd", _zero_spend)

    # 1) Empty DB (districts == {}): alert pass receives gazetteer=None -> JSON fallback.
    empty_gaz = GeoGazetteer([], [], [], [], [], [])
    seen_alert_gaz: list[object] = []

    async def _fake_run_alert_pipeline_once(*, force_all: bool = False, gazetteer=None):
        del force_all
        seen_alert_gaz.append(gazetteer)
        return dict(worker._EMPTY_ALERT_STATS)

    monkeypatch.setattr(worker, "run_alert_pipeline_once", _fake_run_alert_pipeline_once)
    monkeypatch.setattr(
        worker.GeoGazetteer,
        "from_db",
        classmethod(lambda _cls, _s: asyncio.sleep(0, result=empty_gaz)),
    )
    await worker.run_pipeline_once(
        run_alerts=True,
        alerts_only=False,
        embedder=SimpleNamespace(),  # type: ignore[arg-type]
        ner=NullLocationNer(),
        verifier=SimpleNamespace(),  # type: ignore[arg-type]
    )
    assert seen_alert_gaz == [None]

    # 2) Populated DB: GeoGazetteer.from_db is loaded once and shared with alert & news passes.
    populated_gaz = GeoGazetteer(
        [],
        [
            DistrictEntry(
                id="BD3026",
                division_id="BD30",
                name_en="Dhaka",
                name_bn="ঢাকা",
                name_bn_norm="ঢাকা",
                dc_coordinates=(90.4125, 23.8103),
            )
        ],
        [],
        [],
        [],
        [],
    )
    from_db_calls = 0

    async def _counted_from_db(_cls, _s):
        nonlocal from_db_calls
        from_db_calls += 1
        return populated_gaz

    seen_alert_gaz.clear()
    monkeypatch.setattr(worker.GeoGazetteer, "from_db", classmethod(_counted_from_db))
    await worker.run_pipeline_once(
        run_alerts=True,
        alerts_only=False,
        embedder=SimpleNamespace(),  # type: ignore[arg-type]
        ner=NullLocationNer(),
        verifier=SimpleNamespace(),  # type: ignore[arg-type]
    )
    assert from_db_calls == 1
    assert seen_alert_gaz == [populated_gaz]


def test_vector_index_cache_path_isolation(tmp_path: Path) -> None:
    p_default_port = vector_index_cache_path(
        "postgresql://user1:secret1@db.example.com/newsmap", cache_dir=tmp_path
    )
    p_explicit_port_diff_creds = vector_index_cache_path(
        "postgresql://other:different_pw@db.example.com:5432/newsmap", cache_dir=tmp_path
    )
    p_diff_port = vector_index_cache_path(
        "postgresql://user1:secret1@db.example.com:5433/newsmap", cache_dir=tmp_path
    )
    p_diff_host = vector_index_cache_path(
        "postgresql://user1:secret1@other.example.com:5432/newsmap", cache_dir=tmp_path
    )
    p_diff_db = vector_index_cache_path(
        "postgresql://user1:secret1@db.example.com:5432/staging", cache_dir=tmp_path
    )

    assert p_default_port == p_explicit_port_diff_creds
    assert p_default_port.parent == tmp_path
    assert p_default_port.name.startswith("clusters_")
    assert len(p_default_port.name.removeprefix("clusters_")) == 16
    assert len({p_default_port, p_diff_port, p_diff_host, p_diff_db}) == 4


def test_cluster_vector_index_save_and_load_cache_round_trip(tmp_path: Path) -> None:
    now = datetime(2026, 6, 1, 10, 0, tzinfo=UTC)
    c1 = SimpleNamespace(
        id=uuid4(),
        centroid_embedding=_unit_vec(16, 1),
        title_centroid_embedding=_unit_vec(16, 2),
        published_time=now - timedelta(hours=3),
        last_article_time=now - timedelta(hours=1),
        created_at=now - timedelta(hours=3),
        updated_at=now - timedelta(minutes=20),
        current_revision_no=3,
        district_id="BD3026",
        upazila_id="BD302601",
        location_precision="Upazila",
        mentioned_district_ids=["BD3026", "BD3093"],
        cluster_languages=["en", "bn"],
        headline_en="Bridge repair closes lane",
        headline_bn="সেতু মেরামতে লেন বন্ধ",
        summary_en="Traffic slowed across bridge.",
        summary_bn="সেতুতে যানজট।",
        content_type="news",
        is_seeded_mock=False,
    )
    c2 = SimpleNamespace(
        id=uuid4(),
        centroid_embedding=_unit_vec(16, 4),
        title_centroid_embedding=None,
        published_time=now - timedelta(hours=5),
        last_article_time=now - timedelta(hours=4),
        created_at=now - timedelta(hours=5),
        updated_at=now - timedelta(hours=4),
        current_revision_no=1,
        district_id=None,
        upazila_id=None,
        location_precision="National",
        mentioned_district_ids=[],
        cluster_languages=["en"],
        headline_en="National energy plan",
        headline_bn="",
        summary_en="Grid upgrade announced.",
        summary_bn="",
        content_type="news",
        is_seeded_mock=False,
    )

    idx = ClusterVectorIndex()
    idx.upsert(c1)
    idx.upsert(c2)

    stem = tmp_path / "clusters_roundtrip"
    idx.save_cache(stem)
    assert not Path(f"{stem}.meta.json").exists()
    assert Path(f"{stem}.npz").is_file()
    assert [p for p in tmp_path.iterdir() if p.name.endswith(".tmp")] == []

    loaded = ClusterVectorIndex.load_cache(stem)
    assert loaded is not None
    assert len(loaded) == 2
    assert loaded._dirty is True

    e1 = loaded.get_entry(c1.id)
    e2 = loaded.get_entry(c2.id)
    assert e1 is not None and e2 is not None
    assert e1.has_title_vec is True
    assert e2.has_title_vec is False
    assert e1.updated_at == c1.updated_at
    assert e1.current_revision_no == 3
    assert e1.district_id == "BD3026"
    assert e1.upazila_id == "BD302601"
    assert e1.location_precision == "Upazila"
    assert e1.mentioned_district_ids == ["BD3026", "BD3093"]
    assert e1.cluster_languages == ["en", "bn"]
    assert e1.headline_en == c1.headline_en
    assert e1.headline_bn == c1.headline_bn
    assert e1.summary_en == c1.summary_en
    assert e1.summary_bn == c1.summary_bn
    assert np.allclose(e1.body_vec, np.asarray(c1.centroid_embedding, dtype=np.float32), atol=1e-6)
    assert np.allclose(
        e1.title_vec, np.asarray(c1.title_centroid_embedding, dtype=np.float32), atol=1e-6
    )
    assert np.allclose(e2.body_vec, e2.title_vec, atol=1e-6)

    orig_matches = idx.search_matching_candidates(
        c1.centroid_embedding,
        c1.title_centroid_embedding,
        now - timedelta(days=1),
        now,
        max_dist=0.5,
    )
    loaded_matches = loaded.search_matching_candidates(
        c1.centroid_embedding,
        c1.title_centroid_embedding,
        now - timedelta(days=1),
        now,
        max_dist=0.5,
    )
    assert [m[0].id for m in orig_matches] == [m[0].id for m in loaded_matches]
    assert orig_matches[0][1:] == pytest.approx(loaded_matches[0][1:], abs=1e-6)

    # Empty index round-trip.
    empty_stem = tmp_path / "clusters_empty"
    ClusterVectorIndex().save_cache(empty_stem)
    loaded_empty = ClusterVectorIndex.load_cache(empty_stem)
    assert loaded_empty is not None
    assert len(loaded_empty) == 0
    assert loaded_empty._dirty is False
    assert loaded_empty.search_matching_candidates(
        c1.centroid_embedding, None, now - timedelta(days=1), now
    ) == []

    # Recovery -> None for missing, sidecar-only, bad embedded JSON/version/NPZ, and row mismatch.
    assert ClusterVectorIndex.load_cache(tmp_path / "does_not_exist") is None

    only_meta = tmp_path / "only_meta"
    Path(f"{only_meta}.meta.json").write_text('{"version": 2, "entries": []}', encoding="utf-8")
    assert ClusterVectorIndex.load_cache(only_meta) is None

    corrupt_json_stem = tmp_path / "corrupt_json"
    idx.save_cache(corrupt_json_stem)
    with np.load(f"{corrupt_json_stem}.npz", allow_pickle=False) as d:
        arrs = {k: d[k].copy() for k in d.files}
    arrs["meta_json"] = np.frombuffer(b"{bad json", dtype=np.uint8)
    with open(f"{corrupt_json_stem}.npz", "wb") as f:
        np.savez(f, **arrs)
    assert ClusterVectorIndex.load_cache(corrupt_json_stem) is None

    bad_ver_stem = tmp_path / "bad_version"
    idx.save_cache(bad_ver_stem)
    with np.load(f"{bad_ver_stem}.npz", allow_pickle=False) as d:
        arrs = {k: d[k].copy() for k in d.files}
    meta_data = json.loads(arrs["meta_json"].tobytes().decode("utf-8"))
    meta_data["version"] = 99
    arrs["meta_json"] = np.frombuffer(json.dumps(meta_data).encode("utf-8"), dtype=np.uint8)
    with open(f"{bad_ver_stem}.npz", "wb") as f:
        np.savez(f, **arrs)
    assert ClusterVectorIndex.load_cache(bad_ver_stem) is None

    corrupt_npz_stem = tmp_path / "corrupt_npz"
    idx.save_cache(corrupt_npz_stem)
    Path(f"{corrupt_npz_stem}.npz").write_bytes(b"not a valid npz archive")
    assert ClusterVectorIndex.load_cache(corrupt_npz_stem) is None

    mismatch_stem = tmp_path / "row_mismatch"
    idx.save_cache(mismatch_stem)
    with np.load(f"{mismatch_stem}.npz", allow_pickle=False) as d:
        arrs = {k: d[k].copy() for k in d.files}
    arrs["body_mat"] = np.zeros((1, 16), dtype=np.float32)
    arrs["title_mat"] = np.zeros((1, 16), dtype=np.float32)
    with open(f"{mismatch_stem}.npz", "wb") as f:
        np.savez(f, **arrs)
    assert ClusterVectorIndex.load_cache(mismatch_stem) is None


@pytest.mark.asyncio
async def test_cluster_vector_index_sync_recent_incremental_and_parity(tmp_path: Path) -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    cutoff = now - timedelta(days=30)

    def _row(
        *,
        idx_dim: int,
        pub_offset_h: int = 2,
        last_offset_h: int = 1,
        updated_offset_m: int = 10,
        rev: int = 1,
        headline_en: str = "Cluster headline",
        has_title: bool = True,
        district_id: str | None = "BD3026",
        location_precision: str = "District-wide",
        is_seeded_mock: bool = False,
        content_type: str = "news",
        has_body: bool = True,
    ) -> SimpleNamespace:
        return SimpleNamespace(
            id=uuid4(),
            published_time=now - timedelta(hours=pub_offset_h),
            last_article_time=now - timedelta(hours=last_offset_h),
            created_at=now - timedelta(hours=pub_offset_h),
            updated_at=now - timedelta(minutes=updated_offset_m),
            current_revision_no=rev,
            district_id=district_id,
            upazila_id=None,
            location_precision=location_precision,
            mentioned_district_ids=[district_id] if district_id else [],
            cluster_languages=["en"],
            headline_en=headline_en,
            headline_bn="শিরোনাম",
            summary_en=f"Summary {headline_en}",
            summary_bn="সারাংশ",
            centroid_embedding=_unit_vec(16, idx_dim) if has_body else None,
            title_centroid_embedding=_unit_vec(16, (idx_dim + 1) % 16) if has_title else None,
            is_seeded_mock=is_seeded_mock,
            content_type=content_type,
        )

    class _FakeClusterStoreSession:
        def __init__(self, store: dict[UUID, SimpleNamespace]) -> None:
            self.store = store
            self.queries: list[tuple[int, list[str], list[UUID] | None]] = []

        def _eligible(self) -> list[SimpleNamespace]:
            return [
                c
                for c in self.store.values()
                if not c.is_seeded_mock
                and c.content_type == "news"
                and c.centroid_embedding is not None
                and (
                    c.published_time >= cutoff
                    or (c.last_article_time or c.published_time) >= cutoff
                )
            ]

        async def execute(self, stmt):
            cols = [c.key or str(c) for c in stmt.selected_columns]
            compiled = stmt.compile()
            in_ids: list[UUID] | None = None
            for val in compiled.params.values():
                if isinstance(val, (list, tuple)) and all(isinstance(x, UUID) for x in val):
                    in_ids = list(val)
                    break
            self.queries.append((len(cols), cols, in_ids))

            if len(cols) == 15:
                import hashlib

                def _md5(val: str | None) -> str:
                    return hashlib.md5((val or "").encode("utf-8")).hexdigest()

                rows = [
                    (
                        c.id,
                        c.updated_at,
                        c.published_time,
                        c.last_article_time,
                        c.current_revision_no,
                        c.district_id,
                        c.upazila_id,
                        c.location_precision,
                        c.mentioned_district_ids,
                        c.cluster_languages,
                        c.headline_en,
                        c.headline_bn,
                        _md5(c.summary_en),
                        _md5(c.summary_bn),
                        c.title_centroid_embedding is not None,
                    )
                    for c in self._eligible()
                ]
                return SimpleNamespace(all=lambda: rows)

            assert len(cols) == 17
            if in_ids is not None:
                id_set = set(in_ids)
                targets = [c for c in self.store.values() if c.id in id_set]
            else:
                targets = self._eligible()
            rows = [
                (
                    c.id,
                    c.published_time,
                    c.last_article_time,
                    c.created_at,
                    c.updated_at,
                    c.current_revision_no,
                    c.district_id,
                    c.upazila_id,
                    c.location_precision,
                    c.mentioned_district_ids,
                    c.cluster_languages,
                    c.headline_en,
                    c.headline_bn,
                    c.summary_en,
                    c.summary_bn,
                    c.centroid_embedding,
                    c.title_centroid_embedding,
                )
                for c in targets
            ]
            return SimpleNamespace(all=lambda: rows)

    c1 = _row(idx_dim=0, headline_en="Alpha", has_title=True)
    c2 = _row(idx_dim=2, headline_en="Beta", has_title=False)
    c3 = _row(idx_dim=4, headline_en="Gamma", has_title=True)
    c_mock = _row(idx_dim=6, headline_en="Mock", is_seeded_mock=True)
    c_old = _row(idx_dim=8, pub_offset_h=40 * 24, last_offset_h=40 * 24, headline_en="Old")
    store: dict[UUID, SimpleNamespace] = {c.id: c for c in (c1, c2, c3, c_mock, c_old)}
    session = _FakeClusterStoreSession(store)
    cache_stem = tmp_path / "sync_cache"

    # 1. Cold load fetches all 3 eligible clusters; manifest query is vector-free.
    idx, stats = await ClusterVectorIndex.sync_recent(
        session,  # type: ignore[arg-type]
        cutoff=cutoff,
        cache_stem=cache_stem,
    )
    assert stats == {"total": 3, "fetched": 3, "reused": 0, "removed": 0}
    assert session.queries[0][0] == 15
    assert "centroid_embedding" not in session.queries[0][1]
    assert "title_centroid_embedding" not in session.queries[0][1]
    assert session.queries[1][0] == 17
    idx.save_cache(cache_stem)

    # 2. Warm no-op from in-memory existing AND from disk cache: 0 vector fetches.
    session.queries.clear()
    idx, stats_mem = await ClusterVectorIndex.sync_recent(
        session,  # type: ignore[arg-type]
        cutoff=cutoff,
        existing=idx,
        cache_stem=cache_stem,
    )
    assert stats_mem == {"total": 3, "fetched": 0, "reused": 3, "removed": 0}
    assert len(session.queries) == 1

    session.queries.clear()
    idx_disk, stats_disk = await ClusterVectorIndex.sync_recent(
        session,  # type: ignore[arg-type]
        cutoff=cutoff,
        cache_stem=cache_stem,
    )
    assert stats_disk == {"total": 3, "fetched": 0, "reused": 3, "removed": 0}
    assert len(session.queries) == 1
    assert set(idx_disk._entries) == {c1.id, c2.id, c3.id}

    # 3. Added cluster -> 1 fetched, 3 reused.
    c4 = _row(idx_dim=10, headline_en="Delta")
    store[c4.id] = c4
    session.queries.clear()
    idx, stats_add = await ClusterVectorIndex.sync_recent(
        session,  # type: ignore[arg-type]
        cutoff=cutoff,
        existing=idx,
    )
    assert stats_add == {"total": 4, "fetched": 1, "reused": 3, "removed": 0}
    assert session.queries[1][2] == [c4.id]

    # 4. Updated cluster centroid + metadata -> 1 fetched, 3 reused.
    c2.centroid_embedding = _unit_vec(16, 12)
    c2.title_centroid_embedding = _unit_vec(16, 13)
    c2.headline_en = "Beta Revised"
    c2.current_revision_no = 2
    c2.updated_at = now
    session.queries.clear()
    idx, stats_upd = await ClusterVectorIndex.sync_recent(
        session,  # type: ignore[arg-type]
        cutoff=cutoff,
        existing=idx,
    )
    assert stats_upd == {"total": 4, "fetched": 1, "reused": 3, "removed": 0}
    assert session.queries[1][2] == [c2.id]
    updated_entry = idx.get_entry(c2.id)
    assert updated_entry is not None
    assert updated_entry.headline_en == "Beta Revised"
    assert updated_entry.has_title_vec is True
    assert updated_entry.current_revision_no == 2
    assert np.allclose(
        updated_entry.body_vec, np.asarray(c2.centroid_embedding, dtype=np.float32), atol=1e-6
    )

    # 5. Deleted / aged-out cluster -> 1 removed, 0 fetched.
    store.pop(c3.id)
    session.queries.clear()
    idx, stats_del = await ClusterVectorIndex.sync_recent(
        session,  # type: ignore[arg-type]
        cutoff=cutoff,
        existing=idx,
    )
    assert stats_del == {"total": 3, "fetched": 0, "reused": 3, "removed": 1}
    assert len(session.queries) == 1
    assert idx.get_entry(c3.id) is None

    # 6. Full parity with load_recent.
    full_idx = await ClusterVectorIndex.load_recent(session, cutoff=cutoff)  # type: ignore[arg-type]
    assert set(idx._entries) == set(full_idx._entries)
    for cid in full_idx._entries:
        e_sync = idx.get_entry(cid)
        e_full = full_idx.get_entry(cid)
        assert e_sync is not None and e_full is not None
        assert e_sync.headline_en == e_full.headline_en
        assert e_sync.current_revision_no == e_full.current_revision_no
        assert e_sync.has_title_vec == e_full.has_title_vec
        assert np.allclose(e_sync.body_vec, e_full.body_vec, atol=1e-6)
        assert np.allclose(e_sync.title_vec, e_full.title_vec, atol=1e-6)

    # 7. Chunked fetch (>200 IDs) batches into 200-item chunks.
    big_store = {c.id: c for c in (_row(idx_dim=i % 16, headline_en=f"C{i}") for i in range(205))}
    big_session = _FakeClusterStoreSession(big_store)
    big_idx, big_stats = await ClusterVectorIndex.sync_recent(
        big_session,  # type: ignore[arg-type]
        cutoff=cutoff,
    )
    assert big_stats == {"total": 205, "fetched": 205, "reused": 0, "removed": 0}
    chunk_queries = [q for q in big_session.queries if q[0] == 17]
    assert [len(q[2] or []) for q in chunk_queries] == [200, 5]


@pytest.mark.asyncio
async def test_worker_run_pipeline_once_sync_cache_and_rollback_invalidation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    art_id = uuid4()
    pending_art = SimpleNamespace(
        id=art_id,
        outlet_id="test-outlet",
        url="https://example.com/a1",
        title="Dhaka traffic update",
        title_norm="dhaka traffic update",
        title_clean_norm="dhaka traffic update",
        body="Traffic slowed across central Dhaka today.",
        body_norm="traffic slowed across central dhaka today.",
        body_quality="full",
        rss_categories=[],
        language="en",
        published_time=now,
        minhash_sig=compute_minhash_bytes(
            "dhaka traffic update", "traffic slowed across central dhaka today."
        ),
        pipeline_status="ingested",
        cluster_id=None,
        update_count=0,
        dense_embedding=None,
        title_embedding=None,
        content_type="news",
        is_wire_duplicate=False,
    )
    outlet_obj = _make_outlet("Sync Cache Outlet")

    class _FakeNested:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

    class _FakeSession:
        def __init__(self) -> None:
            self.is_active = True

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def execute(self, stmt):
            sql = str(stmt)
            if "JOIN outlets" in sql:
                return SimpleNamespace(
                    all=lambda: [(pending_art, outlet_obj)],
                    scalars=lambda: SimpleNamespace(all=lambda: []),
                )
            return SimpleNamespace(
                all=lambda: [],
                scalars=lambda: SimpleNamespace(all=lambda: []),
            )

        async def get(self, model, key):
            if model is NewsArticle and key == art_id:
                return pending_art
            return None

        def begin_nested(self):
            return _FakeNested()

        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

    async def _no_poll(*_a, **_kw):
        return []

    async def _no_hydrate(*_a, **_kw):
        return None

    async def _no_prune(_sess):
        return {}

    async def _zero_spend(_sess):
        return 0.0

    async def _no_dev_events(*_a, **_kw):
        return {"promoted_events": 0, "updated_events": 0, "retired_events": 0}

    sample_entry_cluster = SimpleNamespace(
        id=uuid4(),
        centroid_embedding=_unit_vec(1024, 1),
        title_centroid_embedding=None,
        published_time=now - timedelta(hours=1),
        last_article_time=now - timedelta(hours=1),
        created_at=now - timedelta(hours=1),
        updated_at=now - timedelta(hours=1),
        current_revision_no=1,
        content_type="news",
        is_seeded_mock=False,
    )

    async def _fake_sync_recent(_cls, _session, *, cutoff, existing=None, cache_stem=None):
        del cutoff, cache_stem
        idx = existing if existing is not None else ClusterVectorIndex()
        idx.upsert(sample_entry_cluster)
        return idx, {"total": len(idx), "fetched": 1, "reused": 0, "removed": 0}

    async def _fake_process_article(*_a, **_kw):
        pending_art.pipeline_status = "filtered"

    empty_gaz = GeoGazetteer([], [], [], [], [], [])
    events: list[object] = []

    monkeypatch.setattr(worker, "AsyncSessionLocal", lambda: _FakeSession())
    monkeypatch.setattr(worker, "poll_due_outlets", _no_poll)
    monkeypatch.setattr(worker, "hydrate_model_quota_state", _no_hydrate)
    monkeypatch.setattr(worker, "reset_pair_verifier_tick_counters", lambda: None)
    monkeypatch.setattr(worker, "prune_stale_storage", _no_prune)
    monkeypatch.setattr(
        worker,
        "prune_archived_event_vectors",
        lambda *_a, **_kw: asyncio.sleep(0, result=0),
    )
    monkeypatch.setattr(worker, "get_today_llm_spend_usd", _zero_spend)
    monkeypatch.setattr(worker, "sync_developing_events", _no_dev_events)
    monkeypatch.setattr(worker, "_process_single_article", _fake_process_article)
    monkeypatch.setattr(worker, "_VECTOR_INDEX_MIN_PENDING", 1)
    monkeypatch.setattr(worker.settings, "VECTOR_INDEX_CACHE_DIR", tmp_path)
    monkeypatch.setattr(worker.settings, "VECTOR_INDEX_CACHE_ENABLED", True)
    monkeypatch.setattr(
        worker.GeoGazetteer,
        "from_db",
        classmethod(lambda _cls, _s: asyncio.sleep(0, result=empty_gaz)),
    )
    monkeypatch.setattr(ClusterVectorIndex, "sync_recent", classmethod(_fake_sync_recent))
    monkeypatch.setattr(worker, "emit", events.append)

    shared_idx = ClusterVectorIndex()
    embedder = SimpleNamespace(encode=lambda texts: [_unit_vec(1024, 0) for _ in texts])
    await worker.run_pipeline_once(
        embedder=embedder,  # type: ignore[arg-type]
        ner=NullLocationNer(),
        verifier=SimpleNamespace(),  # type: ignore[arg-type]
        cluster_index=shared_idx,
        run_alerts=False,
    )

    stem = vector_index_cache_path(worker.settings.PG_DSN, tmp_path)
    assert not Path(f"{stem}.meta.json").exists()
    assert Path(f"{stem}.npz").is_file()
    assert len(shared_idx) == 1
    sync_done = [
        ev
        for ev in events
        if getattr(ev, "job_id", None) == "init:cluster_index"
        and getattr(ev, "status", None) == "done"
    ]
    assert len(sync_done) == 1
    assert "fetched=1 reused=0 removed=0" in (getattr(sync_done[0], "detail", "") or "")

    # Now simulate rollback invalidation: disk cache must not be updated and shared_idx cleared.
    Path(f"{stem}.npz").unlink()
    pending_art.pipeline_status = "ingested"

    async def _failing_commit_chunk(*_a, **_kw):
        return None

    monkeypatch.setattr(worker, "_commit_article_chunk", _failing_commit_chunk)
    await worker.run_pipeline_once(
        embedder=embedder,  # type: ignore[arg-type]
        ner=NullLocationNer(),
        verifier=SimpleNamespace(),  # type: ignore[arg-type]
        cluster_index=shared_idx,
        run_alerts=False,
    )
    assert not Path(f"{stem}.meta.json").exists()
    assert not Path(f"{stem}.npz").exists()
    assert len(shared_idx) == 0
    assert shared_idx._dirty is True


@pytest.mark.asyncio
async def test_poll_due_outlets_batches_article_inserts_in_bulk(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Inserting 25 new articles across 5 outlets must execute <= 2 bulk INSERT statements."""
    from unittest.mock import AsyncMock, MagicMock

    from sqlalchemy.dialects import postgresql

    from app.db.models import FeedFrontier
    from app.db.repositories import hash_url
    from app.pipeline import ingest
    from app.pipeline.ingest import _FeedCandidate, _FetchedArticle, poll_due_outlets

    now_utc = datetime.now(UTC)
    outlets = [
        Outlet(
            id=f"bulk-outlet-{i}",
            name_en=f"Bulk Outlet {i}",
            name_bn=f"বাল্ক আউটলেট {i}",
            domain=f"bulk{i}.example.com",
            feed_url=f"https://bulk{i}.example.com/rss.xml",
            feed_type="rss",
            language="en",
            scope="national",
            is_active=True,
            poll_interval_minutes=15,
            last_polled_at=None,
            consecutive_failures=0,
            rate_limit_rpm=60,
        )
        for i in range(5)
    ]

    frontier_by_outlet: dict[str, list[FeedFrontier]] = {}
    fetched_by_url: dict[str, _FetchedArticle] = {}
    for o_idx, outlet in enumerate(outlets):
        rows: list[FeedFrontier] = []
        for a_idx in range(5):
            url = f"https://bulk{o_idx}.example.com/story-{a_idx}"
            rows.append(
                FeedFrontier(
                    url_hash=hash_url(url),
                    outlet_id=outlet.id,
                    url=url,
                    title=f"Story {o_idx}-{a_idx}",
                    published_hint=now_utc,
                    lastmod_hint=None,
                    rss_categories=[],
                    status="queued",
                    attempts=0,
                    discovered_at=now_utc,
                    next_retry_at=now_utc,
                )
            )
            fetched_by_url[url] = _FetchedArticle(
                outlet_id=outlet.id,
                url=url,
                title=f"Story {o_idx}-{a_idx}",
                title_norm=f"story {o_idx}-{a_idx}",
                body="Dhaka news body text for bulk insert test.",
                body_norm="dhaka news body text for bulk insert test.",
                raw_html_zstd=None,
                language="en",
                published_time=now_utc,
                minhash_sig=b"\x01" * 16,
                is_filtered=(o_idx == 4 and a_idx == 4),
            )
        frontier_by_outlet[outlet.id] = rows

    insert_sqls: list[str] = []
    inserted_ids_by_url: dict[str, UUID] = {}
    tx_open = False
    tx_open_during_http: list[str] = []

    class _FakeRes:
        def __init__(self, rows: list[Any]) -> None:
            self._rows = rows

        def scalars(self) -> SimpleNamespace:
            return SimpleNamespace(all=lambda: self._rows)

        def all(self) -> list[Any]:
            return self._rows

    async def _fake_execute(stmt: Any, *_args: Any, **_kwargs: Any) -> _FakeRes:
        nonlocal tx_open
        tx_open = True
        sql_str = str(stmt.compile(dialect=postgresql.dialect()))
        if "FROM outlets" in sql_str:
            return _FakeRes(outlets)
        if "INSERT INTO news_articles" in sql_str:
            insert_sqls.append(sql_str)
            compiled = stmt.compile(dialect=postgresql.dialect())
            params = compiled.params or {}
            urls_in_stmt = [
                v
                for k, v in params.items()
                if k.startswith("url") and isinstance(v, str) and v in fetched_by_url
            ]
            ids_in_stmt = [
                v
                for k, v in params.items()
                if k.startswith("id") and isinstance(v, UUID)
            ]
            paired: list[tuple[UUID, str]] = []
            for cid, curl in zip(ids_in_stmt, urls_in_stmt, strict=False):
                inserted_ids_by_url[curl] = cid
                paired.append((cid, curl))
            return _FakeRes(paired)
        return _FakeRes([])

    async def _fake_commit() -> None:
        nonlocal tx_open
        tx_open = False

    session = MagicMock()
    session.execute = AsyncMock(side_effect=_fake_execute)
    session.flush = AsyncMock()
    session.commit = AsyncMock(side_effect=_fake_commit)
    session.rollback = AsyncMock(side_effect=_fake_commit)
    session.in_transaction = MagicMock(side_effect=lambda: tx_open)

    async def _fake_collect(_client: Any, _lim: Any, outlet: Outlet, *_a: Any, **_kw: Any):
        if tx_open:
            tx_open_during_http.append(f"collect:{outlet.id}")
        cands = [
            _FeedCandidate(
                url=r.url,
                title=r.title or "",
                published_time=now_utc,
                rss_snippet="",
            )
            for r in frontier_by_outlet[outlet.id]
        ]
        return (True, '"etag"', None, cands)

    async def _fake_fetch(
        _client: Any,
        _lim: Any,
        _outlet: Outlet,
        cand: _FeedCandidate,
        **_kw: Any,
    ):
        if tx_open:
            tx_open_during_http.append(f"fetch:{cand.url}")
        return fetched_by_url[cand.url]

    async def _fake_enqueue(*_a: Any, **_kw: Any) -> int:
        nonlocal tx_open
        tx_open = True
        return 5

    async def _fake_dequeue(_sess: Any, outlet_id: str, _limit: int, **_kw: Any):
        nonlocal tx_open
        tx_open = True
        return frontier_by_outlet[outlet_id]

    async def _fake_noop_async(*_a: Any, **_kw: Any) -> int:
        return 0

    monkeypatch.setattr(ingest, "_collect_outlet_candidates", _fake_collect)
    monkeypatch.setattr(ingest, "_fetch_and_build_article", _fake_fetch)
    monkeypatch.setattr(ingest, "_fetch_existing_urls", AsyncMock(return_value=set()))
    monkeypatch.setattr(ingest, "enqueue_feed_frontier_candidates", _fake_enqueue)
    monkeypatch.setattr(ingest, "dequeue_feed_frontier_batch", _fake_dequeue)
    monkeypatch.setattr(ingest, "upsert_seen_urls", _fake_noop_async)
    monkeypatch.setattr(ingest, "mark_feed_frontier_fetched", _fake_noop_async)
    monkeypatch.setattr(ingest, "mark_feed_frontier_failed_or_retry", _fake_noop_async)
    monkeypatch.setattr(ingest, "emit", lambda *_a, **_kw: None)

    inserted = await poll_due_outlets(session, force_all=True, max_articles_per_outlet=10)

    assert len(insert_sqls) <= 2, f"Expected <=2 bulk INSERTs, got {len(insert_sqls)}"
    assert len(insert_sqls) == 1
    assert "RETURNING news_articles.id, news_articles.url" in insert_sqls[0]
    assert len(inserted) == 24
    assert tx_open_during_http == []


@pytest.mark.asyncio
async def test_run_pipeline_once_closes_db_session_during_embed_encoding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Zero DB sessions may be open while BgeM3Embedder.encode runs on CPU."""
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    art_id = uuid4()
    outlet_obj = _make_outlet("No Session ML Outlet")
    pending_art = SimpleNamespace(
        id=art_id,
        outlet_id=outlet_obj.id,
        url="https://example.com/ml-1",
        title="Major power outage reported in Dhaka",
        title_norm="major power outage reported in dhaka",
        title_clean_norm="major power outage reported in dhaka",
        body="Electricity supply was disrupted across parts of Dhaka on Sunday morning.",
        body_norm="electricity supply was disrupted across parts of dhaka on sunday morning.",
        body_quality="full",
        rss_categories=[],
        language="en",
        published_time=now,
        minhash_sig=compute_minhash_bytes(
            "major power outage reported in dhaka",
            "electricity supply was disrupted across parts of dhaka on sunday morning.",
        ),
        pipeline_status="ingested",
        cluster_id=None,
        update_count=0,
        dense_embedding=None,
        title_embedding=None,
        content_type="news",
        is_wire_duplicate=False,
    )

    active_sessions = 0
    sessions_open_during_encode: list[int] = []

    class _FakeNested:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

    class _FakeSession:
        def __init__(self) -> None:
            self.is_active = True

        async def __aenter__(self):
            nonlocal active_sessions
            active_sessions += 1
            return self

        async def __aexit__(self, exc_type, exc, tb):
            nonlocal active_sessions
            active_sessions -= 1
            return False

        async def execute(self, stmt):
            sql = str(stmt)
            if "JOIN outlets" in sql:
                return SimpleNamespace(all=lambda: [(pending_art, outlet_obj)])
            return SimpleNamespace(all=lambda: [], scalars=lambda: SimpleNamespace(all=lambda: []))

        async def get(self, model, key):
            if model is NewsArticle and key == art_id:
                return pending_art
            return None

        def begin_nested(self):
            return _FakeNested()

        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

    class _TrackingEmbedder:
        active_backend = "mock"

        def encode(self, texts: list[str]) -> list[list[float]]:
            sessions_open_during_encode.append(active_sessions)
            return [_unit_vec(1024, 0) for _ in texts]

    async def _noop(*_a, **_kw):
        return []

    async def _noop_none(*_a, **_kw):
        return None

    async def _noop_dict(*_a, **_kw):
        return {}

    async def _noop_zero(*_a, **_kw):
        return 0

    async def _noop_float(*_a, **_kw):
        return 0.0

    async def _fake_process(*_a, **_kw):
        pending_art.pipeline_status = "filtered"

    empty_gaz = GeoGazetteer([], [], [], [], [], [])
    monkeypatch.setattr(worker, "AsyncSessionLocal", lambda: _FakeSession())
    monkeypatch.setattr(worker, "poll_due_outlets", _noop)
    monkeypatch.setattr(worker, "hydrate_model_quota_state", _noop_none)
    monkeypatch.setattr(worker, "reset_pair_verifier_tick_counters", lambda: None)
    monkeypatch.setattr(worker, "prune_stale_storage", _noop_dict)
    monkeypatch.setattr(worker, "prune_archived_event_vectors", _noop_zero)
    monkeypatch.setattr(worker, "get_today_llm_spend_usd", _noop_float)
    monkeypatch.setattr(worker, "sync_developing_events", _noop_dict)
    monkeypatch.setattr(worker, "_process_single_article", _fake_process)
    monkeypatch.setattr(
        worker.GeoGazetteer,
        "from_db",
        classmethod(lambda _cls, _s: asyncio.sleep(0, result=empty_gaz)),
    )
    monkeypatch.setattr(worker, "emit", lambda *_a, **_kw: None)

    await worker.run_pipeline_once(
        embedder=_TrackingEmbedder(),  # type: ignore[arg-type]
        ner=NullLocationNer(),
        verifier=SimpleNamespace(),  # type: ignore[arg-type]
        run_alerts=False,
    )

    assert sessions_open_during_encode, "Expected embedder.encode to be called"
    assert all(count == 0 for count in sessions_open_during_encode), (
        f"Expected 0 DB sessions open during BGE-M3 encode, got {sessions_open_during_encode}"
    )


def test_cluster_vector_index_single_file_atomic_cache_detects_digest_mismatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import os

    now = datetime(2026, 6, 1, 10, 0, tzinfo=UTC)
    v_bn = _unit_vec(16, 1)
    v_en = _unit_vec(16, 2)
    t_bn = _unit_vec(16, 3)
    t_en = _unit_vec(16, 4)
    c1 = SimpleNamespace(
        id=uuid4(),
        centroid_embedding=_unit_vec(16, 0),
        title_centroid_embedding=_unit_vec(16, 5),
        published_time=now - timedelta(hours=2),
        last_article_time=now - timedelta(minutes=30),
        created_at=now - timedelta(hours=2),
        updated_at=now - timedelta(minutes=10),
        current_revision_no=2,
        district_id="BD3026",
        upazila_id="BD302601",
        location_precision="Upazila",
        mentioned_district_ids=["BD3026"],
        cluster_languages=["bn", "en"],
        headline_en="River bank erosion worsens",
        headline_bn="নদীভাঙন তীব্র হয়েছে",
        summary_en="Homes damaged along river.",
        summary_bn="নদী তীরে ঘরবাড়ি ক্ষতিগ্রস্ত।",
        content_type="news",
        is_seeded_mock=False,
    )
    originals = [
        SimpleNamespace(
            language="bn",
            dense_embedding=v_bn,
            title_embedding=t_bn,
            is_wire_duplicate=False,
        ),
        SimpleNamespace(
            language="en",
            dense_embedding=v_en,
            title_embedding=t_en,
            is_wire_duplicate=False,
        ),
    ]

    idx = ClusterVectorIndex()
    idx.upsert(c1, originals=originals)
    stem = tmp_path / "single_atomic"
    npz_path = Path(f"{stem}.npz")
    meta_sidecar = Path(f"{stem}.meta.json")

    call_order: list[str] = []
    real_fsync = os.fsync
    real_replace = os.replace

    def _spy_fsync(fd: int) -> None:
        call_order.append("fsync")
        real_fsync(fd)

    def _spy_replace(src: str | Path, dst: str | Path) -> None:
        call_order.append("replace")
        real_replace(src, dst)

    monkeypatch.setattr(os, "fsync", _spy_fsync)
    monkeypatch.setattr(os, "replace", _spy_replace)

    idx.save_cache(stem)
    assert npz_path.is_file()
    assert not meta_sidecar.exists()
    assert call_order == ["fsync", "replace"]

    # Unchanged generation must skip rewriting the .npz file.
    call_order.clear()
    idx.save_cache(stem)
    assert call_order == []

    # Verify embedded metadata & SHA-256 keys inside single .npz.
    with np.load(npz_path, allow_pickle=False) as archive:
        assert "meta_json" in archive.files
        assert "vectors_sha256" in archive.files
        raw_arrays = {k: archive[k].copy() for k in archive.files}

    # Valid round-trip preserves v2 sub-centroids and counts.
    loaded = ClusterVectorIndex.load_cache(stem)
    assert loaded is not None
    e1 = loaded.get_entry(c1.id)
    assert e1 is not None
    assert e1.count_bn == 1 and e1.count_en == 1
    assert e1.centroid_bn is not None and np.allclose(e1.centroid_bn, v_bn, atol=1e-6)
    assert e1.centroid_en is not None and np.allclose(e1.centroid_en, v_en, atol=1e-6)
    assert e1.title_centroid_bn is not None and np.allclose(
        e1.title_centroid_bn, t_bn, atol=1e-6
    )
    assert e1.title_centroid_en is not None and np.allclose(
        e1.title_centroid_en, t_en, atol=1e-6
    )

    # Corrupting a vector float invalidates SHA-256 digest.
    tampered_vec_stem = tmp_path / "tampered_vec"
    tampered_arrays = {k: v.copy() for k, v in raw_arrays.items()}
    tampered_arrays["body_mat"][0, 0] += 0.25
    with open(f"{tampered_vec_stem}.npz", "wb") as f:
        np.savez(f, **tampered_arrays)
    assert ClusterVectorIndex.load_cache(tampered_vec_stem) is None

    # Dropping meta_json inside .npz fails cleanly.
    no_meta_stem = tmp_path / "no_meta"
    no_meta_arrays = {k: v for k, v in raw_arrays.items() if k != "meta_json"}
    with open(f"{no_meta_stem}.npz", "wb") as f:
        np.savez(f, **no_meta_arrays)
    assert ClusterVectorIndex.load_cache(no_meta_stem) is None

    # Dropping vectors_sha256 inside .npz fails cleanly.
    no_sha_stem = tmp_path / "no_sha"
    no_sha_arrays = {k: v for k, v in raw_arrays.items() if k != "vectors_sha256"}
    with open(f"{no_sha_stem}.npz", "wb") as f:
        np.savez(f, **no_sha_arrays)
    assert ClusterVectorIndex.load_cache(no_sha_stem) is None

    # Tampered meta_json version / malformed JSON / row mismatch fails cleanly.
    bad_ver_stem = tmp_path / "bad_ver_embedded"
    bad_ver_meta = json.loads(raw_arrays["meta_json"].tobytes().decode("utf-8"))
    bad_ver_meta["version"] = 999
    bad_ver_arrays = dict(raw_arrays)
    bad_ver_arrays["meta_json"] = np.frombuffer(
        json.dumps(bad_ver_meta).encode("utf-8"), dtype=np.uint8
    )
    with open(f"{bad_ver_stem}.npz", "wb") as f:
        np.savez(f, **bad_ver_arrays)
    assert ClusterVectorIndex.load_cache(bad_ver_stem) is None


def test_cluster_vector_index_does_not_restack_full_matrix_on_every_upsert(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    idx = ClusterVectorIndex()

    stack_calls = 0
    real_stack = np.stack

    def _counting_stack(*args, **kwargs):
        nonlocal stack_calls
        stack_calls += 1
        return real_stack(*args, **kwargs)

    monkeypatch.setattr(np, "stack", _counting_stack)

    inserted_ids: list[UUID] = []
    for i in range(40):
        c = SimpleNamespace(
            id=uuid4(),
            centroid_embedding=_unit_vec(16, i % 16),
            title_centroid_embedding=_unit_vec(16, (i + 3) % 16),
            published_time=now - timedelta(hours=1),
            last_article_time=now - timedelta(minutes=i),
            created_at=now - timedelta(hours=1),
            updated_at=now - timedelta(minutes=i),
            current_revision_no=1,
            district_id="BD3026",
            upazila_id=None,
            location_precision="District-wide",
            mentioned_district_ids=["BD3026"],
            cluster_languages=["en"],
            headline_en=f"Event {i}",
            headline_bn="",
            summary_en=f"Summary {i}",
            summary_bn="",
            content_type="news",
            is_seeded_mock=False,
        )
        idx.upsert(c)
        inserted_ids.append(c.id)
        matches = idx.search_matching_candidates(
            c.centroid_embedding,
            c.title_centroid_embedding,
            now - timedelta(days=1),
            now + timedelta(hours=1),
            max_dist=0.5,
        )
        assert matches

    assert stack_calls == 0
    assert len(idx) == 40
    assert idx._capacity == 64

    # Entry views share backing buffer memory without duplicate vector copies.
    for cid in inserted_ids[:5]:
        entry = idx.get_entry(cid)
        assert entry is not None
        assert np.shares_memory(entry.body_vec, idx._body_buf)
        assert np.shares_memory(entry.title_vec, idx._title_buf)

    # Swap-with-last remove preserves remaining entries and search accuracy.
    removed_id = inserted_ids[0]
    last_id = inserted_ids[-1]
    idx.remove(removed_id)
    assert len(idx) == 39
    assert idx.get_entry(removed_id) is None
    last_entry = idx.get_entry(last_id)
    assert last_entry is not None
    assert np.allclose(last_entry.body_vec, np.asarray(_unit_vec(16, 39 % 16), dtype=np.float32))
    assert np.shares_memory(last_entry.body_vec, idx._body_buf)
    assert stack_calls == 0


def test_non_finite_guards_in_embedder_cosine_and_centroids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys

    from app.pipeline.dedup_cluster import (
        ONNX_INT8_MODEL_FILENAME,
        BgeM3Embedder,
        cosine_similarity,
        update_centroid,
    )

    nan_vec = [float("nan"), 1.0, 0.0, 0.0]
    inf_vec = [float("inf"), 1.0, 0.0, 0.0]
    unit = [1.0, 0.0, 0.0, 0.0]

    assert cosine_similarity(nan_vec, unit) == 0.0
    assert cosine_similarity(unit, inf_vec) == 0.0

    # update_centroid must never poison an existing finite centroid.
    kept = update_centroid(unit, nan_vec, 3)
    assert np.all(np.isfinite(kept))
    assert np.allclose(kept, unit, atol=1e-6)
    zeroed = update_centroid(None, inf_vec, 0)
    assert np.all(np.isfinite(zeroed))

    # _compute_mean_centroid skips non-finite vectors.
    mean = worker._compute_mean_centroid([nan_vec, inf_vec, unit])
    assert mean is not None
    assert np.all(np.isfinite(mean))
    assert np.allclose(mean, unit, atol=1e-6)
    assert worker._compute_mean_centroid([nan_vec, inf_vec]) is None

    # BgeM3Embedder._encode_onnx sanitizes non-finite model output and bounds threads.
    (tmp_path / ONNX_INT8_MODEL_FILENAME).write_bytes(b"stub")
    captured_opts: list[SimpleNamespace] = []

    class _FakeTokenizer:
        @classmethod
        def from_pretrained(cls, _path: str, *, local_files_only: bool = False):
            assert local_files_only is True
            return cls()

        def __call__(self, texts, **_kw):
            return {"input_ids": np.zeros((len(texts), 2), dtype=np.int64)}

    class _FakeOrtSession:
        def __init__(self, _model_path: str, *, sess_options, providers):
            _ = providers
            captured_opts.append(sess_options)

        def get_inputs(self):
            return [SimpleNamespace(name="input_ids")]

        def run(self, _names, _inputs):
            out = np.array([[float("nan"), float("inf"), 3.0, 4.0]], dtype=np.float32)
            return [out]

    monkeypatch.setitem(sys.modules, "transformers", SimpleNamespace(AutoTokenizer=_FakeTokenizer))
    monkeypatch.setitem(
        sys.modules,
        "onnxruntime",
        SimpleNamespace(
            SessionOptions=lambda: SimpleNamespace(),
            InferenceSession=_FakeOrtSession,
        ),
    )
    emb = BgeM3Embedder(backend="onnx_int8", onnx_dir=tmp_path)
    res = emb.encode(["hello"])
    assert len(res) == 1
    assert np.all(np.isfinite(res[0]))
    assert np.isclose(np.linalg.norm(res[0]), 1.0, atol=1e-5)
    assert captured_opts[0].intra_op_num_threads >= 1
    assert captured_opts[0].intra_op_num_threads <= 4


@pytest.mark.asyncio
async def test_wire_dedup_preload_clamps_cutoff_and_drops_body_norm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app.pipeline.dedup_cluster import WireDedupIndex, _WireEntry

    assert "body_norm" not in _WireEntry.__dataclass_fields__

    old_pub = datetime.now(UTC) - timedelta(days=30)
    pending_art = SimpleNamespace(
        id=uuid4(),
        outlet_id="test-outlet",
        url="https://example.com/old",
        title="Old Dhaka fire report",
        title_norm="old dhaka fire report",
        title_clean_norm="old dhaka fire report",
        body="A fire broke out in old Dhaka yesterday night.",
        body_norm="a fire broke out in old dhaka yesterday night.",
        body_quality="full",
        rss_categories=[],
        language="en",
        published_time=old_pub,
        minhash_sig=compute_minhash_bytes(
            "old dhaka fire report", "a fire broke out in old dhaka yesterday night."
        ),
        pipeline_status="ingested",
        cluster_id=None,
        update_count=0,
        dense_embedding=None,
        title_embedding=None,
        content_type="news",
        is_wire_duplicate=False,
    )
    outlet_obj = _make_outlet("Clamp Outlet")
    captured_cutoffs: list[datetime] = []
    captured_sqls: list[str] = []

    class _FakeSession:
        is_active = True

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_a):
            return False

        async def execute(self, stmt):
            sql = str(stmt)
            if "JOIN outlets" in sql:
                return SimpleNamespace(
                    all=lambda: [(pending_art, outlet_obj)],
                    scalars=lambda: SimpleNamespace(all=lambda: []),
                )
            if "pipeline_status =" in sql and "minhash_sig !=" in sql:
                captured_sqls.append(sql)
                compiled = stmt.compile()
                for val in compiled.params.values():
                    if isinstance(val, datetime):
                        captured_cutoffs.append(val)
            return SimpleNamespace(
                all=lambda: [],
                scalars=lambda: SimpleNamespace(all=lambda: []),
            )

        async def get(self, _model, _key):
            return pending_art

        def begin_nested(self):
            class _N:
                async def __aenter__(self):
                    return self

                async def __aexit__(self, *_a):
                    return False

            return _N()

        async def commit(self):
            return None

        async def rollback(self):
            return None

    async def _noop_list(*_a, **_kw):
        return []

    async def _noop_none(*_a, **_kw):
        return None

    async def _noop_dict(*_a, **_kw):
        return {}

    async def _noop_zero(*_a, **_kw):
        return 0

    async def _noop_float(*_a, **_kw):
        return 0.0

    async def _fake_process(*_a, **_kw):
        pending_art.pipeline_status = "filtered"

    empty_gaz = GeoGazetteer([], [], [], [], [], [])
    monkeypatch.setattr(worker, "AsyncSessionLocal", lambda: _FakeSession())
    monkeypatch.setattr(worker, "poll_due_outlets", _noop_list)
    monkeypatch.setattr(worker, "hydrate_model_quota_state", _noop_none)
    monkeypatch.setattr(worker, "reset_pair_verifier_tick_counters", lambda: None)
    monkeypatch.setattr(worker, "prune_stale_storage", _noop_dict)
    monkeypatch.setattr(worker, "prune_archived_event_vectors", _noop_zero)
    monkeypatch.setattr(worker, "get_today_llm_spend_usd", _noop_float)
    monkeypatch.setattr(worker, "sync_developing_events", _noop_dict)
    monkeypatch.setattr(worker, "_process_single_article", _fake_process)
    monkeypatch.setattr(
        worker.GeoGazetteer,
        "from_db",
        classmethod(lambda _cls, _s: asyncio.sleep(0, result=empty_gaz)),
    )
    monkeypatch.setattr(worker, "emit", lambda *_a, **_kw: None)

    before_run = datetime.now(UTC)
    await worker.run_pipeline_once(
        embedder=SimpleNamespace(encode=lambda texts: [_unit_vec(1024, 0) for _ in texts]),  # type: ignore[arg-type]
        ner=NullLocationNer(),
        verifier=SimpleNamespace(),  # type: ignore[arg-type]
        run_alerts=False,
    )
    assert captured_sqls
    assert "minhash_sig !=" in captured_sqls[0]
    assert captured_cutoffs
    # Clamped lower bound must be near (now - 7d - 48h) = now - 9d, NOT old_pub - 48h = now - 32d.
    expected_floor = before_run - timedelta(days=9, minutes=5)
    assert captured_cutoffs[0] >= expected_floor

    lsh = WireDedupIndex()
    lsh.add_article(
        uuid4(),
        pending_art.minhash_sig,
        pending_art.published_time,
        outlet_id="test-outlet",
        title_clean_norm=pending_art.title_clean_norm,
        body_quality="full",
        body_norm=pending_art.body_norm,
    )
    assert len(lsh) == 1
    entry = next(iter(lsh._entries.values()))
    assert not hasattr(entry, "body_norm")
    assert entry.fourgrams


@pytest.mark.asyncio
async def test_worker_syncs_cluster_index_on_small_tick_when_shared_index_alive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    pending_art = SimpleNamespace(
        id=uuid4(),
        outlet_id="test-outlet",
        url="https://example.com/small",
        title="Small tick update",
        title_norm="small tick update",
        title_clean_norm="small tick update",
        body="Single article pending on a quiet tick.",
        body_norm="single article pending on a quiet tick.",
        body_quality="full",
        rss_categories=[],
        language="en",
        published_time=now,
        minhash_sig=compute_minhash_bytes(
            "small tick update", "single article pending on a quiet tick."
        ),
        pipeline_status="ingested",
        cluster_id=None,
        update_count=0,
        dense_embedding=None,
        title_embedding=None,
        content_type="news",
        is_wire_duplicate=False,
    )
    outlet_obj = _make_outlet("Small Tick Outlet")
    sync_calls = 0
    save_calls = 0

    class _FakeSession:
        is_active = True

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_a):
            return False

        async def execute(self, stmt):
            if "JOIN outlets" in str(stmt):
                return SimpleNamespace(
                    all=lambda: [(pending_art, outlet_obj)],
                    scalars=lambda: SimpleNamespace(all=lambda: []),
                )
            return SimpleNamespace(
                all=lambda: [],
                scalars=lambda: SimpleNamespace(all=lambda: []),
            )

        async def get(self, _model, _key):
            return pending_art

        def begin_nested(self):
            class _N:
                async def __aenter__(self):
                    return self

                async def __aexit__(self, *_a):
                    return False

            return _N()

        async def commit(self):
            return None

        async def rollback(self):
            return None

    async def _noop_list(*_a, **_kw):
        return []

    async def _noop_none(*_a, **_kw):
        return None

    async def _noop_dict(*_a, **_kw):
        return {}

    async def _noop_zero(*_a, **_kw):
        return 0

    async def _noop_float(*_a, **_kw):
        return 0.0

    async def _fake_process(*_a, **_kw):
        pending_art.pipeline_status = "filtered"

    shared_idx = ClusterVectorIndex()
    shared_idx.upsert(
        SimpleNamespace(
            id=uuid4(),
            centroid_embedding=_unit_vec(1024, 1),
            title_centroid_embedding=None,
            published_time=now - timedelta(hours=1),
            last_article_time=now - timedelta(hours=1),
            created_at=now - timedelta(hours=1),
            updated_at=now - timedelta(hours=1),
            current_revision_no=1,
            content_type="news",
            is_seeded_mock=False,
        )
    )
    stem = vector_index_cache_path(worker.settings.PG_DSN, tmp_path)
    shared_idx.save_cache(stem)

    orig_save = ClusterVectorIndex.save_cache

    def _spy_save(self, cache_stem: Path) -> None:
        nonlocal save_calls
        save_calls += 1
        orig_save(self, cache_stem)

    async def _fake_sync(_cls, _session, *, cutoff, existing=None, cache_stem=None):
        nonlocal sync_calls
        del cutoff, cache_stem
        sync_calls += 1
        idx = existing if existing is not None else ClusterVectorIndex()
        return idx, {"total": len(idx), "fetched": 0, "reused": len(idx), "removed": 0}

    empty_gaz = GeoGazetteer([], [], [], [], [], [])
    monkeypatch.setattr(worker, "AsyncSessionLocal", lambda: _FakeSession())
    monkeypatch.setattr(worker, "poll_due_outlets", _noop_list)
    monkeypatch.setattr(worker, "hydrate_model_quota_state", _noop_none)
    monkeypatch.setattr(worker, "reset_pair_verifier_tick_counters", lambda: None)
    monkeypatch.setattr(worker, "prune_stale_storage", _noop_dict)
    monkeypatch.setattr(worker, "prune_archived_event_vectors", _noop_zero)
    monkeypatch.setattr(worker, "get_today_llm_spend_usd", _noop_float)
    monkeypatch.setattr(worker, "sync_developing_events", _noop_dict)
    monkeypatch.setattr(worker, "_process_single_article", _fake_process)
    monkeypatch.setattr(worker, "_VECTOR_INDEX_MIN_PENDING", 8)
    monkeypatch.setattr(worker.settings, "VECTOR_INDEX_CACHE_DIR", tmp_path)
    monkeypatch.setattr(worker.settings, "VECTOR_INDEX_CACHE_ENABLED", True)
    monkeypatch.setattr(
        worker.GeoGazetteer,
        "from_db",
        classmethod(lambda _cls, _s: asyncio.sleep(0, result=empty_gaz)),
    )
    monkeypatch.setattr(ClusterVectorIndex, "sync_recent", classmethod(_fake_sync))
    monkeypatch.setattr(ClusterVectorIndex, "save_cache", _spy_save)
    monkeypatch.setattr(worker, "emit", lambda *_a, **_kw: None)

    await worker.run_pipeline_once(
        embedder=SimpleNamespace(encode=lambda texts: [_unit_vec(1024, 0) for _ in texts]),  # type: ignore[arg-type]
        ner=NullLocationNer(),
        verifier=SimpleNamespace(),  # type: ignore[arg-type]
        cluster_index=shared_idx,
        run_alerts=False,
    )
    assert sync_calls == 1
    assert save_calls == 0
