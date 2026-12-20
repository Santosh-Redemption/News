"""Tests for STORE_RAW_HTML gating and end-of-tick storage retention pruning."""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock

import pytest

from app.config import Settings, settings
from app.pipeline.ingest import _FeedCandidate, _fetch_and_build_article
from app.worker import prune_stale_storage


def test_storage_retention_defaults() -> None:
    """Default Settings disable raw HTML archiving and set bounded retention windows."""
    cfg = Settings(DATABASE_URL="postgresql://postgres:postgres@localhost:5433/postgres")
    assert cfg.STORE_RAW_HTML is False
    assert cfg.PRUNE_ARTICLE_RETENTION_HOURS == 72
    assert cfg.PRUNE_OUTBOX_RETENTION_HOURS == 48
    assert cfg.PRUNE_CLUSTER_VECTOR_RETENTION_DAYS == 30


@pytest.mark.asyncio
async def test_fetch_skips_raw_html_zstd_when_disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    """_fetch_and_build_article omits raw_html_zstd unless STORE_RAW_HTML is enabled."""
    outlet = MagicMock()
    outlet.id = "prothomalo"
    outlet.language = "bn"
    outlet.name_en = "Prothom Alo"
    outlet.name_bn = "প্রথম আলো"
    outlet.domain = "prothomalo.com"
    outlet.base_url = "https://www.prothomalo.com"

    outlet.feed_type = "rss"
    outlet.rate_limit_rpm = 60

    cand = _FeedCandidate(
        url="https://www.prothomalo.com/bangladesh/test-story",
        title="ঢাকায় নতুন সড়ক উদ্বোধন",
        published_time=datetime(2026, 12, 8, 1, 0, tzinfo=UTC),
        rss_snippet="ঢাকায় নতুন সড়ক উদ্বোধন করা হয়েছে আজ সকালে।",
    )
    body_para = "ঢাকায় নতুন সড়ক উদ্বোধন করা হয়েছে। " * 10
    html_text = (
        "<html><head><title>ঢাকায় নতুন সড়ক উদ্বোধন</title></head>"
        f"<body><article><p>{body_para}</p></article></body></html>"
    )
    fake_resp = MagicMock()
    fake_resp.url = cand.url
    fake_resp.status_code = 200
    fake_resp.content = html_text.encode()
    fake_resp.text = html_text

    async def fake_get(*_args, **_kwargs):
        return fake_resp

    monkeypatch.setattr("app.pipeline.ingest._rate_limited_get", fake_get)

    monkeypatch.setattr(settings, "STORE_RAW_HTML", False)
    art_default = await _fetch_and_build_article(AsyncMock(), AsyncMock(), outlet, cand)
    assert art_default is not None
    assert art_default.raw_html_zstd is None

    monkeypatch.setattr(settings, "STORE_RAW_HTML", True)
    art_archived = await _fetch_and_build_article(AsyncMock(), AsyncMock(), outlet, cand)
    assert art_archived is not None
    assert art_archived.raw_html_zstd is not None


@pytest.mark.asyncio
async def test_prune_stale_storage_runs_all_retention_queries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """prune_stale_storage executes HTML, article, outbox, and cluster-vector cleanup."""
    monkeypatch.setattr(settings, "STORE_RAW_HTML", False)
    counts = [12, 34, 56, 7, 9, 15, 22]
    calls: list[str] = []

    class _FakeResult:
        def __init__(self, rowcount: int) -> None:
            self.rowcount = rowcount

    async def fake_execute(stmt):
        calls.append(str(stmt))
        return _FakeResult(counts.pop(0))

    session = MagicMock()
    session.execute = AsyncMock(side_effect=fake_execute)

    now = datetime(2026, 12, 8, 2, 0, tzinfo=UTC)
    summary = await prune_stale_storage(session, now_utc=now)
    assert summary == {
        "cleared_html": 12,
        "pruned_articles": 34,
        "deleted_outbox": 56,
        "pruned_cluster_vectors": 7,
        "deleted_filtered": 9,
        "deleted_seen_urls": 15,
        "deleted_frontier": 22,
    }
    assert len(calls) == 7
    assert "news_articles" in calls[0]
    assert "news_articles" in calls[1]
    assert "realtime_outbox" in calls[2]
    assert "news_clusters" in calls[3]
    assert "news_articles" in calls[4]
    assert "seen_urls" in calls[5]
    assert "feed_frontier" in calls[6]
    assert (now - timedelta(hours=72)).year == 2026


def test_news_cluster_vectors_uses_halfvec_and_separate_table() -> None:
    """Cluster vectors live in news_cluster_vectors using HALFVEC(1024)."""
    from pgvector.sqlalchemy import HALFVEC

    from app.db.models import NewsArticle, NewsClusterVector

    assert NewsClusterVector.__tablename__ == "news_cluster_vectors"
    assert isinstance(NewsClusterVector.__table__.c.centroid_embedding.type, HALFVEC)
    assert NewsClusterVector.__table__.c.centroid_embedding.type.dim == 1024
    assert isinstance(NewsClusterVector.__table__.c.title_centroid_embedding.type, HALFVEC)
    assert NewsClusterVector.__table__.c.title_centroid_embedding.type.dim == 1024
    assert "retry_count" in NewsArticle.__table__.c
    checks = [
        str(c.sqltext)
        for c in NewsArticle.__table__.constraints
        if getattr(c, "name", None) == "ck_news_articles_pipeline_status"
    ]
    assert checks and "transient_error" in checks[0]


@pytest.mark.asyncio
async def test_news_clusters_update_does_not_touch_vectors_and_triggers_updated_at() -> None:
    """Updating news_clusters must not touch news_cluster_vectors and must bump updated_at."""
    from datetime import UTC, datetime, timedelta
    from decimal import Decimal
    from uuid import uuid4

    import numpy as np
    from sqlalchemy import delete, text

    from app.db.models import NewsCluster, NewsClusterVector
    from app.db.session import AsyncSessionLocal, engine

    vec = np.zeros(1024, dtype=np.float32)
    vec[0] = 1.0
    cid = uuid4()
    old_ts = datetime.now(UTC) - timedelta(hours=2)

    try:
        async with AsyncSessionLocal() as session:
            cluster = NewsCluster(
                id=cid,
                location_precision="National",
                category="civic",
                content_type="news",
                event_time=old_ts,
                event_time_confidence="high",
                published_time=old_ts,
                headline_en="Initial headline",
                headline_bn="প্রাথমিক শিরোনাম",
                summary_en="Initial summary",
                summary_bn="প্রাথমিক সারসংক্ষেপ",
                corroboration_index=Decimal("10.00"),
                coverage_breakdown={},
                fact_attributions=[],
                updated_at=old_ts,
            )
            cluster_vec = NewsClusterVector(
                cluster_id=cid,
                centroid_embedding=vec.tolist(),
                title_centroid_embedding=vec.tolist(),
                updated_at=old_ts,
            )
            session.add(cluster)
            await session.flush()
            session.add(cluster_vec)
            await session.commit()

            vec_xmin_before, vec_updated_before = (
                await session.execute(
                    text(
                        "SELECT xmin::text, updated_at FROM news_cluster_vectors "
                        "WHERE cluster_id = :cid"
                    ),
                    {"cid": cid},
                )
            ).one()

            await session.execute(
                text(
                    "UPDATE news_clusters SET summary_en = 'Updated summary', "
                    "corroboration_index = 25.00 WHERE id = :cid"
                ),
                {"cid": cid},
            )
            await session.commit()

            cluster_updated_after = (
                await session.execute(
                    text("SELECT updated_at FROM news_clusters WHERE id = :cid"),
                    {"cid": cid},
                )
            ).scalar_one()
            vec_xmin_after, vec_updated_after = (
                await session.execute(
                    text(
                        "SELECT xmin::text, updated_at FROM news_cluster_vectors "
                        "WHERE cluster_id = :cid"
                    ),
                    {"cid": cid},
                )
            ).one()

            assert vec_xmin_after == vec_xmin_before
            assert vec_updated_after == vec_updated_before
            assert cluster_updated_after > old_ts

            await session.execute(delete(NewsCluster).where(NewsCluster.id == cid))
            await session.commit()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_prune_stale_storage_protects_active_multiday_clusters_and_seeded_mocks() -> None:
    """Activity-aware 72h article pruning and mock/active-event 30d vector protection."""
    from decimal import Decimal
    from uuid import uuid4

    import numpy as np
    from sqlalchemy import select

    from app.db.models import (
        DevelopingEvent,
        NewsArticle,
        NewsCluster,
        NewsClusterVector,
        Outlet,
    )
    from app.db.session import AsyncSessionLocal, engine

    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    vec = np.zeros(1024, dtype=np.float32)
    vec[0] = 1.0
    vec_list = vec.tolist()
    suffix = uuid4().hex[:8]
    outlet_id = f"test_prune_{suffix}"

    active_cid = uuid4()
    inactive_cid = uuid4()
    mock_old_cid = uuid4()
    active_ev_cid = uuid4()
    recent_activity_old_cid = uuid4()
    archived_ev_cid = uuid4()
    plain_old_cid = uuid4()

    active_ev_id = uuid4()
    archived_ev_id = uuid4()

    art_active_cluster_id = uuid4()
    art_backfill_id = uuid4()
    art_inactive_cluster_id = uuid4()
    art_orphan_stale_id = uuid4()

    def _make_cluster(
        cid,
        *,
        published_time: datetime,
        last_article_time: datetime | None = None,
        is_seeded_mock: bool = False,
        developing_event_id=None,
    ) -> NewsCluster:
        return NewsCluster(
            id=cid,
            location_precision="National",
            category="civic",
            content_type="news",
            event_time=published_time,
            event_time_confidence="high",
            published_time=published_time,
            last_article_time=last_article_time,
            headline_en=f"Headline {cid}",
            headline_bn="শিরোনাম",
            summary_en="Summary",
            summary_bn="সারসংক্ষেপ",
            corroboration_index=Decimal("10.00"),
            coverage_breakdown={},
            fact_attributions=[],
            is_seeded_mock=is_seeded_mock,
            developing_event_id=developing_event_id,
            updated_at=published_time,
        )

    def _make_article(
        aid,
        *,
        published_time: datetime,
        created_at: datetime,
        cluster_id=None,
    ) -> NewsArticle:
        return NewsArticle(
            id=aid,
            outlet_id=outlet_id,
            url=f"https://example.test/prune/{aid}",
            title=f"Title {aid}",
            title_norm=f"title {aid}",
            body="Full article body kept while active",
            body_norm="full article body kept while active",
            language="en",
            published_time=published_time,
            minhash_sig=b"minhash-bytes",
            dense_embedding=vec_list,
            title_embedding=vec_list,
            cluster_id=cluster_id,
            pipeline_status="completed",
            created_at=created_at,
        )

    def _make_event(eid, *, status: str) -> DevelopingEvent:
        return DevelopingEvent(
            id=eid,
            status=status,
            sensitivity_tier="crisis",
            primary_category="civic",
            title_en=f"Event {status}",
            title_bn="ঘটনা",
            situation_summary_en="Summary",
            situation_summary_bn="সারসংক্ষেপ",
            fact_attributions=[],
            coverage_breakdown={},
            affected_district_ids=[],
            entity_anchors=[],
            started_at=now - timedelta(days=50),
            last_development_at=now - timedelta(days=45),
        )

    try:
        async with AsyncSessionLocal() as session:
            session.add(
                Outlet(
                    id=outlet_id,
                    name_en="Prune Test Outlet",
                    name_bn="টেস্ট আউটলেট",
                    domain=f"prune-{suffix}.example.test",
                    feed_url=f"https://prune-{suffix}.example.test/rss",
                    feed_type="rss",
                    language="en",
                )
            )
            session.add_all(
                [
                    _make_event(active_ev_id, status="developing"),
                    _make_event(archived_ev_id, status="archived"),
                ]
            )
            await session.flush()

            session.add_all(
                [
                    _make_cluster(
                        active_cid,
                        published_time=now - timedelta(hours=96),
                        last_article_time=now - timedelta(hours=12),
                    ),
                    _make_cluster(
                        inactive_cid,
                        published_time=now - timedelta(hours=96),
                        last_article_time=now - timedelta(hours=80),
                    ),
                    _make_cluster(
                        mock_old_cid,
                        published_time=now - timedelta(days=45),
                        is_seeded_mock=True,
                    ),
                    _make_cluster(
                        active_ev_cid,
                        published_time=now - timedelta(days=45),
                        last_article_time=now - timedelta(days=45),
                        developing_event_id=active_ev_id,
                    ),
                    _make_cluster(
                        recent_activity_old_cid,
                        published_time=now - timedelta(days=45),
                        last_article_time=now - timedelta(days=10),
                    ),
                    _make_cluster(
                        archived_ev_cid,
                        published_time=now - timedelta(days=45),
                        last_article_time=now - timedelta(days=45),
                        developing_event_id=archived_ev_id,
                    ),
                    _make_cluster(
                        plain_old_cid,
                        published_time=now - timedelta(days=45),
                        last_article_time=None,
                    ),
                ]
            )
            await session.flush()

            session.add_all(
                [
                    NewsClusterVector(
                        cluster_id=cid,
                        centroid_embedding=vec_list,
                        title_centroid_embedding=vec_list,
                        updated_at=now - timedelta(days=45),
                    )
                    for cid in (
                        mock_old_cid,
                        active_ev_cid,
                        recent_activity_old_cid,
                        archived_ev_cid,
                        plain_old_cid,
                    )
                ]
            )
            session.add_all(
                [
                    _make_article(
                        art_active_cluster_id,
                        published_time=now - timedelta(hours=96),
                        created_at=now - timedelta(hours=96),
                        cluster_id=active_cid,
                    ),
                    _make_article(
                        art_backfill_id,
                        published_time=now - timedelta(hours=96),
                        created_at=now - timedelta(hours=2),
                        cluster_id=None,
                    ),
                    _make_article(
                        art_inactive_cluster_id,
                        published_time=now - timedelta(hours=96),
                        created_at=now - timedelta(hours=48),
                        cluster_id=inactive_cid,
                    ),
                    _make_article(
                        art_orphan_stale_id,
                        published_time=now - timedelta(hours=96),
                        created_at=now - timedelta(hours=24),
                        cluster_id=None,
                    ),
                ]
            )
            await session.flush()

            await prune_stale_storage(session, now_utc=now)
            session.expire_all()

            art_ids = [
                art_active_cluster_id,
                art_backfill_id,
                art_inactive_cluster_id,
                art_orphan_stale_id,
            ]
            art_rows = {
                row.id: row
                for row in (
                    await session.execute(
                        select(
                            NewsArticle.id,
                            NewsArticle.body,
                            NewsArticle.body_norm,
                            NewsArticle.minhash_sig,
                            NewsArticle.dense_embedding,
                            NewsArticle.title_embedding,
                        ).where(NewsArticle.id.in_(art_ids))
                    )
                ).all()
            }

            # 1. Article >72h in cluster active within 12h must keep payload & vectors.
            assert art_rows[art_active_cluster_id].body != ""
            assert art_rows[art_active_cluster_id].body_norm != ""
            assert art_rows[art_active_cluster_id].minhash_sig == b"minhash-bytes"
            assert art_rows[art_active_cluster_id].dense_embedding is not None
            assert art_rows[art_active_cluster_id].title_embedding is not None

            # 2. Freshly ingested backfill (>72h published, <24h created_at) must keep payload.
            assert art_rows[art_backfill_id].body != ""
            assert art_rows[art_backfill_id].body_norm != ""
            assert art_rows[art_backfill_id].minhash_sig == b"minhash-bytes"
            assert art_rows[art_backfill_id].dense_embedding is not None
            assert art_rows[art_backfill_id].title_embedding is not None

            # 5a. Inactive cluster stale article and stale orphan (>=24h created_at) must prune.
            for pruned_id in (art_inactive_cluster_id, art_orphan_stale_id):
                assert art_rows[pruned_id].body == ""
                assert art_rows[pruned_id].body_norm == ""
                assert art_rows[pruned_id].minhash_sig == b""
                assert art_rows[pruned_id].dense_embedding is None
                assert art_rows[pruned_id].title_embedding is None

            remaining_vec_cids = set(
                (
                    await session.execute(
                        select(NewsClusterVector.cluster_id).where(
                            NewsClusterVector.cluster_id.in_(
                                [
                                    mock_old_cid,
                                    active_ev_cid,
                                    recent_activity_old_cid,
                                    archived_ev_cid,
                                    plain_old_cid,
                                ]
                            )
                        )
                    )
                ).scalars()
            )
            # 3. Seeded mock >30d, 4. Active developing event >30d, and recently active >30d
            # clusters keep vectors.
            assert mock_old_cid in remaining_vec_cids
            assert active_ev_cid in remaining_vec_cids
            assert recent_activity_old_cid in remaining_vec_cids
            # 5b. Non-mock stale clusters with null or archived event lose vectors.
            assert archived_ev_cid not in remaining_vec_cids
            assert plain_old_cid not in remaining_vec_cids

            await session.rollback()
    finally:
        await engine.dispose()

