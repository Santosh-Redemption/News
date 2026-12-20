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

