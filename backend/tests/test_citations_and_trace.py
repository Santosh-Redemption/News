"""Unit & integration tests for citation normalization, offline fallback, and /trace."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4
from zoneinfo import ZoneInfo

import pytest
from httpx import AsyncClient
from sqlalchemy import delete, select

from app.db.models import ClusterRevision, NewsArticle, NewsCluster, Outlet, RealtimeOutbox
from app.db.session import AsyncSessionLocal, engine
from app.pipeline.summarizer import (
    apply_cluster_summary_and_emit,
    compute_affected_dates,
    extract_bracket_citations,
    normalize_citation_brackets,
    synthesize_extractive_fallback,
)

BST = ZoneInfo("Asia/Dhaka")


def test_comma_bracket_normalization() -> None:
    """Split comma-joined citations [Prothom Alo, TBS] -> [Prothom Alo] [TBS]."""
    raw = (
        "Traffic stalled for 14 km [Prothom Alo, TBS] "
        "and later eased [The Daily Star, FakeOutlet]."
    )
    valid = {"Prothom Alo", "TBS", "The Daily Star"}
    normalized = normalize_citation_brackets(raw, valid)
    assert "[Prothom Alo] [TBS]" in normalized
    assert "[The Daily Star]" in normalized
    assert "FakeOutlet" not in normalized
    assert extract_bracket_citations(normalized) == ["Prothom Alo", "TBS", "The Daily Star"]


def test_monolingual_bangla_offline_fallback_preserves_digits_and_citations() -> None:
    """Bangla-only cluster fallback produces valid [outlet_name_en] and untouched digits."""
    pub = datetime(2026, 11, 26, 9, 5, tzinfo=BST)
    outlet_bn = SimpleNamespace(
        id="prothom-alo",
        name_en="Prothom Alo",
        name_bn="প্রথম আলো",
        tier=1,
    )
    article_bn = SimpleNamespace(
        id=uuid4(),
        outlet_id="prothom-alo",
        url="https://www.prothomalo.com/bangladesh/test-mono",
        title="যমুনা সেতুতে ১৪ কিলোমিটার যানজট",
        body="সকাল সাড়ে ৮টার দিকে ট্রাক বিকল হয়ে ১৪ কিলোমিটার যানজট তৈরি হয়। পরে পুলিশ কাজ শুরু করে।",
        language="bn",
        published_time=pub,
        is_wire_duplicate=False,
    )

    result = synthesize_extractive_fallback([(article_bn, outlet_bn)])  # type: ignore[list-item]
    assert result.used_llm is False
    assert "[Prothom Alo]" in result.summary_en
    assert "[প্রথম আলো]" in result.summary_bn
    # Bangla digits remain untouched in verbatim_quote and summary
    quote = result.fact_attributions[0]["evidence"][0]["verbatim_quote"]
    assert "৮টার" in quote
    assert "১৪" in quote
    assert "8" not in quote


def test_affected_dates_2200_bst_lookback_rule() -> None:
    """Events at >= 22:00 BST must invalidate both date D and D+1."""
    dt_late = datetime(2026, 11, 26, 22, 15, tzinfo=BST)
    dt_early = datetime(2026, 11, 26, 14, 0, tzinfo=BST)
    assert compute_affected_dates(dt_late) == ["2026-11-26", "2026-11-27"]
    assert compute_affected_dates(dt_early) == ["2026-11-26"]
    assert compute_affected_dates(dt_early, dt_late) == ["2026-11-26", "2026-11-27"]


@pytest.mark.asyncio
async def test_trace_endpoint_verbatim_quote_bangla_digits(
    client: AsyncClient,
) -> None:
    """GET /api/v1/news/clusters/:id/trace returns verbatim_quote with untouched Bangla digits."""
    resp = await client.get(
        "/api/v1/news/clusters/c1a7e8f0-4b2d-4c9a-9f1e-000000000001/trace"
    )
    assert resp.status_code == 200
    data = resp.json()
    assert len(data["revisions"]) >= 2
    assert [r["revision_no"] for r in data["revisions"]] == sorted(
        r["revision_no"] for r in data["revisions"]
    )
    quotes = [
        ev["verbatim_quote"]
        for attr in data["fact_attributions_detailed"]
        for ev in attr["evidence"]
    ]
    assert any("সকাল সাড়ে ৮টার দিকে" in q and "১৪ কিলোমিটার" in q for q in quotes)


@pytest.mark.asyncio
async def test_append_only_cluster_revisions_and_ghost_pin_outbox(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Append-only revisions (1, 2) and ghost-pin cluster_removed before national upsert."""
    monkeypatch.setattr("app.pipeline.summarizer.settings.LLM_API_KEY", "")
    cluster_id = uuid4()
    art1_id = uuid4()
    art2_id = uuid4()
    t1 = datetime(2026, 11, 26, 22, 30, tzinfo=BST)
    t2 = datetime(2026, 11, 26, 23, 10, tzinfo=BST)

    try:
        async with AsyncSessionLocal() as session:
            # Ensure seeded outlets exist
            pa = await session.get(Outlet, "prothom-alo")
            tbs = await session.get(Outlet, "tbs")
            assert pa is not None and tbs is not None

            cluster = NewsCluster(
                id=cluster_id,
                district_id="BD3026",
                upazila_id=None,
                location_precision="District-wide",
                resolved_landmark=None,
                geom="SRID=4326;POINT(90.4125 23.8103)",
                category="transport",
                is_travel_alert=True,
                event_time=t1,
                event_time_confidence="high",
                published_time=t1,
                headline_en="Placeholder",
                headline_bn="শিরোনাম",
                summary_en="",
                summary_bn="",
                trust_score=Decimal("0.0"),
                source_tier_breakdown={},
                fact_attributions=[],
                is_seeded_mock=False,
                current_revision_no=1,
            )
            session.add(cluster)
            await session.flush()

            art1 = NewsArticle(
                id=art1_id,
                outlet_id="prothom-alo",
                url=f"https://example.com/test-rev-{art1_id}",
                title="ঢাকায় সড়কে ১৪ কিলোমিটার যানজট",
                title_norm="ঢাকায় সড়কে ১৪ কিলোমিটার যানজট",
                body="রাত সাড়ে ১০টার দিকে সড়কে ১৪ কিলোমিটার যানজট হয়।",
                body_norm="রাত সাড়ে ১০টার দিকে সড়কে ১৪ কিলোমিটার যানজট হয়।",
                language="bn",
                published_time=t1,
                minhash_sig=b"\x00" * 1024,
                cluster_id=cluster_id,
                is_wire_duplicate=False,
                pipeline_status="completed",
            )
            session.add(art1)
            await session.flush()

            rev1_created = await apply_cluster_summary_and_emit(
                session, cluster, trigger_article_ids=[art1_id]
            )
            assert rev1_created is True
            assert cluster.current_revision_no == 1

            # Second original article expands story to National -> Revision 2 + ghost-pin removal
            art2 = NewsArticle(
                id=art2_id,
                outlet_id="tbs",
                url=f"https://example.com/test-rev-{art2_id}",
                title="Nationwide transport disruption slows highways",
                title_norm="Nationwide transport disruption slows highways",
                body="Highway delays affected multiple divisions after 11:00 PM.",
                body_norm="Highway delays affected multiple divisions after 11:00 PM.",
                language="en",
                published_time=t2,
                minhash_sig=b"\x01" * 1024,
                cluster_id=cluster_id,
                is_wire_duplicate=False,
                pipeline_status="completed",
            )
            session.add(art2)
            old_prec = cluster.location_precision
            old_dist = cluster.district_id
            cluster.location_precision = "National"
            cluster.district_id = None
            cluster.upazila_id = None
            cluster.resolved_landmark = None
            cluster.geom = None
            await session.flush()

            rev2_created = await apply_cluster_summary_and_emit(
                session,
                cluster,
                trigger_article_ids=[art2_id],
                previous_event_time=t1,
                previous_location_precision=old_prec,
                previous_district_id=old_dist,
            )
            assert rev2_created is True
            assert cluster.current_revision_no == 2

            rev_rows = (
                await session.execute(
                    select(ClusterRevision)
                    .where(ClusterRevision.cluster_id == cluster_id)
                    .order_by(ClusterRevision.revision_no.asc())
                )
            ).scalars().all()
            assert [r.revision_no for r in rev_rows] == [1, 2]

            outbox_rows = (
                await session.execute(
                    select(RealtimeOutbox)
                    .where(RealtimeOutbox.payload["id"].astext == str(cluster_id))
                    .order_by(RealtimeOutbox.seq.asc())
                )
            ).scalars().all()
            events = [row.event_type for row in outbox_rows]
            assert "cluster_upserted" in events
            idx_removed = events.index("cluster_removed")
            idx_nat = events.index("national_cluster_upserted")
            assert idx_removed < idx_nat
            assert "2026-11-27" in outbox_rows[idx_nat].affected_dates

            # Cleanup synthetic test rows
            await session.execute(
                delete(RealtimeOutbox).where(
                    RealtimeOutbox.payload["id"].astext == str(cluster_id)
                )
            )
            await session.execute(
                delete(NewsArticle).where(NewsArticle.cluster_id == cluster_id)
            )
            await session.execute(delete(NewsCluster).where(NewsCluster.id == cluster_id))
            await session.commit()
    finally:
        await engine.dispose()
