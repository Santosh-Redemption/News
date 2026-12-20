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
    _LlmClusterSummary,
    _normalize_llm_suggestions,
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
        scope="national",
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
    assert result.suggested_category is None
    assert result.suggested_subcategory is None
    assert result.event_time_phrase is None
    assert result.location_phrase is None
    assert "[Prothom Alo]" in result.summary_en
    assert "[প্রথম আলো]" in result.summary_bn
    # Bangla digits remain untouched in verbatim_quote and summary
    quote = result.fact_attributions[0]["evidence"][0]["verbatim_quote"]
    assert "৮টার" in quote
    assert "১৪" in quote
    assert "8" not in quote


def test_llm_suggestions_validation_ignores_invalid_category() -> None:
    """LLM optional verification fields validate suggested_category against NEWS_CATEGORIES."""
    valid_parsed = _LlmClusterSummary(
        headline_en="Bridge jam",
        headline_bn="সেতুতে যানজট",
        summary_en="Jam reported [Prothom Alo].",
        summary_bn="যানজট হয়েছে [প্রথম আলো]।",
        what_changed_en="Initial.",
        what_changed_bn="প্রাথমিক।",
        suggested_category="transport",
        suggested_subcategory="  highway_jam  ",
        event_time_phrase="  সকাল সাড়ে ৮টার দিকে ",
        location_phrase="  যমুনা সেতু ",
    )
    cat, sub, et_phrase, loc_phrase = _normalize_llm_suggestions(valid_parsed)
    assert cat == "transport"
    assert sub == "highway_jam"
    assert et_phrase == "সকাল সাড়ে ৮টার দিকে"
    assert loc_phrase == "যমুনা সেতু"

    invalid_parsed = _LlmClusterSummary(
        headline_en="Bridge jam",
        headline_bn="সেতুতে যানজট",
        summary_en="Jam reported [Prothom Alo].",
        summary_bn="যানজট হয়েছে [প্রথম আলো]।",
        what_changed_en="Initial.",
        what_changed_bn="প্রাথমিক।",
        suggested_category="sports",  # Not in closed 9-value NewsCategory enum
        suggested_subcategory="   ",
        event_time_phrase="",
        location_phrase=None,
    )
    cat2, sub2, et_phrase2, loc_phrase2 = _normalize_llm_suggestions(invalid_parsed)
    assert cat2 is None
    assert sub2 is None
    assert et_phrase2 is None
    assert loc_phrase2 is None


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
                corroboration_index=Decimal("0.0"),
                coverage_breakdown={},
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


@pytest.mark.asyncio
async def test_cluster_removed_emitted_when_localized_cluster_changes_bst_date(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract v2.1 §2.5: localized cluster changing BST date emits cluster_removed first."""
    monkeypatch.setattr("app.pipeline.summarizer.settings.LLM_API_KEY", "")
    cluster_id = uuid4()
    art1_id = uuid4()
    art2_id = uuid4()
    t_day1 = datetime(2026, 11, 25, 14, 0, tzinfo=BST)
    t_day2 = datetime(2026, 11, 26, 9, 30, tzinfo=BST)

    try:
        async with AsyncSessionLocal() as session:
            cluster = NewsCluster(
                id=cluster_id,
                district_id="BD3026",
                upazila_id=None,
                location_precision="District-wide",
                resolved_landmark=None,
                geom="SRID=4326;POINT(90.4125 23.8103)",
                category="transport",
                is_travel_alert=False,
                event_time=t_day1,
                event_time_confidence="fallback",
                published_time=t_day1,
                headline_en="Placeholder",
                headline_bn="শিরোনাম",
                summary_en="",
                summary_bn="",
                corroboration_index=Decimal("0.0"),
                coverage_breakdown={},
                fact_attributions=[],
                is_seeded_mock=False,
                current_revision_no=1,
            )
            session.add(cluster)
            await session.flush()

            art1 = NewsArticle(
                id=art1_id,
                outlet_id="prothom-alo",
                url=f"https://example.com/test-date-shift-{art1_id}",
                title="ঢাকায় সড়কে যানজট",
                title_norm="ঢাকায় সড়কে যানজট",
                body="ঢাকায় সড়কে যানজট হয়েছে।",
                body_norm="ঢাকায় সড়কে যানজট হয়েছে।",
                language="bn",
                published_time=t_day1,
                minhash_sig=b"\x02" * 1024,
                cluster_id=cluster_id,
                is_wire_duplicate=False,
                pipeline_status="completed",
            )
            session.add(art1)
            await session.flush()

            await apply_cluster_summary_and_emit(
                session, cluster, trigger_article_ids=[art1_id]
            )

            # Second article refines event_time to next BST date while staying localized.
            art2 = NewsArticle(
                id=art2_id,
                outlet_id="tbs",
                url=f"https://example.com/test-date-shift-{art2_id}",
                title="Dhaka traffic congestion confirmed on Nov 26 morning",
                title_norm="Dhaka traffic congestion confirmed on Nov 26 morning",
                body="Traffic slowed at 9:30 AM on Nov 26 in Dhaka.",
                body_norm="Traffic slowed at 9:30 AM on Nov 26 in Dhaka.",
                language="en",
                published_time=t_day2,
                minhash_sig=b"\x03" * 1024,
                cluster_id=cluster_id,
                is_wire_duplicate=False,
                pipeline_status="completed",
            )
            session.add(art2)
            cluster.event_time = t_day2
            cluster.event_time_confidence = "high"
            await session.flush()

            await apply_cluster_summary_and_emit(
                session,
                cluster,
                trigger_article_ids=[art2_id],
                previous_event_time=t_day1,
                previous_location_precision="District-wide",
                previous_district_id="BD3026",
            )

            outbox_rows = (
                await session.execute(
                    select(RealtimeOutbox)
                    .where(RealtimeOutbox.payload["id"].astext == str(cluster_id))
                    .order_by(RealtimeOutbox.seq.asc())
                )
            ).scalars().all()
            events = [row.event_type for row in outbox_rows]
            # Expect: initial upsert, then cluster_removed (old date), then new upsert
            assert events == ["cluster_upserted", "cluster_removed", "cluster_upserted"]
            removed_row = outbox_rows[1]
            assert removed_row.district_id == "BD3026"
            assert removed_row.payload == {
                "id": str(cluster_id),
                "merged_into_id": None,
                "date": "2026-11-25",
            }
            assert "2026-11-25" in removed_row.affected_dates
            assert "2026-11-26" in removed_row.affected_dates

            # Cleanup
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


@pytest.mark.asyncio
async def test_map_content_scope_excludes_opinion_from_pins_and_national_banner(
    client: AsyncClient,
) -> None:
    """Contract v2.1 §2: opinion clusters excluded from /pins and National banner by default."""
    loc_op_id = uuid4()
    nat_op_id = uuid4()
    evt = datetime(2026, 11, 26, 12, 0, tzinfo=BST)

    async with AsyncSessionLocal() as session:
        session.add_all(
            [
                NewsCluster(
                    id=loc_op_id,
                    district_id="BD3026",
                    upazila_id=None,
                    location_precision="District-wide",
                    resolved_landmark=None,
                    geom="SRID=4326;POINT(90.4125 23.8103)",
                    category="civic",
                    content_type="opinion",
                    is_travel_alert=False,
                    event_time=evt,
                    event_time_confidence="fallback",
                    published_time=evt,
                    headline_en="Opinion on Dhaka urban planning",
                    headline_bn="মতামত: ঢাকার নগর পরিকল্পনা",
                    summary_en="Opinion summary [Prothom Alo].",
                    summary_bn="মতামত সারসংক্ষেপ [প্রথম আলো]।",
                    corroboration_index=Decimal("30.20"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 1,
                        "local_count": 0,
                        "unique_original_count": 1,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    is_seeded_mock=False,
                    current_revision_no=1,
                ),
                NewsCluster(
                    id=nat_op_id,
                    district_id=None,
                    upazila_id=None,
                    location_precision="National",
                    resolved_landmark=None,
                    geom=None,
                    category="economy",
                    content_type="opinion",
                    is_travel_alert=False,
                    event_time=evt,
                    event_time_confidence="fallback",
                    published_time=evt,
                    headline_en="Editorial on national budget",
                    headline_bn="সম্পাদকীয়: জাতীয় বাজেট",
                    summary_en="Editorial summary [Prothom Alo].",
                    summary_bn="সম্পাদকীয় সারসংক্ষেপ [প্রথম আলো]।",
                    corroboration_index=Decimal("30.20"),
                    coverage_breakdown={
                        "international_count": 0,
                        "national_count": 1,
                        "local_count": 0,
                        "unique_original_count": 1,
                        "syndicated_duplicate_count": 0,
                    },
                    fact_attributions=[],
                    is_seeded_mock=False,
                    current_revision_no=1,
                ),
            ]
        )
        await session.commit()

    try:
        # 1. /api/v1/pins excludes opinion clusters
        pins_resp = await client.get(
            "/api/v1/pins",
            params={"overlay": "news", "mode": "day_slice", "date": "2026-11-26"},
        )
        assert pins_resp.status_code == 200
        pin_ids = {f["id"] for f in pins_resp.json()["features"]}
        assert str(loc_op_id) not in pin_ids

        # 1b. /api/v1/pins/news/{id} excludes non-news (opinion/editorial) clusters
        pin_detail_op = await client.get(f"/api/v1/pins/news/{loc_op_id}")
        assert pin_detail_op.status_code == 404
        assert pin_detail_op.json()["error"]["code"] == "CLUSTER_NOT_FOUND"

        # 2. /api/v1/news/clusters?precision=National defaults to content_type=news
        nat_resp = await client.get(
            "/api/v1/news/clusters",
            params={"precision": "National", "date": "2026-11-26"},
        )
        assert nat_resp.status_code == 200
        nat_ids = {item["id"] for item in nat_resp.json()["items"]}
        assert str(nat_op_id) not in nat_ids

        # 3. Explicit content_type=opinion returns opinion clusters for the Portal
        op_resp = await client.get(
            "/api/v1/news/clusters",
            params={"precision": "National", "date": "2026-11-26", "content_type": "opinion"},
        )
        assert op_resp.status_code == 200
        op_ids = {item["id"] for item in op_resp.json()["items"]}
        assert str(nat_op_id) in op_ids

        # 4. Invalid content_type returns 400 INVALID_PARAMETER
        bad_resp = await client.get(
            "/api/v1/news/clusters",
            params={"content_type": "rumor"},
        )
        assert bad_resp.status_code == 400
        assert bad_resp.json()["error"]["code"] == "INVALID_PARAMETER"
    finally:
        async with AsyncSessionLocal() as session:
            await session.execute(
                delete(NewsCluster).where(NewsCluster.id.in_([loc_op_id, nat_op_id]))
            )
            await session.commit()


def test_normalize_citation_brackets_maps_english_and_nukta_outlets_in_bangla() -> None:
    """EN, outlet_id, and decomposed Bangla nukta outlet names normalize to canonical tags."""
    from app.pipeline.summarizer import SummarySourceSnapshot

    # Use a real nukta pair: precomposed U+09DF (য়) vs decomposed U+09AF U+09BC (য + ়)
    canonical_bn_nukta = "ন\u09df\u09be দিগন্ত"
    decomposed_bn_nukta = "ন\u09af\u09bc\u09be দিগন্ত"

    sources = [
        SummarySourceSnapshot(
            id=uuid4(),
            outlet_id="prothom-alo",
            outlet_name_en="Prothom Alo",
            outlet_name_bn="প্রথম আলো",
            outlet_scope="national",
            language="bn",
            title="t",
            body="b",
            url="https://example.org/pa",
            published_time=datetime(2026, 12, 13, 10, 0, tzinfo=BST),
            body_quality="full",
        ),
        SummarySourceSnapshot(
            id=uuid4(),
            outlet_id="naya-diganta",
            outlet_name_en="Naya Diganta",
            outlet_name_bn=canonical_bn_nukta,
            outlet_scope="national",
            language="bn",
            title="t2",
            body="b2",
            url="https://example.org/nd",
            published_time=datetime(2026, 12, 13, 10, 0, tzinfo=BST),
            body_quality="full",
        ),
    ]
    out = normalize_citation_brackets(
        f"আগুন নিয়ন্ত্রণে এসেছে [Prothom Alo] [{decomposed_bn_nukta}]।",
        sources=sources,
        target_lang="bn",
    )
    assert "[প্রথম আলো]" in out
    assert f"[{canonical_bn_nukta}]" in out
    assert "এসেছে ।" not in out

    # Stripping unknown outlet must not leave a dangling space before dari or period.
    stripped_bn = normalize_citation_brackets(
        "কাজ শুরু করেছে [Unknown Outlet]।",
        sources=sources,
        target_lang="bn",
    )
    assert stripped_bn == "কাজ শুরু করেছে।"
    assert "করেছে ।" not in stripped_bn


def test_normalize_citation_brackets_splits_comma_semicolon_and_ampersand() -> None:
    """Multi-outlet brackets split on ',', ';', and '&' and deduplicate canonical outlets."""
    from app.pipeline.summarizer import SummarySourceSnapshot

    now = datetime(2026, 12, 13, 10, 0, tzinfo=BST)
    sources = [
        SummarySourceSnapshot(
            id=uuid4(),
            outlet_id="prothom-alo",
            outlet_name_en="Prothom Alo",
            outlet_name_bn="প্রথম আলো",
            outlet_scope="national",
            language="bn",
            title="t",
            body="b",
            url="https://example.org/1",
            published_time=now,
        ),
        SummarySourceSnapshot(
            id=uuid4(),
            outlet_id="tbs",
            outlet_name_en="TBS",
            outlet_name_bn="টিবিএস",
            outlet_scope="national",
            language="en",
            title="t",
            body="b",
            url="https://example.org/2",
            published_time=now,
        ),
        SummarySourceSnapshot(
            id=uuid4(),
            outlet_id="daily-star",
            outlet_name_en="The Daily Star",
            outlet_name_bn="ডেইলি স্টার",
            outlet_scope="national",
            language="en",
            title="t",
            body="b",
            url="https://example.org/3",
            published_time=now,
        ),
    ]
    out_en = normalize_citation_brackets(
        "Update confirmed [Prothom Alo, tbs; The Daily Star & prothom-alo].",
        sources=sources,
        target_lang="en",
    )
    assert out_en == "Update confirmed [Prothom Alo] [TBS] [The Daily Star]."


def test_sentence_split_respects_common_en_and_bn_abbreviations() -> None:
    """_SENTENCE_SPLIT_RE must not split after Dr., মো., ড., or মি.."""
    from app.pipeline.summarizer import _first_lead_sentence

    en_body = "Dr. Ahmed spoke at the press briefing. He left shortly after."
    assert _first_lead_sentence(en_body, "Fallback") == "Dr. Ahmed spoke at the press briefing."

    bn_cases = [
        ("ড. কামাল ঢাকায় এসেছেন। পরে তিনি বক্তব্য দেন।", "ড. কামাল ঢাকায় এসেছেন।"),
        ("মো. করিম আহত হন। তাকে হাসপাতালে নেওয়া হয়।", "মো. করিম আহত হন।"),
        ("মি. হাসান বলেন। কাজ শুরু হয়েছে।", "মি. হাসান বলেন।"),
    ]
    for body, expected in bn_cases:
        assert _first_lead_sentence(body, "Fallback") == expected


def test_select_verbatim_quote_normalized_bangla_whitespace_and_digits() -> None:
    """_select_verbatim_quote matches normalized quote while preserving raw Bangla text."""
    from app.pipeline.summarizer import _select_verbatim_quote

    # Put target quote in the SECOND sentence so lead-sentence fallback cannot mask a miss.
    # Also use decomposed nukta (য + \u09bc), double space, and Bangla digits in raw_body.
    raw_body = (
        "প্রথম বাক্যে সাধারণ তথ্য দেওয়া হয়েছে। "
        "সকাল সাড়ে ৮টার দিকে  ১৪ কিলোমিটার যানজট তৈরি হয\u09bc। "
        "পরে পুলিশ কাজ শুরু করে।"
    )
    candidate = "সকাল সাড়ে 8টার দিকে 14 কিলোমিটার যানজট তৈরি হয়।"
    selected = _select_verbatim_quote(raw_body, candidate, "Fallback title")
    assert "প্রথম বাক্যে" not in selected
    assert "৮টার" in selected
    assert "১৪" in selected
    assert "হয\u09bc" in selected or "হয়" in selected
    assert "পরে পুলিশ" not in selected


def test_build_synthesis_result_supporting_quotes_alias_fallback_and_norm_match() -> None:
    """supporting_quotes accepts outlet name aliases and matches normalized quote in body."""
    from app.pipeline.summarizer import (
        SummarySourceSnapshot,
        _build_synthesis_result_from_parsed,
        _LlmClaimItem,
    )

    now = datetime(2026, 12, 13, 10, 0, tzinfo=BST)
    raw_body_pa = (
        "প্রথম বাক্যে অন্য তথ্য আছে। "
        "সকাল সাড়ে ৮টার দিকে  ১৪ কিলোমিটার যানজট তৈরি হয\u09bc। "
        "পরে পুলিশ কাজ শুরু করে।"
    )
    raw_body_ds = "Traffic slowed near Motijheel at 9:30 AM. Police cleared the road."
    snap_pa = SummarySourceSnapshot(
        id=uuid4(),
        outlet_id="prothom-alo",
        outlet_name_en="Prothom Alo",
        outlet_name_bn="প্রথম আলো",
        outlet_scope="national",
        language="bn",
        title="PA title",
        body=raw_body_pa,
        url="https://example.org/pa",
        published_time=now,
    )
    snap_ds = SummarySourceSnapshot(
        id=uuid4(),
        outlet_id="daily-star",
        outlet_name_en="The Daily Star",
        outlet_name_bn="ডেইলি স্টার",
        outlet_scope="national",
        language="en",
        title="DS title",
        body=raw_body_ds,
        url="https://example.org/ds",
        published_time=now,
    )
    parsed = _LlmClusterSummary(
        headline_en="Traffic jam",
        headline_bn="যানজট",
        summary_en="Traffic slowed near Motijheel [প্রথম আলো] [The Daily Star].",
        summary_bn="যানজট তৈরি হয়েছে [Prothom Alo] [FakeOutlet]।",
        what_changed_en="Initial",
        what_changed_bn="প্রাথমিক",
        claims=[
            _LlmClaimItem(
                claim_en="14 km jam formed.",
                claim_bn="১৪ কিলোমিটার যানজট তৈরি হয়।",
                outlet_ids=["prothom-alo"],
                supporting_quotes={
                    "Prothom Alo": "সকাল সাড়ে 8টার দিকে 14 কিলোমিটার যানজট তৈরি হয়।"
                },
            )
        ],
    )
    result = _build_synthesis_result_from_parsed(
        parsed,
        originals=[snap_pa, snap_ds],
        articles_by_outlet={"prothom-alo": [snap_pa], "daily-star": [snap_ds]},
        effective_update=False,
    )
    assert "[Prothom Alo]" in result.summary_en
    assert "[The Daily Star]" in result.summary_en
    assert "[প্রথম আলো]" in result.summary_bn
    assert "FakeOutlet" not in result.summary_bn
    assert "হয়েছে ।" not in result.summary_bn
    quote = result.fact_attributions[0]["evidence"][0]["verbatim_quote"]
    assert "প্রথম বাক্যে" not in quote
    assert "৮টার" in quote
    assert "১৪" in quote
    assert "পরে পুলিশ" not in quote


@pytest.mark.asyncio
async def test_cluster_removed_emits_for_next_day_lookback_on_late_bst_shift(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Shifting 22:30 BST -> 18:00 BST emits cluster_removed for D+1 and respects emit_outbox."""
    from app.pipeline import summarizer as summarizer_mod
    from app.pipeline.summarizer import SummarySynthesisResult

    emitted: list[dict[str, object]] = []

    async def _fake_insert_outbox(
        _session: object,
        *,
        event_type: str,
        district_id: str | None,
        affected_dates: list[str],
        payload: dict[str, object],
    ) -> None:
        emitted.append(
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

    monkeypatch.setattr(summarizer_mod, "insert_outbox_event", _fake_insert_outbox)

    t_late = datetime(2026, 12, 16, 22, 30, tzinfo=BST)
    t_early = datetime(2026, 12, 16, 18, 0, tzinfo=BST)
    assert compute_affected_dates(t_late) == ["2026-12-16", "2026-12-17"]
    assert compute_affected_dates(t_early) == ["2026-12-16"]

    cluster = NewsCluster(
        id=uuid4(),
        district_id="BD3026",
        upazila_id=None,
        location_precision="District-wide",
        resolved_landmark=None,
        geom="SRID=4326;POINT(90.4125 23.8103)",
        category="transport",
        content_type="news",
        is_travel_alert=False,
        event_time=t_early,
        event_time_confidence="high",
        published_time=t_late,
        headline_en="Road jam",
        headline_bn="যানজট",
        summary_en="Summary [Prothom Alo].",
        summary_bn="সারসংক্ষেপ [প্রথম আলো]।",
        corroboration_index=Decimal("30.00"),
        coverage_breakdown={},
        fact_attributions=[],
        is_seeded_mock=False,
        current_revision_no=1,
    )
    art = SimpleNamespace(
        id=uuid4(),
        outlet_id="prothom-alo",
        url="https://example.org/late-shift",
        title="Road jam",
        body="Jam reported at 6 PM.",
        language="en",
        published_time=t_late,
        is_wire_duplicate=False,
        update_count=0,
        body_quality="full",
    )
    outlet = SimpleNamespace(
        id="prothom-alo",
        name_en="Prothom Alo",
        name_bn="প্রথম আলো",
        scope="national",
    )
    synth = SummarySynthesisResult(
        headline_en="Road jam",
        headline_bn="যানজট",
        summary_en="Jam reported [Prothom Alo].",
        summary_bn="যানজট হয়েছে [প্রথম আলো]।",
        what_changed_en="Updated.",
        what_changed_bn="হালনাগাদ।",
        fact_attributions=[],
        used_llm=False,
    )

    # 1. emit_outbox=False must suppress BOTH cluster_removed and cluster_upserted.
    await apply_cluster_summary_and_emit(
        _FakeSession(),  # type: ignore[arg-type]
        cluster,
        trigger_article_ids=[art.id],
        previous_event_time=t_late,
        previous_location_precision="District-wide",
        previous_district_id="BD3026",
        force_revision=True,
        precomputed_synthesis=synth,
        preloaded_articles=[(art, outlet)],
        preloaded_revisions=[],
        emit_outbox=False,
    )
    assert emitted == []

    # 2. emit_outbox=True must emit cluster_removed for D+1 (2026-12-17) BEFORE upsert.
    await apply_cluster_summary_and_emit(
        _FakeSession(),  # type: ignore[arg-type]
        cluster,
        trigger_article_ids=[art.id],
        previous_event_time=t_late,
        previous_location_precision="District-wide",
        previous_district_id="BD3026",
        force_revision=True,
        precomputed_synthesis=synth,
        preloaded_articles=[(art, outlet)],
        preloaded_revisions=[],
        emit_outbox=True,
    )
    assert [ev["event_type"] for ev in emitted] == ["cluster_removed", "cluster_upserted"]
    assert emitted[0]["district_id"] == "BD3026"
    assert emitted[0]["payload"] == {
        "id": str(cluster.id),
        "merged_into_id": None,
        "date": "2026-12-17",
    }
    assert "2026-12-16" in emitted[0]["affected_dates"]  # type: ignore[operator]
    assert "2026-12-17" in emitted[0]["affected_dates"]  # type: ignore[operator]

    # 3. Generalizing a 22:30 BST cluster to National must emit cluster_removed for BOTH D and D+1.
    emitted.clear()
    cluster.location_precision = "National"
    cluster.district_id = None
    cluster.geom = None
    await apply_cluster_summary_and_emit(
        _FakeSession(),  # type: ignore[arg-type]
        cluster,
        trigger_article_ids=[art.id],
        previous_event_time=t_late,
        previous_location_precision="District-wide",
        previous_district_id="BD3026",
        force_revision=True,
        precomputed_synthesis=synth,
        preloaded_articles=[(art, outlet)],
        preloaded_revisions=[],
        emit_outbox=True,
    )
    assert [ev["event_type"] for ev in emitted] == [
        "cluster_removed",
        "cluster_removed",
        "national_cluster_upserted",
    ]
    assert [ev["payload"]["date"] for ev in emitted[:2]] == [  # type: ignore[index]
        "2026-12-16",
        "2026-12-17",
    ]

