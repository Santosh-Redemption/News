"""Unit tests for worker --llm-profile CLI, TUI/collector wiring, and coalesced summarization."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest

from app import worker
from app.config import settings
from app.pipeline.summarizer import SummarySynthesisResult
from app.worker_telemetry import StageEvent, subscribe, unsubscribe


class _FakeAsyncSession:
    """Minimal async session stub supporting get, begin_nested, commit, and rollback."""

    def __init__(self, clusters: dict[UUID, Any]) -> None:
        self._clusters = dict(clusters)
        self.nested_count = 0
        self.commit_count = 0
        self.rollback_count = 0

    async def get(self, _model: Any, pk: UUID) -> Any:
        return self._clusters.get(pk)

    @asynccontextmanager
    async def begin_nested(self):
        self.nested_count += 1
        yield self

    async def commit(self) -> None:
        self.commit_count += 1

    async def rollback(self) -> None:
        self.rollback_count += 1


def _make_cluster(
    cluster_id: UUID,
    *,
    event_time: datetime | None = None,
    location_precision: str = "District-wide",
    district_id: str | None = "BD-13",
    content_type: str = "news",
    summary_en: str = "Extractive lead [Outlet A].",
    current_revision_no: int = 1,
    cluster_languages: list[str] | None = None,
) -> SimpleNamespace:
    return SimpleNamespace(
        id=cluster_id,
        event_time=event_time or datetime(2026, 4, 15, 10, 0, tzinfo=UTC),
        location_precision=location_precision,
        district_id=district_id,
        content_type=content_type,
        summary_en=summary_en,
        current_revision_no=current_revision_no,
        cluster_languages=cluster_languages if cluster_languages is not None else ["bn"],
    )


def _make_original(outlet_id: str, *, article_id: UUID | None = None) -> tuple[Any, Any]:
    art = SimpleNamespace(
        id=article_id or uuid4(),
        outlet_id=outlet_id,
        is_wire_duplicate=False,
    )
    outlet = SimpleNamespace(id=outlet_id, tier=1, name_en=outlet_id, name_bn=outlet_id)
    return art, outlet


def test_worker_cli_llm_profile_flag() -> None:
    assert worker._parse_args(["--once", "--llm-profile", "free"]).llm_profile == "free"
    assert worker._parse_args(["--once", "--llm-profile", "paid"]).llm_profile == "paid"
    assert worker._parse_args(["--once"]).llm_profile is None

    with pytest.raises(SystemExit) as exc_info:
        worker._parse_args(["--once", "--llm-profile", "enterprise"])
    assert exc_info.value.code != 0


def test_main_overrides_llm_profile_and_passes_to_collector(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "LLM_PROFILE", "paid")
    captured: dict[str, Any] = {}

    class _FakeCollector:
        def __init__(self, **kwargs: Any) -> None:
            captured["collector_kwargs"] = kwargs
            captured["settings_at_collector_init"] = settings.LLM_PROFILE

        def on_event(self, _event: Any) -> None:
            return None

        def build_summary(self) -> SimpleNamespace:
            return SimpleNamespace(llm_profile=settings.LLM_PROFILE)

    async def _fake_async_main(args: Any, **_kwargs: Any) -> None:
        captured["settings_at_run"] = settings.LLM_PROFILE
        captured["args_profile"] = args.llm_profile

    monkeypatch.setattr(worker, "SummaryCollector", _FakeCollector)
    monkeypatch.setattr(worker, "_async_main", _fake_async_main)
    monkeypatch.setattr(worker, "configure_worker_logging", lambda **_kwargs: None)
    monkeypatch.setattr(
        "app.worker_tui.render_final_summary",
        lambda summary: captured.setdefault("rendered", summary),
    )

    worker.main(["--once", "--no-tui", "--llm-profile", "free", "--log-file", "none"])

    assert settings.LLM_PROFILE == "free"
    assert captured["settings_at_collector_init"] == "free"
    assert captured["collector_kwargs"]["llm_profile"] == "free"
    assert captured["settings_at_run"] == "free"


def test_main_overrides_llm_profile_and_passes_to_tui(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "LLM_PROFILE", "paid")
    captured: dict[str, Any] = {}

    class _FakeTuiApp:
        def __init__(self, **kwargs: Any) -> None:
            captured["tui_kwargs"] = kwargs
            captured["settings_at_tui_init"] = settings.LLM_PROFILE

        def run(self) -> None:
            return None

    monkeypatch.setattr(worker, "configure_worker_logging", lambda **_kwargs: None)
    monkeypatch.setattr("app.worker_tui.WorkerTuiApp", _FakeTuiApp)
    monkeypatch.setattr("app.worker_tui.render_final_summary", lambda _s: None)

    worker.main(["--once", "--tui", "--llm-profile", "free", "--log-file", "none"])

    assert settings.LLM_PROFILE == "free"
    assert captured["settings_at_tui_init"] == "free"
    assert captured["tui_kwargs"]["llm_profile"] == "free"


def test_resolve_surviving_cluster_id_handles_chained_merges_and_cycles() -> None:
    cid_a, cid_b, cid_c, cid_d = uuid4(), uuid4(), uuid4(), uuid4()
    merged_into = {cid_a: cid_b, cid_b: cid_c}

    assert worker._resolve_surviving_cluster_id(cid_a, merged_into) == cid_c
    assert worker._resolve_surviving_cluster_id(cid_b, merged_into) == cid_c
    assert worker._resolve_surviving_cluster_id(cid_c, merged_into) == cid_c
    assert worker._resolve_surviving_cluster_id(cid_d, merged_into) == cid_d

    # Cyclic mapping (A -> B -> A) and self-loop (C -> C) must terminate safely.
    cycle_map = {cid_a: cid_b, cid_b: cid_a, cid_c: cid_c}
    assert worker._resolve_surviving_cluster_id(cid_a, cycle_map) in {cid_a, cid_b}
    assert worker._resolve_surviving_cluster_id(cid_c, cycle_map) == cid_c


@pytest.mark.asyncio
async def test_coalesced_summarization_resolves_chain_calls_llm_once_and_skips_single_outlet(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cid_a, cid_b, cid_c, cid_single = uuid4(), uuid4(), uuid4(), uuid4()
    art_1, art_2, art_3, art_4, art_single = uuid4(), uuid4(), uuid4(), uuid4(), uuid4()

    t_c = datetime(2026, 4, 15, 11, 30, tzinfo=UTC)
    cluster_c = _make_cluster(cid_c, event_time=t_c, district_id="BD-13")
    cluster_single = _make_cluster(cid_single, district_id="BD-26")

    # Absorbed A and B are already deleted from DB; only C and standalone single-outlet D exist.
    fake_session = _FakeAsyncSession({cid_c: cluster_c, cid_single: cluster_single})
    articles_by_cluster = {
        cid_c: [
            _make_original("prothomalo", article_id=art_1),
            _make_original("thedailystar", article_id=art_2),
            _make_original("bdnews24", article_id=art_3),
        ],
        cid_single: [
            _make_original("prothomalo", article_id=art_single),
        ],
    }

    async def _fake_list_cluster_articles(_sess: Any, cid: UUID, **_kwargs: Any) -> list[Any]:
        return articles_by_cluster.get(cid, [])

    summary_calls: list[dict[str, Any]] = []
    verification_calls: list[dict[str, Any]] = []

    def _fake_verify(cluster: Any, synth: Any, **kwargs: Any) -> None:
        verification_calls.append({"cluster_id": cluster.id, "synth": synth, **kwargs})

    async def _fake_apply_summary(
        _sess: Any,
        cluster: Any,
        *,
        trigger_article_ids: list[UUID],
        previous_event_time: datetime | None = None,
        previous_location_precision: str | None = None,
        previous_district_id: str | None = None,
        force_revision: bool = False,
        allow_llm: bool = True,
        require_llm: bool = False,
        on_synthesis: Any = None,
    ) -> bool:
        summary_calls.append(
            {
                "cluster_id": cluster.id,
                "trigger_article_ids": list(trigger_article_ids),
                "previous_event_time": previous_event_time,
                "previous_location_precision": previous_location_precision,
                "previous_district_id": previous_district_id,
                "force_revision": force_revision,
                "allow_llm": allow_llm,
                "require_llm": require_llm,
                "has_on_synthesis": on_synthesis is not None,
            }
        )
        if on_synthesis is not None:
            on_synthesis(
                SummarySynthesisResult(
                    headline_en="H",
                    headline_bn="হ",
                    summary_en="S [Prothom Alo].",
                    summary_bn="স [প্রথম আলো]।",
                    what_changed_en="chg",
                    what_changed_bn="পরিবর্তন",
                    fact_attributions=[],
                    used_llm=True,
                )
            )
        return True

    monkeypatch.setattr(worker, "list_cluster_articles", _fake_list_cluster_articles)
    monkeypatch.setattr(worker, "apply_cluster_summary_and_emit", _fake_apply_summary)
    monkeypatch.setattr(worker, "apply_llm_low_confidence_verification", _fake_verify)

    dirty_clusters = {
        cid_a: {
            "trigger_article_ids": [art_1, art_2],
            "max_cls_conf": 0.35,
            "ambiguous_upazilas": ["Mirpur"],
            "language": "bn",
            "is_update": False,
        },
        cid_b: {
            "trigger_article_ids": [art_2, art_3],
            "max_cls_conf": 0.42,
            "ambiguous_upazilas": ["Mirpur", "Kaliganj"],
            "language": "en",
            "is_update": True,
        },
        cid_c: {
            "trigger_article_ids": [art_4],
            "max_cls_conf": 0.30,
            "language": "bn",
            "is_update": True,
        },
        cid_single: {
            "trigger_article_ids": [art_single],
            "max_cls_conf": 0.90,
            "language": "bn",
            "is_update": True,
        },
    }
    merged_into = {cid_a: cid_b, cid_b: cid_c}
    fake_gazetteer = SimpleNamespace()

    stage_events: list[StageEvent] = []

    def _on_evt(ev: Any) -> None:
        if isinstance(ev, StageEvent) and ev.stage == "summarize":
            stage_events.append(ev)

    subscribe(_on_evt)
    try:
        summarized = await worker._run_coalesced_llm_summaries(
            fake_session,  # type: ignore[arg-type]
            dirty_clusters,
            merged_into,
            fake_gazetteer,  # type: ignore[arg-type]
        )
    finally:
        unsubscribe(_on_evt)

    assert summarized == 1
    assert len(summary_calls) == 1
    call = summary_calls[0]
    assert call["cluster_id"] == cid_c
    assert call["allow_llm"] is True
    assert call["force_revision"] is True
    assert call["require_llm"] is True
    assert call["trigger_article_ids"] == [art_1, art_2, art_3, art_4]
    assert call["previous_event_time"] == t_c
    assert call["previous_location_precision"] == "District-wide"
    assert call["previous_district_id"] == "BD-13"
    assert call["has_on_synthesis"] is True

    assert len(verification_calls) == 1
    assert verification_calls[0]["cluster_id"] == cid_c
    assert verification_calls[0]["cls_confidence"] == pytest.approx(0.42)
    assert verification_calls[0]["ambiguous_upazilas"] == ["Mirpur", "Kaliganj"]
    assert verification_calls[0]["language"] == "bn"
    assert verification_calls[0]["gazetteer"] is fake_gazetteer

    assert fake_session.nested_count == 1
    assert fake_session.commit_count == 1
    assert fake_session.rollback_count == 0
    assert [e.status for e in stage_events] == ["started", "progress", "done"]
    assert stage_events[-1].current == 1
    assert stage_events[-1].total == 1


@pytest.mark.asyncio
async def test_coalesced_summarization_same_outlet_update_gate_matches_summarizer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cid_same_outlet_multi = uuid4()
    cid_single_edit = uuid4()
    cid_non_news = uuid4()
    a1, a2, a3, a4 = uuid4(), uuid4(), uuid4(), uuid4()

    clusters = {
        cid_same_outlet_multi: _make_cluster(cid_same_outlet_multi, summary_en="Prior summary."),
        cid_single_edit: _make_cluster(
            cid_single_edit,
            summary_en="Prior summary.",
            current_revision_no=2,
        ),
        cid_non_news: _make_cluster(cid_non_news, content_type="opinion"),
    }
    fake_session = _FakeAsyncSession(clusters)
    articles_by_cluster = {
        cid_same_outlet_multi: [
            _make_original("prothomalo", article_id=a1),
            _make_original("prothomalo", article_id=a2),
        ],
        cid_single_edit: [
            _make_original("prothomalo", article_id=a3),
        ],
        cid_non_news: [
            _make_original("prothomalo", article_id=a4),
            _make_original("thedailystar"),
        ],
    }

    async def _fake_list_cluster_articles(_sess: Any, cid: UUID, **_kwargs: Any) -> list[Any]:
        return articles_by_cluster.get(cid, [])

    called_ids: list[UUID] = []

    async def _fake_apply_summary(_sess: Any, cluster: Any, **_kwargs: Any) -> bool:
        called_ids.append(cluster.id)
        return True

    monkeypatch.setattr(worker, "list_cluster_articles", _fake_list_cluster_articles)
    monkeypatch.setattr(worker, "apply_cluster_summary_and_emit", _fake_apply_summary)

    dirty_clusters = {
        cid_same_outlet_multi: {"trigger_article_ids": [a2], "is_update": True},
        cid_single_edit: {"trigger_article_ids": [a3], "is_update": True},
        cid_non_news: {"trigger_article_ids": [a4], "is_update": True},
    }
    summarized = await worker._run_coalesced_llm_summaries(
        fake_session,  # type: ignore[arg-type]
        dirty_clusters,
        {},
        SimpleNamespace(),  # type: ignore[arg-type]
    )

    assert summarized == 1
    assert called_ids == [cid_same_outlet_multi]


@pytest.mark.asyncio
async def test_coalesced_summarization_handles_fallback_noop_and_isolates_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cid_fallback = uuid4()
    cid_error = uuid4()
    cid_ok = uuid4()
    a1, a2, a3 = uuid4(), uuid4(), uuid4()

    clusters = {
        cid_fallback: _make_cluster(cid_fallback),
        cid_error: _make_cluster(cid_error),
        cid_ok: _make_cluster(cid_ok),
    }
    fake_session = _FakeAsyncSession(clusters)
    articles_by_cluster = {
        cid_fallback: [_make_original("prothomalo", article_id=a1), _make_original("thedailystar")],
        cid_error: [_make_original("prothomalo", article_id=a2), _make_original("thedailystar")],
        cid_ok: [_make_original("prothomalo", article_id=a3), _make_original("thedailystar")],
    }

    async def _fake_list_cluster_articles(_sess: Any, cid: UUID, **_kwargs: Any) -> list[Any]:
        return articles_by_cluster.get(cid, [])

    async def _fake_apply_summary(_sess: Any, cluster: Any, **kwargs: Any) -> bool:
        assert kwargs["allow_llm"] is True
        assert kwargs["force_revision"] is True
        assert kwargs["require_llm"] is True
        if cluster.id == cid_fallback:
            return False
        if cluster.id == cid_error:
            raise RuntimeError("transient db error")
        return True

    monkeypatch.setattr(worker, "list_cluster_articles", _fake_list_cluster_articles)
    monkeypatch.setattr(worker, "apply_cluster_summary_and_emit", _fake_apply_summary)

    dirty_clusters = {
        cid_fallback: {"trigger_article_ids": [a1]},
        cid_error: {"trigger_article_ids": [a2]},
        cid_ok: {"trigger_article_ids": [a3]},
    }
    summarized = await worker._run_coalesced_llm_summaries(
        fake_session,  # type: ignore[arg-type]
        dirty_clusters,
        {},
        SimpleNamespace(),  # type: ignore[arg-type]
    )

    assert summarized == 1
    assert fake_session.nested_count == 3
    assert fake_session.commit_count == 2  # fallback no-op + ok cluster
    assert fake_session.rollback_count == 1  # errored cluster rolled back cleanly


@pytest.mark.asyncio
@pytest.mark.parametrize("profile_name", ["free", "paid"])
async def test_run_pipeline_once_wires_hydration_tick_reset_and_coalescing(
    monkeypatch: pytest.MonkeyPatch,
    profile_name: str,
) -> None:
    monkeypatch.setattr(settings, "LLM_PROFILE", profile_name)
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-api-key")

    art_id = uuid4()
    cid_a = uuid4()
    cid_b = uuid4()
    outlet = SimpleNamespace(
        id="prothomalo",
        tier=1,
        name_en="Prothom Alo",
        name_bn="প্রথম আলো",
        domain="prothomalo.com",
    )
    article = SimpleNamespace(
        id=art_id,
        outlet_id="prothomalo",
        title="Dhaka traffic update",
        title_norm="dhaka traffic update",
        title_clean_norm="dhaka traffic update",
        body="Body text",
        body_norm="body text",
        body_quality="full",
        url="https://prothomalo.com/1",
        rss_categories=[],
        published_time=datetime(2026, 4, 15, 10, 0, tzinfo=UTC),
        minhash_sig=b"",
        cluster_id=None,
        update_count=0,
        dense_embedding=[0.1, 0.2],
        title_embedding=[0.1, 0.2],
        pipeline_status="ingested",
        content_type="news",
    )

    class _FakeExecResult:
        def __init__(self, rows: list[Any]) -> None:
            self._rows = rows

        def all(self) -> list[Any]:
            return list(self._rows)

        def scalars(self) -> _FakeExecResult:
            return self

    class _FakePipelineSession:
        def __init__(self) -> None:
            self._exec_calls = 0

        async def __aenter__(self) -> _FakePipelineSession:
            return self

        async def __aexit__(self, *_exc: Any) -> None:
            return None

        async def execute(self, stmt: Any) -> _FakeExecResult:
            if "JOIN outlets" in str(stmt):
                self._exec_calls += 1
                if self._exec_calls == 1:
                    return _FakeExecResult([(article, outlet)])
            return _FakeExecResult([])

        async def get(self, _model: Any, pk: UUID) -> Any:
            return article if pk == art_id else None

        @asynccontextmanager
        async def begin_nested(self):
            yield self

        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

    events_seen: dict[str, Any] = {
        "reset_calls": 0,
        "hydrate_calls": [],
        "process_allow_llm": [],
        "consolidate_calls": [],
        "coalesce_calls": [],
    }

    async def _fake_poll_due_outlets(*_args: Any, **_kwargs: Any) -> list[UUID]:
        return []

    async def _fake_from_db(_sess: Any) -> Any:
        return SimpleNamespace()

    def _fake_reset() -> None:
        events_seen["reset_calls"] += 1

    async def _fake_hydrate(_sess: Any, *, profile_name: str, api_key: str) -> None:
        events_seen["hydrate_calls"].append((profile_name, api_key))

    async def _fake_check_wire_dup(*_args: Any, **_kwargs: Any) -> None:
        return None

    async def _fake_process_single(
        _sess: Any,
        art: Any,
        *_args: Any,
        allow_llm_summary: bool = True,
        dirty_summary_clusters: dict[UUID, dict[str, Any]] | None = None,
        **_kwargs: Any,
    ) -> None:
        events_seen["process_allow_llm"].append(allow_llm_summary)
        art.cluster_id = cid_a
        art.pipeline_status = "completed"
        if dirty_summary_clusters is not None:
            dirty_summary_clusters[cid_a] = {"trigger_article_ids": [art.id]}

    async def _fake_consolidate(
        _sess: Any,
        *,
        allow_llm_summary: bool = True,
        merged_into: dict[UUID, UUID] | None = None,
        dirty_summary_clusters: dict[UUID, dict[str, Any]] | None = None,
        **_kwargs: Any,
    ) -> int:
        events_seen["consolidate_calls"].append(allow_llm_summary)
        if merged_into is not None:
            merged_into[cid_a] = cid_b
        if dirty_summary_clusters is not None:
            dirty_summary_clusters[cid_b] = {"trigger_article_ids": [art_id]}
        return 1

    async def _fake_run_coalesced(
        _sess: Any,
        dirty: dict[UUID, dict[str, Any]],
        merged: dict[UUID, UUID],
        _gaz: Any,
    ) -> int:
        events_seen["coalesce_calls"].append((dict(dirty), dict(merged)))
        return 1

    async def _fake_prune(_sess: Any) -> dict[str, int]:
        return {}

    async def _fake_spend(_sess: Any) -> float:
        return 0.0

    monkeypatch.setattr(worker, "AsyncSessionLocal", lambda: _FakePipelineSession())
    monkeypatch.setattr(worker, "poll_due_outlets", _fake_poll_due_outlets)
    monkeypatch.setattr(
        worker.GeoGazetteer,
        "from_db",
        classmethod(lambda _cls, s: _fake_from_db(s)),
    )
    monkeypatch.setattr(worker, "reset_pair_verifier_tick_counters", _fake_reset)
    monkeypatch.setattr(worker, "hydrate_model_quota_state", _fake_hydrate)
    monkeypatch.setattr(worker, "check_wire_duplicate", _fake_check_wire_dup)
    monkeypatch.setattr(worker, "_process_single_article", _fake_process_single)
    monkeypatch.setattr(worker, "consolidate_recent_clusters", _fake_consolidate)
    monkeypatch.setattr(worker, "_run_coalesced_llm_summaries", _fake_run_coalesced)
    monkeypatch.setattr(worker, "prune_stale_storage", _fake_prune)
    monkeypatch.setattr(worker, "get_today_llm_spend_usd", _fake_spend)

    stats = await worker.run_pipeline_once(
        embedder=SimpleNamespace(encode=lambda texts: [[0.1, 0.2] for _ in texts]),  # type: ignore[arg-type]
        ner=SimpleNamespace(),  # type: ignore[arg-type]
        verifier=SimpleNamespace(),  # type: ignore[arg-type]
    )

    assert events_seen["reset_calls"] == 1
    assert events_seen["hydrate_calls"] == [(profile_name, "test-api-key")]
    if profile_name == "free":
        assert events_seen["process_allow_llm"] == [False]
        assert events_seen["consolidate_calls"] == [False]
        assert len(events_seen["coalesce_calls"]) == 1
        dirty_passed, merged_passed = events_seen["coalesce_calls"][0]
        assert cid_a in dirty_passed and cid_b in dirty_passed
        assert merged_passed == {cid_a: cid_b}
        assert stats["summarized"] == 1
    else:
        assert events_seen["process_allow_llm"] == [True]
        assert events_seen["consolidate_calls"] == [True]
        assert events_seen["coalesce_calls"] == []
        assert stats["summarized"] == 0


@pytest.mark.asyncio
async def test_apply_cluster_summary_queries_db_max_revision_when_preloaded_revs_stale() -> None:
    """Coalesced apply_cluster_summary_and_emit avoids duplicate revision_no on stale preload."""
    from unittest.mock import AsyncMock, MagicMock

    from sqlalchemy.ext.asyncio import AsyncSession

    from app.db.models import ClusterRevision
    from app.pipeline.summarizer import apply_cluster_summary_and_emit

    cid = uuid4()
    art, outlet = _make_original("prothom-alo")
    cluster = SimpleNamespace(
        id=cid,
        event_time=datetime(2026, 4, 15, 10, 0, tzinfo=UTC),
        published_time=datetime(2026, 4, 15, 10, 0, tzinfo=UTC),
        location_precision="District-wide",
        district_id="BD2003",
        upazila_id=None,
        category="national",
        is_travel_alert=False,
        content_type="news",
        headline_en="Old",
        headline_bn="পুরনো",
        summary_en="Old summary",
        summary_bn="পুরনো সারাংশ",
        fact_attributions=[],
        corroboration_index=0,
        coverage_breakdown={},
        current_revision_no=1,
        updated_at=datetime(2026, 4, 15, 10, 0, tzinfo=UTC),
    )

    added_objs: list[Any] = []
    fake_session = AsyncMock(spec=AsyncSession)
    fake_session.execute = AsyncMock(return_value=SimpleNamespace(scalar_one=lambda: 5))
    fake_session.add = MagicMock(side_effect=added_objs.append)
    fake_session.flush = AsyncMock()

    stale_preloaded_revs = [SimpleNamespace(revision_no=1)]
    synth = SummarySynthesisResult(
        headline_en="New EN",
        headline_bn="নতুন বিএন",
        summary_en="Updated summary [Prothom Alo].",
        summary_bn="হালনাগাদ সারাংশ [প্রথম আলো]।",
        what_changed_en="Added update.",
        what_changed_bn="হালনাগাদ যুক্ত।",
        fact_attributions=[],
        used_llm=True,
    )

    updated = await apply_cluster_summary_and_emit(
        fake_session,
        cluster,  # type: ignore[arg-type]
        trigger_article_ids=[art.id],
        force_revision=True,
        precomputed_synthesis=synth,
        preloaded_articles=[(art, outlet)],
        preloaded_revisions=stale_preloaded_revs,  # type: ignore[arg-type]
        precomputed_coords=(91.83, 22.35),
    )

    assert updated is True
    assert cluster.current_revision_no == 6
    revs = [obj for obj in added_objs if isinstance(obj, ClusterRevision)]
    assert len(revs) == 1
    assert revs[0].revision_no == 6


@pytest.mark.asyncio
async def test_apply_cluster_summary_replace_initial_revision_updates_rev1_in_place(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """replace_initial_revision=True updates rev 1 in place with is_update=False."""
    from decimal import Decimal
    from unittest.mock import AsyncMock, MagicMock

    from sqlalchemy.ext.asyncio import AsyncSession

    from app.db.models import ClusterRevision
    from app.pipeline import summarizer
    from app.pipeline.summarizer import apply_cluster_summary_and_emit

    cid = uuid4()
    art1, outlet1 = _make_original("prothom-alo")
    art2, outlet2 = _make_original("thedailystar")
    cluster = SimpleNamespace(
        id=cid,
        event_time=datetime(2026, 4, 15, 10, 0, tzinfo=UTC),
        published_time=datetime(2026, 4, 15, 10, 0, tzinfo=UTC),
        location_precision="District-wide",
        district_id="BD3026",
        upazila_id=None,
        category="national",
        is_travel_alert=False,
        content_type="news",
        headline_en="Extractive lead",
        headline_bn="প্রাথমিক শিরোনাম",
        summary_en="Extractive summary [Prothom Alo].",
        summary_bn="প্রাথমিক সারাংশ [প্রথম আলো]।",
        fact_attributions=[],
        corroboration_index=Decimal("0.5"),
        coverage_breakdown={"unique_original_count": 1},
        current_revision_no=1,
        updated_at=datetime(2026, 4, 15, 10, 0, tzinfo=UTC),
    )
    rev1 = SimpleNamespace(
        id=uuid4(),
        cluster_id=cid,
        revision_no=1,
        trigger_article_ids=[art1.id],
        what_changed_en="Initial report captured from Prothom Alo.",
        what_changed_bn="প্রথম আলো-এর প্রাথমিক প্রতিবেদন।",
        headline_en="Extractive lead",
        headline_bn="প্রাথমিক শিরোনাম",
        summary_en="Extractive summary [Prothom Alo].",
        summary_bn="প্রাথমিক সারাংশ [প্রথম আলো]।",
        corroboration_index=Decimal("0.5"),
        coverage_breakdown={"unique_original_count": 1},
        fact_attributions=[],
    )

    synth_calls: list[dict[str, Any]] = []

    async def _fake_synthesize(
        _sess: Any,
        _articles: Any,
        *,
        is_update: bool = False,
        existing_summary_en: str | None = None,
        allow_llm: bool = True,
    ) -> SummarySynthesisResult:
        synth_calls.append(
            {
                "is_update": is_update,
                "existing_summary_en": existing_summary_en,
                "allow_llm": allow_llm,
            }
        )
        return SummarySynthesisResult(
            headline_en="LLM Initial Headline",
            headline_bn="এলএলএম শিরোনাম",
            summary_en="Clean LLM initial summary [Prothom Alo, The Daily Star].",
            summary_bn="পরিচ্ছন্ন এলএলএম সারাংশ [প্রথম আলো, দ্য ডেইলি স্টার]।",
            what_changed_en="Initial corroborated report from two outlets.",
            what_changed_bn="দুইটি সংবাদমাধ্যমের সমন্বিত প্রাথমিক প্রতিবেদন।",
            fact_attributions=[
                {
                    "claim_en": "fact",
                    "claim_bn": "তথ্য",
                    "outlet_ids": ["prothom-alo", "thedailystar"],
                    "evidence": [],
                }
            ],
            used_llm=True,
        )

    outbox_calls: list[dict[str, Any]] = []

    async def _fake_outbox(_sess: Any, **kwargs: Any) -> None:
        outbox_calls.append(kwargs)

    monkeypatch.setattr(summarizer, "synthesize_cluster_summary", _fake_synthesize)
    monkeypatch.setattr(summarizer, "insert_outbox_event", _fake_outbox)

    added_objs: list[Any] = []
    fake_session = AsyncMock(spec=AsyncSession)
    fake_session.execute = AsyncMock(return_value=SimpleNamespace(scalar_one=lambda: 1))
    fake_session.add = MagicMock(side_effect=added_objs.append)
    fake_session.flush = AsyncMock()

    updated = await apply_cluster_summary_and_emit(
        fake_session,
        cluster,  # type: ignore[arg-type]
        trigger_article_ids=[art1.id, art2.id],
        force_revision=True,
        allow_llm=True,
        require_llm=True,
        replace_initial_revision=True,
        emit_outbox=False,
        preloaded_articles=[(art1, outlet1), (art2, outlet2)],
        preloaded_revisions=[rev1],  # type: ignore[list-item]
        precomputed_coords=(90.41, 23.81),
    )

    assert updated is True
    assert synth_calls == [
        {"is_update": False, "existing_summary_en": None, "allow_llm": True}
    ]
    assert cluster.current_revision_no == 1
    assert [obj for obj in added_objs if isinstance(obj, ClusterRevision)] == []
    assert rev1.revision_no == 1
    assert rev1.trigger_article_ids == [art1.id, art2.id]
    assert rev1.headline_en == "LLM Initial Headline"
    assert rev1.summary_en == "Clean LLM initial summary [Prothom Alo, The Daily Star]."
    assert rev1.what_changed_en == "Initial corroborated report from two outlets."
    assert outbox_calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("profile_name", ["proxy", "free"])
async def test_coalesced_new_multi_outlet_cluster_finishes_with_single_revision_and_upserts_index(
    monkeypatch: pytest.MonkeyPatch,
    profile_name: str,
) -> None:
    """New multi-outlet cluster coalesced under free/proxy ends with 1 LLM rev & fresh index."""
    from decimal import Decimal

    from app.pipeline import summarizer
    from app.pipeline.dedup_cluster import ClusterVectorIndex

    monkeypatch.setattr(settings, "LLM_PROFILE", profile_name)
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    if profile_name == "proxy":
        monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
        monkeypatch.setattr(settings, "LLM_SUMMARY_CONCURRENCY", 2)
        monkeypatch.setattr(settings, "LLM_SUMMARY_BATCH_ITEMS", 4)
        monkeypatch.setattr(settings, "LLM_SUMMARY_BATCH_CHARS", 24_000)
    else:
        monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "gemini/gemini-3.5-flash-lite")
        monkeypatch.setattr(settings, "LLM_SUMMARY_CONCURRENCY", 1)
        monkeypatch.setattr(settings, "LLM_SUMMARY_BATCH_ITEMS", 1)

    cid = uuid4()
    now = datetime(2026, 4, 15, 10, 0, tzinfo=UTC)
    outlet_a = SimpleNamespace(
        id="prothom-alo", tier=1, name_en="Prothom Alo", name_bn="প্রথম আলো", scope="national"
    )
    outlet_b = SimpleNamespace(
        id="thedailystar",
        tier=1,
        name_en="The Daily Star",
        name_bn="দ্য ডেইলি স্টার",
        scope="national",
    )
    art1 = SimpleNamespace(
        id=uuid4(),
        outlet_id=outlet_a.id,
        language="en",
        title="Bridge repairs begin",
        body="Repair work began at dawn.",
        url="https://prothomalo.com/1",
        published_time=now,
        content_updated_at=None,
        update_count=0,
        is_wire_duplicate=False,
        body_quality="full",
    )
    art2 = SimpleNamespace(
        id=uuid4(),
        outlet_id=outlet_b.id,
        language="en",
        title="Traffic diverted for bridge work",
        body="Commuters used alternate routes.",
        url="https://thedailystar.net/2",
        published_time=now,
        content_updated_at=None,
        update_count=0,
        is_wire_duplicate=False,
        body_quality="full",
    )
    cluster = SimpleNamespace(
        id=cid,
        event_time=now,
        published_time=now,
        last_article_time=now,
        created_at=now,
        updated_at=now,
        location_precision="District-wide",
        district_id="BD3026",
        upazila_id=None,
        category="transport",
        subcategory=None,
        is_travel_alert=False,
        content_type="news",
        headline_en="Bridge repairs begin",
        headline_bn="সেতু সংস্কার শুরু",
        summary_en="Extractive placeholder [Prothom Alo].",
        summary_bn="প্রাথমিক সারাংশ [প্রথম আলো]।",
        fact_attributions=[],
        corroboration_index=Decimal("1.0"),
        coverage_breakdown={"unique_original_count": 2},
        current_revision_no=1,
        cluster_languages=["en"],
        mentioned_district_ids=["BD3026"],
        is_seeded_mock=False,
        centroid_embedding=[1.0, 0.0],
        title_centroid_embedding=[1.0, 0.0],
    )
    rev1 = SimpleNamespace(
        id=uuid4(),
        cluster_id=cid,
        revision_no=1,
        trigger_article_ids=[art1.id, art2.id],
        what_changed_en="Initial report captured from Prothom Alo.",
        what_changed_bn="প্রথম আলো-এর প্রাথমিক প্রতিবেদন।",
        headline_en=cluster.headline_en,
        headline_bn=cluster.headline_bn,
        summary_en=cluster.summary_en,
        summary_bn=cluster.summary_bn,
        corroboration_index=Decimal("1.0"),
        coverage_breakdown={"unique_original_count": 2},
        fact_attributions=[],
    )

    cluster_index = ClusterVectorIndex()
    cluster_index.upsert(cluster)
    assert cluster_index.get_entry(cid) is not None
    assert cluster_index.get_entry(cid).summary_en == "Extractive placeholder [Prothom Alo]."  # type: ignore[union-attr]

    revisions_in_db = [rev1]
    fake_session = _FakeAsyncSession({cid: cluster})
    fake_session.add = lambda obj: revisions_in_db.append(obj)  # type: ignore[attr-defined]
    fake_session.flush = lambda: asyncio.sleep(0)  # type: ignore[attr-defined]

    async def _fake_list_articles(_sess: Any, target_cid: UUID, **_kwargs: Any) -> list[Any]:
        return [(art1, outlet_a), (art2, outlet_b)] if target_cid == cid else []

    async def _fake_list_revs(_sess: Any, target_cid: UUID) -> list[Any]:
        return list(revisions_in_db) if target_cid == cid else []

    llm_inputs_seen: list[dict[str, Any]] = []

    async def _fake_batch_llm(
        batch: Any, **_kwargs: Any
    ) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
        out = {}
        for item in batch:
            llm_inputs_seen.append(
                {
                    "is_update": item.is_update,
                    "existing_summary_en": item.existing_summary_en,
                }
            )
            out[item.cluster_id] = SummarySynthesisResult(
                headline_en="LLM Bridge Repairs Headline",
                headline_bn="এলএলএম সেতু সংস্কার শিরোনাম",
                summary_en="LLM summary covering both reports [Prothom Alo, The Daily Star].",
                summary_bn="উভয় প্রতিবেদনের সমন্বিত এলএলএম সারাংশ [প্রথম আলো, দ্য ডেইলি স্টার]।",
                what_changed_en="Initial corroborated report.",
                what_changed_bn="প্রাথমিক সমন্বিত প্রতিবেদন।",
                fact_attributions=[],
                used_llm=True,
            )
        return out, [], []

    async def _fake_seq_synth(
        _sess: Any,
        _articles: Any,
        *,
        is_update: bool = False,
        existing_summary_en: str | None = None,
        allow_llm: bool = True,
    ) -> SummarySynthesisResult:
        llm_inputs_seen.append(
            {
                "is_update": is_update,
                "existing_summary_en": existing_summary_en,
                "allow_llm": allow_llm,
            }
        )
        return SummarySynthesisResult(
            headline_en="LLM Bridge Repairs Headline",
            headline_bn="এলএলএম সেতু সংস্কার শিরোনাম",
            summary_en="LLM summary covering both reports [Prothom Alo, The Daily Star].",
            summary_bn="উভয় প্রতিবেদনের সমন্বিত এলএলএম সারাংশ [প্রথম আলো, দ্য ডেইলি স্টার]।",
            what_changed_en="Initial corroborated report.",
            what_changed_bn="প্রাথমিক সমন্বিত প্রতিবেদন।",
            fact_attributions=[],
            used_llm=True,
        )

    async def _noop(*_args: Any, **_kwargs: Any) -> None:
        return None

    async def _fake_build_payload(
        _sess: Any, cl: Any, *_args: Any, **_kwargs: Any
    ) -> tuple[str, dict[str, Any]]:
        return "cluster_upserted", {"id": str(cl.id)}

    monkeypatch.setattr(worker, "list_cluster_articles", _fake_list_articles)
    monkeypatch.setattr(worker, "list_cluster_revisions", _fake_list_revs)
    monkeypatch.setattr(summarizer, "list_cluster_articles", _fake_list_articles)
    monkeypatch.setattr(summarizer, "list_cluster_revisions", _fake_list_revs)
    monkeypatch.setattr(summarizer, "synthesize_cluster_summary", _fake_seq_synth)
    monkeypatch.setattr(summarizer, "_build_outbox_payload", _fake_build_payload)
    monkeypatch.setattr(summarizer, "insert_outbox_event", _noop)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _fake_batch_llm)
    monkeypatch.setattr(worker, "apply_llm_low_confidence_verification", lambda *_a, **_kw: None)

    dirty_clusters = {
        cid: {
            "trigger_article_ids": [art1.id, art2.id],
            "language": "en",
            "is_update": True,
            "initial_extractive_rev": True,
        }
    }
    summarized = await worker._run_coalesced_llm_summaries(
        fake_session,  # type: ignore[arg-type]
        dirty_clusters,
        {},
        SimpleNamespace(),  # type: ignore[arg-type]
        cluster_index=cluster_index,
    )

    assert summarized == 1
    assert len(llm_inputs_seen) == 1
    assert llm_inputs_seen[0]["is_update"] is False
    assert llm_inputs_seen[0]["existing_summary_en"] is None
    assert len(revisions_in_db) == 1
    assert revisions_in_db[0].revision_no == 1
    assert revisions_in_db[0].headline_en == "LLM Bridge Repairs Headline"
    assert revisions_in_db[0].summary_en == (
        "LLM summary covering both reports [Prothom Alo, The Daily Star]."
    )
    assert cluster.current_revision_no == 1

    entry = cluster_index.get_entry(cid)
    assert entry is not None
    assert entry.headline_en == "LLM Bridge Repairs Headline"
    assert entry.summary_en == "LLM summary covering both reports [Prothom Alo, The Daily Star]."
    assert entry.current_revision_no == 1


@pytest.mark.asyncio
async def test_run_pipeline_once_new_multi_outlet_cluster_ends_with_one_rev_and_fresh_cache(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
) -> None:
    """End-to-end tick under proxy profile yields 1 LLM revision and fresh ClusterVectorIndex."""
    from datetime import timedelta

    from sqlalchemy import delete, func, select

    from app.db.models import ClusterRevision, NewsArticle, NewsCluster, Outlet, RealtimeOutbox
    from app.db.session import AsyncSessionLocal
    from app.pipeline.dedup_cluster import ClusterVectorIndex, vector_index_cache_path
    from app.pipeline.geocoder import GeoGazetteer, NullLocationNer
    from app.pipeline.ingest import compute_minhash_bytes
    from app.pipeline.pair_verifier import RuleBasedPairVerifier

    monkeypatch.setattr(settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-proxy-key")
    monkeypatch.setattr(settings, "LLM_SUMMARY_CONCURRENCY", 2)
    monkeypatch.setattr(settings, "LLM_SUMMARY_BATCH_ITEMS", 4)
    monkeypatch.setattr(settings, "LLM_SUMMARY_BATCH_CHARS", 24_000)
    monkeypatch.setattr(settings, "VECTOR_INDEX_CACHE_DIR", tmp_path)
    monkeypatch.setattr(settings, "VECTOR_INDEX_CACHE_ENABLED", True)
    monkeypatch.setattr(worker, "_VECTOR_INDEX_MIN_PENDING", 1)

    now = datetime.now(UTC).replace(microsecond=0)
    tag = uuid4().hex[:8]
    outlet_a = Outlet(
        id=f"coal-a-{tag}",
        name_en=f"Coalition A {tag}",
        name_bn=f"জোট ক {tag}",
        domain=f"coala-{tag}.example.com",
        feed_url=f"https://coala-{tag}.example.com/rss",
        feed_type="rss",
        language="en",
        scope="national",
    )
    outlet_b = Outlet(
        id=f"coal-b-{tag}",
        name_en=f"Coalition B {tag}",
        name_bn=f"জোট খ {tag}",
        domain=f"coalb-{tag}.example.com",
        feed_url=f"https://coalb-{tag}.example.com/rss",
        feed_type="rss",
        language="en",
        scope="national",
    )
    shared_title = f"Dhaka metro line signal upgrade completed {tag}"
    art1 = NewsArticle(
        id=uuid4(),
        outlet_id=outlet_a.id,
        url=f"https://coala-{tag}.example.com/1",
        title=shared_title,
        title_norm=shared_title.lower(),
        title_clean_norm=shared_title.lower(),
        body="Engineers completed the Dhaka metro signal upgrade overnight.",
        body_norm="engineers completed the dhaka metro signal upgrade overnight.",
        body_quality="full",
        rss_categories=[],
        language="en",
        published_time=now,
        minhash_sig=compute_minhash_bytes(
            shared_title.lower(),
            "engineers completed the dhaka metro signal upgrade overnight.",
        ),
        pipeline_status="ingested",
    )
    art2 = NewsArticle(
        id=uuid4(),
        outlet_id=outlet_b.id,
        url=f"https://coalb-{tag}.example.com/2",
        title=shared_title,
        title_norm=shared_title.lower(),
        title_clean_norm=shared_title.lower(),
        body="Commuters saw smoother trains after the Dhaka metro signal upgrade.",
        body_norm="commuters saw smoother trains after the dhaka metro signal upgrade.",
        body_quality="full",
        rss_categories=[],
        language="en",
        published_time=now + timedelta(minutes=2),
        minhash_sig=compute_minhash_bytes(
            shared_title.lower(),
            "commuters saw smoother trains after the dhaka metro signal upgrade.",
        ),
        pipeline_status="ingested",
    )

    class _ConstEmbedder:
        def encode(self, texts: list[str], **_kw: Any) -> list[list[float]]:
            vec = [0.0] * 1024
            vec[12] = 1.0
            return [list(vec) for _ in texts]

    llm_inputs: list[dict[str, Any]] = []

    async def _fake_batch_llm(
        batch: Any, **_kwargs: Any
    ) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
        res_map = {}
        for item in batch:
            llm_inputs.append(
                {
                    "cluster_id": item.cluster_id,
                    "is_update": item.is_update,
                    "existing_summary_en": item.existing_summary_en,
                }
            )
            res_map[item.cluster_id] = SummarySynthesisResult(
                headline_en=f"LLM Signal Upgrade {tag}",
                headline_bn=f"এলএলএম সিগন্যাল উন্নয়ন {tag}",
                summary_en=(
                    f"Metro signal upgrade completed [{outlet_a.name_en}, {outlet_b.name_en}]."
                ),
                summary_bn=(
                    f"মেট্রো সিগন্যাল উন্নয়ন সম্পন্ন [{outlet_a.name_bn}, {outlet_b.name_bn}]।"
                ),
                what_changed_en="Initial corroborated metro report.",
                what_changed_bn="প্রাথমিক সমন্বিত মেট্রো প্রতিবেদন।",
                fact_attributions=[],
                used_llm=True,
            )
        return res_map, [], []

    async def _no_poll(*_a: Any, **_kw: Any) -> list[UUID]:
        return []

    async def _no_hydrate(*_a: Any, **_kw: Any) -> None:
        return None

    async def _no_prune(*_a: Any, **_kw: Any) -> dict[str, int]:
        return {}

    async def _no_dev_events(*_a: Any, **_kw: Any) -> dict[str, int]:
        return {}

    async def _zero_spend(*_a: Any, **_kw: Any) -> float:
        return 0.0

    async def _zero_int(*_a: Any, **_kw: Any) -> int:
        return 0

    monkeypatch.setattr(worker, "poll_due_outlets", _no_poll)
    monkeypatch.setattr(worker, "hydrate_model_quota_state", _no_hydrate)
    monkeypatch.setattr(worker, "prune_stale_storage", _no_prune)
    monkeypatch.setattr(worker, "prune_archived_event_vectors", _zero_int)
    monkeypatch.setattr(worker, "sync_developing_events", _no_dev_events)
    monkeypatch.setattr(worker, "get_today_llm_spend_usd", _zero_spend)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _fake_batch_llm)
    monkeypatch.setattr(worker, "apply_llm_low_confidence_verification", lambda *_a, **_kw: None)
    monkeypatch.setattr(
        worker.GeoGazetteer,
        "from_db",
        classmethod(lambda _cls, _s: asyncio.sleep(0, result=GeoGazetteer.from_json())),
    )

    max_outbox_seq = 0
    created_cid: UUID | None = None
    try:
        async with AsyncSessionLocal() as session:
            max_outbox_seq = (
                await session.execute(select(func.coalesce(func.max(RealtimeOutbox.seq), 0)))
            ).scalar_one()
            session.add_all([outlet_a, outlet_b])
            await session.flush()
            session.add_all([art1, art2])
            await session.commit()

        shared_index = ClusterVectorIndex()
        stats = await worker.run_pipeline_once(
            embedder=_ConstEmbedder(),  # type: ignore[arg-type]
            ner=NullLocationNer(),
            verifier=RuleBasedPairVerifier(),
            cluster_index=shared_index,
            run_alerts=False,
        )
        assert stats["processed"] >= 2
        assert stats["summarized"] >= 1

        async with AsyncSessionLocal() as session:
            db_a1 = await session.get(NewsArticle, art1.id)
            db_a2 = await session.get(NewsArticle, art2.id)
            assert db_a1 is not None and db_a2 is not None
            assert db_a1.cluster_id is not None
            assert db_a1.cluster_id == db_a2.cluster_id
            created_cid = db_a1.cluster_id

            cluster_row = await session.get(NewsCluster, created_cid)
            assert cluster_row is not None
            assert cluster_row.current_revision_no == 1
            assert cluster_row.headline_en == f"LLM Signal Upgrade {tag}"

            revs = (
                await session.execute(
                    select(ClusterRevision)
                    .where(ClusterRevision.cluster_id == created_cid)
                    .order_by(ClusterRevision.revision_no.asc())
                )
            ).scalars().all()
            assert len(revs) == 1
            assert revs[0].revision_no == 1
            assert revs[0].headline_en == f"LLM Signal Upgrade {tag}"
            assert set(revs[0].trigger_article_ids) == {art1.id, art2.id}

        matching_inputs = [x for x in llm_inputs if x["cluster_id"] == created_cid]
        assert len(matching_inputs) == 1
        assert matching_inputs[0]["is_update"] is False
        assert matching_inputs[0]["existing_summary_en"] is None

        cached_entry = shared_index.get_entry(created_cid)
        assert cached_entry is not None
        assert cached_entry.headline_en == f"LLM Signal Upgrade {tag}"
        assert cached_entry.current_revision_no == 1

        stem = vector_index_cache_path(settings.PG_DSN, tmp_path)
        reloaded = ClusterVectorIndex.load_cache(stem)
        assert reloaded is not None
        reloaded_entry = reloaded.get_entry(created_cid)
        assert reloaded_entry is not None
        assert reloaded_entry.headline_en == f"LLM Signal Upgrade {tag}"
    finally:
        async with AsyncSessionLocal() as cleanup:
            cleanup_cids = set(
                (
                    await cleanup.execute(
                        select(NewsArticle.cluster_id).where(
                            NewsArticle.id.in_([art1.id, art2.id]),
                            NewsArticle.cluster_id.is_not(None),
                        )
                    )
                )
                .scalars()
                .all()
            )
            if created_cid is not None:
                cleanup_cids.add(created_cid)
            await cleanup.execute(
                delete(NewsArticle).where(NewsArticle.id.in_([art1.id, art2.id]))
            )
            if cleanup_cids:
                await cleanup.execute(
                    delete(ClusterRevision).where(ClusterRevision.cluster_id.in_(cleanup_cids))
                )
                await cleanup.execute(
                    delete(NewsCluster).where(NewsCluster.id.in_(cleanup_cids))
                )
            await cleanup.execute(
                delete(Outlet).where(Outlet.id.in_([outlet_a.id, outlet_b.id]))
            )
            await cleanup.execute(delete(RealtimeOutbox).where(RealtimeOutbox.seq > max_outbox_seq))
            await cleanup.commit()


def _make_national_db_cluster(
    *,
    updated_at: datetime,
    summary_status: str = "extractive_only",
    summary_attempts: int = 0,
    summary_last_error_at: datetime | None = None,
    last_revised_max_update_count: int = 0,
) -> Any:
    from decimal import Decimal

    from app.db.models import NewsCluster

    return NewsCluster(
        id=uuid4(),
        location_precision="National",
        category="civic",
        event_time=updated_at,
        event_time_confidence="fallback",
        published_time=updated_at,
        headline_en="Queue test cluster",
        headline_bn="কিউ পরীক্ষা ক্লাস্টার",
        summary_en="Summary placeholder.",
        summary_bn="সারাংশ।",
        corroboration_index=Decimal("0.50"),
        coverage_breakdown={"unique_original_count": 1},
        fact_attributions=[],
        summary_status=summary_status,
        summary_attempts=summary_attempts,
        summary_last_error_at=summary_last_error_at,
        last_revised_max_update_count=last_revised_max_update_count,
        updated_at=updated_at,
    )


@pytest.mark.asyncio
async def test_claim_pending_summary_clusters_uses_skip_locked_and_recovers_stale(
    seeded_db: None,
) -> None:
    """claim_pending_summary_clusters claims pending, reclaims stale, skips locked/exhausted."""
    from datetime import timedelta

    from sqlalchemy import delete, select

    from app.db.models import NewsCluster
    from app.db.repositories import claim_pending_summary_clusters
    from app.db.session import AsyncSessionLocal

    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    base_ts = datetime(2020, 1, 1, 12, 0, tzinfo=UTC)

    c_pending_old = _make_national_db_cluster(
        updated_at=base_ts,
        summary_status="pending_llm",
        summary_attempts=0,
    )
    c_stale = _make_national_db_cluster(
        updated_at=base_ts + timedelta(minutes=1),
        summary_status="in_progress",
        summary_attempts=1,
        summary_last_error_at=now - timedelta(minutes=15),
    )
    c_pending_new = _make_national_db_cluster(
        updated_at=base_ts + timedelta(minutes=2),
        summary_status="pending_llm",
        summary_attempts=2,
    )
    c_fresh = _make_national_db_cluster(
        updated_at=base_ts + timedelta(minutes=3),
        summary_status="in_progress",
        summary_attempts=1,
        summary_last_error_at=now - timedelta(minutes=5),
    )
    c_exhausted = _make_national_db_cluster(
        updated_at=base_ts - timedelta(minutes=10),
        summary_status="pending_llm",
        summary_attempts=3,
    )
    c_locked = _make_national_db_cluster(
        updated_at=base_ts - timedelta(minutes=5),
        summary_status="pending_llm",
        summary_attempts=0,
    )
    all_clusters = [c_pending_old, c_stale, c_pending_new, c_fresh, c_exhausted, c_locked]
    all_ids = [c.id for c in all_clusters]

    try:
        async with AsyncSessionLocal() as setup_session:
            setup_session.add_all(all_clusters)
            await setup_session.commit()

        # Hold a row-level lock on c_locked in session 1; session 2 must SKIP LOCKED it.
        async with AsyncSessionLocal() as locker_session:
            await locker_session.execute(
                select(NewsCluster.id).where(NewsCluster.id == c_locked.id).with_for_update()
            )
            async with AsyncSessionLocal() as claimer_session:
                claimed_ids = await claim_pending_summary_clusters(
                    claimer_session,
                    limit=10,
                    max_attempts=3,
                    stale_minutes=10,
                    now_utc=now,
                )
                await claimer_session.commit()
            await locker_session.rollback()

        test_claimed = [cid for cid in claimed_ids if cid in all_ids]
        assert test_claimed == [c_pending_old.id, c_stale.id, c_pending_new.id]
        assert c_locked.id not in test_claimed
        assert c_fresh.id not in test_claimed
        assert c_exhausted.id not in test_claimed

        async with AsyncSessionLocal() as verify_session:
            rows = {
                row.id: row
                for row in (
                    await verify_session.execute(
                        select(NewsCluster).where(NewsCluster.id.in_(all_ids))
                    )
                )
                .scalars()
                .all()
            }
        assert rows[c_pending_old.id].summary_status == "in_progress"
        assert rows[c_pending_old.id].summary_attempts == 1
        assert rows[c_pending_old.id].summary_last_error_at == now

        assert rows[c_stale.id].summary_status == "in_progress"
        assert rows[c_stale.id].summary_attempts == 2
        assert rows[c_stale.id].summary_last_error_at == now

        assert rows[c_pending_new.id].summary_status == "in_progress"
        assert rows[c_pending_new.id].summary_attempts == 3
        assert rows[c_pending_new.id].summary_last_error_at == now

        assert rows[c_fresh.id].summary_status == "in_progress"
        assert rows[c_fresh.id].summary_attempts == 1

        assert rows[c_exhausted.id].summary_status == "pending_llm"
        assert rows[c_exhausted.id].summary_attempts == 3

        assert rows[c_locked.id].summary_status == "pending_llm"
        assert rows[c_locked.id].summary_attempts == 0
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(delete(NewsCluster).where(NewsCluster.id.in_(all_ids)))
            await cleanup.commit()


@pytest.mark.asyncio
async def test_mark_cluster_summary_pending_and_release_summary_claim(
    seeded_db: None,
) -> None:
    """mark_cluster_summary_pending, release_summary_claim, and CHECK constraint behave cleanly."""
    from sqlalchemy import delete
    from sqlalchemy.exc import IntegrityError

    from app.db.models import NewsCluster
    from app.db.repositories import mark_cluster_summary_pending, release_summary_claim
    from app.db.session import AsyncSessionLocal

    err_ts = datetime(2026, 12, 20, 11, 30, tzinfo=UTC)
    cluster = _make_national_db_cluster(
        updated_at=err_ts,
        summary_status="in_progress",
        summary_attempts=2,
        summary_last_error_at=err_ts,
    )
    bad_cluster = _make_national_db_cluster(
        updated_at=err_ts,
        summary_status="invalid_status",
    )

    try:
        async with AsyncSessionLocal() as session:
            session.add(cluster)
            await session.commit()

            # reset_attempts=False preserves attempts and last error timestamp.
            await mark_cluster_summary_pending(session, cluster.id, reset_attempts=False)
            await session.commit()
            await session.refresh(cluster)
            assert cluster.summary_status == "pending_llm"
            assert cluster.summary_attempts == 2
            assert cluster.summary_last_error_at == err_ts

            # reset_attempts=True clears attempts and last error timestamp.
            await mark_cluster_summary_pending(session, cluster.id, reset_attempts=True)
            await session.commit()
            await session.refresh(cluster)
            assert cluster.summary_status == "pending_llm"
            assert cluster.summary_attempts == 0
            assert cluster.summary_last_error_at is None

            # release_summary_claim marks terminal failure with timestamp.
            await release_summary_claim(
                session, cluster.id, status="failed", last_error_at=err_ts
            )
            await session.commit()
            await session.refresh(cluster)
            assert cluster.summary_status == "failed"
            assert cluster.summary_last_error_at == err_ts

            # release_summary_claim marks llm_ready and clears error/attempts when requested.
            await release_summary_claim(
                session, cluster.id, status="llm_ready", reset_attempts=True
            )
            await session.commit()
            await session.refresh(cluster)
            assert cluster.summary_status == "llm_ready"
            assert cluster.summary_attempts == 0
            assert cluster.summary_last_error_at is None

            # CHECK constraint rejects unknown status.
            with pytest.raises(IntegrityError):
                async with session.begin_nested():
                    session.add(bad_cluster)
                    await session.flush()
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(
                delete(NewsCluster).where(NewsCluster.id.in_([cluster.id, bad_cluster.id]))
            )
            await cleanup.commit()


@pytest.mark.asyncio
@pytest.mark.parametrize("profile_name", ["proxy", "free"])
async def test_same_tick_single_outlet_two_article_cluster_completes_llm_without_missing_warning(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    profile_name: str,
) -> None:
    """1-outlet 2-article same-tick cluster on proxy/free completes LLM without C3 drop."""
    import logging

    from app.pipeline import summarizer
    from app.pipeline.summarizer import (
        ClusterSummaryInput,
        SummarySourceSnapshot,
        _LlmBatchClusterSummaryItem,
        _LlmClaimItem,
        _LlmClusterSummary,
        _LlmClusterSummaryBatch,
    )

    monkeypatch.setattr(settings, "LLM_PROFILE", profile_name)
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    if profile_name == "proxy":
        monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
        monkeypatch.setattr(settings, "LLM_SUMMARY_CONCURRENCY", 2)
        monkeypatch.setattr(settings, "LLM_SUMMARY_BATCH_ITEMS", 4)
        monkeypatch.setattr(settings, "LLM_SUMMARY_BATCH_CHARS", 24_000)
    else:
        monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "gemini/gemini-3.5-flash-lite")
        monkeypatch.setattr(settings, "LLM_SUMMARY_CONCURRENCY", 1)
        monkeypatch.setattr(settings, "LLM_SUMMARY_BATCH_ITEMS", 1)

    now = datetime(2026, 4, 15, 10, 0, tzinfo=UTC)
    cid = uuid4()
    art1_id = uuid4()
    art2_id = uuid4()
    snaps = [
        SummarySourceSnapshot(
            id=art1_id,
            outlet_id="prothom-alo",
            outlet_name_en="Prothom Alo",
            outlet_name_bn="প্রথম আলো",
            outlet_scope="national",
            language="en",
            title="Initial blast report in Chattogram",
            body="Officials reported a factory fire in Chattogram.",
            url="https://prothomalo.com/a1",
            published_time=now,
        ),
        SummarySourceSnapshot(
            id=art2_id,
            outlet_id="prothom-alo",
            outlet_name_en="Prothom Alo",
            outlet_name_bn="প্রথম আলো",
            outlet_scope="national",
            language="en",
            title="Firefighters control Chattogram factory blaze",
            body="Six fire units brought the Chattogram blaze under control.",
            url="https://prothomalo.com/a2",
            published_time=now,
        ),
    ]

    async def _fake_create_with_completion(**kwargs: Any) -> tuple[Any, Any]:
        resp_model = kwargs["response_model"]
        claim = _LlmClaimItem(
            claim_en="Firefighters controlled the factory blaze.",
            claim_bn="দমকল কর্মীরা কারখানার আগুন নিয়ন্ত্রণে এনেছেন।",
            outlet_ids=["prothom-alo"],
            quote="Six fire units brought the Chattogram blaze under control.",
        )
        completion = SimpleNamespace(usage=SimpleNamespace(prompt_tokens=100, completion_tokens=50))
        if resp_model is _LlmClusterSummaryBatch:
            return (
                _LlmClusterSummaryBatch(
                    items=[
                        _LlmBatchClusterSummaryItem(
                            cluster_ref="0",
                            headline_en="Chattogram factory blaze controlled",
                            headline_bn="চট্টগ্রামে কারখানার আগুন নিয়ন্ত্রণে",
                            summary_en="Firefighters controlled the blaze [Prothom Alo].",
                            summary_bn="দমকল আগুন নিয়ন্ত্রণে এনেছে [প্রথম আলো]।",
                            what_changed_en="Blaze brought under control.",
                            what_changed_bn="আগুন নিয়ন্ত্রণে।",
                            claims=[claim],
                        )
                    ]
                ),
                completion,
            )
        return (
            _LlmClusterSummary(
                headline_en="Chattogram factory blaze controlled",
                headline_bn="চট্টগ্রামে কারখানার আগুন নিয়ন্ত্রণে",
                summary_en="Firefighters controlled the blaze [Prothom Alo].",
                summary_bn="দমকল আগুন নিয়ন্ত্রণে এনেছে [প্রথম আলো]।",
                what_changed_en="Blaze brought under control.",
                what_changed_bn="আগুন নিয়ন্ত্রণে।",
                claims=[claim],
            ),
            completion,
        )

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(
            completions=SimpleNamespace(
                create_with_completion=_fake_create_with_completion,
            )
        )
    )

    async def _fake_candidates(*_a: Any, **_kw: Any) -> list[str]:
        return ["auto:bangla-high-tpm"]

    monkeypatch.setattr(summarizer.instructor, "from_litellm", lambda _fn, **_kw: fake_client)
    monkeypatch.setattr(summarizer.litellm, "completion_cost", lambda **_kw: 0.0)
    monkeypatch.setattr(summarizer, "select_or_wait_candidates_for_task", _fake_candidates)
    monkeypatch.setattr(summarizer, "record_llm_usage", lambda *_a, **_kw: asyncio.sleep(0))
    monkeypatch.setattr(
        summarizer, "get_today_llm_spend_usd", lambda *_a, **_kw: asyncio.sleep(0, result=0.0)
    )

    # Direct batch call with C3 condition: is_update=False, existing_summary_en=None,
    # allow_single_outlet_multi_article=True.
    batch_item = ClusterSummaryInput(
        cluster_id=cid,
        sources=snaps,
        existing_summary_en=None,
        is_update=False,
        allow_single_outlet_multi_article=True,
    )
    res_map, _, _ = await summarizer.synthesize_cluster_batch_llm([batch_item])
    assert cid in res_map
    assert res_map[cid].used_llm is True

    # Direct single-cluster _call_llm_summarizer with same condition.
    outlet_pa = SimpleNamespace(
        id="prothom-alo", tier=1, name_en="Prothom Alo", name_bn="প্রথম আলো", scope="national"
    )
    art_pair = [
        (
            SimpleNamespace(
                id=s.id,
                outlet_id=s.outlet_id,
                language=s.language,
                title=s.title,
                body=s.body,
                url=s.url,
                published_time=s.published_time,
                content_updated_at=None,
                update_count=0,
                is_wire_duplicate=False,
                body_quality="full",
            ),
            outlet_pa,
        )
        for s in snaps
    ]
    single_res = await summarizer._call_llm_summarizer(
        SimpleNamespace(),  # type: ignore[arg-type]
        art_pair,
        existing_summary_en=None,
        is_update=False,
        allow_single_outlet_multi_article=True,
    )
    assert single_res is not None
    assert single_res.used_llm is True

    # End-to-end _run_coalesced_llm_summaries check (must log zero missing warning).
    cluster = _make_cluster(
        cid,
        summary_en="Extractive lead [Prothom Alo].",
        current_revision_no=1,
        cluster_languages=["en"],
    )
    cluster.coverage_breakdown = {"unique_original_count": 2}
    cluster.corroboration_index = 1
    cluster.fact_attributions = []
    cluster.headline_en = "Initial"
    cluster.headline_bn = "প্রাথমিক"
    cluster.summary_bn = "প্রাথমিক [প্রথম আলো]।"
    cluster.updated_at = now
    rev1 = SimpleNamespace(
        id=uuid4(),
        cluster_id=cid,
        revision_no=1,
        trigger_article_ids=[art1_id, art2_id],
        what_changed_en="Initial.",
        what_changed_bn="প্রাথমিক।",
        headline_en="Initial",
        headline_bn="প্রাথমিক",
        summary_en="Extractive lead [Prothom Alo].",
        summary_bn="প্রাথমিক [প্রথম আলো]।",
        corroboration_index=1,
        coverage_breakdown={"unique_original_count": 2},
        fact_attributions=[],
    )
    revs_in_db = [rev1]
    fake_session = _FakeAsyncSession({cid: cluster})
    fake_session.add = lambda obj: revs_in_db.append(obj)  # type: ignore[attr-defined]
    fake_session.flush = lambda: asyncio.sleep(0)  # type: ignore[attr-defined]

    async def _fake_list_arts(_s: Any, target_cid: UUID, **_kw: Any) -> list[Any]:
        return art_pair if target_cid == cid else []

    async def _fake_list_revs(_s: Any, target_cid: UUID) -> list[Any]:
        return list(revs_in_db) if target_cid == cid else []

    async def _noop(*_a: Any, **_kw: Any) -> None:
        return None

    async def _fake_outbox(_s: Any, cl: Any, *_a: Any, **_kw: Any) -> tuple[str, dict[str, Any]]:
        return "cluster_upserted", {"id": str(cl.id)}

    monkeypatch.setattr(worker, "list_cluster_articles", _fake_list_arts)
    monkeypatch.setattr(worker, "list_cluster_revisions", _fake_list_revs)
    monkeypatch.setattr(summarizer, "list_cluster_articles", _fake_list_arts)
    monkeypatch.setattr(summarizer, "list_cluster_revisions", _fake_list_revs)
    monkeypatch.setattr(summarizer, "_build_outbox_payload", _fake_outbox)
    monkeypatch.setattr(summarizer, "insert_outbox_event", _noop)
    monkeypatch.setattr(worker, "persist_model_usage_safe", _noop)
    monkeypatch.setattr(worker, "record_llm_usage", _noop)
    monkeypatch.setattr(worker, "apply_llm_low_confidence_verification", lambda *_a, **_kw: None)

    caplog.set_level(logging.WARNING, logger="app.worker")
    summarized = await worker._run_coalesced_llm_summaries(
        fake_session,  # type: ignore[arg-type]
        {
            cid: {
                "trigger_article_ids": [art1_id, art2_id],
                "language": "en",
                "is_update": True,
                "initial_extractive_rev": True,
            }
        },
        {},
        SimpleNamespace(),  # type: ignore[arg-type]
    )
    assert summarized == 1
    assert not any("Coalesced LLM summary missing" in r.message for r in caplog.records)
    assert len(revs_in_db) == 1
    assert revs_in_db[0].headline_en == "Chattogram factory blaze controlled"


@pytest.mark.asyncio
async def test_cross_tick_join_on_proxy_skips_intermediate_extractive_revision(
    seeded_db: None,
) -> None:
    """Existing llm_ready cluster receiving a 3rd article skips extractive revision & keeps text."""
    from datetime import timedelta
    from decimal import Decimal

    from sqlalchemy import delete, select

    from app.db.models import ClusterRevision, NewsArticle, NewsCluster, Outlet, RealtimeOutbox
    from app.db.session import AsyncSessionLocal
    from app.pipeline.summarizer import apply_cluster_summary_and_emit

    now = datetime.now(UTC).replace(microsecond=0)
    tag = uuid4().hex[:8]
    outlets = [
        Outlet(
            id=f"xrev-{i}-{tag}",
            name_en=f"Outlet {i}",
            name_bn=f"পত্রিকা {i}",
            domain=f"xrev{i}-{tag}.example.com",
            feed_url=f"https://xrev{i}-{tag}.example.com/rss",
            feed_type="rss",
            language="en",
            scope="national",
        )
        for i in range(3)
    ]
    cluster = NewsCluster(
        id=uuid4(),
        location_precision="National",
        category="civic",
        event_time=now,
        event_time_confidence="fallback",
        published_time=now,
        headline_en="Clean LLM Headline",
        headline_bn="পরিচ্ছন্ন এলএলএম শিরোনাম",
        summary_en="Clean LLM summary [Outlet 0, Outlet 1].",
        summary_bn="পরিচ্ছন্ন এলএলএম সারাংশ [পত্রিকা ০, পত্রিকা ১]।",
        corroboration_index=Decimal("1.00"),
        coverage_breakdown={"unique_original_count": 2, "national_count": 2},
        fact_attributions=[],
        current_revision_no=1,
        summary_status="llm_ready",
        summary_attempts=0,
        updated_at=now,
    )
    arts = [
        NewsArticle(
            id=uuid4(),
            outlet_id=outlets[i].id,
            url=f"https://xrev{i}-{tag}.example.com/a",
            title=f"Story part {i} {tag}",
            title_norm=f"story part {i} {tag}",
            title_clean_norm=f"story part {i} {tag}",
            body=f"Report {i} about the national event.",
            body_norm=f"report {i} about the national event.",
            body_quality="full",
            rss_categories=[],
            language="en",
            published_time=now + timedelta(minutes=i),
            minhash_sig=b"",
            cluster_id=cluster.id,
            pipeline_status="completed",
        )
        for i in range(3)
    ]
    rev1 = ClusterRevision(
        id=uuid4(),
        cluster_id=cluster.id,
        revision_no=1,
        trigger_article_ids=[arts[0].id, arts[1].id],
        what_changed_en="Initial LLM synthesis.",
        what_changed_bn="প্রাথমিক এলএলএম সারাংশ।",
        headline_en=cluster.headline_en,
        headline_bn=cluster.headline_bn,
        summary_en=cluster.summary_en,
        summary_bn=cluster.summary_bn,
        corroboration_index=Decimal("1.00"),
        coverage_breakdown={"unique_original_count": 2, "national_count": 2},
        fact_attributions=[],
    )

    max_outbox_seq = 0
    try:
        async with AsyncSessionLocal() as session:
            from sqlalchemy import func

            max_outbox_seq = (
                await session.execute(select(func.coalesce(func.max(RealtimeOutbox.seq), 0)))
            ).scalar_one()
            session.add_all(outlets)
            await session.flush()
            session.add(cluster)
            await session.flush()
            session.add_all(arts)
            session.add(rev1)
            await session.commit()

            # Cross-tick join helper must defer on proxy/free, never on paid or tick-local rev 1.
            pairs = [(a, o) for a, o in zip(arts, outlets, strict=True)]
            assert (
                worker._should_defer_llm_revision(
                    cluster,
                    pairs,
                    allow_llm_summary=False,
                    dirty_summary_clusters={},
                    initial_extractive_cluster_ids=set(),
                )
                is True
            )
            assert (
                worker._should_defer_llm_revision(
                    cluster,
                    pairs,
                    allow_llm_summary=True,
                    dirty_summary_clusters={},
                    initial_extractive_cluster_ids=set(),
                )
                is False
            )
            assert (
                worker._should_defer_llm_revision(
                    cluster,
                    pairs,
                    allow_llm_summary=False,
                    dirty_summary_clusters={cluster.id: {"initial_extractive_rev": True}},
                    initial_extractive_cluster_ids={cluster.id},
                )
                is False
            )

            diff_detected = await apply_cluster_summary_and_emit(
                session,
                cluster,
                trigger_article_ids=[arts[2].id],
                allow_llm=False,
                defer_llm_revision=True,
            )
            await session.commit()

            assert diff_detected is True
            await session.refresh(cluster)
            assert cluster.summary_status == "pending_llm"
            assert cluster.current_revision_no == 1
            assert cluster.headline_en == "Clean LLM Headline"
            assert cluster.summary_en == "Clean LLM summary [Outlet 0, Outlet 1]."
            assert cluster.summary_bn == "পরিচ্ছন্ন এলএলএম সারাংশ [পত্রিকা ০, পত্রিকা ১]।"
            assert int(cluster.coverage_breakdown.get("unique_original_count", 0)) == 3

            revs = (
                await session.execute(
                    select(ClusterRevision)
                    .where(ClusterRevision.cluster_id == cluster.id)
                    .order_by(ClusterRevision.revision_no.asc())
                )
            ).scalars().all()
            assert len(revs) == 1
            assert revs[0].revision_no == 1
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(
                delete(NewsArticle).where(NewsArticle.id.in_([a.id for a in arts]))
            )
            await cleanup.execute(
                delete(ClusterRevision).where(ClusterRevision.cluster_id == cluster.id)
            )
            await cleanup.execute(delete(NewsCluster).where(NewsCluster.id == cluster.id))
            await cleanup.execute(delete(Outlet).where(Outlet.id.in_([o.id for o in outlets])))
            await cleanup.execute(delete(RealtimeOutbox).where(RealtimeOutbox.seq > max_outbox_seq))
            await cleanup.commit()


@pytest.mark.asyncio
async def test_coalesced_queue_persists_retry_terminal_failure_and_budget_skip(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Queue persists pending_llm on failure/budget skip, fails at 3, succeeds next tick."""
    from datetime import timedelta
    from decimal import Decimal

    from sqlalchemy import delete, func, select

    from app.db.models import ClusterRevision, NewsArticle, NewsCluster, Outlet, RealtimeOutbox
    from app.db.session import AsyncSessionLocal
    from app.pipeline.geocoder import GeoGazetteer

    monkeypatch.setattr(settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(settings, "DAILY_LLM_BUDGET_USD", 1.0)
    monkeypatch.setattr(
        type(settings), "effective_summary_concurrency", lambda _self, _p: 1
    )
    monkeypatch.setattr(
        type(settings), "effective_summary_batch_limits", lambda _self, _s: (4, 24_000)
    )

    now = datetime.now(UTC).replace(microsecond=0)
    tag = uuid4().hex[:8]
    outlets = [
        Outlet(
            id=f"qout-{i}-{tag}",
            name_en=f"QOutlet {i}",
            name_bn=f"কিউ {i}",
            domain=f"qout{i}-{tag}.example.com",
            feed_url=f"https://qout{i}-{tag}.example.com/rss",
            feed_type="rss",
            language="en",
            scope="national",
        )
        for i in range(2)
    ]

    def _mk_cluster(status: str, attempts: int) -> NewsCluster:
        return NewsCluster(
            id=uuid4(),
            location_precision="National",
            category="civic",
            event_time=now,
            event_time_confidence="fallback",
            published_time=now,
            headline_en="Old headline",
            headline_bn="পুরনো",
            summary_en="Old summary [QOutlet 0].",
            summary_bn="পুরনো সারাংশ [কিউ ০]।",
            corroboration_index=Decimal("1.00"),
            coverage_breakdown={"unique_original_count": 2},
            fact_attributions=[],
            current_revision_no=1,
            summary_status=status,
            summary_attempts=attempts,
            updated_at=now - timedelta(hours=1),
        )

    c_retry = _mk_cluster("pending_llm", 0)
    c_exhaust = _mk_cluster("pending_llm", 2)
    c_budget = _mk_cluster("extractive_only", 0)
    all_clusters = [c_retry, c_exhaust, c_budget]
    all_arts: list[NewsArticle] = []
    for cl in all_clusters:
        for i, o in enumerate(outlets):
            all_arts.append(
                NewsArticle(
                    id=uuid4(),
                    outlet_id=o.id,
                    url=f"https://qout{i}-{tag}.example.com/{cl.id}",
                    title=f"Event {cl.id} report {i}",
                    title_norm=f"event {cl.id} report {i}",
                    title_clean_norm=f"event {cl.id} report {i}",
                    body=f"Detailed report {i}.",
                    body_norm=f"detailed report {i}.",
                    body_quality="full",
                    rss_categories=[],
                    language="en",
                    published_time=now + timedelta(minutes=i),
                    minhash_sig=b"",
                    cluster_id=cl.id,
                    pipeline_status="completed",
                )
            )

    monkeypatch.setattr(worker, "apply_llm_low_confidence_verification", lambda *_a, **_kw: None)
    gaz = GeoGazetteer.from_json()
    max_outbox_seq = 0
    try:
        async with AsyncSessionLocal() as session:
            max_outbox_seq = (
                await session.execute(select(func.coalesce(func.max(RealtimeOutbox.seq), 0)))
            ).scalar_one()
            session.add_all(outlets)
            await session.flush()
            session.add_all(all_clusters)
            await session.flush()
            from app.db.models import NewsClusterVector

            session.add_all(
                [
                    NewsClusterVector(
                        cluster_id=cl.id,
                        centroid_embedding=cl.centroid_embedding,
                        title_centroid_embedding=cl.title_centroid_embedding,
                    )
                    for cl in all_clusters
                ]
            )
            session.add_all(all_arts)
            await session.commit()

        # Pass 1: LLM returns missing for c_retry and c_exhaust -> pending_llm (1) and failed (3).
        async def _empty_batch(_b: Any, **_kw: Any) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
            return {}, [], []

        monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _empty_batch)
        monkeypatch.setattr(
            worker, "get_today_llm_spend_usd", lambda _s: asyncio.sleep(0, result=0.0)
        )
        stage_events: list[StageEvent] = []

        def _on_ev(ev: Any) -> None:
            if isinstance(ev, StageEvent) and ev.stage == "summarize":
                stage_events.append(ev)

        subscribe(_on_ev)
        try:
            async with AsyncSessionLocal() as session:
                res = await worker._run_coalesced_llm_summaries(
                    session,
                    {
                        c_retry.id: {"trigger_article_ids": []},
                        c_exhaust.id: {"trigger_article_ids": []},
                    },
                    {},
                    gaz,
                )
        finally:
            unsubscribe(_on_ev)

        assert res == 0
        assert any("fail=2" in (e.detail or "") for e in stage_events)
        async with AsyncSessionLocal() as session:
            r_retry = await session.get(NewsCluster, c_retry.id)
            r_exhaust = await session.get(NewsCluster, c_exhaust.id)
            assert r_retry is not None and r_exhaust is not None
            assert r_retry.summary_status == "pending_llm"
            assert r_retry.summary_attempts == 1
            assert r_exhaust.summary_status == "failed"
            assert r_exhaust.summary_attempts == 3

        # Pass 2: daily budget reached (enforce_usd_budget=True) -> pending_llm, attempts kept.
        c_budget_id = c_budget.id
        async with AsyncSessionLocal() as session:
            db_budget = await session.get(NewsCluster, c_budget_id)
            assert db_budget is not None
            db_budget.summary_status = "pending_llm"
            db_budget.summary_attempts = 0
            await session.commit()

        from dataclasses import replace as dc_replace

        orig_get_profile = worker.get_llm_profile

        def _budget_enforced_profile(*args: Any, **kwargs: Any) -> Any:
            return dc_replace(orig_get_profile(*args, **kwargs), enforce_usd_budget=True)

        monkeypatch.setattr(worker, "get_llm_profile", _budget_enforced_profile)
        monkeypatch.setattr(
            worker, "get_today_llm_spend_usd", lambda _s: asyncio.sleep(0, result=5.0)
        )
        async with AsyncSessionLocal() as session:
            res_budget = await worker._run_coalesced_llm_summaries(session, {}, {}, gaz)
        assert res_budget == 0
        async with AsyncSessionLocal() as session:
            r_retry = await session.get(NewsCluster, c_retry.id)
            r_budget = await session.get(NewsCluster, c_budget.id)
            assert r_retry is not None and r_budget is not None
            assert r_retry.summary_status == "pending_llm"
            assert r_retry.summary_attempts == 1
            assert r_budget.summary_status == "pending_llm"
            assert r_budget.summary_attempts == 0
        monkeypatch.setattr(worker, "get_llm_profile", orig_get_profile)

        # Pass 3: empty dirty_clusters drains DB queue and completes both pending clusters.
        async def _ok_batch(batch: Any, **_kw: Any) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
            return (
                {
                    item.cluster_id: SummarySynthesisResult(
                        headline_en="Recovered LLM Headline",
                        headline_bn="পুনরুদ্ধারকৃত শিরোনাম",
                        summary_en="Recovered [QOutlet 0, QOutlet 1].",
                        summary_bn="পুনরুদ্ধার [কিউ ০, কিউ ১]।",
                        what_changed_en="Recovered.",
                        what_changed_bn="পুনরুদ্ধার।",
                        fact_attributions=[],
                        used_llm=True,
                    )
                    for item in batch
                },
                [],
                [],
            )

        monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _ok_batch)
        monkeypatch.setattr(
            worker, "get_today_llm_spend_usd", lambda _s: asyncio.sleep(0, result=0.0)
        )
        async with AsyncSessionLocal() as session:
            res_ok = await worker._run_coalesced_llm_summaries(session, {}, {}, gaz)
        assert res_ok >= 2
        async with AsyncSessionLocal() as session:
            r_retry = await session.get(NewsCluster, c_retry.id)
            r_budget = await session.get(NewsCluster, c_budget.id)
            r_exhaust = await session.get(NewsCluster, c_exhaust.id)
            assert r_retry is not None and r_budget is not None and r_exhaust is not None
            assert r_retry.summary_status == "llm_ready"
            assert r_retry.summary_attempts == 0
            assert r_budget.summary_status == "llm_ready"
            assert r_budget.summary_attempts == 0
            assert r_exhaust.summary_status == "failed"

        # Guard check: stale llm_ready must NOT overwrite a newly re-enqueued pending_llm row.
        async with AsyncSessionLocal() as session:
            r_retry = await session.get(NewsCluster, c_retry.id)
            assert r_retry is not None
            r_retry.summary_status = "pending_llm"
            await session.commit()
            await worker._mark_summary_outcome_db(
                session, r_retry.id, outcome="llm_ready"
            )
            await session.commit()
            await session.refresh(r_retry)
            assert r_retry.summary_status == "pending_llm"
    finally:
        async with AsyncSessionLocal() as cleanup:
            cids = [c.id for c in all_clusters]
            await cleanup.execute(
                delete(NewsArticle).where(NewsArticle.id.in_([a.id for a in all_arts]))
            )
            await cleanup.execute(
                delete(ClusterRevision).where(ClusterRevision.cluster_id.in_(cids))
            )
            await cleanup.execute(delete(NewsCluster).where(NewsCluster.id.in_(cids)))
            await cleanup.execute(delete(Outlet).where(Outlet.id.in_([o.id for o in outlets])))
            await cleanup.execute(delete(RealtimeOutbox).where(RealtimeOutbox.seq > max_outbox_seq))
            await cleanup.commit()


@pytest.mark.asyncio
async def test_revision_locking_never_mutates_rev1_when_db_max_gt_1() -> None:
    """When DB already has rev > 1, replace_initial_revision never mutates rev 1."""
    from unittest.mock import AsyncMock, MagicMock

    from sqlalchemy.ext.asyncio import AsyncSession

    from app.db.models import ClusterRevision
    from app.pipeline.summarizer import apply_cluster_summary_and_emit

    cid = uuid4()
    art, outlet = _make_original("prothom-alo")
    cluster = SimpleNamespace(
        id=cid,
        event_time=datetime(2026, 4, 15, 10, 0, tzinfo=UTC),
        published_time=datetime(2026, 4, 15, 10, 0, tzinfo=UTC),
        location_precision="National",
        district_id=None,
        upazila_id=None,
        category="national",
        is_travel_alert=False,
        content_type="news",
        headline_en="Old",
        headline_bn="পুরনো",
        summary_en="Old summary",
        summary_bn="পুরনো সারাংশ",
        fact_attributions=[],
        corroboration_index=0,
        coverage_breakdown={},
        current_revision_no=1,
        last_revised_max_update_count=0,
        updated_at=datetime(2026, 4, 15, 10, 0, tzinfo=UTC),
    )
    rev1 = SimpleNamespace(
        id=uuid4(),
        cluster_id=cid,
        revision_no=1,
        trigger_article_ids=[art.id],
        headline_en="Keep Rev 1",
        summary_en="Keep Rev 1 Summary",
    )
    added_objs: list[Any] = []
    fake_session = AsyncMock(spec=AsyncSession)
    fake_session.execute = AsyncMock(return_value=SimpleNamespace(scalar_one=lambda: 3))
    fake_session.add = MagicMock(side_effect=added_objs.append)
    fake_session.flush = AsyncMock()

    synth = SummarySynthesisResult(
        headline_en="New EN",
        headline_bn="নতুন বিএন",
        summary_en="Updated summary [Prothom Alo].",
        summary_bn="হালনাগাদ সারাংশ [প্রথম আলো]।",
        what_changed_en="Added update.",
        what_changed_bn="হালনাগাদ যুক্ত।",
        fact_attributions=[],
        used_llm=True,
    )
    updated = await apply_cluster_summary_and_emit(
        fake_session,
        cluster,  # type: ignore[arg-type]
        trigger_article_ids=[art.id],
        force_revision=True,
        replace_initial_revision=True,
        emit_outbox=False,
        precomputed_synthesis=synth,
        preloaded_articles=[(art, outlet)],
        preloaded_revisions=[rev1],  # type: ignore[list-item]
    )
    assert updated is True
    assert rev1.headline_en == "Keep Rev 1"
    assert rev1.summary_en == "Keep Rev 1 Summary"
    new_revs = [o for o in added_objs if isinstance(o, ClusterRevision)]
    assert len(new_revs) == 1
    assert new_revs[0].revision_no == 4
    assert cluster.current_revision_no == 4


def test_has_material_fact_diff_uses_last_revised_max_update_count() -> None:
    """has_material_fact_diff fires only when update_count exceeds last_revised_max_update_count."""
    from app.pipeline.summarizer import has_material_fact_diff

    now = datetime(2026, 4, 15, 10, 0, tzinfo=UTC)
    art_id = uuid4()
    art = SimpleNamespace(
        id=art_id,
        outlet_id="prothom-alo",
        is_wire_duplicate=False,
        update_count=1,
        published_time=now,
        content_updated_at=now,
        minhash_sig=b"",
        title="Same title",
    )
    outlet = SimpleNamespace(id="prothom-alo", tier=1, name_en="Prothom Alo", name_bn="প্রথম আলো")
    cluster = SimpleNamespace(
        current_revision_no=1,
        summary_en="Existing summary [Prothom Alo].",
        coverage_breakdown={"unique_original_count": 1},
        fact_attributions=[{"outlet_ids": ["prothom-alo"]}],
        last_revised_max_update_count=0,
    )
    rev1 = SimpleNamespace(
        revision_no=1,
        trigger_article_ids=[art_id],
        fact_attributions=[{"outlet_ids": ["prothom-alo"]}],
    )
    breakdown = {"unique_original_count": 1}

    # update_count=1 > last_revised_max_update_count=0 -> True.
    assert (
        has_material_fact_diff(
            cluster,  # type: ignore[arg-type]
            [(art, outlet)],  # type: ignore[list-item]
            breakdown,
            trigger_article_ids=[art_id],
            existing_revs=[rev1],  # type: ignore[list-item]
        )
        is True
    )

    # Once revised at update_count=1 -> False (no infinite spurious revision).
    cluster.last_revised_max_update_count = 1
    assert (
        has_material_fact_diff(
            cluster,  # type: ignore[arg-type]
            [(art, outlet)],  # type: ignore[list-item]
            breakdown,
            trigger_article_ids=[art_id],
            existing_revs=[rev1],  # type: ignore[list-item]
        )
        is False
    )

    # New edit bumps update_count=2 > 1 -> True again.
    art.update_count = 2
    assert (
        has_material_fact_diff(
            cluster,  # type: ignore[arg-type]
            [(art, outlet)],  # type: ignore[list-item]
            breakdown,
            trigger_article_ids=[art_id],
            existing_revs=[rev1],  # type: ignore[list-item]
        )
        is True
    )


@pytest.mark.asyncio
async def test_cross_tick_defer_preserves_rev1_and_appends_rev2(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Deferred cross-tick join, in-place edit, and consolidation keep rev 1 and append rev 2."""
    from datetime import timedelta
    from decimal import Decimal

    from sqlalchemy import delete, func, select

    from app.db.models import ClusterRevision, NewsArticle, NewsCluster, Outlet, RealtimeOutbox
    from app.db.session import AsyncSessionLocal
    from app.pipeline.geocoder import GeoGazetteer, NullLocationNer
    from app.pipeline.ingest import compute_minhash_bytes
    from app.pipeline.pair_verifier import RuleBasedPairVerifier

    monkeypatch.setattr(settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(
        type(settings), "effective_summary_concurrency", lambda _self, _p: 1
    )
    monkeypatch.setattr(
        type(settings), "effective_summary_batch_limits", lambda _self, _s: (4, 24_000)
    )
    monkeypatch.setattr(worker, "apply_llm_low_confidence_verification", lambda *_a, **_kw: None)
    monkeypatch.setattr(
        worker, "get_today_llm_spend_usd", lambda _s: asyncio.sleep(0, result=0.0)
    )

    now = datetime.now(UTC).replace(microsecond=0)
    tag = uuid4().hex[:8]
    outlets = [
        Outlet(
            id=f"c1r-{i}-{tag}",
            name_en=f"C1R Outlet {i}",
            name_bn=f"পত্রিকা {i}",
            domain=f"c1r{i}-{tag}.example.com",
            feed_url=f"https://c1r{i}-{tag}.example.com/rss",
            feed_type="rss",
            language="en",
            scope="national",
        )
        for i in range(3)
    ]

    orig_h_en = "Committed Rev 1 LLM Headline"
    orig_s_en = "Committed Rev 1 LLM Summary [C1R Outlet 0, C1R Outlet 1]."
    orig_s_bn = "প্রতিশ্রুত রিভ ১ সারাংশ [পত্রিকা ০, পত্রিকা ১]।"

    def _mk_rev1_cluster() -> NewsCluster:
        return NewsCluster(
            id=uuid4(),
            location_precision="National",
            category="civic",
            event_time=now,
            event_time_confidence="fallback",
            published_time=now,
            headline_en=orig_h_en,
            headline_bn="প্রতিশ্রুত রিভ ১ শিরোনাম",
            summary_en=orig_s_en,
            summary_bn=orig_s_bn,
            corroboration_index=Decimal("1.00"),
            coverage_breakdown={"unique_original_count": 2, "national_count": 2},
            fact_attributions=[],
            current_revision_no=1,
            summary_status="llm_ready",
            summary_attempts=0,
            centroid_embedding=[0.0] * 1024,
            title_centroid_embedding=[0.0] * 1024,
            updated_at=now - timedelta(hours=1),
        )

    c_join = _mk_rev1_cluster()
    c_edit = _mk_rev1_cluster()
    c_cons = _mk_rev1_cluster()
    c_abs = NewsCluster(
        id=uuid4(),
        location_precision="National",
        category="civic",
        event_time=now + timedelta(minutes=5),
        event_time_confidence="fallback",
        published_time=now + timedelta(minutes=5),
        headline_en="Absorbed cluster",
        headline_bn="একীভূত ক্লাস্টার",
        summary_en="Absorbed summary [C1R Outlet 2].",
        summary_bn="একীভূত সারাংশ [পত্রিকা ২]।",
        corroboration_index=Decimal("0.50"),
        coverage_breakdown={"unique_original_count": 1, "national_count": 1},
        fact_attributions=[],
        current_revision_no=1,
        summary_status="extractive_only",
        centroid_embedding=[0.0] * 1024,
        title_centroid_embedding=[0.0] * 1024,
        updated_at=now - timedelta(minutes=5),
    )

    def _unit_vec(idx: int) -> list[float]:
        v = [0.0] * 1024
        v[idx] = 1.0
        return v

    c_join.centroid_embedding = _unit_vec(1)
    c_join.title_centroid_embedding = _unit_vec(1)
    c_edit.centroid_embedding = _unit_vec(2)
    c_edit.title_centroid_embedding = _unit_vec(2)
    c_cons.centroid_embedding = _unit_vec(3)
    c_cons.title_centroid_embedding = _unit_vec(3)
    c_abs.centroid_embedding = _unit_vec(3)
    c_abs.title_centroid_embedding = _unit_vec(3)

    all_clusters = [c_join, c_edit, c_cons, c_abs]
    all_arts: list[NewsArticle] = []
    all_revs: list[ClusterRevision] = []

    def _mk_art(
        cl: NewsCluster,
        outlet: Outlet,
        title: str,
        body: str,
        *,
        idx: int,
        url_suffix: str,
        status: str = "completed",
        update_count: int = 0,
        content_updated_at: datetime | None = None,
    ) -> NewsArticle:
        return NewsArticle(
            id=uuid4(),
            outlet_id=outlet.id,
            url=f"https://{outlet.domain}/{url_suffix}",
            title=title,
            title_norm=title.lower(),
            title_clean_norm=title.lower(),
            body=body,
            body_norm=body.lower(),
            body_quality="full",
            rss_categories=[],
            language="en",
            published_time=now + timedelta(minutes=idx),
            content_updated_at=content_updated_at,
            update_count=update_count,
            minhash_sig=compute_minhash_bytes(title.lower(), body.lower()),
            cluster_id=cl.id if status == "completed" else None,
            pipeline_status=status,
        )

    for cl in (c_join, c_edit, c_cons):
        a0 = _mk_art(
            cl,
            outlets[0],
            f"Dhaka transit update {tag}",
            "Buses rerouted.",
            idx=0,
            url_suffix=f"{cl.id}-0",
        )
        a1 = _mk_art(
            cl,
            outlets[1],
            f"Dhaka transit update {tag}",
            "Commuters waited.",
            idx=1,
            url_suffix=f"{cl.id}-1",
        )
        all_arts.extend([a0, a1])
        all_revs.append(
            ClusterRevision(
                id=uuid4(),
                cluster_id=cl.id,
                revision_no=1,
                trigger_article_ids=[a0.id, a1.id],
                what_changed_en="Initial LLM synthesis.",
                what_changed_bn="প্রাথমিক এলএলএম সারাংশ।",
                headline_en=orig_h_en,
                headline_bn=cl.headline_bn,
                summary_en=orig_s_en,
                summary_bn=orig_s_bn,
                corroboration_index=Decimal("1.00"),
                coverage_breakdown={"unique_original_count": 2, "national_count": 2},
                fact_attributions=[],
            )
        )

    # 3rd article joining c_join across ticks.
    a_join_new = _mk_art(
        c_join,
        outlets[2],
        f"Dhaka transit update {tag}",
        "New bus lane opened in Dhaka.",
        idx=10,
        url_suffix=f"join-{tag}",
        status="ingested",
    )
    # Same-URL in-place edit for c_edit (existing article updated).
    edit_art = next(a for a in all_arts if a.cluster_id == c_edit.id)
    edit_art.title = f"Dhaka transit update {tag} updated"
    edit_art.title_norm = edit_art.title.lower()
    edit_art.title_clean_norm = edit_art.title.lower()
    edit_art.body = "Updated body with revised bus route details."
    edit_art.body_norm = edit_art.body.lower()
    edit_art.update_count = 1
    edit_art.content_updated_at = now + timedelta(minutes=12)
    edit_art.pipeline_status = "ingested"
    # Absorbed article for c_abs -> consolidated into c_cons.
    a_abs = _mk_art(
        c_abs,
        outlets[2],
        f"Dhaka transit update {tag}",
        "Third outlet confirmed transit rerouting.",
        idx=5,
        url_suffix=f"abs-{tag}",
    )
    all_arts.extend([a_join_new, a_abs])

    class _FixedEmbedder:
        def encode(self, texts: list[str], **_kw: Any) -> list[list[float]]:
            return [_unit_vec(1) for _ in texts]

    class _AlwaysSameVerifier:
        async def verify_same_event(self, *_a: Any, **_kw: Any) -> bool:
            return True

    gaz = GeoGazetteer.from_json()
    llm_inputs_seen: list[dict[str, Any]] = []

    async def _fake_batch_llm(
        batch: Any, **_kw: Any
    ) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
        out: dict[UUID, Any] = {}
        for item in batch:
            llm_inputs_seen.append(
                {
                    "cluster_id": item.cluster_id,
                    "is_update": item.is_update,
                    "existing_summary_en": item.existing_summary_en,
                }
            )
            out[item.cluster_id] = SummarySynthesisResult(
                headline_en="Rev 2 LLM Headline",
                headline_bn="রিভ ২ এলএলএম শিরোনাম",
                summary_en="Rev 2 updated summary [C1R Outlet 0, C1R Outlet 1, C1R Outlet 2].",
                summary_bn="রিভ ২ সারাংশ [পত্রিকা ০, পত্রিকা ১, পত্রিকা ২]।",
                what_changed_en="Added third outlet update.",
                what_changed_bn="তৃতীয় সংবাদমাধ্যমের হালনাগাদ যুক্ত।",
                fact_attributions=[],
                used_llm=True,
            )
        return out, [], []

    async def _fake_match_cluster(sess: Any, *_a: Any, **_kw: Any) -> worker.ClusterMatchResult:
        db_cl = await sess.get(NewsCluster, c_join.id)
        return worker.ClusterMatchResult(
            cluster=db_cl,
            decision="same_event",
            score=0.99,
        )

    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _fake_batch_llm)
    monkeypatch.setattr(
        worker, "claim_pending_summary_clusters", lambda *_a, **_kw: asyncio.sleep(0, result=[])
    )
    monkeypatch.setattr(worker, "find_matching_cluster_detailed", _fake_match_cluster)
    monkeypatch.setattr(
        worker,
        "evaluate_cluster_consolidation_pair",
        lambda *_a, **_kw: asyncio.sleep(0, result="same_event"),
    )

    max_outbox_seq = 0
    try:
        async with AsyncSessionLocal() as session:
            max_outbox_seq = (
                await session.execute(select(func.coalesce(func.max(RealtimeOutbox.seq), 0)))
            ).scalar_one()
            session.add_all(outlets)
            await session.flush()
            session.add_all(all_clusters)
            await session.flush()
            from app.db.models import NewsClusterVector

            session.add_all(
                [
                    NewsClusterVector(
                        cluster_id=cl.id,
                        centroid_embedding=cl.centroid_embedding,
                        title_centroid_embedding=cl.title_centroid_embedding,
                    )
                    for cl in all_clusters
                ]
            )
            session.add_all(all_arts)
            session.add_all(all_revs)
            await session.commit()

        dirty: dict[UUID, dict[str, Any]] = {}
        merged_into: dict[UUID, UUID] = {}
        async with AsyncSessionLocal() as session:
            db_join_art = await session.get(NewsArticle, a_join_new.id)
            db_edit_art = await session.get(NewsArticle, edit_art.id)
            assert db_join_art is not None and db_edit_art is not None
            await worker._process_single_article(
                session,
                db_join_art,
                gaz,
                _FixedEmbedder(),  # type: ignore[arg-type]
                precomputed_vec=_unit_vec(1),
                precomputed_title_vec=_unit_vec(1),
                skip_dup_check=True,
                ner=NullLocationNer(),
                outlet=outlets[2],
                verifier=_AlwaysSameVerifier(),  # type: ignore[arg-type]
                allow_llm_summary=False,
                dirty_summary_clusters=dirty,
                initial_extractive_cluster_ids=set(),
            )
            await worker._process_single_article(
                session,
                db_edit_art,
                gaz,
                _FixedEmbedder(),  # type: ignore[arg-type]
                precomputed_vec=_unit_vec(2),
                precomputed_title_vec=_unit_vec(2),
                skip_dup_check=True,
                ner=NullLocationNer(),
                outlet=outlets[0],
                verifier=RuleBasedPairVerifier(),
                allow_llm_summary=False,
                dirty_summary_clusters=dirty,
                initial_extractive_cluster_ids=set(),
            )
            await worker.consolidate_recent_clusters(
                session,
                gazetteer=gaz,
                verifier=_AlwaysSameVerifier(),  # type: ignore[arg-type]
                anchor_cluster_ids={c_cons.id, c_abs.id},
                allow_llm_summary=False,
                merged_into=merged_into,
                dirty_summary_clusters=dirty,
                initial_extractive_cluster_ids=set(),
            )
            await session.commit()

        assert dirty[c_join.id]["initial_extractive_rev"] is False
        assert dirty[c_edit.id]["initial_extractive_rev"] is False
        assert dirty[c_cons.id]["initial_extractive_rev"] is False

        async with AsyncSessionLocal() as session:
            summarized = await worker._run_coalesced_llm_summaries(
                session, dirty, merged_into, gaz
            )
        assert summarized == 3

        by_cid = {x["cluster_id"]: x for x in llm_inputs_seen}
        for cid in (c_join.id, c_edit.id, c_cons.id):
            assert by_cid[cid]["is_update"] is True
            assert by_cid[cid]["existing_summary_en"] == orig_s_en

        async with AsyncSessionLocal() as session:
            for cid in (c_join.id, c_edit.id, c_cons.id):
                revs = (
                    await session.execute(
                        select(ClusterRevision)
                        .where(ClusterRevision.cluster_id == cid)
                        .order_by(ClusterRevision.revision_no.asc())
                    )
                ).scalars().all()
                assert len(revs) == 2
                assert revs[0].revision_no == 1
                assert revs[0].headline_en == orig_h_en
                assert revs[0].summary_en == orig_s_en
                assert revs[1].revision_no == 2
                assert revs[1].headline_en == "Rev 2 LLM Headline"
    finally:
        async with AsyncSessionLocal() as cleanup:
            cids = [c.id for c in all_clusters]
            await cleanup.execute(
                delete(NewsArticle).where(NewsArticle.id.in_([a.id for a in all_arts]))
            )
            await cleanup.execute(
                delete(ClusterRevision).where(ClusterRevision.cluster_id.in_(cids))
            )
            await cleanup.execute(delete(NewsCluster).where(NewsCluster.id.in_(cids)))
            await cleanup.execute(delete(Outlet).where(Outlet.id.in_([o.id for o in outlets])))
            await cleanup.execute(delete(RealtimeOutbox).where(RealtimeOutbox.seq > max_outbox_seq))
            await cleanup.commit()


@pytest.mark.asyncio
async def test_unclaimed_pending_llm_dirty_row_resolves_to_llm_ready(
    seeded_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unclaimed burst dirty row (>64 cap) transitions pending_llm -> llm_ready on success."""
    from datetime import timedelta
    from decimal import Decimal

    from sqlalchemy import delete, func, select

    from app.db.models import ClusterRevision, NewsArticle, NewsCluster, Outlet, RealtimeOutbox
    from app.db.session import AsyncSessionLocal
    from app.pipeline.geocoder import GeoGazetteer

    monkeypatch.setattr(settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(
        type(settings), "effective_summary_concurrency", lambda _self, _p: 1
    )
    monkeypatch.setattr(
        type(settings), "effective_summary_batch_limits", lambda _self, _s: (4, 24_000)
    )
    monkeypatch.setattr(worker, "apply_llm_low_confidence_verification", lambda *_a, **_kw: None)
    monkeypatch.setattr(
        worker, "get_today_llm_spend_usd", lambda _s: asyncio.sleep(0, result=0.0)
    )
    # Simulate claim cap returning empty (cluster not in claimed_set).
    monkeypatch.setattr(
        worker, "claim_pending_summary_clusters", lambda *_a, **_kw: asyncio.sleep(0, result=[])
    )

    now = datetime.now(UTC).replace(microsecond=0)
    tag = uuid4().hex[:8]
    outlets = [
        Outlet(
            id=f"unc-{i}-{tag}",
            name_en=f"Unc {i}",
            name_bn=f"আনক {i}",
            domain=f"unc{i}-{tag}.example.com",
            feed_url=f"https://unc{i}-{tag}.example.com/rss",
            feed_type="rss",
            language="en",
            scope="national",
        )
        for i in range(2)
    ]
    cluster = NewsCluster(
        id=uuid4(),
        location_precision="National",
        category="civic",
        event_time=now,
        event_time_confidence="fallback",
        published_time=now,
        headline_en="Old Burst Headline",
        headline_bn="পুরনো শিরোনাম",
        summary_en="Old burst summary [Unc 0].",
        summary_bn="পুরনো সারাংশ [আনক ০]।",
        corroboration_index=Decimal("1.00"),
        coverage_breakdown={"unique_original_count": 2},
        fact_attributions=[],
        current_revision_no=1,
        summary_status="pending_llm",
        summary_attempts=0,
        updated_at=now - timedelta(minutes=5),
    )
    arts = [
        NewsArticle(
            id=uuid4(),
            outlet_id=outlets[i].id,
            url=f"https://unc{i}-{tag}.example.com/a",
            title=f"Burst story {i} {tag}",
            title_norm=f"burst story {i} {tag}",
            title_clean_norm=f"burst story {i} {tag}",
            body=f"Burst body {i}.",
            body_norm=f"burst body {i}.",
            body_quality="full",
            rss_categories=[],
            language="en",
            published_time=now + timedelta(minutes=i),
            minhash_sig=b"",
            cluster_id=cluster.id,
            pipeline_status="completed",
        )
        for i in range(2)
    ]

    async def _ok_batch(batch: Any, **_kw: Any) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
        return (
            {
                item.cluster_id: SummarySynthesisResult(
                    headline_en="Burst LLM Headline",
                    headline_bn="বার্স্ট এলএলএম শিরোনাম",
                    summary_en="Burst LLM summary [Unc 0, Unc 1].",
                    summary_bn="বার্স্ট সারাংশ [আনক ০, আনক ১]।",
                    what_changed_en="Updated.",
                    what_changed_bn="হালনাগাদ।",
                    fact_attributions=[],
                    used_llm=True,
                )
                for item in batch
            },
            [],
            [],
        )

    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _ok_batch)
    gaz = GeoGazetteer.from_json()
    max_outbox_seq = 0
    try:
        async with AsyncSessionLocal() as session:
            max_outbox_seq = (
                await session.execute(select(func.coalesce(func.max(RealtimeOutbox.seq), 0)))
            ).scalar_one()
            session.add_all(outlets)
            await session.flush()
            session.add(cluster)
            await session.flush()
            session.add_all(arts)
            await session.commit()

        async with AsyncSessionLocal() as session:
            summarized = await worker._run_coalesced_llm_summaries(
                session,
                {cluster.id: {"trigger_article_ids": [arts[1].id]}},
                {},
                gaz,
            )
        assert summarized == 1

        async with AsyncSessionLocal() as session:
            row = await session.get(NewsCluster, cluster.id)
            assert row is not None
            assert row.summary_status == "llm_ready"
            assert row.summary_attempts == 0
            assert row.headline_en == "Burst LLM Headline"
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(
                delete(NewsArticle).where(NewsArticle.id.in_([a.id for a in arts]))
            )
            await cleanup.execute(
                delete(ClusterRevision).where(ClusterRevision.cluster_id == cluster.id)
            )
            await cleanup.execute(delete(NewsCluster).where(NewsCluster.id == cluster.id))
            await cleanup.execute(delete(Outlet).where(Outlet.id.in_([o.id for o in outlets])))
            await cleanup.execute(delete(RealtimeOutbox).where(RealtimeOutbox.seq > max_outbox_seq))
            await cleanup.commit()


@pytest.mark.asyncio
async def test_coalesced_concurrent_cancelled_error_cancels_tasks_and_releases_claims(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CancelledError cancels remaining batch tasks, releases unsettled claims, and re-raises."""
    from sqlalchemy.ext.asyncio import AsyncSession

    monkeypatch.setattr(settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(settings, "LLM_SUMMARY_CONCURRENCY", 2)
    monkeypatch.setattr(settings, "LLM_SUMMARY_BATCH_ITEMS", 1)
    monkeypatch.setattr(settings, "LLM_SUMMARY_BATCH_CHARS", 24_000)

    cid_1 = uuid4()
    cid_2 = uuid4()
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    clusters = {
        cid: SimpleNamespace(
            id=cid,
            content_type="news",
            summary_en="",
            current_revision_no=1,
            summary_attempts=1,
            updated_at=now,
            location_precision="National",
            district_id=None,
            event_time=now,
            cluster_languages=["en"],
        )
        for cid in (cid_1, cid_2)
    }
    released: list[tuple[list[UUID], str]] = []
    started = asyncio.Event()
    started_count = 0
    never_finish = asyncio.Event()
    cancelled_batch_count = 0

    class _FakeExecRes:
        def scalars(self) -> _FakeExecRes:
            return self

        def all(self) -> list[Any]:
            return list(clusters.values())

        def first(self) -> Any:
            return ("in_progress", now)

    class _FakeSess(AsyncSession):
        def __init__(self) -> None:
            self._active = True

        @property
        def is_active(self) -> bool:  # type: ignore[override]
            return self._active

        def in_transaction(self) -> bool:
            return False

        def expunge_all(self) -> None:
            return None

        async def execute(self, *_a: Any, **_kw: Any) -> _FakeExecRes:
            return _FakeExecRes()

        async def get(self, _model: Any, pk: UUID) -> Any:
            return clusters.get(pk)

        async def rollback(self) -> None:
            return None

        async def commit(self) -> None:
            return None

    async def _fake_claim(*_a: Any, **_kw: Any) -> list[UUID]:
        return []

    async def _fake_bulk_articles(*_a: Any, **_kw: Any) -> dict[UUID, list[Any]]:
        outlet_a = SimpleNamespace(
            id="pa", tier=1, name_en="PA", name_bn="পা", scope="national"
        )
        outlet_b = SimpleNamespace(
            id="ds", tier=1, name_en="DS", name_bn="ডিস", scope="national"
        )
        return {
            cid: [
                (
                    SimpleNamespace(
                        id=uuid4(),
                        outlet_id="pa",
                        language="en",
                        title="Headline A",
                        body="Body A",
                        url="https://example.com/a",
                        published_time=now,
                        content_updated_at=None,
                        update_count=0,
                        is_wire_duplicate=False,
                        body_quality="full",
                    ),
                    outlet_a,
                ),
                (
                    SimpleNamespace(
                        id=uuid4(),
                        outlet_id="ds",
                        language="en",
                        title="Headline B",
                        body="Body B",
                        url="https://example.com/b",
                        published_time=now,
                        content_updated_at=None,
                        update_count=0,
                        is_wire_duplicate=False,
                        body_quality="full",
                    ),
                    outlet_b,
                ),
            ]
            for cid in (cid_1, cid_2)
        }

    async def _fake_bulk_revs(*_a: Any, **_kw: Any) -> dict[UUID, list[Any]]:
        return {cid_1: [], cid_2: []}

    async def _hanging_batch(
        _batch: Any, **_kw: Any
    ) -> tuple[dict[Any, Any], list[Any], list[Any]]:
        nonlocal cancelled_batch_count, started_count
        started_count += 1
        if started_count >= 2:
            started.set()
        try:
            await never_finish.wait()
        except asyncio.CancelledError:
            cancelled_batch_count += 1
            raise
        return {}, [], []

    async def _fake_release(_s: Any, cids: list[UUID], *, outcome: str, **_kw: Any) -> None:
        released.append((list(cids), outcome))

    monkeypatch.setattr(worker, "claim_pending_summary_clusters", _fake_claim)
    monkeypatch.setattr(worker, "list_clusters_articles_bulk", _fake_bulk_articles)
    monkeypatch.setattr(worker, "list_clusters_revisions_bulk", _fake_bulk_revs)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _hanging_batch)
    monkeypatch.setattr(worker, "_release_summary_outcomes_safe", _fake_release)

    task = asyncio.create_task(
        worker._run_coalesced_llm_summaries(
            _FakeSess(),
            {cid_1: {"trigger_article_ids": []}, cid_2: {"trigger_article_ids": []}},
            {},
            SimpleNamespace(),  # type: ignore[arg-type]
        )
    )
    try:
        await asyncio.wait_for(started.wait(), timeout=5.0)
    except BaseException:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        raise
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=5.0)

    assert cancelled_batch_count == 2
    assert released and set(released[0][0]) == {cid_1, cid_2}
    assert released[0][1] == "requeue_cancelled"


@pytest.mark.asyncio
async def test_coalesced_sequential_llm_releases_transaction_before_llm_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sequential LLM fallback must close/rollback its read txn before calling external LLM."""
    from sqlalchemy.ext.asyncio import AsyncSession

    from app.pipeline import summarizer

    monkeypatch.setattr(settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "gemini/gemini-3.5-flash-lite")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(settings, "LLM_SUMMARY_CONCURRENCY", 1)
    monkeypatch.setattr(settings, "LLM_SUMMARY_BATCH_ITEMS", 1)

    cid = uuid4()
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    cluster = SimpleNamespace(
        id=cid,
        content_type="news",
        headline_en="",
        headline_bn="",
        summary_en="",
        summary_bn="",
        coverage_breakdown={},
        corroboration_index=None,
        fact_attributions=[],
        last_revised_max_update_count=0,
        summary_status="in_progress",
        current_revision_no=1,
        summary_attempts=1,
        updated_at=now,
        location_precision="National",
        district_id=None,
        mentioned_district_ids=[],
        is_travel_alert=False,
        subcategory=None,
        event_time=now,
        cluster_languages=["en"],
    )
    outlet_a = SimpleNamespace(id="pa", tier=1, name_en="PA", name_bn="পা", scope="national")
    outlet_b = SimpleNamespace(id="ds", tier=1, name_en="DS", name_bn="ডিস", scope="national")
    articles = [
        (
            SimpleNamespace(
                id=uuid4(),
                outlet_id="pa",
                language="en",
                title="Dhaka transit update",
                body="Bus routes adjusted in Dhaka.",
                url="https://example.com/1",
                published_time=now,
                content_updated_at=None,
                update_count=0,
                is_wire_duplicate=False,
                body_quality="full",
            ),
            outlet_a,
        ),
        (
            SimpleNamespace(
                id=uuid4(),
                outlet_id="ds",
                language="en",
                title="Dhaka bus routes updated",
                body="Commuters used revised routes in Dhaka.",
                url="https://example.com/2",
                published_time=now,
                content_updated_at=None,
                update_count=0,
                is_wire_duplicate=False,
                body_quality="full",
            ),
            outlet_b,
        ),
    ]

    class _FakeResult:
        def __init__(self, rows: list[Any]) -> None:
            self._rows = rows

        def first(self) -> Any:
            return self._rows[0] if self._rows else None

        def scalars(self) -> _FakeResult:
            return self

        def all(self) -> list[Any]:
            return list(self._rows)

        def scalar_one(self) -> int:
            return 0

    class _SeqSess(AsyncSession):
        def __init__(self) -> None:
            self._in_txn = True
            self.rollbacks = 0
            self.commits = 0
            self.for_update_calls = 0
            self.events: list[str] = []

        @property
        def is_active(self) -> bool:  # type: ignore[override]
            return True

        def in_transaction(self) -> bool:
            return self._in_txn

        def expunge_all(self) -> None:
            self.events.append("expunge")

        async def get(self, _model: Any, pk: UUID) -> Any:
            return cluster if pk == cid else None

        async def execute(self, stmt: Any, *_a: Any, **_kw: Any) -> _FakeResult:
            if "FOR UPDATE" in str(stmt):
                self.for_update_calls += 1
                self.events.append("for_update")
                return _FakeResult([("in_progress", now)])
            return _FakeResult([])

        @asynccontextmanager
        async def begin_nested(self):
            yield self

        async def rollback(self) -> None:
            self.rollbacks += 1
            self._in_txn = False
            self.events.append("rollback")

        async def commit(self) -> None:
            self.commits += 1
            self._in_txn = False
            self.events.append("commit")

        async def flush(self, *_a: Any, **_kw: Any) -> None:
            return None

        def add(self, _obj: Any) -> None:
            return None

    sess = _SeqSess()
    txn_open_during_llm: list[bool] = []

    async def _fake_claim(*_a: Any, **_kw: Any) -> list[UUID]:
        return []

    async def _fake_list_arts(*_a: Any, **_kw: Any) -> list[Any]:
        return articles

    async def _fake_list_revs(*_a: Any, **_kw: Any) -> list[Any]:
        return []

    async def _fake_batch_llm(
        batch: Any, **_kw: Any
    ) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
        txn_open_during_llm.append(sess.in_transaction())
        sess.events.append("llm")
        return (
            {
                item.cluster_id: SummarySynthesisResult(
                    headline_en="Seq LLM",
                    headline_bn="সিক এলএলএম",
                    summary_en="Summary [PA, DS].",
                    summary_bn="সারাংশ [পা, ডিস]।",
                    what_changed_en="Initial",
                    what_changed_bn="প্রাথমিক",
                    fact_attributions=[],
                    used_llm=True,
                )
                for item in batch
            },
            [],
            [],
        )

    async def _fake_build_payload(
        _s: Any, cl: Any, *_a: Any, **_kw: Any
    ) -> tuple[str, dict[str, Any]]:
        return "cluster_upserted", {"id": str(cl.id)}

    async def _noop(*_a: Any, **_kw: Any) -> None:
        return None

    monkeypatch.setattr(worker, "claim_pending_summary_clusters", _fake_claim)
    monkeypatch.setattr(worker, "list_cluster_articles", _fake_list_arts)
    monkeypatch.setattr(worker, "list_cluster_revisions", _fake_list_revs)
    monkeypatch.setattr(summarizer, "list_cluster_articles", _fake_list_arts)
    monkeypatch.setattr(summarizer, "list_cluster_revisions", _fake_list_revs)
    monkeypatch.setattr(summarizer, "_build_outbox_payload", _fake_build_payload)
    monkeypatch.setattr(summarizer, "insert_outbox_event", _noop)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _fake_batch_llm)
    monkeypatch.setattr(worker, "apply_llm_low_confidence_verification", lambda *_a, **_kw: None)
    monkeypatch.setattr(worker, "_mark_summary_outcome_db", _noop)

    summarized = await worker._run_coalesced_llm_summaries(
        sess,
        {cid: {"trigger_article_ids": []}},
        {},
        SimpleNamespace(),  # type: ignore[arg-type]
    )

    assert summarized == 1
    assert txn_open_during_llm == [False]
    assert sess.events.index("rollback") < sess.events.index("llm")
    assert sess.events.index("llm") < sess.events.index("for_update")
    assert sess.for_update_calls == 2
    assert sess.commits == 1


@pytest.mark.asyncio
async def test_mark_summary_outcome_requeue_cancelled_restores_attempts_without_failing(
    seeded_db: None,
) -> None:
    """requeue_cancelled restores in_progress attempts and clears error timestamp."""
    from sqlalchemy import delete, select

    from app.db.models import NewsCluster
    from app.db.session import AsyncSessionLocal

    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    c_in_prog = _make_national_db_cluster(
        updated_at=now,
        summary_status="in_progress",
        summary_attempts=3,
        summary_last_error_at=now,
    )
    c_pending = _make_national_db_cluster(
        updated_at=now,
        summary_status="pending_llm",
        summary_attempts=2,
        summary_last_error_at=now,
    )
    all_ids = [c_in_prog.id, c_pending.id]
    try:
        async with AsyncSessionLocal() as setup_session:
            setup_session.add_all([c_in_prog, c_pending])
            await setup_session.commit()

        async with AsyncSessionLocal() as sess:
            await worker._mark_summary_outcome_db(
                sess,
                c_in_prog.id,
                outcome="requeue_cancelled",
                now_utc=now,
            )
            await worker._mark_summary_outcome_db(
                sess,
                c_pending.id,
                outcome="requeue_cancelled",
                now_utc=now,
            )
            await sess.commit()

        async with AsyncSessionLocal() as verify_session:
            rows = {
                row.id: row
                for row in (
                    await verify_session.execute(
                        select(NewsCluster).where(NewsCluster.id.in_(all_ids))
                    )
                )
                .scalars()
                .all()
            }
        assert rows[c_in_prog.id].summary_status == "pending_llm"
        assert rows[c_in_prog.id].summary_attempts == 2
        assert rows[c_in_prog.id].summary_last_error_at is None

        assert rows[c_pending.id].summary_status == "pending_llm"
        assert rows[c_pending.id].summary_attempts == 2
        assert rows[c_pending.id].summary_last_error_at is None
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(delete(NewsCluster).where(NewsCluster.id.in_(all_ids)))
            await cleanup.commit()


@pytest.mark.asyncio
async def test_coalesced_sequential_cancelled_error_releases_unsettled_claims(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sequential coalesced run releases unsettled claims with requeue_cancelled on cancel."""
    from sqlalchemy.ext.asyncio import AsyncSession

    monkeypatch.setattr(settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "gemini/gemini-3.5-flash-lite")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(settings, "LLM_SUMMARY_CONCURRENCY", 1)
    monkeypatch.setattr(settings, "LLM_SUMMARY_BATCH_ITEMS", 1)

    cid_1, cid_2 = uuid4(), uuid4()
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    started = asyncio.Event()
    never_finish = asyncio.Event()
    released: list[tuple[list[UUID], str]] = []

    outlet_a = SimpleNamespace(id="pa", tier=1, name_en="PA", name_bn="পা", scope="national")
    outlet_b = SimpleNamespace(id="ds", tier=1, name_en="DS", name_bn="ডিস", scope="national")
    clusters = {
        cid: SimpleNamespace(
            id=cid,
            content_type="news",
            summary_en="",
            summary_status="in_progress",
            summary_attempts=1,
            updated_at=now,
            cluster_languages=["en"],
        )
        for cid in (cid_1, cid_2)
    }
    articles = [
        (
            SimpleNamespace(
                id=uuid4(),
                outlet_id="pa",
                language="en",
                title="Headline A",
                body="Body A",
                url="https://example.com/a",
                published_time=now,
                content_updated_at=None,
                update_count=0,
                is_wire_duplicate=False,
                body_quality="full",
            ),
            outlet_a,
        ),
        (
            SimpleNamespace(
                id=uuid4(),
                outlet_id="ds",
                language="en",
                title="Headline B",
                body="Body B",
                url="https://example.com/b",
                published_time=now,
                content_updated_at=None,
                update_count=0,
                is_wire_duplicate=False,
                body_quality="full",
            ),
            outlet_b,
        ),
    ]

    class _SeqCancelSess(AsyncSession):
        def __init__(self) -> None:
            self._in_txn = True
            self.rollbacks = 0

        @property
        def is_active(self) -> bool:  # type: ignore[override]
            return True

        def in_transaction(self) -> bool:
            return self._in_txn

        def expunge_all(self) -> None:
            return None

        async def get(self, _model: Any, pk: UUID) -> Any:
            return clusters.get(pk)

        async def rollback(self) -> None:
            self.rollbacks += 1
            self._in_txn = False

        async def commit(self) -> None:
            self._in_txn = False

        async def flush(self, *_a: Any, **_kw: Any) -> None:
            return None

    async def _fake_claim(*_a: Any, **_kw: Any) -> list[UUID]:
        return [cid_1, cid_2]

    async def _fake_list_arts(*_a: Any, **_kw: Any) -> list[Any]:
        return articles

    async def _fake_list_revs(*_a: Any, **_kw: Any) -> list[Any]:
        return []

    async def _hanging_batch(
        _batch: Any, **_kw: Any
    ) -> tuple[dict[Any, Any], list[Any], list[Any]]:
        started.set()
        await never_finish.wait()
        return {}, [], []

    async def _fake_release(_s: Any, cids: list[UUID], *, outcome: str, **_kw: Any) -> None:
        released.append((list(cids), outcome))

    monkeypatch.setattr(worker, "claim_pending_summary_clusters", _fake_claim)
    monkeypatch.setattr(worker, "list_cluster_articles", _fake_list_arts)
    monkeypatch.setattr(worker, "list_cluster_revisions", _fake_list_revs)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _hanging_batch)
    monkeypatch.setattr(worker, "_release_summary_outcomes_safe", _fake_release)

    task = asyncio.create_task(
        worker._run_coalesced_llm_summaries(
            _SeqCancelSess(),
            {cid_1: {"trigger_article_ids": []}, cid_2: {"trigger_article_ids": []}},
            {},
            SimpleNamespace(),  # type: ignore[arg-type]
        )
    )
    try:
        await asyncio.wait_for(started.wait(), timeout=5.0)
    except BaseException:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        raise
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=5.0)

    assert len(released) == 1
    assert set(released[0][0]) == {cid_1, cid_2}
    assert released[0][1] == "requeue_cancelled"


@pytest.mark.asyncio
async def test_release_summary_outcomes_safe_falls_back_to_fresh_session_on_closed_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_release_summary_outcomes_safe falls back to AsyncSessionLocal when primary session fails."""
    from sqlalchemy.ext.asyncio import AsyncSession

    cid = uuid4()
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    events: list[str] = []
    marked: list[tuple[UUID, str]] = []

    class _ClosedSess(AsyncSession):
        @property
        def is_active(self) -> bool:  # type: ignore[override]
            return False

        @asynccontextmanager
        async def begin_nested(self):
            raise RuntimeError("closed")
            yield self  # pragma: no cover

        async def rollback(self) -> None:
            events.append("primary_rollback")

    class _FreshSess(AsyncSession):
        @asynccontextmanager
        async def begin_nested(self):
            events.append("fresh_nested")
            yield self

        async def commit(self) -> None:
            events.append("fresh_commit")

    fresh = _FreshSess()

    @asynccontextmanager
    async def _fake_session_factory():
        events.append("fresh_open")
        yield fresh

    async def _fake_mark(sess: Any, cluster_id: UUID, *, outcome: str, **_kw: Any) -> None:
        assert sess is fresh
        marked.append((cluster_id, outcome))

    monkeypatch.setattr(worker, "AsyncSessionLocal", _fake_session_factory)
    monkeypatch.setattr(worker, "_mark_summary_outcome_db", _fake_mark)

    await worker._release_summary_outcomes_safe(
        _ClosedSess(),
        [cid],
        outcome="requeue_cancelled",
        now_utc=now,
    )

    assert marked == [(cid, "requeue_cancelled")]
    assert "fresh_open" in events
    assert "fresh_commit" in events


@pytest.mark.asyncio
async def test_claim_pending_summary_clusters_fails_stale_attempt_exhausted_and_reclaims_retryable(
    seeded_db: None,
) -> None:
    """Stale exhausted in_progress row fails while retryable stale row is reclaimed."""
    from datetime import timedelta

    from sqlalchemy import delete, select

    from app.db.models import NewsCluster
    from app.db.repositories import claim_pending_summary_clusters
    from app.db.session import AsyncSessionLocal

    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    c_exhausted_stale = _make_national_db_cluster(
        updated_at=now - timedelta(hours=2),
        summary_status="in_progress",
        summary_attempts=3,
        summary_last_error_at=now - timedelta(minutes=20),
    )
    c_retryable_stale = _make_national_db_cluster(
        updated_at=now - timedelta(hours=1),
        summary_status="in_progress",
        summary_attempts=2,
        summary_last_error_at=now - timedelta(minutes=20),
    )
    all_ids = [c_exhausted_stale.id, c_retryable_stale.id]
    try:
        async with AsyncSessionLocal() as setup_session:
            setup_session.add_all([c_exhausted_stale, c_retryable_stale])
            await setup_session.commit()

        async with AsyncSessionLocal() as claimer_session:
            claimed_ids = await claim_pending_summary_clusters(
                claimer_session,
                limit=10,
                max_attempts=3,
                stale_minutes=10,
                now_utc=now,
            )
            await claimer_session.commit()

        assert c_exhausted_stale.id not in claimed_ids
        assert c_retryable_stale.id in claimed_ids

        async with AsyncSessionLocal() as verify_session:
            rows = {
                row.id: row
                for row in (
                    await verify_session.execute(
                        select(NewsCluster).where(NewsCluster.id.in_(all_ids))
                    )
                )
                .scalars()
                .all()
            }
        assert rows[c_exhausted_stale.id].summary_status == "failed"
        assert rows[c_exhausted_stale.id].summary_attempts == 3

        assert rows[c_retryable_stale.id].summary_status == "in_progress"
        assert rows[c_retryable_stale.id].summary_attempts == 3
        assert rows[c_retryable_stale.id].summary_last_error_at == now
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(delete(NewsCluster).where(NewsCluster.id.in_(all_ids)))
            await cleanup.commit()


@pytest.mark.asyncio
async def test_release_orphaned_in_progress_summaries_restores_all_in_progress(
    seeded_db: None,
) -> None:
    """release_orphaned_in_progress_summaries resets all in_progress rows to pending_llm."""
    from sqlalchemy import delete, select

    from app.db.models import NewsCluster
    from app.db.repositories import release_orphaned_in_progress_summaries
    from app.db.session import AsyncSessionLocal

    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    c_att1 = _make_national_db_cluster(
        updated_at=now,
        summary_status="in_progress",
        summary_attempts=1,
        summary_last_error_at=now,
    )
    c_att3 = _make_national_db_cluster(
        updated_at=now,
        summary_status="in_progress",
        summary_attempts=3,
        summary_last_error_at=now,
    )
    c_ready = _make_national_db_cluster(
        updated_at=now,
        summary_status="llm_ready",
        summary_attempts=0,
        summary_last_error_at=None,
    )
    all_ids = [c_att1.id, c_att3.id, c_ready.id]
    try:
        async with AsyncSessionLocal() as setup_session:
            setup_session.add_all([c_att1, c_att3, c_ready])
            await setup_session.commit()

        async with AsyncSessionLocal() as rec_session:
            recovered = await release_orphaned_in_progress_summaries(
                rec_session, max_attempts=3
            )
            await rec_session.commit()

        assert recovered == 2

        async with AsyncSessionLocal() as verify_session:
            rows = {
                row.id: row
                for row in (
                    await verify_session.execute(
                        select(NewsCluster).where(NewsCluster.id.in_(all_ids))
                    )
                )
                .scalars()
                .all()
            }
        assert rows[c_att1.id].summary_status == "pending_llm"
        assert rows[c_att1.id].summary_attempts == 0
        assert rows[c_att1.id].summary_last_error_at is None

        assert rows[c_att3.id].summary_status == "pending_llm"
        assert rows[c_att3.id].summary_attempts == 2
        assert rows[c_att3.id].summary_last_error_at is None

        assert rows[c_ready.id].summary_status == "llm_ready"
    finally:
        async with AsyncSessionLocal() as cleanup:
            await cleanup.execute(delete(NewsCluster).where(NewsCluster.id.in_(all_ids)))
            await cleanup.commit()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode,concurrency,batch_items", [("batch", 2, 4), ("seq", 1, 1)])
async def test_db_resumed_pending_llm_recovers_cls_conf_and_blocks_category_override(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    concurrency: int,
    batch_items: int,
) -> None:
    """DB-resumed pending_llm cluster recovers article_cls_confidence=0.95 and blocks override."""
    from app.pipeline import summarizer

    orig_verify = worker.apply_llm_low_confidence_verification

    monkeypatch.setattr(settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "gemini/gemini-3.5-flash-lite")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(
        type(settings), "effective_summary_concurrency", lambda _self, _p: concurrency
    )
    monkeypatch.setattr(
        type(settings),
        "effective_summary_batch_limits",
        lambda _self, _s: (batch_items, 24_000),
    )

    cid = uuid4()
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    cluster = SimpleNamespace(
        id=cid,
        content_type="news",
        category="politics",
        headline_en="Election commission update",
        headline_bn="নির্বাচন কমিশন আপডেট",
        summary_en="Updated summary incorporating 2 original reporting outlets.",
        summary_bn="সারাংশ",
        coverage_breakdown={},
        corroboration_index=None,
        fact_attributions=[],
        last_revised_max_update_count=0,
        summary_status="in_progress",
        current_revision_no=1,
        summary_attempts=1,
        updated_at=now,
        location_precision="National",
        district_id=None,
        mentioned_district_ids=[],
        is_travel_alert=False,
        subcategory=None,
        event_time=now,
        cluster_languages=["en"],
    )
    outlet_a = SimpleNamespace(id="pa", tier=1, name_en="PA", name_bn="পা", scope="national")
    outlet_b = SimpleNamespace(id="ds", tier=1, name_en="DS", name_bn="ডিস", scope="national")
    articles = [
        (
            SimpleNamespace(
                id=uuid4(),
                outlet_id="pa",
                language="en",
                title="Election commission meeting",
                body="Officials discussed schedule.",
                url="https://example.com/1",
                published_time=now,
                content_updated_at=None,
                update_count=0,
                is_wire_duplicate=False,
                body_quality="full",
                article_cls_confidence=0.95,
            ),
            outlet_a,
        ),
        (
            SimpleNamespace(
                id=uuid4(),
                outlet_id="ds",
                language="en",
                title="EC schedule talks",
                body="Parties met with EC.",
                url="https://example.com/2",
                published_time=now,
                content_updated_at=None,
                update_count=0,
                is_wire_duplicate=False,
                body_quality="full",
                article_cls_confidence=0.80,
            ),
            outlet_b,
        ),
    ]
    revs = [
        SimpleNamespace(
            revision_no=1,
            what_changed_en="Updated summary incorporating 2 original reporting outlets.",
            trigger_article_ids=[],
        )
    ]
    seen_cls_confs: list[float] = []

    class _Sess(_FakeAsyncSession):
        def in_transaction(self) -> bool:
            return False

        def expunge_all(self) -> None:
            return None

        def add(self, _obj: Any) -> None:
            return None

        async def flush(self, *_a: Any, **_kw: Any) -> None:
            return None

    def _spy_verify(cl: Any, synth: Any, **kwargs: Any) -> None:
        seen_cls_confs.append(float(kwargs["cls_confidence"]))
        orig_verify(cl, synth, **kwargs)

    async def _fake_claim(*_a: Any, **_kw: Any) -> list[UUID]:
        return [cid]

    async def _fake_list_arts(*_a: Any, **_kw: Any) -> list[Any]:
        return articles

    async def _fake_list_revs(*_a: Any, **_kw: Any) -> list[Any]:
        return revs

    async def _fake_batch_llm(
        batch: Any, **_kw: Any
    ) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
        return (
            {
                item.cluster_id: SummarySynthesisResult(
                    headline_en="EC headline",
                    headline_bn="শিরোনাম",
                    summary_en="Summary [PA, DS].",
                    summary_bn="সারাংশ [পা, ডিস]।",
                    what_changed_en="Updated",
                    what_changed_bn="হালনাগাদ",
                    fact_attributions=[],
                    used_llm=True,
                    suggested_category="crime",
                )
                for item in batch
            },
            [],
            [],
        )

    async def _fake_build_payload(
        _s: Any, cl: Any, *_a: Any, **_kw: Any
    ) -> tuple[str, dict[str, Any]]:
        return "cluster_upserted", {"id": str(cl.id)}

    async def _noop(*_a: Any, **_kw: Any) -> None:
        return None

    monkeypatch.setattr(worker, "claim_pending_summary_clusters", _fake_claim)
    monkeypatch.setattr(worker, "list_cluster_articles", _fake_list_arts)
    monkeypatch.setattr(worker, "list_cluster_revisions", _fake_list_revs)
    monkeypatch.setattr(summarizer, "list_cluster_articles", _fake_list_arts)
    monkeypatch.setattr(summarizer, "list_cluster_revisions", _fake_list_revs)
    monkeypatch.setattr(summarizer, "_build_outbox_payload", _fake_build_payload)
    monkeypatch.setattr(summarizer, "insert_outbox_event", _noop)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _fake_batch_llm)
    monkeypatch.setattr(worker, "apply_llm_low_confidence_verification", _spy_verify)
    monkeypatch.setattr(
        worker, "get_today_llm_spend_usd", lambda _s: asyncio.sleep(0, result=0.0)
    )

    summarized = await worker._run_coalesced_llm_summaries(
        _Sess({cid: cluster}),
        {},  # DB-resumed with empty dirty_summary_clusters
        {},
        SimpleNamespace(),  # type: ignore[arg-type]
    )

    assert summarized == 1, f"mode={mode}"
    assert seen_cls_confs == [pytest.approx(0.95)]
    assert cluster.category == "politics"


@pytest.mark.asyncio
@pytest.mark.parametrize("mode,concurrency,batch_items", [("batch", 2, 4), ("seq", 1, 1)])
async def test_db_resumed_pending_llm_replaces_same_tick_extractive_rev1_but_appends_after_single_outlet_rev1(  # noqa: E501
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    concurrency: int,
    batch_items: int,
) -> None:
    """Same-tick extractive rev 1 replaces in place; single-outlet rev 1 appends rev 2."""
    from app.pipeline import summarizer

    monkeypatch.setattr(settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "gemini/gemini-3.5-flash-lite")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(
        type(settings), "effective_summary_concurrency", lambda _self, _p: concurrency
    )
    monkeypatch.setattr(
        type(settings),
        "effective_summary_batch_limits",
        lambda _self, _s: (batch_items, 24_000),
    )

    cid_same_tick, cid_cross_tick = uuid4(), uuid4()
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    clusters = {
        cid: SimpleNamespace(
            id=cid,
            content_type="news",
            category="civic",
            headline_en="Headline",
            headline_bn="শিরোনাম",
            summary_en="Prior summary.",
            summary_bn="পূর্ববর্তী সারাংশ।",
            coverage_breakdown={},
            corroboration_index=None,
            fact_attributions=[],
            last_revised_max_update_count=0,
            summary_status="in_progress",
            current_revision_no=1,
            summary_attempts=1,
            updated_at=now,
            location_precision="National",
            district_id=None,
            event_time=now,
            cluster_languages=["en"],
        )
        for cid in (cid_same_tick, cid_cross_tick)
    }
    outlet_a = SimpleNamespace(id="pa", tier=1, name_en="PA", name_bn="পা", scope="national")
    outlet_b = SimpleNamespace(id="ds", tier=1, name_en="DS", name_bn="ডিস", scope="national")
    revs_map = {
        cid_same_tick: [
            SimpleNamespace(
                revision_no=1,
                what_changed_en="Updated summary incorporating 2 original reporting outlets.",
                what_changed_bn="",
                headline_en="Old H",
                headline_bn="পুরনো",
                summary_en="Old S",
                summary_bn="পুরনো",
                trigger_article_ids=[],
                fact_attributions=[],
                coverage_breakdown={},
            )
        ],
        cid_cross_tick: [
            SimpleNamespace(
                revision_no=1,
                what_changed_en="Initial report captured from Outlet A.",
                what_changed_bn="",
                headline_en="Old H",
                headline_bn="পুরনো",
                summary_en="Old S",
                summary_bn="পুরনো",
                trigger_article_ids=[],
                fact_attributions=[],
                coverage_breakdown={},
            )
        ],
    }
    llm_inputs: dict[UUID, bool] = {}

    class _Sess(_FakeAsyncSession):
        def in_transaction(self) -> bool:
            return False

        def expunge_all(self) -> None:
            return None

        def add(self, _obj: Any) -> None:
            return None

        async def flush(self, *_a: Any, **_kw: Any) -> None:
            return None

    async def _fake_claim(*_a: Any, **_kw: Any) -> list[UUID]:
        return [cid_same_tick, cid_cross_tick]

    async def _fake_list_arts(*_a: Any, **_kw: Any) -> list[Any]:
        return [
            (
                SimpleNamespace(
                    id=uuid4(),
                    outlet_id="pa",
                    language="en",
                    title="Headline A",
                    body="Body A",
                    url="https://example.com/a",
                    published_time=now,
                    content_updated_at=None,
                    update_count=0,
                    is_wire_duplicate=False,
                    body_quality="full",
                    article_cls_confidence=0.8,
                ),
                outlet_a,
            ),
            (
                SimpleNamespace(
                    id=uuid4(),
                    outlet_id="ds",
                    language="en",
                    title="Headline B",
                    body="Body B",
                    url="https://example.com/b",
                    published_time=now,
                    content_updated_at=None,
                    update_count=0,
                    is_wire_duplicate=False,
                    body_quality="full",
                    article_cls_confidence=0.8,
                ),
                outlet_b,
            ),
        ]

    async def _fake_list_revs(_s: Any, cid: UUID) -> list[Any]:
        return revs_map[cid]

    async def _fake_batch_llm(
        batch: Any, **_kw: Any
    ) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
        for item in batch:
            llm_inputs[item.cluster_id] = item.is_update
        return (
            {
                item.cluster_id: SummarySynthesisResult(
                    headline_en="LLM headline",
                    headline_bn="শিরোনাম",
                    summary_en="Summary [PA, DS].",
                    summary_bn="সারাংশ [পা, ডিস]।",
                    what_changed_en="LLM",
                    what_changed_bn="এলএলএম",
                    fact_attributions=[],
                    used_llm=True,
                )
                for item in batch
            },
            [],
            [],
        )

    async def _fake_build_payload(
        _s: Any, cl: Any, *_a: Any, **_kw: Any
    ) -> tuple[str, dict[str, Any]]:
        return "cluster_upserted", {"id": str(cl.id)}

    async def _noop(*_a: Any, **_kw: Any) -> None:
        return None

    monkeypatch.setattr(worker, "claim_pending_summary_clusters", _fake_claim)
    monkeypatch.setattr(worker, "list_cluster_articles", _fake_list_arts)
    monkeypatch.setattr(worker, "list_cluster_revisions", _fake_list_revs)
    monkeypatch.setattr(summarizer, "list_cluster_articles", _fake_list_arts)
    monkeypatch.setattr(summarizer, "list_cluster_revisions", _fake_list_revs)
    monkeypatch.setattr(summarizer, "_build_outbox_payload", _fake_build_payload)
    monkeypatch.setattr(summarizer, "insert_outbox_event", _noop)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _fake_batch_llm)
    monkeypatch.setattr(worker, "apply_llm_low_confidence_verification", lambda *_a, **_kw: None)
    monkeypatch.setattr(
        worker, "get_today_llm_spend_usd", lambda _s: asyncio.sleep(0, result=0.0)
    )

    summarized = await worker._run_coalesced_llm_summaries(
        _Sess(clusters),
        {},
        {},
        SimpleNamespace(),  # type: ignore[arg-type]
    )

    assert summarized == 2, f"mode={mode}"
    assert llm_inputs[cid_same_tick] is False
    assert clusters[cid_same_tick].current_revision_no == 1

    assert llm_inputs[cid_cross_tick] is True
    assert clusters[cid_cross_tick].current_revision_no == 2


@pytest.mark.asyncio
async def test_db_resumed_pending_llm_recovers_missing_trigger_article_ids(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Resumed cluster diffs cluster originals against rev 1 trigger_article_ids."""
    from app.pipeline import summarizer

    monkeypatch.setattr(settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "gemini/gemini-3.5-flash-lite")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(
        type(settings), "effective_summary_concurrency", lambda _self, _p: 2
    )
    monkeypatch.setattr(
        type(settings),
        "effective_summary_batch_limits",
        lambda _self, _s: (4, 24_000),
    )

    cid = uuid4()
    art1_id, art2_id = uuid4(), uuid4()
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    cluster = SimpleNamespace(
        id=cid,
        content_type="news",
        category="civic",
        headline_en="Headline",
        headline_bn="শিরোনাম",
        summary_en="Prior summary.",
        summary_bn="পূর্ববর্তী সারাংশ।",
        coverage_breakdown={},
        corroboration_index=None,
        fact_attributions=[],
        last_revised_max_update_count=0,
        summary_status="in_progress",
        current_revision_no=1,
        summary_attempts=1,
        updated_at=now,
        location_precision="National",
        district_id=None,
        mentioned_district_ids=[],
        is_travel_alert=False,
        subcategory=None,
        event_time=now,
        cluster_languages=["en"],
    )
    outlet_a = SimpleNamespace(id="pa", tier=1, name_en="PA", name_bn="পা", scope="national")
    outlet_b = SimpleNamespace(id="ds", tier=1, name_en="DS", name_bn="ডিস", scope="national")
    added_revs: list[Any] = []

    class _Sess(_FakeAsyncSession):
        def in_transaction(self) -> bool:
            return False

        def expunge_all(self) -> None:
            return None

        def add(self, obj: Any) -> None:
            added_revs.append(obj)

        async def flush(self, *_a: Any, **_kw: Any) -> None:
            return None

    async def _fake_claim(*_a: Any, **_kw: Any) -> list[UUID]:
        return [cid]

    async def _fake_list_arts(*_a: Any, **_kw: Any) -> list[Any]:
        return [
            (
                SimpleNamespace(
                    id=art1_id,
                    outlet_id="pa",
                    language="en",
                    title="Headline A",
                    body="Body A",
                    url="https://example.com/a",
                    published_time=now,
                    content_updated_at=None,
                    update_count=0,
                    is_wire_duplicate=False,
                    body_quality="full",
                    article_cls_confidence=0.8,
                ),
                outlet_a,
            ),
            (
                SimpleNamespace(
                    id=art2_id,
                    outlet_id="ds",
                    language="en",
                    title="Headline B",
                    body="Body B",
                    url="https://example.com/b",
                    published_time=now,
                    content_updated_at=None,
                    update_count=0,
                    is_wire_duplicate=False,
                    body_quality="full",
                    article_cls_confidence=0.8,
                ),
                outlet_b,
            ),
        ]

    async def _fake_list_revs(*_a: Any, **_kw: Any) -> list[Any]:
        return [
            SimpleNamespace(
                revision_no=1,
                what_changed_en="Initial report captured from Outlet A.",
                trigger_article_ids=[art1_id],
            )
        ]

    async def _fake_batch_llm(
        batch: Any, **_kw: Any
    ) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
        return (
            {
                item.cluster_id: SummarySynthesisResult(
                    headline_en="LLM headline",
                    headline_bn="শিরোনাম",
                    summary_en="Summary [PA, DS].",
                    summary_bn="সারাংশ [পা, ডিস]।",
                    what_changed_en="Updated",
                    what_changed_bn="হালনাগাদ",
                    fact_attributions=[],
                    used_llm=True,
                )
                for item in batch
            },
            [],
            [],
        )

    async def _fake_build_payload(
        _s: Any, cl: Any, *_a: Any, **_kw: Any
    ) -> tuple[str, dict[str, Any]]:
        return "cluster_upserted", {"id": str(cl.id)}

    async def _noop(*_a: Any, **_kw: Any) -> None:
        return None

    monkeypatch.setattr(worker, "claim_pending_summary_clusters", _fake_claim)
    monkeypatch.setattr(worker, "list_cluster_articles", _fake_list_arts)
    monkeypatch.setattr(worker, "list_cluster_revisions", _fake_list_revs)
    monkeypatch.setattr(summarizer, "list_cluster_articles", _fake_list_arts)
    monkeypatch.setattr(summarizer, "list_cluster_revisions", _fake_list_revs)
    monkeypatch.setattr(summarizer, "_build_outbox_payload", _fake_build_payload)
    monkeypatch.setattr(summarizer, "insert_outbox_event", _noop)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _fake_batch_llm)
    monkeypatch.setattr(worker, "apply_llm_low_confidence_verification", lambda *_a, **_kw: None)
    monkeypatch.setattr(
        worker, "get_today_llm_spend_usd", lambda _s: asyncio.sleep(0, result=0.0)
    )

    summarized = await worker._run_coalesced_llm_summaries(
        _Sess({cid: cluster}),
        {},
        {},
        SimpleNamespace(),  # type: ignore[arg-type]
    )

    assert summarized == 1
    assert len(added_revs) == 1
    assert list(added_revs[0].trigger_article_ids) == [art2_id]


@pytest.mark.asyncio
async def test_coalesced_cooldown_deferred_batch_preserves_summary_attempts(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Cooldown-skipped batch preserves attempt budget via budget_skip; real failure burns retry."""
    import logging

    from sqlalchemy.ext.asyncio import AsyncSession

    from app.pipeline import llm_profiles, summarizer

    monkeypatch.setattr(settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(
        type(settings), "effective_summary_concurrency", lambda _self, _p: 2
    )
    monkeypatch.setattr(
        type(settings),
        "effective_summary_batch_limits",
        lambda _self, _s: (1, 24_000),
    )

    cid_deferred = uuid4()
    cid_failed = uuid4()
    now = datetime(2026, 12, 21, 14, 0, tzinfo=UTC)
    outlet_a = SimpleNamespace(id="pa", tier=1, name_en="PA", name_bn="পা", scope="national")
    outlet_b = SimpleNamespace(id="ds", tier=1, name_en="DS", name_bn="ডিস", scope="national")

    def _make_cluster(cid: UUID) -> Any:
        return SimpleNamespace(
            id=cid,
            content_type="news",
            category="civic",
            headline_en="Headline",
            headline_bn="শিরোনাম",
            summary_en="Prior summary.",
            summary_bn="পূর্ববর্তী সারাংশ।",
            coverage_breakdown={},
            corroboration_index=None,
            fact_attributions=[],
            last_revised_max_update_count=0,
            summary_status="pending_llm",
            current_revision_no=1,
            summary_attempts=2,
            updated_at=now,
            location_precision="National",
            district_id=None,
            mentioned_district_ids=[],
            is_travel_alert=False,
            subcategory=None,
            event_time=now,
            cluster_languages=["en"],
        )

    clusters = {
        cid_deferred: _make_cluster(cid_deferred),
        cid_failed: _make_cluster(cid_failed),
    }

    class _FakeAsyncSess(AsyncSession):
        def __init__(self, cmap: dict[UUID, Any]) -> None:
            self._cmap = cmap

        def in_transaction(self) -> bool:
            return False

        def expunge_all(self) -> None:
            return None

        async def get(self, _model: Any, ident: Any, *_a: Any, **_kw: Any) -> Any:
            return self._cmap.get(ident)

        async def execute(self, *_a: Any, **_kw: Any) -> Any:
            return SimpleNamespace(
                scalars=lambda: SimpleNamespace(all=lambda: list(self._cmap.values()))
            )

        async def rollback(self) -> None:
            return None

        async def commit(self) -> None:
            return None

        async def flush(self, *_a: Any, **_kw: Any) -> None:
            return None

    async def _fake_claim(*_a: Any, **_kw: Any) -> list[UUID]:
        return []

    async def _fake_bulk_arts(_s: Any, cids: list[UUID], **_kw: Any) -> dict[UUID, list[Any]]:
        out: dict[UUID, list[Any]] = {}
        for cid in cids:
            out[cid] = [
                (
                    SimpleNamespace(
                        id=uuid4(),
                        outlet_id="pa",
                        language="en",
                        title=f"Headline A {cid}",
                        body="Body A about Dhaka event",
                        url=f"https://example.com/{cid}/a",
                        published_time=now,
                        content_updated_at=None,
                        update_count=0,
                        is_wire_duplicate=False,
                        body_quality="full",
                        article_cls_confidence=0.8,
                    ),
                    outlet_a,
                ),
                (
                    SimpleNamespace(
                        id=uuid4(),
                        outlet_id="ds",
                        language="en",
                        title=f"Headline B {cid}",
                        body="Body B about Dhaka event",
                        url=f"https://example.com/{cid}/b",
                        published_time=now,
                        content_updated_at=None,
                        update_count=0,
                        is_wire_duplicate=False,
                        body_quality="full",
                        article_cls_confidence=0.8,
                    ),
                    outlet_b,
                ),
            ]
        return out

    async def _fake_bulk_revs(_s: Any, cids: list[UUID]) -> dict[UUID, list[Any]]:
        return {cid: [] for cid in cids}

    released_outcomes: list[tuple[list[UUID], str]] = []

    async def _record_release(
        _s: Any,
        cids: list[UUID],
        *,
        outcome: str,
        **_kw: Any,
    ) -> None:
        released_outcomes.append((list(cids), outcome))
        for cid in cids:
            cl = clusters[cid]
            if outcome == "budget_skip":
                cl.summary_status = "pending_llm"
            elif outcome == "retry_or_fail":
                cl.summary_attempts += 1
                if cl.summary_attempts >= 3:
                    cl.summary_status = "failed"

    orig_select = summarizer.select_or_wait_candidates_for_task

    async def _fake_select_for_batch(task: Any, **kw: Any) -> list[str]:
        return []

    async def _fake_batch_llm(
        batch: Any, **_kw: Any
    ) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
        item = batch[0]
        if item.cluster_id == cid_deferred:
            monkeypatch.setattr(
                summarizer, "select_or_wait_candidates_for_task", _fake_select_for_batch
            )
            try:
                return await summarizer.synthesize_cluster_batch_llm(
                    batch,
                    profile=llm_profiles.get_llm_profile("proxy", "auto:bangla-high-tpm"),
                    api_key="test-key",
                )
            finally:
                monkeypatch.setattr(
                    summarizer, "select_or_wait_candidates_for_task", orig_select
                )
        return ({}, [], [])

    monkeypatch.setattr(worker, "claim_pending_summary_clusters", _fake_claim)
    monkeypatch.setattr(worker, "list_clusters_articles_bulk", _fake_bulk_arts)
    monkeypatch.setattr(worker, "list_clusters_revisions_bulk", _fake_bulk_revs)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _fake_batch_llm)
    monkeypatch.setattr(worker, "_release_summary_outcomes_safe", _record_release)
    monkeypatch.setattr(
        worker, "get_today_llm_spend_usd", lambda _s: asyncio.sleep(0, result=0.0)
    )

    with caplog.at_level(logging.INFO, logger="app.worker"):
        summarized = await worker._run_coalesced_llm_summaries(
            _FakeAsyncSess(clusters),
            {
                cid_deferred: {"trigger_article_ids": []},
                cid_failed: {"trigger_article_ids": []},
            },
            {},
            SimpleNamespace(),  # type: ignore[arg-type]
        )

    assert summarized == 0
    assert ([cid_deferred], "budget_skip") in released_outcomes
    assert ([cid_failed], "retry_or_fail") in released_outcomes
    assert clusters[cid_deferred].summary_status == "pending_llm"
    assert clusters[cid_deferred].summary_attempts == 2
    assert clusters[cid_failed].summary_status == "failed"
    assert clusters[cid_failed].summary_attempts == 3
    assert any(
        "deferred" in rec.message.lower() and "cooldown" in rec.message.lower()
        for rec in caplog.records
    )
    missing_msgs = [
        rec.message
        for rec in caplog.records
        if "Coalesced LLM summary missing" in rec.message
    ]
    assert len(missing_msgs) == 1
    assert str(cid_failed) in missing_msgs[0]
    assert str(cid_deferred) not in missing_msgs[0]


@pytest.mark.asyncio
async def test_coalesced_sequential_cooldown_deferred_preserves_summary_attempts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sequential summary path releases cooldown-deferred cluster with budget_skip."""
    from sqlalchemy.ext.asyncio import AsyncSession

    from app.pipeline import llm_profiles, summarizer

    monkeypatch.setattr(settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(
        type(settings), "effective_summary_concurrency", lambda _self, _p: 1
    )
    monkeypatch.setattr(
        type(settings),
        "effective_summary_batch_limits",
        lambda _self, _s: (1, 24_000),
    )

    cid = uuid4()
    now = datetime(2026, 12, 21, 14, 0, tzinfo=UTC)
    outlet_a = SimpleNamespace(id="pa", tier=1, name_en="PA", name_bn="পা", scope="national")
    outlet_b = SimpleNamespace(id="ds", tier=1, name_en="DS", name_bn="ডিস", scope="national")
    cluster = SimpleNamespace(
        id=cid,
        content_type="news",
        category="civic",
        headline_en="Headline",
        headline_bn="শিরোনাম",
        summary_en="Prior summary.",
        summary_bn="পূর্ববর্তী সারাংশ।",
        coverage_breakdown={},
        corroboration_index=None,
        fact_attributions=[],
        last_revised_max_update_count=0,
        summary_status="pending_llm",
        current_revision_no=1,
        summary_attempts=2,
        updated_at=now,
        location_precision="National",
        district_id=None,
        mentioned_district_ids=[],
        is_travel_alert=False,
        subcategory=None,
        event_time=now,
        cluster_languages=["en"],
    )

    class _FakeAsyncSess(AsyncSession):
        def in_transaction(self) -> bool:
            return False

        def expunge_all(self) -> None:
            return None

        async def get(self, _model: Any, ident: Any, *_a: Any, **_kw: Any) -> Any:
            return cluster if ident == cid else None

        async def execute(self, *_a: Any, **_kw: Any) -> Any:
            return SimpleNamespace(
                scalars=lambda: SimpleNamespace(all=lambda: [cluster])
            )

        async def rollback(self) -> None:
            return None

        async def commit(self) -> None:
            return None

        async def flush(self, *_a: Any, **_kw: Any) -> None:
            return None

    async def _fake_claim(*_a: Any, **_kw: Any) -> list[UUID]:
        return []

    async def _fake_bulk_arts(*_a: Any, **_kw: Any) -> dict[UUID, list[Any]]:
        return {
            cid: [
                (
                    SimpleNamespace(
                        id=uuid4(),
                        outlet_id="pa",
                        language="en",
                        title="Headline A",
                        body="Body A about Dhaka event",
                        url="https://example.com/seq/a",
                        published_time=now,
                        content_updated_at=None,
                        update_count=0,
                        is_wire_duplicate=False,
                        body_quality="full",
                        article_cls_confidence=0.8,
                    ),
                    outlet_a,
                ),
                (
                    SimpleNamespace(
                        id=uuid4(),
                        outlet_id="ds",
                        language="en",
                        title="Headline B",
                        body="Body B about Dhaka event",
                        url="https://example.com/seq/b",
                        published_time=now,
                        content_updated_at=None,
                        update_count=0,
                        is_wire_duplicate=False,
                        body_quality="full",
                        article_cls_confidence=0.8,
                    ),
                    outlet_b,
                ),
            ]
        }

    async def _fake_bulk_revs(*_a: Any, **_kw: Any) -> dict[UUID, list[Any]]:
        return {cid: []}

    released_outcomes: list[tuple[list[UUID], str]] = []

    async def _record_release(
        _s: Any,
        cids: list[UUID],
        *,
        outcome: str,
        **_kw: Any,
    ) -> None:
        released_outcomes.append((list(cids), outcome))
        if outcome == "budget_skip":
            cluster.summary_status = "pending_llm"
        elif outcome == "retry_or_fail":
            cluster.summary_attempts += 1
            if cluster.summary_attempts >= 3:
                cluster.summary_status = "failed"

    async def _no_candidates(*_a: Any, **_kw: Any) -> list[str]:
        return []

    async def _call_real_batch(batch: Any, **_kw: Any) -> Any:
        return await summarizer.synthesize_cluster_batch_llm(
            batch,
            profile=llm_profiles.get_llm_profile("proxy", "auto:bangla-high-tpm"),
            api_key="test-key",
        )

    monkeypatch.setattr(summarizer, "select_or_wait_candidates_for_task", _no_candidates)
    monkeypatch.setattr(worker, "claim_pending_summary_clusters", _fake_claim)
    monkeypatch.setattr(worker, "list_clusters_articles_bulk", _fake_bulk_arts)
    monkeypatch.setattr(worker, "list_clusters_revisions_bulk", _fake_bulk_revs)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _call_real_batch)
    monkeypatch.setattr(worker, "_release_summary_outcomes_safe", _record_release)
    monkeypatch.setattr(
        worker, "get_today_llm_spend_usd", lambda _s: asyncio.sleep(0, result=0.0)
    )

    summarized = await worker._run_coalesced_llm_summaries(
        _FakeAsyncSess(),
        {cid: {"trigger_article_ids": []}},
        {},
        SimpleNamespace(),  # type: ignore[arg-type]
    )

    assert summarized == 0
    assert released_outcomes == [([cid], "budget_skip")]
    assert cluster.summary_status == "pending_llm"
    assert cluster.summary_attempts == 2


@pytest.mark.asyncio
async def test_coalesced_provider_transient_error_defers_while_schema_error_burns_attempts(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Provider Timeout defers via budget_skip; BadRequestError burns attempt via retry_or_fail."""
    import logging

    import litellm
    from sqlalchemy.ext.asyncio import AsyncSession

    from app.pipeline import llm_profiles, llm_utils, summarizer

    llm_utils.reset_model_cooldowns()
    monkeypatch.setattr(settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(
        type(settings), "effective_summary_concurrency", lambda _self, _p: 2
    )
    monkeypatch.setattr(
        type(settings),
        "effective_summary_batch_limits",
        lambda _self, _s: (1, 24_000),
    )

    cid_transient = uuid4()
    cid_bad_req = uuid4()
    now = datetime(2026, 12, 22, 14, 0, tzinfo=UTC)
    outlet_a = SimpleNamespace(id="pa", tier=1, name_en="PA", name_bn="পা", scope="national")
    outlet_b = SimpleNamespace(id="ds", tier=1, name_en="DS", name_bn="ডিস", scope="national")

    def _make_cluster(cid: UUID) -> Any:
        return SimpleNamespace(
            id=cid,
            content_type="news",
            category="civic",
            headline_en="Headline",
            headline_bn="শিরোনাম",
            summary_en="Prior summary.",
            summary_bn="পূর্ববর্তী সারাংশ।",
            coverage_breakdown={},
            corroboration_index=None,
            fact_attributions=[],
            last_revised_max_update_count=0,
            summary_status="pending_llm",
            current_revision_no=1,
            summary_attempts=2,
            updated_at=now,
            location_precision="National",
            district_id=None,
            mentioned_district_ids=[],
            is_travel_alert=False,
            subcategory=None,
            event_time=now,
            cluster_languages=["en"],
        )

    clusters = {
        cid_transient: _make_cluster(cid_transient),
        cid_bad_req: _make_cluster(cid_bad_req),
    }

    class _FakeAsyncSess(AsyncSession):
        def __init__(self, cmap: dict[UUID, Any]) -> None:
            self._cmap = cmap

        def in_transaction(self) -> bool:
            return False

        def expunge_all(self) -> None:
            return None

        async def get(self, _model: Any, ident: Any, *_a: Any, **_kw: Any) -> Any:
            return self._cmap.get(ident)

        async def execute(self, *_a: Any, **_kw: Any) -> Any:
            return SimpleNamespace(
                scalars=lambda: SimpleNamespace(all=lambda: list(self._cmap.values()))
            )

        async def rollback(self) -> None:
            return None

        async def commit(self) -> None:
            return None

        async def flush(self, *_a: Any, **_kw: Any) -> None:
            return None

    async def _fake_claim(*_a: Any, **_kw: Any) -> list[UUID]:
        return []

    async def _fake_bulk_arts(_s: Any, cids: list[UUID], **_kw: Any) -> dict[UUID, list[Any]]:
        out: dict[UUID, list[Any]] = {}
        for cid in cids:
            out[cid] = [
                (
                    SimpleNamespace(
                        id=uuid4(),
                        outlet_id="pa",
                        language="en",
                        title=f"Headline A {cid}",
                        body="Body A about Dhaka event",
                        url=f"https://example.com/{cid}/a",
                        published_time=now,
                        content_updated_at=None,
                        update_count=0,
                        is_wire_duplicate=False,
                        body_quality="full",
                        article_cls_confidence=0.8,
                    ),
                    outlet_a,
                ),
                (
                    SimpleNamespace(
                        id=uuid4(),
                        outlet_id="ds",
                        language="en",
                        title=f"Headline B {cid}",
                        body="Body B about Dhaka event",
                        url=f"https://example.com/{cid}/b",
                        published_time=now,
                        content_updated_at=None,
                        update_count=0,
                        is_wire_duplicate=False,
                        body_quality="full",
                        article_cls_confidence=0.8,
                    ),
                    outlet_b,
                ),
            ]
        return out

    async def _fake_bulk_revs(_s: Any, cids: list[UUID]) -> dict[UUID, list[Any]]:
        return {cid: [] for cid in cids}

    released_outcomes: list[tuple[list[UUID], str]] = []

    async def _record_release(
        _s: Any,
        cids: list[UUID],
        *,
        outcome: str,
        **_kw: Any,
    ) -> None:
        released_outcomes.append((list(cids), outcome))
        for cid in cids:
            cl = clusters[cid]
            if outcome == "budget_skip":
                cl.summary_status = "pending_llm"
            elif outcome == "retry_or_fail":
                cl.summary_attempts += 1
                if cl.summary_attempts >= 3:
                    cl.summary_status = "failed"

    async def _one_candidate(*_a: Any, **_kw: Any) -> list[str]:
        return ["openai/auto:bangla-high-tpm"]

    async def _got_slot(*_a: Any, **_kw: Any) -> str:
        return "slot-1"

    async def _raise_by_cluster(**kw: Any) -> Any:
        rendered = " ".join(str(m.get("content", "")) for m in (kw.get("messages") or []))
        if str(cid_transient) in rendered:
            raise litellm.Timeout(
                message="Request timed out",
                llm_provider="openai",
                model="openai/auto:bangla-high-tpm",
            )
        raise litellm.BadRequestError(
            message="400 invalid schema",
            llm_provider="openai",
            model="openai/auto:bangla-high-tpm",
        )

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create_with_completion=_raise_by_cluster))
    )

    async def _fake_batch_llm(
        batch: Any, **_kw: Any
    ) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
        return await summarizer.synthesize_cluster_batch_llm(
            batch,
            profile=llm_profiles.get_llm_profile("proxy", "auto:bangla-high-tpm"),
            api_key="test-key",
        )

    monkeypatch.setattr(summarizer, "select_or_wait_candidates_for_task", _one_candidate)
    monkeypatch.setattr(summarizer, "acquire_model_slot", _got_slot)
    monkeypatch.setattr(summarizer.instructor, "from_litellm", lambda _fn, **_kw: fake_client)
    monkeypatch.setattr(worker, "claim_pending_summary_clusters", _fake_claim)
    monkeypatch.setattr(worker, "list_clusters_articles_bulk", _fake_bulk_arts)
    monkeypatch.setattr(worker, "list_clusters_revisions_bulk", _fake_bulk_revs)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _fake_batch_llm)
    monkeypatch.setattr(worker, "_release_summary_outcomes_safe", _record_release)
    monkeypatch.setattr(
        worker, "get_today_llm_spend_usd", lambda _s: asyncio.sleep(0, result=0.0)
    )

    with caplog.at_level(logging.INFO, logger="app.worker"):
        summarized = await worker._run_coalesced_llm_summaries(
            _FakeAsyncSess(clusters),
            {
                cid_transient: {"trigger_article_ids": []},
                cid_bad_req: {"trigger_article_ids": []},
            },
            {},
            SimpleNamespace(),  # type: ignore[arg-type]
        )

    assert summarized == 0
    assert ([cid_transient], "budget_skip") in released_outcomes
    assert ([cid_bad_req], "retry_or_fail") in released_outcomes
    assert clusters[cid_transient].summary_status == "pending_llm"
    assert clusters[cid_transient].summary_attempts == 2
    assert clusters[cid_bad_req].summary_status == "failed"
    assert clusters[cid_bad_req].summary_attempts == 3
    assert any(
        "deferred" in rec.message.lower() and "cooldown" in rec.message.lower()
        for rec in caplog.records
    )
    missing_msgs = [
        rec.message
        for rec in caplog.records
        if "Coalesced LLM summary missing" in rec.message
    ]
    assert len(missing_msgs) == 1
    assert str(cid_bad_req) in missing_msgs[0]
    assert str(cid_transient) not in missing_msgs[0]


def _make_coalesced_test_harness(
    cids: list[UUID],
    *,
    now: datetime,
) -> tuple[Any, dict[UUID, Any], list[tuple[list[UUID], str]], Any, Any, Any, Any]:
    """Build fake AsyncSession, clusters, released log, and stub repo funcs for coalesced tests."""
    from sqlalchemy.ext.asyncio import AsyncSession

    outlet_a = SimpleNamespace(id="pa", tier=1, name_en="PA", name_bn="পা", scope="national")
    outlet_b = SimpleNamespace(id="ds", tier=1, name_en="DS", name_bn="ডিস", scope="national")
    clusters = {
        cid: SimpleNamespace(
            id=cid,
            content_type="news",
            category="civic",
            headline_en="Headline",
            headline_bn="শিরোনাম",
            summary_en="Prior summary.",
            summary_bn="পূর্ববর্তী সারাংশ।",
            coverage_breakdown={},
            corroboration_index=None,
            fact_attributions=[],
            last_revised_max_update_count=0,
            summary_status="pending_llm",
            current_revision_no=1,
            summary_attempts=1,
            updated_at=now,
            location_precision="National",
            district_id=None,
            mentioned_district_ids=[],
            is_travel_alert=False,
            subcategory=None,
            event_time=now,
            cluster_languages=["en"],
        )
        for cid in cids
    }

    class _FakeAsyncSess(AsyncSession):
        def __init__(self, cmap: dict[UUID, Any]) -> None:
            self._cmap = cmap

        def in_transaction(self) -> bool:
            return False

        def expunge_all(self) -> None:
            return None

        def __contains__(self, _instance: object) -> bool:
            return True

        def add(self, _instance: Any) -> None:
            return None

        async def get(self, _model: Any, ident: Any, *_a: Any, **_kw: Any) -> Any:
            return self._cmap.get(ident)

        async def execute(self, *_a: Any, **_kw: Any) -> Any:
            return SimpleNamespace(
                scalars=lambda: SimpleNamespace(all=lambda: list(self._cmap.values())),
                first=lambda: ("in_progress", now),
                scalar_one=lambda: 1,
            )

        @asynccontextmanager
        async def begin_nested(self):
            yield self

        async def rollback(self) -> None:
            return None

        async def commit(self) -> None:
            return None

        async def flush(self, *_a: Any, **_kw: Any) -> None:
            return None

    async def _fake_claim(*_a: Any, **_kw: Any) -> list[UUID]:
        return []

    async def _fake_bulk_arts(_s: Any, req_cids: list[UUID], **_kw: Any) -> dict[UUID, list[Any]]:
        out: dict[UUID, list[Any]] = {}
        for cid in req_cids:
            out[cid] = [
                (
                    SimpleNamespace(
                        id=uuid4(),
                        outlet_id="pa",
                        language="en",
                        title=f"Headline A {cid}",
                        body="Body A about Dhaka event",
                        url=f"https://example.com/{cid}/a",
                        published_time=now,
                        content_updated_at=None,
                        update_count=0,
                        is_wire_duplicate=False,
                        body_quality="full",
                        article_cls_confidence=0.8,
                    ),
                    outlet_a,
                ),
                (
                    SimpleNamespace(
                        id=uuid4(),
                        outlet_id="ds",
                        language="en",
                        title=f"Headline B {cid}",
                        body="Body B about Dhaka event",
                        url=f"https://example.com/{cid}/b",
                        published_time=now,
                        content_updated_at=None,
                        update_count=0,
                        is_wire_duplicate=False,
                        body_quality="full",
                        article_cls_confidence=0.8,
                    ),
                    outlet_b,
                ),
            ]
        return out

    async def _fake_bulk_revs(_s: Any, req_cids: list[UUID]) -> dict[UUID, list[Any]]:
        return {cid: [] for cid in req_cids}

    released_outcomes: list[tuple[list[UUID], str]] = []

    async def _record_release(
        _s: Any,
        rel_cids: list[UUID],
        *,
        outcome: str,
        **_kw: Any,
    ) -> None:
        released_outcomes.append((list(rel_cids), outcome))

    return (
        _FakeAsyncSess(clusters),
        clusters,
        released_outcomes,
        _fake_claim,
        _fake_bulk_arts,
        _fake_bulk_revs,
        _record_release,
    )


def _make_ok_synth(cid: UUID) -> SummarySynthesisResult:
    return SummarySynthesisResult(
        headline_en=f"Headline {cid}",
        headline_bn="শিরোনাম",
        summary_en="Updated summary [PA, DS].",
        summary_bn="হালনাগাদ সারাংশ [পা, ডিস]।",
        what_changed_en="Updated.",
        what_changed_bn="হালনাগাদ।",
        fact_attributions=[],
        used_llm=True,
    )


@pytest.mark.asyncio
async def test_coalesced_concurrent_batches_stagger_initial_wave(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Initial concurrent wave staggers batch launches by batch_idx * _SUMMARY_BATCH_STAGGER_S."""
    import time as _time

    monkeypatch.setattr(settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(worker, "_SUMMARY_BATCH_STAGGER_S", 0.05)
    monkeypatch.setattr(
        type(settings), "effective_summary_concurrency", lambda _self, _p: 2
    )
    monkeypatch.setattr(
        type(settings),
        "effective_summary_batch_limits",
        lambda _self, _s: (1, 24_000),
    )

    cids = [uuid4(), uuid4(), uuid4()]
    now = datetime(2026, 12, 22, 15, 0, tzinfo=UTC)
    sess, _clusters, _released, _claim, _arts, _revs, _release = _make_coalesced_test_harness(
        cids, now=now
    )
    starts: list[float] = []

    async def _fake_batch_llm(
        batch: Any, **_kw: Any
    ) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
        starts.append(_time.monotonic())
        await asyncio.sleep(0.08)
        return ({item.cluster_id: _make_ok_synth(item.cluster_id) for item in batch}, [], [])

    monkeypatch.setattr(worker, "claim_pending_summary_clusters", _claim)
    monkeypatch.setattr(worker, "list_clusters_articles_bulk", _arts)
    monkeypatch.setattr(worker, "list_clusters_revisions_bulk", _revs)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _fake_batch_llm)
    monkeypatch.setattr(worker, "_release_summary_outcomes_safe", _release)
    monkeypatch.setattr(worker, "_mark_summary_outcome_db", lambda *_a, **_kw: asyncio.sleep(0))
    monkeypatch.setattr(worker, "apply_llm_low_confidence_verification", lambda *_a, **_kw: None)
    monkeypatch.setattr(
        worker, "get_today_llm_spend_usd", lambda _s: asyncio.sleep(0, result=0.0)
    )
    from app.pipeline import summarizer

    async def _fake_outbox_payload(*_a: Any, **_kw: Any) -> tuple[str, dict[str, Any]]:
        return ("cluster_updated", {})

    monkeypatch.setattr(summarizer, "_build_outbox_payload", _fake_outbox_payload)
    monkeypatch.setattr(summarizer, "insert_outbox_event", lambda *_a, **_kw: asyncio.sleep(0))

    summarized = await worker._run_coalesced_llm_summaries(
        sess,
        {cid: {"trigger_article_ids": []} for cid in cids},
        {},
        SimpleNamespace(),  # type: ignore[arg-type]
    )

    assert summarized == 3
    assert len(starts) == 3
    assert starts[1] - starts[0] >= 0.04
    assert starts[2] > starts[1]


@pytest.mark.asyncio
async def test_coalesced_in_pass_retry_recovers_provider_deferred_clusters_in_smaller_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Wave-1 deferred 3-cluster batch retries sequentially in [2, 1] recovery batches."""
    import litellm

    from app.pipeline import llm_profiles, llm_utils, summarizer

    llm_utils.reset_model_cooldowns()
    monkeypatch.setattr(settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(worker, "_SUMMARY_BATCH_STAGGER_S", 0.0)
    monkeypatch.setattr(
        type(settings), "effective_summary_concurrency", lambda _self, _p: 2
    )
    monkeypatch.setattr(
        type(settings),
        "effective_summary_batch_limits",
        lambda _self, _s: (3, 12_000),
    )

    cids = [uuid4(), uuid4(), uuid4()]
    now = datetime(2026, 12, 22, 15, 0, tzinfo=UTC)
    sess, _clusters, released, _claim, _arts, _revs, _release = _make_coalesced_test_harness(
        cids, now=now
    )
    call_sizes: list[int] = []
    active_calls = 0
    max_wave2_concurrency = 0

    async def _one_candidate(*_a: Any, **_kw: Any) -> list[str]:
        return ["openai/auto:bangla-high-tpm"]

    async def _got_slot(*_a: Any, **_kw: Any) -> str:
        return "slot-1"

    async def _timeout_client(**_kw: Any) -> Any:
        raise litellm.Timeout(
            message="Request timed out",
            llm_provider="openai",
            model="openai/auto:bangla-high-tpm",
        )

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create_with_completion=_timeout_client))
    )

    async def _fake_batch_llm(
        batch: Any, **_kw: Any
    ) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
        nonlocal active_calls, max_wave2_concurrency
        call_sizes.append(len(batch))
        if len(call_sizes) == 1:
            return await summarizer.synthesize_cluster_batch_llm(
                batch,
                profile=llm_profiles.get_llm_profile("proxy", "auto:bangla-high-tpm"),
                api_key="test-key",
            )
        active_calls += 1
        max_wave2_concurrency = max(max_wave2_concurrency, active_calls)
        try:
            await asyncio.sleep(0.01)
            return ({item.cluster_id: _make_ok_synth(item.cluster_id) for item in batch}, [], [])
        finally:
            active_calls -= 1

    monkeypatch.setattr(summarizer, "select_or_wait_candidates_for_task", _one_candidate)
    monkeypatch.setattr(summarizer, "acquire_model_slot", _got_slot)
    monkeypatch.setattr(summarizer.instructor, "from_litellm", lambda _fn, **_kw: fake_client)
    async def _fake_outbox_payload(*_a: Any, **_kw: Any) -> tuple[str, dict[str, Any]]:
        return ("cluster_updated", {})

    monkeypatch.setattr(summarizer, "_build_outbox_payload", _fake_outbox_payload)
    monkeypatch.setattr(summarizer, "insert_outbox_event", lambda *_a, **_kw: asyncio.sleep(0))
    monkeypatch.setattr(worker, "claim_pending_summary_clusters", _claim)
    monkeypatch.setattr(worker, "list_clusters_articles_bulk", _arts)
    monkeypatch.setattr(worker, "list_clusters_revisions_bulk", _revs)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _fake_batch_llm)
    monkeypatch.setattr(worker, "_release_summary_outcomes_safe", _release)
    monkeypatch.setattr(worker, "_mark_summary_outcome_db", lambda *_a, **_kw: asyncio.sleep(0))
    monkeypatch.setattr(worker, "apply_llm_low_confidence_verification", lambda *_a, **_kw: None)
    monkeypatch.setattr(
        worker, "get_today_llm_spend_usd", lambda _s: asyncio.sleep(0, result=0.0)
    )

    try:
        summarized = await worker._run_coalesced_llm_summaries(
            sess,
            {cid: {"trigger_article_ids": []} for cid in cids},
            {},
            SimpleNamespace(),  # type: ignore[arg-type]
        )
    finally:
        llm_utils.reset_model_cooldowns()

    assert summarized == 3
    assert call_sizes == [3, 2, 1]
    assert max_wave2_concurrency == 1
    assert not any(out in {"budget_skip", "retry_or_fail"} for _, out in released)


@pytest.mark.asyncio
async def test_coalesced_in_pass_retry_respects_cluster_cap_and_skips_when_daily_exhausted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Wave 2 caps deferred retries and skips recovery when all lane models are daily-exhausted."""
    from datetime import timedelta

    from app.pipeline import llm_utils, summarizer

    llm_utils.reset_model_cooldowns()
    monkeypatch.setattr(settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(worker, "_SUMMARY_BATCH_STAGGER_S", 0.0)
    monkeypatch.setattr(worker, "_SUMMARY_IN_PASS_RETRY_MAX_CLUSTERS", 2)
    monkeypatch.setattr(
        type(settings), "effective_summary_concurrency", lambda _self, _p: 2
    )
    monkeypatch.setattr(
        type(settings),
        "effective_summary_batch_limits",
        lambda _self, _s: (2, 12_000),
    )

    async def _fake_outbox_payload(*_a: Any, **_kw: Any) -> tuple[str, dict[str, Any]]:
        return ("cluster_updated", {})

    monkeypatch.setattr(summarizer, "_build_outbox_payload", _fake_outbox_payload)
    monkeypatch.setattr(summarizer, "insert_outbox_event", lambda *_a, **_kw: asyncio.sleep(0))
    monkeypatch.setattr(worker, "_mark_summary_outcome_db", lambda *_a, **_kw: asyncio.sleep(0))
    monkeypatch.setattr(worker, "apply_llm_low_confidence_verification", lambda *_a, **_kw: None)
    monkeypatch.setattr(
        worker, "get_today_llm_spend_usd", lambda _s: asyncio.sleep(0, result=0.0)
    )

    # Subcase A: 4 clusters deferred in wave 1; cap=2 -> 2 enter wave 2, 2 overflow budget_skip.
    cids_a = [uuid4() for _ in range(4)]
    now = datetime(2026, 12, 22, 15, 0, tzinfo=UTC)
    sess_a, _cl_a, rel_a, claim_a, arts_a, revs_a, release_a = _make_coalesced_test_harness(
        cids_a, now=now
    )
    wave1_seen_a = 0
    wave2_ids_a: list[UUID] = []

    async def _batch_llm_a(
        batch: Any, **_kw: Any
    ) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
        nonlocal wave1_seen_a
        if wave1_seen_a < 2:
            wave1_seen_a += 1
            summarizer._record_batch_deferred_ids(item.cluster_id for item in batch)
            return ({}, [], [])
        wave2_ids_a.extend(item.cluster_id for item in batch)
        return ({item.cluster_id: _make_ok_synth(item.cluster_id) for item in batch}, [], [])

    monkeypatch.setattr(worker, "claim_pending_summary_clusters", claim_a)
    monkeypatch.setattr(worker, "list_clusters_articles_bulk", arts_a)
    monkeypatch.setattr(worker, "list_clusters_revisions_bulk", revs_a)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _batch_llm_a)
    monkeypatch.setattr(worker, "_release_summary_outcomes_safe", release_a)

    sum_a = await worker._run_coalesced_llm_summaries(
        sess_a,
        {cid: {"trigger_article_ids": []} for cid in cids_a},
        {},
        SimpleNamespace(),  # type: ignore[arg-type]
    )

    assert sum_a == 2
    assert len(wave2_ids_a) == 2
    overflow_released = [cid for rel_cids, out in rel_a if out == "budget_skip" for cid in rel_cids]
    assert len(overflow_released) == 2
    assert set(wave2_ids_a).isdisjoint(overflow_released)
    assert set(wave2_ids_a) | set(overflow_released) == set(cids_a)

    # Subcase B: all lane models daily-exhausted -> wave 2 makes 0 LLM calls, all deferred released.
    cids_b = [uuid4(), uuid4()]
    sess_b, _cl_b, rel_b, claim_b, arts_b, revs_b, release_b = _make_coalesced_test_harness(
        cids_b, now=now
    )
    calls_b = 0

    async def _batch_llm_b(
        batch: Any, **_kw: Any
    ) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
        nonlocal calls_b
        calls_b += 1
        llm_utils.mark_model_daily_exhausted_local(
            "openai/auto:bangla-high-tpm",
            until_utc=datetime.now(UTC) + timedelta(hours=1),
        )
        summarizer._record_batch_deferred_ids(item.cluster_id for item in batch)
        return ({}, [], [])

    monkeypatch.setattr(worker, "claim_pending_summary_clusters", claim_b)
    monkeypatch.setattr(worker, "list_clusters_articles_bulk", arts_b)
    monkeypatch.setattr(worker, "list_clusters_revisions_bulk", revs_b)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _batch_llm_b)
    monkeypatch.setattr(worker, "_release_summary_outcomes_safe", release_b)

    try:
        sum_b = await worker._run_coalesced_llm_summaries(
            sess_b,
            {cid: {"trigger_article_ids": []} for cid in cids_b},
            {},
            SimpleNamespace(),  # type: ignore[arg-type]
        )
    finally:
        llm_utils.reset_model_cooldowns()

    assert sum_b == 0
    assert calls_b == 1
    released_b = [cid for rel_cids, out in rel_b if out == "budget_skip" for cid in rel_cids]
    assert set(released_b) == set(cids_b)


@pytest.mark.asyncio
async def test_coalesced_in_pass_retry_cancellation_releases_held_clusters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CancelledError inside wave 2 releases unsettled held clusters via requeue_cancelled."""
    from app.pipeline import llm_utils, summarizer

    llm_utils.reset_model_cooldowns()
    monkeypatch.setattr(settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(worker, "_SUMMARY_BATCH_STAGGER_S", 0.0)
    monkeypatch.setattr(
        type(settings), "effective_summary_concurrency", lambda _self, _p: 2
    )
    monkeypatch.setattr(
        type(settings),
        "effective_summary_batch_limits",
        lambda _self, _s: (3, 12_000),
    )

    cids = [uuid4(), uuid4(), uuid4()]
    now = datetime(2026, 12, 22, 15, 0, tzinfo=UTC)
    sess, _clusters, released, _claim, _arts, _revs, _release = _make_coalesced_test_harness(
        cids, now=now
    )
    calls = 0

    async def _batch_llm(
        batch: Any, **_kw: Any
    ) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
        nonlocal calls
        calls += 1
        if calls == 1:
            summarizer._record_batch_deferred_ids(item.cluster_id for item in batch)
            return ({}, [], [])
        raise asyncio.CancelledError()

    monkeypatch.setattr(worker, "claim_pending_summary_clusters", _claim)
    monkeypatch.setattr(worker, "list_clusters_articles_bulk", _arts)
    monkeypatch.setattr(worker, "list_clusters_revisions_bulk", _revs)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _batch_llm)
    monkeypatch.setattr(worker, "_release_summary_outcomes_safe", _release)
    monkeypatch.setattr(
        worker, "get_today_llm_spend_usd", lambda _s: asyncio.sleep(0, result=0.0)
    )

    with pytest.raises(asyncio.CancelledError):
        await worker._run_coalesced_llm_summaries(
            sess,
            {cid: {"trigger_article_ids": []} for cid in cids},
            {},
            SimpleNamespace(),  # type: ignore[arg-type]
        )

    requeued = [cid for rel_cids, out in released if out == "requeue_cancelled" for cid in rel_cids]
    assert set(requeued) == set(cids)


@pytest.mark.asyncio
async def test_coalesced_in_pass_retry_aborts_remaining_batches_when_first_recovery_defers(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """When first Wave-2 recovery batch defers with zero successes, abort remaining batches."""
    import logging

    from app.pipeline import llm_utils, summarizer

    llm_utils.reset_model_cooldowns()
    monkeypatch.setattr(settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(worker, "_SUMMARY_BATCH_STAGGER_S", 0.0)
    monkeypatch.setattr(
        type(settings), "effective_summary_concurrency", lambda _self, _p: 2
    )
    monkeypatch.setattr(
        type(settings),
        "effective_summary_batch_limits",
        lambda _self, _s: (2, 12_000),
    )

    cids = [uuid4() for _ in range(4)]
    now = datetime(2026, 12, 22, 15, 0, tzinfo=UTC)
    sess, _clusters, released, _claim, _arts, _revs, _release = _make_coalesced_test_harness(
        cids, now=now
    )
    calls = 0

    async def _batch_llm(
        batch: Any, **_kw: Any
    ) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
        nonlocal calls
        calls += 1
        summarizer._record_batch_deferred_ids(item.cluster_id for item in batch)
        return ({}, [], [])

    monkeypatch.setattr(worker, "claim_pending_summary_clusters", _claim)
    monkeypatch.setattr(worker, "list_clusters_articles_bulk", _arts)
    monkeypatch.setattr(worker, "list_clusters_revisions_bulk", _revs)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _batch_llm)
    monkeypatch.setattr(worker, "_release_summary_outcomes_safe", _release)
    monkeypatch.setattr(
        worker, "get_today_llm_spend_usd", lambda _s: asyncio.sleep(0, result=0.0)
    )

    try:
        with caplog.at_level(logging.INFO, logger="app.worker"):
            summarized = await worker._run_coalesced_llm_summaries(
                sess,
                {cid: {"trigger_article_ids": []} for cid in cids},
                {},
                SimpleNamespace(),  # type: ignore[arg-type]
            )
    finally:
        llm_utils.reset_model_cooldowns()

    assert summarized == 0
    # 2 batches in Wave 1 + only 1 recovery call in Wave 2 (second batch aborted).
    assert calls == 3
    budget_skipped = [cid for rel_cids, out in released if out == "budget_skip" for cid in rel_cids]
    assert len(budget_skipped) == 4
    assert set(budget_skipped) == set(cids)
    assert any(
        "deferred" in rec.message.lower() and "cooldown" in rec.message.lower()
        for rec in caplog.records
    )
    assert any(
        "aborting remaining 1 recovery batch" in rec.message.lower()
        for rec in caplog.records
    )


@pytest.mark.asyncio
async def test_apply_batch_results_rolls_back_open_tx_when_ledger_fails_and_no_cluster_writes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Non-invalidating ledger savepoint error with zero cluster writes must roll back open tx."""
    from app.pipeline import llm_utils, summarizer

    llm_utils.reset_model_cooldowns()
    monkeypatch.setattr(settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(worker, "_SUMMARY_BATCH_STAGGER_S", 0.0)
    monkeypatch.setattr(
        type(settings), "effective_summary_concurrency", lambda _self, _p: 2
    )
    monkeypatch.setattr(
        type(settings),
        "effective_summary_batch_limits",
        lambda _self, _s: (3, 12_000),
    )

    cids = [uuid4()]
    now = datetime(2026, 12, 22, 15, 0, tzinfo=UTC)
    _orig_sess, clusters, _released, _claim, _arts, _revs, _release = (
        _make_coalesced_test_harness(cids, now=now)
    )

    class _OpenTxLedgerSess(type(_orig_sess)):  # type: ignore[misc,valid-type]
        def __init__(self, cmap: dict[UUID, Any]) -> None:
            super().__init__(cmap)
            self._in_txn = False
            self.rollbacks = 0

        @property
        def is_active(self) -> bool:
            return True

        def in_transaction(self) -> bool:
            return self._in_txn

        async def commit(self) -> None:
            self._in_txn = False

        async def rollback(self) -> None:
            self.rollbacks += 1
            self._in_txn = False

    sess = _OpenTxLedgerSess(clusters)
    tx_state_after_ledger_err: list[tuple[int, bool]] = []

    async def _failing_ledger(s: Any, **_kw: Any) -> None:
        s._in_txn = True
        raise RuntimeError("transient ledger sql error")

    async def _deferred_batch_llm(
        batch: Any, **_kw: Any
    ) -> tuple[dict[UUID, Any], list[Any], list[Any]]:
        summarizer._record_batch_deferred_ids(item.cluster_id for item in batch)
        return (
            {},
            [
                SimpleNamespace(
                    model="openai/auto:bangla-high-tpm",
                    prompt_tokens=10,
                    completion_tokens=5,
                    cost_usd=0.0,
                )
            ],
            [],
        )

    orig_release = _release

    async def _spy_release(s: Any, rel_cids: list[UUID], *, outcome: str, **kw: Any) -> None:
        tx_state_after_ledger_err.append((s.rollbacks, s.in_transaction()))
        await orig_release(s, rel_cids, outcome=outcome, **kw)

    monkeypatch.setattr(worker, "_persist_llm_ledger_isolated", _failing_ledger)
    monkeypatch.setattr(worker, "claim_pending_summary_clusters", _claim)
    monkeypatch.setattr(worker, "list_clusters_articles_bulk", _arts)
    monkeypatch.setattr(worker, "list_clusters_revisions_bulk", _revs)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _deferred_batch_llm)
    monkeypatch.setattr(worker, "_release_summary_outcomes_safe", _spy_release)
    monkeypatch.setattr(
        worker, "get_today_llm_spend_usd", lambda _s: asyncio.sleep(0, result=0.0)
    )

    try:
        await worker._run_coalesced_llm_summaries(
            sess,
            {cid: {"trigger_article_ids": []} for cid in cids},
            {},
            SimpleNamespace(),  # type: ignore[arg-type]
        )
    finally:
        llm_utils.reset_model_cooldowns()

    assert sess.rollbacks >= 1
    assert not sess.in_transaction()
    assert tx_state_after_ledger_err
    assert tx_state_after_ledger_err[0][0] >= 1
    assert tx_state_after_ledger_err[0][1] is False
