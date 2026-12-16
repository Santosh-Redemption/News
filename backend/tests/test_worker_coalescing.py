"""Unit tests for worker --llm-profile CLI, TUI/collector wiring, and coalesced summarization."""

from __future__ import annotations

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

    class _FakePipelineSession:
        def __init__(self) -> None:
            self._exec_calls = 0

        async def __aenter__(self) -> _FakePipelineSession:
            return self

        async def __aexit__(self, *_exc: Any) -> None:
            return None

        async def execute(self, _stmt: Any) -> _FakeExecResult:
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

