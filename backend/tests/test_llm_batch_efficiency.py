"""Unit tests for high-TPM batched summarization, concurrency, and cooldown recovery."""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest

from app import worker
from app.config import Settings
from app.pipeline import developing_events, llm_profiles, llm_utils, summarizer
from app.worker_telemetry import StageEvent, subscribe, unsubscribe


@pytest.fixture(autouse=True)
def _reset_llm_state() -> None:
    llm_utils.reset_model_cooldowns()


def _make_cluster_input(
    cluster_id: UUID | None = None,
    *,
    outlet_a_name: tuple[str, str] = ("Prothom Alo", "প্রথম আলো"),
    outlet_b_name: tuple[str, str] = ("The Daily Star", "ডেইলি স্টার"),
    body_text: str = "Rainfall slowed traffic near Motijheel today.",
    outlet_a_id: str = "outlet-a",
    outlet_b_id: str = "outlet-b",
) -> summarizer.ClusterSummaryInput:
    now = datetime(2026, 12, 13, 10, 0, tzinfo=UTC)
    cid = cluster_id or uuid4()
    s1 = summarizer.SummarySourceSnapshot(
        id=uuid4(),
        outlet_id=outlet_a_id,
        outlet_name_en=outlet_a_name[0],
        outlet_name_bn=outlet_a_name[1],
        outlet_scope="national",
        language="en",
        title=f"Headline A {cid.hex[:6]}",
        body=body_text,
        url="https://example.org/a",
        published_time=now,
    )
    s2 = summarizer.SummarySourceSnapshot(
        id=uuid4(),
        outlet_id=outlet_b_id,
        outlet_name_en=outlet_b_name[0],
        outlet_name_bn=outlet_b_name[1],
        outlet_scope="national",
        language="en",
        title=f"Headline B {cid.hex[:6]}",
        body=body_text,
        url="https://example.org/b",
        published_time=now,
    )
    return summarizer.ClusterSummaryInput(cluster_id=cid, sources=[s1, s2])


def _dummy_usage_resp() -> SimpleNamespace:
    return SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content="{}"))],
        usage=SimpleNamespace(prompt_tokens=600, completion_tokens=200),
    )


def test_settings_effective_summary_knobs_overrides_and_defaults(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for env_var in (
        "LLM_SUMMARY_CONCURRENCY",
        "LLM_SUMMARY_BATCH_ITEMS",
        "LLM_SUMMARY_BATCH_CHARS",
        "LLM_SUMMARY_MAX_TOKENS",
    ):
        monkeypatch.delenv(env_var, raising=False)

    proxy_prof = llm_profiles.get_llm_profile("proxy", "auto:bangla-high-tpm")
    proxy_spec = llm_profiles.get_model_spec("openai/auto:bangla-high-tpm", proxy_prof)
    free_prof = llm_profiles.get_llm_profile("free")
    free_spec = llm_profiles.get_model_spec("gemini/gemini-3.5-flash-lite", free_prof)

    default_settings = Settings(
        _env_file=None,
        LLM_SUMMARY_CONCURRENCY=0,
        LLM_SUMMARY_BATCH_ITEMS=0,
        LLM_SUMMARY_BATCH_CHARS=0,
        LLM_SUMMARY_MAX_TOKENS=0,
    )
    assert default_settings.effective_summary_concurrency(proxy_prof) == 2
    assert default_settings.effective_summary_batch_limits(proxy_spec) == (3, 12_000)
    assert default_settings.effective_summary_max_tokens(proxy_spec, batch_size=1) == 4096
    assert default_settings.effective_summary_max_tokens(proxy_spec, batch_size=3) == 7200
    assert default_settings.effective_summary_max_tokens(proxy_spec, batch_size=6) == 14400

    assert default_settings.effective_summary_concurrency(free_prof) == 1
    assert default_settings.effective_summary_batch_limits(free_spec) == (1, 0)
    assert default_settings.effective_summary_max_tokens(free_spec, batch_size=1) is None

    overridden = Settings(
        _env_file=None,
        LLM_PROFILE="paid",
        LLM_SUMMARY_CONCURRENCY=8,
        LLM_SUMMARY_BATCH_ITEMS=10,
        LLM_SUMMARY_BATCH_CHARS=40_000,
        LLM_SUMMARY_MAX_TOKENS=8192,
    )
    assert overridden.effective_summary_concurrency(proxy_prof) == 8
    assert overridden.effective_summary_batch_limits(proxy_spec) == (10, 40_000)
    assert overridden.effective_summary_max_tokens(proxy_spec, batch_size=1) == 8192

    proxy_overridden = Settings(
        _env_file=None,
        LLM_PROFILE="proxy",
        LLM_SUMMARY_MAX_TOKENS=8192,
    )
    # High env floor is honored up to spec cap; low env value cannot shrink dynamic floor
    assert proxy_overridden.effective_summary_max_tokens(proxy_spec, batch_size=1) == 8192
    assert proxy_overridden.effective_summary_max_tokens(proxy_spec, batch_size=3) == 8192
    assert proxy_overridden.effective_summary_max_tokens(proxy_spec, batch_size=6) == 14400


def test_slice_summary_batches_respects_item_and_char_caps() -> None:
    items = [_make_cluster_input(body_text="X" * 1000) for _ in range(5)]
    # Each item estimates ~300 + 2*(180 + 20 + 1000) = ~2700 chars
    batches_by_items = summarizer.slice_summary_batches(items, max_items=2, max_chars=50_000)
    assert [len(b) for b in batches_by_items] == [2, 2, 1]

    batches_by_chars = summarizer.slice_summary_batches(items, max_items=10, max_chars=6_000)
    assert [len(b) for b in batches_by_chars] == [2, 2, 1]

    # Single oversized item still forms a singleton batch
    huge = [_make_cluster_input(body_text="Y" * 1200)]
    assert len(summarizer.slice_summary_batches(huge, max_items=6, max_chars=100)) == 1


@pytest.mark.asyncio
async def test_synthesize_cluster_batch_llm_packs_multiple_clusters_and_isolates_citations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(summarizer.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(summarizer.settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(summarizer.settings, "LLM_API_KEY", "freellmapi-test")
    monkeypatch.setattr(summarizer.settings, "LLM_SUMMARY_BATCH_ITEMS", 0)
    monkeypatch.setattr(summarizer.settings, "LLM_SUMMARY_BATCH_CHARS", 0)
    monkeypatch.setattr(summarizer.settings, "LLM_SUMMARY_MAX_TOKENS", 0)
    monkeypatch.setattr(summarizer.litellm, "completion_cost", lambda **_kw: 0.0)

    c0 = _make_cluster_input(
        outlet_a_name=("Outlet Zero A", "আউটলেট ০ ক"),
        outlet_b_name=("Outlet Zero B", "আউটলেট ০ খ"),
        outlet_a_id="out-0a",
        outlet_b_id="out-0b",
    )
    c1 = _make_cluster_input(
        outlet_a_name=("Outlet One A", "আউটলেট ১ ক"),
        outlet_b_name=("Outlet One B", "আউটলেট ১ খ"),
        outlet_a_id="out-1a",
        outlet_b_id="out-1b",
    )
    c2 = _make_cluster_input(
        outlet_a_name=("Outlet Two A", "আউটলেট ২ ক"),
        outlet_b_name=("Outlet Two B", "আউটলেট ২ খ"),
        outlet_a_id="out-2a",
        outlet_b_id="out-2b",
    )
    c3 = _make_cluster_input(
        outlet_a_name=("Outlet Three A", "আউটলেট ৩ ক"),
        outlet_b_name=("Outlet Three B", "আউটলেট ৩ খ"),
        outlet_a_id="out-3a",
        outlet_b_id="out-3b",
    )

    calls: list[dict[str, Any]] = []

    async def _fake_create(**kwargs: Any) -> tuple[Any, Any]:
        calls.append(dict(kwargs))
        items = [
            summarizer._LlmBatchClusterSummaryItem(
                cluster_id=f"c_{c0.cluster_id.hex[:8]}",
                headline_en="H0",
                headline_bn="শ০",
                # Deliberately include a cross-cluster citation [Outlet One A] to test isolation
                summary_en="Fact zero [Outlet Zero A] [Outlet One A].",
                summary_bn="তথ্য শূন্য [আউটলেট ০ ক] [আউটলেট ১ ক]।",
                what_changed_en="Initial",
                what_changed_bn="প্রাথমিক",
                claims=[],
            ),
            summarizer._LlmBatchClusterSummaryItem(
                cluster_id=f"c_{c1.cluster_id.hex[:8]}",
                headline_en="H1",
                headline_bn="শ১",
                summary_en="Fact one [Outlet One B].",
                summary_bn="তথ্য এক [আউটলেট ১ খ]।",
                what_changed_en="Initial",
                what_changed_bn="প্রাথমিক",
                claims=[],
            ),
            summarizer._LlmBatchClusterSummaryItem(
                cluster_id=f"c_{c2.cluster_id.hex[:8]}",
                headline_en="H2",
                headline_bn="শ২",
                summary_en="Fact two [Outlet Two A].",
                summary_bn="তথ্য দুই [আউটলেট ২ ক]।",
                what_changed_en="Initial",
                what_changed_bn="প্রাথমিক",
                claims=[],
            ),
            summarizer._LlmBatchClusterSummaryItem(
                cluster_id=f"c_{c3.cluster_id.hex[:8]}",
                headline_en="H3",
                headline_bn="শ৩",
                summary_en="Fact three [Outlet Three A].",
                summary_bn="তথ্য তিন [আউটলেট ৩ ক]।",
                what_changed_en="Initial",
                what_changed_bn="প্রাথমিক",
                claims=[],
            ),
        ]
        return summarizer._LlmClusterSummaryBatch(items=items), _dummy_usage_resp()

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create_with_completion=_fake_create))
    )
    monkeypatch.setattr(summarizer.instructor, "from_litellm", lambda _fn, **_kw: fake_client)

    results, usage_recs, exhausted = await summarizer.synthesize_cluster_batch_llm(
        [c0, c1, c2, c3]
    )

    assert len(calls) == 1
    assert calls[0]["response_model"] is summarizer._LlmClusterSummaryBatch
    assert calls[0]["max_tokens"] == 9600  # 2400 * 4
    user_prompt = calls[0]["messages"][1]["content"]
    assert f"cluster_id=c_{c0.cluster_id.hex[:8]}" in user_prompt
    assert f"cluster_id=c_{c3.cluster_id.hex[:8]}" in user_prompt
    assert "article_id:" not in user_prompt

    assert set(results.keys()) == {c0.cluster_id, c1.cluster_id, c2.cluster_id, c3.cluster_id}
    assert "[Outlet One A]" not in results[c0.cluster_id].summary_en
    assert "[Outlet Zero A]" in results[c0.cluster_id].summary_en
    assert "[আউটলেট ১ ক]" not in results[c0.cluster_id].summary_bn
    assert "[আউটলেট ০ ক]" in results[c0.cluster_id].summary_bn
    assert len(usage_recs) == 1
    assert usage_recs[0].items == 4
    assert exhausted == []


@pytest.mark.asyncio
async def test_synthesize_cluster_batch_llm_bisects_on_failure_and_recovers_missing_items(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(summarizer.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(summarizer.settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(summarizer.settings, "LLM_API_KEY", "freellmapi-test")
    monkeypatch.setattr(summarizer.settings, "LLM_SUMMARY_BATCH_ITEMS", 0)
    monkeypatch.setattr(summarizer.settings, "LLM_SUMMARY_BATCH_CHARS", 0)
    monkeypatch.setattr(summarizer.settings, "LLM_SUMMARY_MAX_TOKENS", 0)
    monkeypatch.setattr(summarizer.litellm, "completion_cost", lambda **_kw: 0.0)

    clusters = [_make_cluster_input() for _ in range(4)]
    call_sizes: list[int] = []

    async def _fake_create(**kwargs: Any) -> tuple[Any, Any]:
        prompt = kwargs["messages"][1]["content"]
        if kwargs["response_model"] is summarizer._LlmClusterSummary:
            call_sizes.append(1)
            return (
                summarizer._LlmClusterSummary(
                    headline_en="HSingle",
                    headline_bn="একক",
                    summary_en="Fact [Prothom Alo].",
                    summary_bn="তথ্য [প্রথম আলো]।",
                    what_changed_en="Initial",
                    what_changed_bn="প্রাথমিক",
                    claims=[],
                ),
                _dummy_usage_resp(),
            )
        import re as _re

        batch_keys = _re.findall(r"=== CLUSTER cluster_id=(c_[0-9a-f]+) ===", prompt)
        count = len(batch_keys)
        call_sizes.append(count)
        if count >= 4:
            raise RuntimeError("The output is incomplete due to a max_tokens length limit.")
        # On 2-item batch for the left half, omit the second key to verify missing-item recovery!
        if len(call_sizes) == 2:
            return (
                summarizer._LlmClusterSummaryBatch(
                    items=[
                        summarizer._LlmBatchClusterSummaryItem(
                            cluster_id=batch_keys[0],
                            headline_en="H0",
                            headline_bn="শ০",
                            summary_en="Fact [Prothom Alo].",
                            summary_bn="তথ্য [প্রথম আলো]।",
                            what_changed_en="Initial",
                            what_changed_bn="প্রাথমিক",
                            claims=[],
                        )
                    ]
                ),
                _dummy_usage_resp(),
            )
        return (
            summarizer._LlmClusterSummaryBatch(
                items=[
                    summarizer._LlmBatchClusterSummaryItem(
                        cluster_id=b_key,
                        headline_en=f"H{i}",
                        headline_bn=f"শ{i}",
                        summary_en="Fact [Prothom Alo].",
                        summary_bn="তথ্য [প্রথম আলো]।",
                        what_changed_en="Initial",
                        what_changed_bn="প্রাথমিক",
                        claims=[],
                    )
                    for i, b_key in enumerate(batch_keys)
                ]
            ),
            _dummy_usage_resp(),
        )

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create_with_completion=_fake_create))
    )
    monkeypatch.setattr(summarizer.instructor, "from_litellm", lambda _fn, **_kw: fake_client)

    results, usage_recs, _ = await summarizer.synthesize_cluster_batch_llm(clusters)
    assert call_sizes == [4, 2, 1, 2]
    assert set(results.keys()) == {c.cluster_id for c in clusters}
    assert len(usage_recs) == 3


@pytest.mark.asyncio
async def test_select_or_wait_candidates_waits_out_short_proxy_cooldown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    prof = llm_profiles.get_llm_profile("proxy", "auto:bangla-high-tpm")
    model = "openai/auto:bangla-high-tpm"
    llm_utils.record_model_error(
        model,
        RuntimeError("429 Rate limit exceeded retry in 15s"),
        allow_daily_parking=False,
    )
    assert llm_utils.select_candidates_for_task("summarizer", profile=prof) == []

    slept: list[float] = []

    async def _fake_sleep(seconds: float) -> None:
        slept.append(seconds)
        # Simulate cooldown expiry after sleeping
        llm_utils._model_cooldown_until[model] = 0.0

    monkeypatch.setattr(llm_utils.asyncio, "sleep", _fake_sleep)

    # Zero cap returns immediately without sleeping
    no_wait = await llm_utils.select_or_wait_candidates_for_task(
        "summarizer", profile=prof, max_cooldown_wait_s=0.0
    )
    assert no_wait == []
    assert slept == []

    # Proxy cap waits out cooldown and recovers candidate
    recovered = await llm_utils.select_or_wait_candidates_for_task(
        "summarizer", profile=prof, max_cooldown_wait_s=65.0
    )
    assert recovered == [model]
    assert len(slept) == 1 and 14.0 <= slept[0] <= 16.0


@pytest.mark.asyncio
async def test_run_coalesced_llm_summaries_batches_and_runs_concurrently_on_proxy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(worker.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(worker.settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(worker.settings, "LLM_API_KEY", "freellmapi-test")
    monkeypatch.setattr(worker.settings, "LLM_SUMMARY_CONCURRENCY", 3)
    monkeypatch.setattr(worker.settings, "LLM_SUMMARY_BATCH_ITEMS", 2)
    monkeypatch.setattr(worker.settings, "LLM_SUMMARY_BATCH_CHARS", 24_000)
    monkeypatch.setattr(worker, "_SUMMARY_BATCH_STAGGER_S", 0.0)

    cids = [uuid4() for _ in range(6)]
    single_cid = uuid4()
    now = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)

    clusters: dict[UUID, Any] = {
        cid: SimpleNamespace(
            id=cid,
            event_time=now,
            location_precision="District-wide",
            district_id="BD3026",
            content_type="news",
            summary_en="",
            current_revision_no=1,
            cluster_languages=["en"],
        )
        for cid in [*cids, single_cid]
    }
    outlet_a = SimpleNamespace(
        id="outlet-a", name_en="Prothom Alo", name_bn="প্রথম আলো", scope="national"
    )
    outlet_b = SimpleNamespace(
        id="outlet-b", name_en="The Daily Star", name_bn="ডেইলি স্টার", scope="national"
    )

    def _pair(outlet: Any) -> tuple[Any, Any]:
        return (
            SimpleNamespace(
                id=uuid4(),
                outlet_id=outlet.id,
                language="en",
                title="Title",
                body="Body text for test.",
                url="https://example.org/x",
                published_time=now,
                content_updated_at=None,
                update_count=0,
                is_wire_duplicate=False,
                body_quality="full",
            ),
            outlet,
        )

    articles_by_cid = {cid: [_pair(outlet_a), _pair(outlet_b)] for cid in cids}
    articles_by_cid[single_cid] = [_pair(outlet_a)]

    class _FakeSession:
        def __init__(self) -> None:
            self.commits = 0

        async def get(self, _model: Any, pk: UUID) -> Any:
            return clusters.get(pk)

        @asynccontextmanager
        async def begin_nested(self):
            yield self

        async def commit(self) -> None:
            self.commits += 1

        async def rollback(self) -> None:
            return None

    async def _fake_list_articles(_s: Any, cid: UUID, **_kw: Any) -> list[Any]:
        return articles_by_cid.get(cid, [])

    async def _fake_list_revs(_s: Any, _cid: UUID) -> list[Any]:
        return []

    in_flight = 0
    max_in_flight = 0
    batch_sizes: list[int] = []

    async def _fake_batch_llm(
        batch: list[summarizer.ClusterSummaryInput], **_kw: Any
    ) -> tuple[dict[UUID, summarizer.SummarySynthesisResult], list[Any], list[Any]]:
        nonlocal in_flight, max_in_flight
        batch_sizes.append(len(batch))
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        await asyncio.sleep(0.03)
        in_flight -= 1
        out = {
            item.cluster_id: summarizer.SummarySynthesisResult(
                headline_en="H",
                headline_bn="শ",
                summary_en="Summary [Prothom Alo].",
                summary_bn="সারাংশ [প্রথম আলো]।",
                what_changed_en="Initial",
                what_changed_bn="প্রাথমিক",
                fact_attributions=[],
                used_llm=True,
            )
            for item in batch
        }
        usage = [
            summarizer.LlmUsageRecord(
                model="openai/auto:bangla-high-tpm",
                prompt_tokens=200,
                completion_tokens=80,
                cost_usd=0.0,
                items=len(batch),
            )
        ]
        return out, usage, []

    applied_ids: list[UUID] = []

    async def _fake_apply(
        _sess: Any,
        cluster: Any,
        *,
        precomputed_synthesis: summarizer.SummarySynthesisResult | None = None,
        **_kw: Any,
    ) -> bool:
        assert precomputed_synthesis is not None
        applied_ids.append(cluster.id)
        return True

    async def _noop(*_args: Any, **_kw: Any) -> None:
        return None

    monkeypatch.setattr(worker, "list_cluster_articles", _fake_list_articles)
    monkeypatch.setattr(worker, "list_cluster_revisions", _fake_list_revs)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _fake_batch_llm)
    monkeypatch.setattr(worker, "apply_cluster_summary_and_emit", _fake_apply)
    monkeypatch.setattr(worker, "_DEFAULT_APPLY_CLUSTER_SUMMARY", _fake_apply)
    monkeypatch.setattr(worker, "persist_model_usage_safe", _noop)
    monkeypatch.setattr(worker, "record_llm_usage", _noop)

    events: list[StageEvent] = []

    def _on_ev(ev: Any) -> None:
        if isinstance(ev, StageEvent) and ev.stage == "summarize":
            events.append(ev)

    dirty = {cid: {"trigger_article_ids": [uuid4()]} for cid in [*cids, single_cid]}
    sess = _FakeSession()
    subscribe(_on_ev)
    try:
        summarized = await worker._run_coalesced_llm_summaries(
            sess,  # type: ignore[arg-type]
            dirty,
            {},
            SimpleNamespace(),  # type: ignore[arg-type]
        )
    finally:
        unsubscribe(_on_ev)

    assert summarized == 6
    assert set(applied_ids) == set(cids)
    assert single_cid not in applied_ids
    assert batch_sizes == [2, 2, 2]
    assert max_in_flight >= 2
    assert events[0].status == "started"
    assert events[-1].status == "done" and events[-1].current == 6 and events[-1].total == 6


@pytest.mark.asyncio
async def test_synthesize_event_dossier_batch_llm_batches_and_bisects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(developing_events.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(developing_events.settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(developing_events.settings, "LLM_API_KEY", "freellmapi-test")
    monkeypatch.setattr(developing_events.litellm, "completion_cost", lambda **_kw: 0.0)

    ev0 = developing_events.EventDossierInput(
        event_id=uuid4(),
        sensitivity_tier="crisis",
        primary_category="weather_disaster",
        steps=[
            developing_events.EventTimelineStepSnapshot(
                day_no=1,
                date_iso="2026-12-12",
                loc_name="Sylhet",
                headline_en="Floods in Sylhet",
                headline_bn="সিলেটে বন্যা",
                summary_en="Water rising [Prothom Alo].",
                summary_bn="পানি বাড়ছে [প্রথম আলো]।",
            )
        ],
        sources=[
            {
                "outlet_id": "prothomalo",
                "outlet_name_en": "Prothom Alo",
                "outlet_name_bn": "প্রথম আলো",
            }
        ],
        latest_headline_en="Floods in Sylhet",
        latest_headline_bn="সিলেটে বন্যা",
    )
    ev1 = developing_events.EventDossierInput(
        event_id=uuid4(),
        sensitivity_tier="trending",
        primary_category="economy",
        steps=[
            developing_events.EventTimelineStepSnapshot(
                day_no=1,
                date_iso="2026-12-12",
                loc_name="Dhaka",
                headline_en="Port tariff update",
                headline_bn="বন্দর শুল্ক হালনাগাদ",
                summary_en="Tariff reviewed [The Daily Star].",
                summary_bn="শুল্ক পর্যালোচনা [ডেইলি স্টার]।",
            )
        ],
        sources=[
            {
                "outlet_id": "dailystar",
                "outlet_name_en": "The Daily Star",
                "outlet_name_bn": "ডেইলি স্টার",
            }
        ],
        latest_headline_en="Port tariff update",
        latest_headline_bn="বন্দর শুল্ক হালনাগাদ",
    )

    seen_models: list[type[Any]] = []

    async def _fake_create(**kwargs: Any) -> tuple[Any, Any]:
        seen_models.append(kwargs["response_model"])
        if kwargs["response_model"] is developing_events._LlmEventSynthesisBatch:
            raise RuntimeError("truncated batch output")
        prompt = kwargs["messages"][1]["content"]
        if "Floods in Sylhet" in prompt:
            return (
                developing_events._LlmEventSynthesis(
                    title_en="Sylhet Flood Crisis",
                    title_bn="সিলেট বন্যা সংকট",
                    situation_summary_en="Floodwaters rose [Prothom Alo] [The Daily Star].",
                    situation_summary_bn="বন্যার পানি বেড়েছে [প্রথম আলো]।",
                    claims=[
                        developing_events._LlmEventClaim(
                            claim_en="Water rising",
                            claim_bn="পানি বাড়ছে",
                            outlet_ids=["prothomalo", "dailystar"],
                        )
                    ],
                ),
                _dummy_usage_resp(),
            )
        return (
            developing_events._LlmEventSynthesis(
                title_en="Port Tariff Review",
                title_bn="বন্দর শুল্ক পর্যালোচনা",
                situation_summary_en="Tariffs were reviewed [The Daily Star].",
                situation_summary_bn="শুল্ক পর্যালোচনা হয়েছে [ডেইলি স্টার]।",
                claims=[],
            ),
            _dummy_usage_resp(),
        )

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create_with_completion=_fake_create))
    )
    monkeypatch.setattr(
        developing_events.instructor, "from_litellm", lambda _fn, **_kw: fake_client
    )

    results, usages, _ = await developing_events.synthesize_event_dossier_batch_llm([ev0, ev1])
    assert seen_models == [
        developing_events._LlmEventSynthesisBatch,
        developing_events._LlmEventSynthesis,
        developing_events._LlmEventSynthesis,
    ]
    assert set(results.keys()) == {ev0.event_id, ev1.event_id}
    # Cross-event citation [The Daily Star] stripped from ev0
    assert "[The Daily Star]" not in results[ev0.event_id][2]
    assert "[Prothom Alo]" in results[ev0.event_id][2]
    assert results[ev0.event_id][4][0]["outlet_ids"] == ["prothomalo"]
    assert len(usages) == 2


@pytest.mark.asyncio
async def test_event_synthesis_batch_json_parsing_bilingual_outlet_mapping(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real JSON parsing of _LlmEventSynthesisBatch maps EN/ID tags in BN summary to BN names."""
    monkeypatch.setattr(developing_events.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(developing_events.settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(developing_events.settings, "LLM_API_KEY", "freellmapi-test")
    monkeypatch.setattr(developing_events.litellm, "completion_cost", lambda **_kw: 0.0)

    ev0 = developing_events.EventDossierInput(
        event_id=uuid4(),
        sensitivity_tier="crisis",
        primary_category="weather_disaster",
        steps=[
            developing_events.EventTimelineStepSnapshot(
                day_no=1,
                date_iso="2026-12-12",
                loc_name="Sylhet",
                headline_en="Floods in Sylhet",
                headline_bn="সিলেটে বন্যা",
                summary_en="Water rising [Prothom Alo].",
                summary_bn="পানি বাড়ছে [প্রথম আলো]।",
            )
        ],
        sources=[
            {
                "outlet_id": "prothomalo",
                "outlet_name_en": "Prothom Alo",
                "outlet_name_bn": "প্রথম আলো",
            },
            {
                "outlet_id": "jugantor",
                "outlet_name_en": "Jugantor",
                "outlet_name_bn": "যুগান্তর",
            },
        ],
        latest_headline_en="Floods in Sylhet",
        latest_headline_bn="সিলেটে বন্যা",
    )
    ev1 = developing_events.EventDossierInput(
        event_id=uuid4(),
        sensitivity_tier="trending",
        primary_category="economy",
        steps=[
            developing_events.EventTimelineStepSnapshot(
                day_no=1,
                date_iso="2026-12-12",
                loc_name="Dhaka",
                headline_en="Port tariff update",
                headline_bn="বন্দর শুল্ক হালনাগাদ",
                summary_en="Tariff reviewed [The Daily Star].",
                summary_bn="শুল্ক পর্যালোচনা [ডেইলি স্টার]।",
            )
        ],
        sources=[
            {
                "outlet_id": "dailystar",
                "outlet_name_en": "The Daily Star",
                "outlet_name_bn": "ডেইলি স্টার",
            }
        ],
        latest_headline_en="Port tariff update",
        latest_headline_bn="বন্দর শুল্ক হালনাগাদ",
    )

    raw_batch_json = (
        '{"items": ['
        f'{{"event_id": "e_{ev0.event_id.hex[:8]}", "title_en": "Sylhet Flood Situation", '
        '"title_bn": "সিলেট বন্যা পরিস্থিতি", '
        '"situation_summary_en": '
        '"Water levels crossed danger mark [Prothom Alo] [Jugantor].", '
        '"situation_summary_bn": '
        '"পানি বিপৎসীমা অতিক্রম করেছে [Prothom Alo, jugantor] [The Daily Star]।", '
        '"claims": [{"claim_en": "Surma crossed danger level.", '
        '"claim_bn": "সুরমা বিপৎসীমা ছাড়িয়েছে।", '
        '"outlet_ids": ["prothomalo", "jugantor"]}]}, '
        f'{{"event_id": "e_{ev1.event_id.hex[:8]}", "title_en": "Port Tariff Review", '
        '"title_bn": "বন্দর শুল্ক পর্যালোচনা", '
        '"situation_summary_en": "Authorities reviewed port tariffs [The Daily Star].", '
        '"situation_summary_bn": "কর্তৃপক্ষ বন্দর শুল্ক পর্যালোচনা করেছে [dailystar]।", '
        '"claims": []}'
        "]}"
    )

    async def _fake_create(**kwargs: Any) -> tuple[Any, Any]:
        assert kwargs["response_model"] is developing_events._LlmEventSynthesisBatch
        prompt = kwargs["messages"][1]["content"]
        assert "Prothom Alo (প্রথম আলো)" in prompt
        assert "The Daily Star (ডেইলি স্টার)" in prompt
        parsed = developing_events._LlmEventSynthesisBatch.model_validate_json(raw_batch_json)
        return parsed, _dummy_usage_resp()

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create_with_completion=_fake_create))
    )
    monkeypatch.setattr(
        developing_events.instructor, "from_litellm", lambda _fn, **_kw: fake_client
    )

    results, _, _ = await developing_events.synthesize_event_dossier_batch_llm([ev0, ev1])
    assert set(results.keys()) == {ev0.event_id, ev1.event_id}
    assert "[প্রথম আলো]" in results[ev0.event_id][3]
    assert "[যুগান্তর]" in results[ev0.event_id][3]
    assert "[The Daily Star]" not in results[ev0.event_id][3]
    assert "[ডেইলি স্টার]" in results[ev1.event_id][3]


def test_batch_schema_rejects_wrong_wrapper_and_empty_items() -> None:
    """Both batch models reject extra wrapper keys and empty items lists."""
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        summarizer._LlmClusterSummaryBatch.model_validate({"summaries": []})
    with pytest.raises(ValidationError):
        summarizer._LlmClusterSummaryBatch.model_validate({"items": []})
    with pytest.raises(ValidationError):
        summarizer._LlmClusterSummaryBatch.model_validate([])
    with pytest.raises(ValidationError):
        developing_events._LlmEventSynthesisBatch.model_validate({"events": []})
    with pytest.raises(ValidationError):
        developing_events._LlmEventSynthesisBatch.model_validate({"items": []})
    with pytest.raises(ValidationError):
        developing_events._LlmEventSynthesisBatch.model_validate([])


def test_single_summary_and_event_schemas_unwrap_single_item_list() -> None:
    """Single-object schemas unwrap 1-element dict arrays without loosening error cases."""
    from pydantic import ValidationError

    cluster_payload = {
        "headline_en": "Dhaka rain",
        "headline_bn": "ঢাকায় বৃষ্টি",
        "summary_en": "Heavy rain slowed traffic.",
        "summary_bn": "ভারী বৃষ্টিতে যানজট।",
        "what_changed_en": "Initial report.",
        "what_changed_bn": "প্রাথমিক প্রতিবেদন।",
    }
    event_payload = {
        "title_en": "Dhaka flooding",
        "title_bn": "ঢাকায় জলাবদ্ধতা",
        "situation_summary_en": "Flooding continues across wards.",
        "situation_summary_bn": "বিভিন্ন ওয়ার্ডে জলাবদ্ধতা অব্যাহত।",
    }

    c_val = summarizer._LlmClusterSummary.model_validate([cluster_payload])
    assert c_val.headline_en == "Dhaka rain"
    c_json = summarizer._LlmClusterSummary.model_validate_json(json.dumps([cluster_payload]))
    assert c_json.headline_bn == "ঢাকায় বৃষ্টি"

    e_val = developing_events._LlmEventSynthesis.model_validate([event_payload])
    assert e_val.title_en == "Dhaka flooding"
    e_json = developing_events._LlmEventSynthesis.model_validate_json(json.dumps([event_payload]))
    assert e_json.title_bn == "ঢাকায় জলাবদ্ধতা"

    for bad_input in ([], [cluster_payload, cluster_payload], ["not-a-dict"]):
        with pytest.raises(ValidationError):
            summarizer._LlmClusterSummary.model_validate(bad_input)
    for bad_input in ([], [event_payload, event_payload], ["not-a-dict"]):
        with pytest.raises(ValidationError):
            developing_events._LlmEventSynthesis.model_validate(bad_input)

    c_batch = summarizer._LlmClusterSummaryBatch.model_validate(
        [
            {**cluster_payload, "cluster_id": "c_1"},
            {**cluster_payload, "cluster_id": "c_2"},
        ]
    )
    assert [item.cluster_id for item in c_batch.items] == ["c_1", "c_2"]

    e_batch = developing_events._LlmEventSynthesisBatch.model_validate(
        [
            {**event_payload, "event_id": "e_1"},
            {**event_payload, "event_id": "e_2"},
        ]
    )
    assert [item.event_id for item in e_batch.items] == ["e_1", "e_2"]


def test_cluster_batch_prompt_uses_hex_keys() -> None:
    """Cluster batch key helper emits c_<hex8> keys matching event batch e_<hex8>."""
    cid = uuid4()
    key = summarizer._batch_cluster_key(cid)
    assert key == f"c_{cid.hex[:8]}"
    prompt = summarizer._build_batch_cluster_prompt([(key, "Sources text", None)])
    assert f"cluster_id={key}" in prompt
    assert "c_a1b2c3d4" in prompt


@pytest.mark.asyncio
async def test_cluster_batch_ignores_numeric_index_keys(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """synthesize_cluster_batch_llm matches c_<hex8> keys and ignores stale '0'/'1' keys."""
    monkeypatch.setattr(summarizer.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(summarizer.settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(summarizer.settings, "LLM_API_KEY", "freellmapi-test")
    monkeypatch.setattr(summarizer.litellm, "completion_cost", lambda **_kw: 0.0)

    c0 = _make_cluster_input()
    c1 = _make_cluster_input()
    seen_prompts: list[str] = []

    async def _fake_create(**kwargs: Any) -> tuple[Any, Any]:
        seen_prompts.append(kwargs["messages"][1]["content"])
        if kwargs["response_model"] is summarizer._LlmClusterSummaryBatch:
            return (
                summarizer._LlmClusterSummaryBatch(
                    items=[
                        summarizer._LlmBatchClusterSummaryItem(
                            cluster_id="0",
                            headline_en="Wrong key 0",
                            headline_bn="ভুল চাবি ০",
                            summary_en="Wrong [Prothom Alo].",
                            summary_bn="ভুল [প্রথম আলো]।",
                            what_changed_en="Initial",
                            what_changed_bn="প্রাথমিক",
                            claims=[],
                        ),
                        summarizer._LlmBatchClusterSummaryItem(
                            cluster_id=f"c_{c1.cluster_id.hex[:8]}",
                            headline_en="Right key 1",
                            headline_bn="সঠিক চাবি ১",
                            summary_en="Right [Prothom Alo].",
                            summary_bn="সঠিক [প্রথম আলো]।",
                            what_changed_en="Initial",
                            what_changed_bn="প্রাথমিক",
                            claims=[],
                        ),
                    ]
                ),
                _dummy_usage_resp(),
            )
        return (
            summarizer._LlmClusterSummary(
                headline_en="Recovered c0",
                headline_bn="পুনরুদ্ধার ক০",
                summary_en="Recovered [Prothom Alo].",
                summary_bn="পুনরুদ্ধার [প্রথম আলো]।",
                what_changed_en="Initial",
                what_changed_bn="প্রাথমিক",
                claims=[],
            ),
            _dummy_usage_resp(),
        )

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create_with_completion=_fake_create))
    )
    monkeypatch.setattr(summarizer.instructor, "from_litellm", lambda _fn, **_kw: fake_client)

    results, _, _ = await summarizer.synthesize_cluster_batch_llm([c0, c1])
    assert f"cluster_id=c_{c0.cluster_id.hex[:8]}" in seen_prompts[0]
    assert f"cluster_id=c_{c1.cluster_id.hex[:8]}" in seen_prompts[0]
    assert results[c0.cluster_id].headline_en == "Recovered c0"
    assert results[c1.cluster_id].headline_en == "Right key 1"


@pytest.mark.asyncio
async def test_developing_events_batch_does_not_bisect_or_step_trim_on_provider_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Developing-events dossier batch neither bisects nor step-trims on provider errors."""
    import sys

    import litellm

    from app.pipeline import llm_utils

    monkeypatch.delitem(sys.modules, "instructor.core.exceptions", raising=False)
    monkeypatch.setattr(developing_events.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(developing_events.settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(developing_events.settings, "LLM_API_KEY", "freellmapi-test")
    monkeypatch.setattr(developing_events.settings, "LLM_SUMMARY_BATCH_ITEMS", 0)
    monkeypatch.setattr(developing_events.settings, "LLM_SUMMARY_BATCH_CHARS", 0)

    def _make_ev(num_steps: int, tag: str) -> developing_events.EventDossierInput:
        return developing_events.EventDossierInput(
            event_id=uuid4(),
            sensitivity_tier="standard",
            primary_category="civic",
            steps=[
                developing_events.EventTimelineStepSnapshot(
                    day_no=i,
                    date_iso=f"2026-12-{10 + i:02d}",
                    loc_name="Dhaka",
                    headline_en=f"{tag} step {i}",
                    headline_bn=f"ধাপ {i}",
                    summary_en=f"{tag} summary {i} [Prothom Alo].",
                    summary_bn=f"সারাংশ {i} [প্রথম আলো]।",
                )
                for i in range(1, num_steps + 1)
            ],
            sources=[
                {
                    "outlet_id": "prothomalo",
                    "outlet_name_en": "Prothom Alo",
                    "outlet_name_bn": "প্রথম আলো",
                }
            ],
            latest_headline_en=f"{tag} latest",
            latest_headline_bn="সর্বশেষ",
        )

    ev_multi = [_make_ev(2, "A"), _make_ev(2, "B")]
    ev_single_six_steps = [_make_ev(6, "Long")]

    orig_from_litellm = developing_events.instructor.from_litellm
    for items, err in (
        (
            ev_multi,
            litellm.Timeout(
                message="timeout",
                llm_provider="openai",
                model="openai/auto:bangla-high-tpm",
            ),
        ),
        (
            ev_single_six_steps,
            litellm.BadGatewayError(
                message="502 upstream",
                llm_provider="openai",
                model="openai/auto:bangla-high-tpm",
            ),
        ),
    ):
        llm_utils.reset_model_cooldowns()
        calls = [0]

        async def _fail_raw(
            _c: list[int] = calls,
            _e: Exception = err,
            **_kw: Any,
        ) -> Any:
            _c[0] += 1
            raise _e

        real_v2_client = orig_from_litellm(
            _fail_raw, mode=developing_events.instructor.Mode.JSON
        )
        monkeypatch.setattr(
            developing_events.instructor,
            "from_litellm",
            lambda _fn, _cl=real_v2_client, **_kw: _cl,
        )

        res, usage, _exh = await developing_events.synthesize_event_dossier_batch_llm(items)
        assert res == {}
        assert usage == []
        assert calls[0] == 1, f"unexpected shrink retry on {type(err).__name__}"

