"""Unit tests for LLM key profile routing, adaptive alert batching, and poller caps."""

from __future__ import annotations

import json
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import litellm
import pytest

from app.pipeline import llm_utils
from app.pipeline.alerts import RawAlertItem
from app.pipeline.alerts import normalizer as alert_normalizer
from app.pipeline.alerts import poller as alert_poller
from app.pipeline.geocoder import GeocodeResult


@pytest.fixture(autouse=True)
def _reset_llm_state() -> None:
    llm_utils.reset_model_cooldowns()


def _dummy_usage(prompt_tokens: int = 120, completion_tokens: int = 80) -> SimpleNamespace:
    return SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content="{}"))],
        usage=SimpleNamespace(prompt_tokens=prompt_tokens, completion_tokens=completion_tokens),
    )


def _make_en_alerts(count: int, *, body_pad: int = 40) -> list[dict[str, Any]]:
    pad = "X" * body_pad
    return [
        {
            "headline_en": f"Alert Headline {i}",
            "headline_bn": f"Alert Headline {i}",
            "summary_en": f"Summary {i} {pad}",
            "summary_bn": f"Summary {i} {pad}",
            "instruction_en": None,
            "instruction_bn": None,
        }
        for i in range(count)
    ]


def _make_translator_client(
    calls: list[dict[str, Any]],
    *,
    fail_models: dict[str, Exception] | None = None,
) -> SimpleNamespace:
    fail_map = fail_models or {}

    async def _fake_create_with_completion(**kwargs: Any) -> tuple[Any, Any]:
        calls.append(dict(kwargs))
        model = kwargs["model"]
        if model in fail_map:
            raise fail_map[model]
        items_in = json.loads(kwargs["messages"][1]["content"])
        translated = [
            alert_normalizer._TranslatedAlertItem(
                id=item["id"],
                headline=f"BN:{item['headline']}",
                summary=f"BN:{item['summary']}",
                instruction=None,
            )
            for item in items_in
        ]
        return alert_normalizer._TranslatedAlertBatch(items=translated), _dummy_usage()

    return SimpleNamespace(
        chat=SimpleNamespace(
            completions=SimpleNamespace(create_with_completion=_fake_create_with_completion)
        )
    )


async def test_alert_batch_free_profile_uses_gemma_compact_batches_and_safe_params(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On free profile, alert_batch starts with Gemma 4 in <=5-item / <=3800-char batches."""
    now_mono = [1000.0]
    monkeypatch.setattr(llm_utils.time, "monotonic", lambda: now_mono[0])
    monkeypatch.setattr(alert_normalizer.settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(alert_normalizer.settings, "LLM_API_KEY", "free-key")
    monkeypatch.setattr(
        alert_normalizer.settings, "CLOUD_LLM_MODEL", "gemini/gemini-3.5-flash-lite"
    )
    monkeypatch.setattr(alert_normalizer.settings, "DAILY_LLM_BUDGET_USD", 0.01)

    async def _high_spend(_session: Any) -> float:
        return 99.0

    async def _fake_record(*_args: Any, **_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(alert_normalizer, "get_today_llm_spend_usd", _high_spend)
    monkeypatch.setattr(alert_normalizer, "record_llm_usage", _fake_record)
    monkeypatch.setattr(litellm, "completion_cost", lambda **_kw: 0.0)

    calls: list[dict[str, Any]] = []
    fake_client = _make_translator_client(calls)

    import instructor

    monkeypatch.setattr(instructor, "from_litellm", lambda _fn: fake_client)

    payloads = _make_en_alerts(12, body_pad=40)
    await alert_normalizer.maybe_translate_alert_batch(
        object(),  # type: ignore[arg-type]
        payloads,
        source_language="en",
    )

    # 12 items / max 5 per Gemma batch = 3 calls (5 + 5 + 2)
    assert len(calls) == 3
    for call in calls:
        assert call["model"].startswith("gemini/gemma-4-")
        assert call["timeout"] >= 35.0
        assert "reasoning_effort" not in call
        assert "thinking" not in call
        assert "max_tokens" not in call
        batch_items = json.loads(call["messages"][1]["content"])
        assert len(batch_items) <= 5
        assert len(call["messages"][1]["content"]) <= 3800

    assert all(p["headline_bn"].startswith("BN:Alert Headline ") for p in payloads)


async def test_alert_batch_free_profile_spills_to_gemini_large_batches_respecting_reserve(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When Gemma 4 is cooled down, alert_batch packs up to 18 items on Gemini above reserve."""
    now_mono = [2000.0]
    monkeypatch.setattr(llm_utils.time, "monotonic", lambda: now_mono[0])
    monkeypatch.setattr(alert_normalizer.settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(alert_normalizer.settings, "LLM_API_KEY", "free-key")
    monkeypatch.setattr(
        alert_normalizer.settings, "CLOUD_LLM_MODEL", "gemini/gemini-3.5-flash-lite"
    )

    async def _fake_record(*_args: Any, **_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(alert_normalizer, "record_llm_usage", _fake_record)
    monkeypatch.setattr(litellm, "completion_cost", lambda **_kw: 0.0)

    # Cool down both Gemma 4 models via 503
    for gm in ("gemini/gemma-4-31b-it", "gemini/gemma-4-26b-a4b-it"):
        llm_utils.record_model_error(gm, RuntimeError("503 UNAVAILABLE high demand"))

    # Exhaust 3.5-flash-lite down to summary reserve floor (400/500 used -> 100 remaining)
    for _ in range(400):
        now_mono[0] += 5.0
        llm_utils.record_model_success("gemini/gemini-3.5-flash-lite")
    now_mono[0] += 10.0  # Keep Gemma 4 in its 45s cooldown? Re-apply Gemma 503 right now.
    for gm in ("gemini/gemma-4-31b-it", "gemini/gemma-4-26b-a4b-it"):
        llm_utils.record_model_error(gm, RuntimeError("503 UNAVAILABLE high demand"))

    calls: list[dict[str, Any]] = []
    fake_client = _make_translator_client(calls)

    import instructor

    monkeypatch.setattr(instructor, "from_litellm", lambda _fn: fake_client)

    payloads = _make_en_alerts(18, body_pad=40)
    await alert_normalizer.maybe_translate_alert_batch(
        object(),  # type: ignore[arg-type]
        payloads,
        source_language="en",
    )

    # 3.5-flash-lite skipped due to reserve floor; 3.1-flash-lite packs all 18 items in 1 call!
    assert len(calls) == 1
    assert calls[0]["model"] == "gemini/gemini-3.1-flash-lite"
    assert "temperature" not in calls[0]
    assert len(json.loads(calls[0]["messages"][1]["content"])) == 18
    assert all(p["headline_bn"].startswith("BN:Alert Headline ") for p in payloads)


async def test_alert_batch_oversized_gemini_spill_to_gemma4_reslices_subbatches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Review Focus #4: 18-item Gemini batch failing and spilling to Gemma 4 MUST re-slice."""
    now_mono = [5000.0]
    monkeypatch.setattr(llm_utils.time, "monotonic", lambda: now_mono[0])
    monkeypatch.setattr(alert_normalizer.settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(alert_normalizer.settings, "LLM_API_KEY", "free-key")
    monkeypatch.setattr(
        alert_normalizer.settings, "CLOUD_LLM_MODEL", "gemini/gemini-3.5-flash-lite"
    )

    async def _fake_record(*_args: Any, **_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(alert_normalizer, "record_llm_usage", _fake_record)
    monkeypatch.setattr(litellm, "completion_cost", lambda **_kw: 0.0)

    # Force candidate order to start with Gemini Flash-Lite (18-item batch), then spill to Gemma 4
    def _custom_select(*_args: Any, **_kwargs: Any) -> list[str]:
        candidates = [
            "gemini/gemini-3.5-flash-lite",
            "gemini/gemma-4-31b-it",
            "gemini/gemma-4-26b-a4b-it",
        ]
        return [m for m in candidates if not llm_utils.is_model_in_cooldown(m)]

    monkeypatch.setattr(alert_normalizer, "select_candidates_for_task", _custom_select)

    calls: list[dict[str, Any]] = []
    fake_client = _make_translator_client(
        calls,
        fail_models={
            "gemini/gemini-3.5-flash-lite": litellm.ServiceUnavailableError(
                message="503 UNAVAILABLE high demand",
                llm_provider="gemini",
                model="gemini/gemini-3.5-flash-lite",
            )
        },
    )

    import instructor

    monkeypatch.setattr(instructor, "from_litellm", lambda _fn: fake_client)

    # 18 items * ~300 chars each (~5,400 chars > Gemma's 3,800 char cap & 18 > 5 item cap)
    payloads = _make_en_alerts(18, body_pad=220)
    await alert_normalizer.maybe_translate_alert_batch(
        object(),  # type: ignore[arg-type]
        payloads,
        source_language="en",
    )

    # First attempt was 18 items on Gemini 3.5 -> failed 503
    assert calls[0]["model"] == "gemini/gemini-3.5-flash-lite"
    assert len(json.loads(calls[0]["messages"][1]["content"])) == 18

    # All spill attempts went to Gemma 4 and were strictly re-sliced to <=5 items & <=3800 chars.
    gemma_calls = [c for c in calls[1:] if c["model"].startswith("gemini/gemma-4-")]
    assert len(gemma_calls) >= 4
    for gc in gemma_calls:
        items_sent = json.loads(gc["messages"][1]["content"])
        assert len(items_sent) <= 5
        assert len(gc["messages"][1]["content"]) <= 3800
        assert gc["timeout"] >= 35.0
        assert "reasoning_effort" not in gc
        assert "thinking" not in gc
        assert "max_tokens" not in gc

    # Every single one of the 18 alerts got translated
    assert all(p["headline_bn"].startswith("BN:Alert Headline ") for p in payloads)


async def test_alert_single_free_profile_gemma4_and_daily_429_spill(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """alert_single routes through profile, ignores USD cap on free, and persists daily 429."""
    monkeypatch.setattr(alert_normalizer.settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(alert_normalizer.settings, "LLM_API_KEY", "free-key")
    monkeypatch.setattr(alert_normalizer.settings, "DAILY_LLM_BUDGET_USD", 0.01)

    async def _high_spend(_session: Any) -> float:
        return 50.0

    persisted_exhausted: list[str] = []
    persisted_usage: list[str] = []

    async def _fake_persist_exhausted(_session: Any, *, model: str, **_kw: Any) -> None:
        persisted_exhausted.append(model)

    async def _fake_persist_usage(_session: Any, *, model: str, **_kw: Any) -> None:
        persisted_usage.append(model)

    async def _fake_record(*_args: Any, **_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(alert_normalizer, "get_today_llm_spend_usd", _high_spend)
    monkeypatch.setattr(alert_normalizer, "record_llm_usage", _fake_record)
    monkeypatch.setattr(alert_normalizer, "persist_model_exhausted_safe", _fake_persist_exhausted)
    monkeypatch.setattr(alert_normalizer, "persist_model_usage_safe", _fake_persist_usage)
    monkeypatch.setattr(litellm, "completion_cost", lambda **_kw: 0.0)

    calls: list[dict[str, Any]] = []

    async def _fake_acompletion(**kwargs: Any) -> Any:
        calls.append(dict(kwargs))
        if kwargs["model"] == "gemini/gemma-4-31b-it":
            raise RuntimeError(
                '429 RESOURCE_EXHAUSTED "GenerateRequestsPerDay" "retryDelay": "40000s"'
            )
        return SimpleNamespace(
            choices=[
                SimpleNamespace(
                    message=SimpleNamespace(
                        content=json.dumps(
                            {
                                "headline": "ঢাকায় সতর্কতা",
                                "summary": "ভারী বৃষ্টি হতে পারে।",
                                "instruction": None,
                            },
                            ensure_ascii=False,
                        )
                    )
                )
            ],
            usage=SimpleNamespace(prompt_tokens=40, completion_tokens=20),
        )

    monkeypatch.setattr(litellm, "acompletion", _fake_acompletion)

    payload = _make_en_alerts(1)[0]
    out = await alert_normalizer.maybe_translate_alert_payload(
        object(),  # type: ignore[arg-type]
        payload,
        source_language="en",
    )

    assert [c["model"] for c in calls] == [
        "gemini/gemma-4-31b-it",
        "gemini/gemma-4-26b-a4b-it",
    ]
    assert all(c["timeout"] >= 35.0 for c in calls)
    assert all("max_tokens" not in c and "reasoning_effort" not in c for c in calls)
    assert persisted_exhausted == ["gemini/gemma-4-31b-it"]
    assert persisted_usage == ["gemini/gemma-4-26b-a4b-it"]
    assert llm_utils.is_model_daily_exhausted("gemini/gemma-4-31b-it") is True
    assert out["headline_bn"] != out["headline_en"]


async def test_alert_batch_paid_profile_enforces_usd_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Paid profile still enforces DAILY_LLM_BUDGET_USD hard stop."""
    monkeypatch.setattr(alert_normalizer.settings, "LLM_PROFILE", "paid")
    monkeypatch.setattr(alert_normalizer.settings, "LLM_API_KEY", "paid-key")
    monkeypatch.setattr(alert_normalizer.settings, "DAILY_LLM_BUDGET_USD", 2.0)

    async def _over_budget(_session: Any) -> float:
        return 2.5

    monkeypatch.setattr(alert_normalizer, "get_today_llm_spend_usd", _over_budget)

    def _boom(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("LLM should not be called when paid USD budget is exhausted")

    monkeypatch.setattr(litellm, "acompletion", _boom)

    payloads = _make_en_alerts(2)
    await alert_normalizer.maybe_translate_alert_batch(
        object(),  # type: ignore[arg-type]
        payloads,
        source_language="en",
    )
    assert payloads[0]["headline_bn"] == payloads[0]["headline_en"]


@pytest.mark.parametrize(("profile_name", "expected_cap"), [("free", 10), ("paid", 20)])
async def test_poller_uses_profile_alert_backfill_cap(
    monkeypatch: pytest.MonkeyPatch,
    profile_name: str,
    expected_cap: int,
) -> None:
    """Default max_backfill_translations resolves to 10 on free and 20 on paid."""
    monkeypatch.setattr(alert_poller.settings, "LLM_PROFILE", profile_name)
    monkeypatch.setattr(alert_poller.settings, "LLM_API_KEY", "test-key")

    source = SimpleNamespace(
        id="bmd-test",
        name_en="BMD",
        name_bn="বিএমডি",
        source_url="https://example.org/alerts",
        language="en",
        alert_category="weather",
        priority_tier=1,
        default_severity="moderate",
        adapter_config={},
    )

    class _FakeGazetteer:
        districts: dict[str, Any] = {}

        def geocode(self, *_args: Any, **_kwargs: Any) -> GeocodeResult:
            return GeocodeResult(
                location_precision="National",
                district_id=None,
                upazila_id=None,
                landmark_id=None,
                resolved_landmark=None,
                coordinates=None,
                extracted_district_ids=[],
            )

    items = [
        RawAlertItem(external_id=f"existing-{i}", title=f"Alert {i}", summary=f"Summary {i}")
        for i in range(25)
    ]

    class _FakeSession:
        def __init__(self) -> None:
            self._idx = 0

        async def execute(self, _stmt: Any) -> Any:
            i = self._idx
            self._idx += 1
            row = (True, f"Alert {i}", f"Alert {i}", f"Summary {i}", f"Summary {i}")
            return SimpleNamespace(first=lambda r=row: r)

    translated_count = 0

    async def _fake_batch(
        _session: Any,
        payloads: list[dict[str, Any]],
        *,
        source_language: str = "en",
    ) -> list[dict[str, Any]]:
        nonlocal translated_count
        del source_language
        translated_count = len(payloads)
        return payloads

    monkeypatch.setattr(alert_poller, "maybe_translate_alert_batch", _fake_batch)

    await alert_poller._prepare_source_items_for_upsert(
        _FakeSession(),  # type: ignore[arg-type]
        source,  # type: ignore[arg-type]
        items,
        _FakeGazetteer(),  # type: ignore[arg-type]
    )
    assert translated_count == expected_cap


async def test_poller_does_not_duplicate_quota_hydration_while_worker_hydrates_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """poll_due_alert_sources avoids duplicate hydration; run_alert_pipeline_once hydrates once."""
    from app import worker as app_worker

    monkeypatch.setattr(alert_poller.settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(alert_poller.settings, "LLM_API_KEY", "free-key")
    monkeypatch.setattr(app_worker.settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(app_worker.settings, "LLM_API_KEY", "free-key")

    hydrated: list[tuple[str, str]] = []

    async def _fake_hydrate(_session: Any, *, profile_name: str, api_key: str) -> None:
        hydrated.append((profile_name, api_key))

    async def _no_sources(_session: Any) -> list[Any]:
        return []

    async def _no_expired(_session: Any, _now: datetime) -> list[Any]:
        return []

    class _DummySession:
        async def __aenter__(self) -> _DummySession:
            return self

        async def __aexit__(self, *_args: Any) -> bool:
            return False

        async def flush(self) -> None:
            return None

        async def commit(self) -> None:
            return None

    monkeypatch.setattr(llm_utils, "hydrate_model_quota_state", _fake_hydrate)
    monkeypatch.setattr(app_worker, "hydrate_model_quota_state", _fake_hydrate)
    if hasattr(alert_poller, "hydrate_model_quota_state"):
        monkeypatch.setattr(alert_poller, "hydrate_model_quota_state", _fake_hydrate)
    monkeypatch.setattr(alert_poller, "list_active_alert_sources", _no_sources)
    monkeypatch.setattr(alert_poller, "expire_stale_alerts", _no_expired)
    monkeypatch.setattr(app_worker, "AsyncSessionLocal", lambda: _DummySession())
    monkeypatch.setattr(app_worker, "get_today_llm_spend_usd", lambda _s: _async_zero())

    await alert_poller.poll_due_alert_sources(_DummySession())  # type: ignore[arg-type]
    assert hydrated == []

    await app_worker.run_alert_pipeline_once()
    assert hydrated == [("free", "free-key")]


async def _async_zero() -> float:
    return 0.0


async def test_alert_batch_zero_item_response_fails_closed_and_preserves_sub_pending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """0-item LLM batch responses fail closed, preserve sub_pending, and spill to fallback."""
    monkeypatch.setattr(alert_normalizer.settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(alert_normalizer.settings, "LLM_API_KEY", "free-key")

    async def _fake_record(*_args: Any, **_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(alert_normalizer, "record_llm_usage", _fake_record)
    monkeypatch.setattr(litellm, "completion_cost", lambda **_kw: 0.0)

    def _custom_select(
        *_args: Any, exclude_models: set[str] | None = None, **_kw: Any
    ) -> list[str]:
        excluded = exclude_models or set()
        return [
            m
            for m in ("gemini/gemma-4-31b-it", "gemini/gemma-4-26b-a4b-it")
            if m not in excluded
        ]

    monkeypatch.setattr(alert_normalizer, "select_candidates_for_task", _custom_select)

    calls: list[str] = []

    async def _fake_create(**kwargs: Any) -> tuple[Any, Any]:
        model = kwargs["model"]
        calls.append(model)
        if model == "gemini/gemma-4-31b-it":
            return alert_normalizer._TranslatedAlertBatch(items=[]), _dummy_usage()
        items_in = json.loads(kwargs["messages"][1]["content"])
        return (
            alert_normalizer._TranslatedAlertBatch(
                items=[
                    alert_normalizer._TranslatedAlertItem(
                        id=item["id"],
                        headline=f"BN:{item['headline']}",
                        summary=f"BN:{item['summary']}",
                    )
                    for item in items_in
                ]
            ),
            _dummy_usage(),
        )

    import instructor

    monkeypatch.setattr(
        instructor,
        "from_litellm",
        lambda _fn: SimpleNamespace(
            chat=SimpleNamespace(
                completions=SimpleNamespace(create_with_completion=_fake_create)
            )
        ),
    )

    payloads = _make_en_alerts(4)
    await alert_normalizer.maybe_translate_alert_batch(
        object(),  # type: ignore[arg-type]
        payloads,
        source_language="en",
    )
    assert calls == ["gemini/gemma-4-31b-it", "gemini/gemma-4-26b-a4b-it"]
    assert all(p["headline_bn"].startswith("BN:Alert Headline ") for p in payloads)


def test_detect_translation_direction_requires_majority_bangla() -> None:
    """Single Bangla place token inside English alert does not invert translation direction."""
    en_with_bn_token = {
        "headline_en": "Heavy Rainfall Warning for Sylhet (সিলেট)",
        "headline_bn": "Heavy Rainfall Warning for Sylhet (সিলেট)",
        "summary_en": "Heavy rainfall expected across Sylhet division over next 24 hours.",
        "summary_bn": "Heavy rainfall expected across Sylhet division over next 24 hours.",
    }
    assert alert_normalizer._detect_translation_direction(en_with_bn_token, "en") == ("en", "bn")

    en_on_bn_source = {
        "headline_en": "Traffic diversion around Shahbagh intersection",
        "headline_bn": "Traffic diversion around Shahbagh intersection",
        "summary_en": "Commuters are advised to use alternative routes today.",
        "summary_bn": "Commuters are advised to use alternative routes today.",
    }
    assert alert_normalizer._detect_translation_direction(en_on_bn_source, "bn") == ("en", "bn")

    bn_with_en_acronym = {
        "headline_en": "ঢাকায় DMP ট্রাফিক নির্দেশনা",
        "headline_bn": "ঢাকায় DMP ট্রাফিক নির্দেশনা",
        "summary_en": "শাহবাগ এলাকায় যান চলাচল নিয়ন্ত্রণ করা হয়েছে।",
        "summary_bn": "শাহবাগ এলাকায় যান চলাচল নিয়ন্ত্রণ করা হয়েছে।",
    }
    assert alert_normalizer._detect_translation_direction(bn_with_en_acronym, "en") == ("bn", "en")


async def test_normalizer_record_llm_usage_uses_savepoint_and_poller_instruction_reuse_and_etag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """record_llm_usage uses begin_nested(); poller reuses instruction and holds ETag on fail."""
    from contextlib import asynccontextmanager

    monkeypatch.setattr(alert_normalizer.settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(alert_normalizer.settings, "LLM_API_KEY", "free-key")
    monkeypatch.setattr(alert_poller.settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(alert_poller.settings, "LLM_API_KEY", "free-key")

    nested_state = {"depth": 0, "record_in_savepoint": False}

    class _SavepointSession:
        @asynccontextmanager
        async def begin_nested(self):
            nested_state["depth"] += 1
            try:
                yield
            finally:
                nested_state["depth"] -= 1

    async def _failing_record(*_args: Any, **_kwargs: Any) -> None:
        nested_state["record_in_savepoint"] = nested_state["depth"] > 0
        raise RuntimeError("DB ledger failure")

    monkeypatch.setattr(alert_normalizer, "record_llm_usage", _failing_record)
    monkeypatch.setattr(litellm, "completion_cost", lambda **_kw: 0.0)
    import instructor

    fake_client = _make_translator_client([])
    monkeypatch.setattr(instructor, "from_litellm", lambda _fn: fake_client)
    payloads = _make_en_alerts(1)
    await alert_normalizer.maybe_translate_alert_batch(
        _SavepointSession(),  # type: ignore[arg-type]
        payloads,
        source_language="en",
    )
    assert nested_state["record_in_savepoint"] is True
    assert nested_state["depth"] == 0
    assert payloads[0]["headline_bn"].startswith("BN:")

    # Poller instruction reuse & ETag holdback when translation fails
    source = SimpleNamespace(
        id="bmd-test",
        name_en="BMD",
        name_bn="বিএমডি",
        source_url="https://example.org/alerts",
        adapter_type="cap_xml",
        language="en",
        alert_category="weather_cyclone",
        priority_tier=1,
        default_severity="severe",
        adapter_config={},
        last_polled_at=None,
        last_etag=None,
        last_modified=None,
        consecutive_failures=0,
        poll_interval_minutes=10,
    )

    class _FakeGazetteer:
        districts: dict[str, Any] = {}

        def geocode(self, *_args: Any, **_kwargs: Any) -> GeocodeResult:
            return GeocodeResult(
                location_precision="National",
                district_id=None,
                upazila_id=None,
                landmark_id=None,
                resolved_landmark=None,
                coordinates=None,
                extracted_district_ids=[],
            )

    # 1) Instruction reuse: DB already has instruction_bn != instruction_en -> 0 LLM calls
    class _ReuseSession:
        async def execute(self, _stmt: Any) -> Any:
            row = (
                True,
                "Storm Alert",
                "ঝড় সতর্কতা",
                "Stay safe.",
                "নিরাপদ থাকুন।",
                "Evacuate coast.",
                "উপকূল থেকে সরে যান।",
            )
            return SimpleNamespace(first=lambda r=row: r)

    translate_calls: list[Any] = []

    async def _track_translate(
        _sess: Any, batch: list[dict[str, Any]], **_kw: Any
    ) -> list[dict[str, Any]]:
        translate_calls.append(list(batch))
        return batch

    monkeypatch.setattr(alert_poller, "maybe_translate_alert_batch", _track_translate)

    prep, _ = await alert_poller._prepare_source_items_with_existing(
        _ReuseSession(),  # type: ignore[arg-type]
        source,  # type: ignore[arg-type]
        [
            RawAlertItem(
                external_id="reuse-1",
                title="Storm Alert",
                summary="Stay safe.",
                instruction="Evacuate coast.",
            )
        ],
        _FakeGazetteer(),  # type: ignore[arg-type]
    )
    assert prep[0][0]["instruction_bn"] == "উপকূল থেকে সরে যান।"
    assert translate_calls == []

    # 2) ETag holdback when translation fails on active untranslated alert
    class _HoldbackSession:
        @asynccontextmanager
        async def begin_nested(self):
            yield

        async def execute(self, _stmt: Any) -> Any:
            return SimpleNamespace(first=lambda: None)

        async def flush(self) -> None:
            return None

    async def _noop_upsert(_sess: Any, payload: dict[str, Any], **_kw: Any) -> tuple[Any, bool]:
        return SimpleNamespace(**payload, id="00000000-0000-0000-0000-000000000001"), False

    class _FakeAdapter:
        async def fetch_result(self, _client: Any, _src: Any) -> Any:
            from app.pipeline.alerts import AdapterFetchResult

            return AdapterFetchResult(
                items=[
                    RawAlertItem(
                        external_id="new-1",
                        title="Cyclone Alert",
                        summary="Severe cyclone approaching.",
                    )
                ],
                etag='"etag-holdback"',
                last_modified="Wed, 09 Dec 2026 00:00:00 GMT",
                not_modified=False,
            )

    monkeypatch.setattr(alert_poller, "list_active_alert_sources", lambda _s: _async_val([source]))
    monkeypatch.setattr(alert_poller, "expire_stale_alerts", lambda _s, _n: _async_val([]))
    monkeypatch.setattr(alert_poller, "get_adapter", lambda _t: _FakeAdapter())
    monkeypatch.setattr(alert_poller, "upsert_alert", _noop_upsert)
    if hasattr(alert_poller, "hydrate_model_quota_state"):
        monkeypatch.setattr(
            alert_poller, "hydrate_model_quota_state", lambda *_a, **_k: _async_val(None)
        )

    await alert_poller.poll_due_alert_sources(
        _HoldbackSession(),  # type: ignore[arg-type]
        gazetteer=_FakeGazetteer(),  # type: ignore[arg-type]
        force_all=True,
        client_factory=lambda **_kw: _DummyAsyncClient(),
    )
    assert source.last_etag is None
    assert source.last_modified is None


async def _async_val(val: Any) -> Any:
    return val


class _DummyAsyncClient:
    async def __aenter__(self) -> _DummyAsyncClient:
        return self

    async def __aexit__(self, *_args: Any) -> bool:
        return False
