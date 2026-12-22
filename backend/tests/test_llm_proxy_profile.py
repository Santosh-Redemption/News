"""Unit tests for FreeLLMAPI local proxy profile (LLM_PROFILE=proxy)."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import instructor
import litellm
import pytest
from pydantic import ValidationError
from rich.console import Console

from app import worker
from app.config import Settings
from app.pipeline import llm_profiles, llm_utils, pair_verifier, summarizer
from app.pipeline.alerts import normalizer as alert_normalizer
from app.worker_telemetry import SummaryCollector
from app.worker_tui import render_final_summary


@pytest.fixture(autouse=True)
def _reset_llm_utils_state() -> None:
    llm_utils.reset_model_cooldowns()
    if hasattr(pair_verifier, "reset_pair_verifier_tick_counters"):
        pair_verifier.reset_pair_verifier_tick_counters()


def test_settings_proxy_profile_and_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LLM_PROFILE", raising=False)
    monkeypatch.delenv("LLM_API_BASE", raising=False)
    monkeypatch.delenv("LLM_SUMMARIZER_MODEL", raising=False)
    monkeypatch.delenv("LLM_ALERT_MODEL", raising=False)
    monkeypatch.delenv("LLM_VERIFIER_MODEL", raising=False)

    proxy_settings = Settings(_env_file=None, LLM_PROFILE=" PROXY ")
    assert proxy_settings.LLM_PROFILE == "proxy"
    assert proxy_settings.effective_llm_api_base == "http://127.0.0.1:3010/v1"
    assert proxy_settings.LLM_INSTRUCTOR_MODE == "auto"
    assert proxy_settings.llm_task_models == {}

    free_settings = Settings(_env_file=None, LLM_PROFILE="free", LLM_API_BASE="")
    assert free_settings.effective_llm_api_base is None

    paid_settings = Settings(_env_file=None, LLM_PROFILE="paid", LLM_API_BASE="")
    assert paid_settings.effective_llm_api_base is None

    custom_settings = Settings(
        _env_file=None,
        LLM_PROFILE="proxy",
        LLM_API_BASE=" http://localhost:3010/v1/ ",
        LLM_SUMMARIZER_MODEL=" auto:bangla ",
        LLM_ALERT_MODEL=" openai/auto:bangla ",
        LLM_VERIFIER_MODEL=" auto:fast ",
        LLM_INSTRUCTOR_MODE=" MD_JSON ",
    )
    assert custom_settings.effective_llm_api_base == "http://localhost:3010/v1"
    assert custom_settings.LLM_INSTRUCTOR_MODE == "md_json"
    assert custom_settings.llm_task_models == {
        "summarizer": "auto:bangla",
        "alert_batch": "openai/auto:bangla",
        "alert_single": "openai/auto:bangla",
        "pair_verifier": "auto:fast",
    }

    with pytest.raises(ValidationError):
        Settings(_env_file=(), LLM_INSTRUCTOR_MODE="invalid_mode")


def test_normalize_proxy_model_handles_bare_prefixed_and_provider_ids() -> None:
    assert llm_profiles.normalize_proxy_model("") == "openai/auto"
    assert llm_profiles.normalize_proxy_model("   ") == "openai/auto"
    assert llm_profiles.normalize_proxy_model("auto:bangla") == "openai/auto:bangla"
    assert llm_profiles.normalize_proxy_model("openai/auto:bangla") == "openai/auto:bangla"
    assert llm_profiles.normalize_proxy_model("groq/llama-3.3-70b") == "openai/groq/llama-3.3-70b"


def test_proxy_profile_lanes_specs_and_task_overrides() -> None:
    prof = llm_profiles.get_llm_profile(
        "proxy",
        primary_model="auto:bangla",
        task_models={"pair_verifier": "auto:fast"},
    )
    assert prof.name == "proxy"
    assert prof.enforce_usd_budget is False
    assert prof.coalesce_summaries_per_tick is True
    assert prof.summary_rpd_reserve_floor == 0
    assert prof.pair_verifier_gemma_cap_per_tick == 0
    assert prof.alert_backfill_cap_per_source == 15
    assert prof.allow_daily_parking is False
    assert prof.default_instructor_mode == "json"
    assert prof.summary_concurrency == 2
    assert prof.summary_cooldown_wait_cap_s == 65.0

    assert prof.lanes["summarizer"] == ["openai/auto:bangla"]
    assert prof.lanes["alert_batch"] == ["openai/auto:bangla"]
    assert prof.lanes["alert_single"] == ["openai/auto:bangla"]
    assert prof.lanes["pair_verifier"] == ["openai/auto:fast"]

    spec = prof.models["openai/auto:bangla"]
    assert spec.rpm is None
    assert spec.tpm is None
    assert spec.rpd is None
    assert spec.timeout_s == 95.0
    assert spec.alert_max_batch_items == 18
    assert spec.alert_max_batch_chars == 18_000
    assert spec.summary_max_batch_items == 3
    assert spec.summary_max_batch_chars == 12_000
    assert spec.summary_max_output_tokens == 16_384
    assert prof.models["openai/auto:fast"].timeout_s == 15.0

    fallback_spec = llm_profiles.get_model_spec("openai/custom-alias", prof)
    assert fallback_spec.timeout_s == 95.0
    assert fallback_spec.alert_max_batch_items == 18
    assert fallback_spec.summary_max_batch_items == 3


def test_record_model_error_proxy_skips_daily_parking() -> None:
    model = "openai/auto:bangla"
    classified_429 = llm_utils.record_model_error(
        model,
        RuntimeError("429 GenerateRequestsPerDay quota exceeded"),
        allow_daily_parking=False,
    )
    assert classified_429.kind == "daily_quota"
    assert llm_utils.is_model_daily_exhausted(model) is False
    assert llm_utils.is_model_in_cooldown(model) is True
    snapshot = llm_utils.get_cooldown_snapshot()
    assert 0.0 < snapshot[model] <= 60.5

    llm_utils.reset_model_cooldowns()
    classified_404 = llm_utils.record_model_error(
        model,
        RuntimeError("404 NOT_FOUND"),
        allow_daily_parking=False,
    )
    assert classified_404.kind == "not_found"
    assert llm_utils.is_model_daily_exhausted(model) is False
    assert llm_utils.is_model_in_cooldown(model) is True


def test_build_llm_request_kwargs_sets_api_base_when_provided() -> None:
    spec = llm_profiles.get_model_spec(
        "openai/auto:bangla",
        llm_profiles.get_llm_profile("proxy", "auto:bangla"),
    )
    with_base = llm_utils.build_llm_request_kwargs(
        "openai/auto:bangla",
        spec=spec,
        api_key="freellmapi-test",
        messages=[{"role": "user", "content": "hi"}],
        default_timeout=12.0,
        api_base=" http://127.0.0.1:3010/v1 ",
    )
    assert with_base["api_base"] == "http://127.0.0.1:3010/v1"

    without_base = llm_utils.build_llm_request_kwargs(
        "openai/auto:bangla",
        spec=spec,
        api_key="freellmapi-test",
        messages=[{"role": "user", "content": "hi"}],
        default_timeout=12.0,
        api_base="  ",
    )
    assert "api_base" not in without_base


def test_build_instructor_client_single_arg_when_mode_none_and_json_on_proxy() -> None:
    free_prof = llm_profiles.get_llm_profile("free")
    proxy_prof = llm_profiles.get_llm_profile("proxy")
    assert llm_utils.resolve_instructor_mode("auto", free_prof) is None
    assert llm_utils.resolve_instructor_mode("auto", proxy_prof) == "json"
    assert llm_utils.resolve_instructor_mode("md_json", proxy_prof) == "md_json"
    assert llm_utils.resolve_instructor_mode("tools", free_prof) == "tools"

    seen_calls: list[tuple[Any, dict[str, Any]]] = []

    class _FakeInstructor:
        Mode = instructor.Mode

        @staticmethod
        def from_litellm(fn: Any, **kwargs: Any) -> tuple[Any, dict[str, Any]]:
            seen_calls.append((fn, kwargs))
            return (fn, kwargs)

    sentinel_fn = object()
    # Single-arg compatibility check (matches lambda _fn: fake_client monkeypatches)
    single_arg_calls: list[Any] = []
    fake_single = type(
        "S",
        (),
        {"from_litellm": staticmethod(lambda _fn: single_arg_calls.append(_fn) or "ok")},
    )
    assert llm_utils.build_instructor_client(fake_single, sentinel_fn, mode_name=None) == "ok"
    assert single_arg_calls == [sentinel_fn]

    llm_utils.build_instructor_client(_FakeInstructor, sentinel_fn, mode_name="json")
    assert seen_calls[-1] == (sentinel_fn, {"mode": instructor.Mode.JSON})


def test_strip_json_markdown_fences() -> None:
    assert llm_utils.strip_json_markdown_fences('{"a": 1}') == '{"a": 1}'
    assert llm_utils.strip_json_markdown_fences('```json\n{"a": 1}\n```') == '{"a": 1}'
    assert llm_utils.strip_json_markdown_fences('  ```\n{"a": 1}\n```  ') == '{"a": 1}'


def _make_two_outlet_articles() -> list[tuple[Any, Any]]:
    now = datetime(2026, 12, 12, 12, 0, tzinfo=UTC)
    outlet_a = SimpleNamespace(
        id="outlet-a", name_en="Prothom Alo", name_bn="প্রথম আলো", tier=1, scope="national"
    )
    outlet_b = SimpleNamespace(
        id="outlet-b", name_en="The Daily Star", name_bn="ডেইলি স্টার", tier=1, scope="national"
    )
    art_a = SimpleNamespace(
        id=uuid4(),
        outlet_id="outlet-a",
        url="https://example.org/a",
        title="Dhaka traffic slowed near Motijheel",
        body="Traffic slowed near Motijheel after morning rain.",
        language="en",
        published_time=now,
        is_wire_duplicate=False,
        minhash_sig=None,
        update_count=0,
    )
    art_b = SimpleNamespace(
        id=uuid4(),
        outlet_id="outlet-b",
        url="https://example.org/b",
        title="Rain slows Motijheel traffic",
        body="Morning rain slowed Motijheel traffic today.",
        language="en",
        published_time=now,
        is_wire_duplicate=False,
        minhash_sig=None,
        update_count=0,
    )
    return [(art_a, outlet_a), (art_b, outlet_b)]


def _dummy_usage_resp(content: str = "{}") -> SimpleNamespace:
    return SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content=content))],
        usage=SimpleNamespace(prompt_tokens=100, completion_tokens=40),
    )


async def test_summarizer_proxy_passes_api_base_json_mode_and_no_daily_park(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(summarizer.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(summarizer.settings, "LLM_API_BASE", "http://127.0.0.1:3010/v1")
    monkeypatch.setattr(summarizer.settings, "CLOUD_LLM_MODEL", "auto:bangla")
    monkeypatch.setattr(summarizer.settings, "LLM_SUMMARIZER_MODEL", "")
    monkeypatch.setattr(summarizer.settings, "LLM_INSTRUCTOR_MODE", "auto")
    monkeypatch.setattr(summarizer.settings, "LLM_API_KEY", "freellmapi-test")

    exhausted_persisted: list[dict[str, Any]] = []
    usage_recorded: list[dict[str, Any]] = []
    model_usage_persisted: list[dict[str, Any]] = []

    async def _fake_persist_exhausted(_session: Any, **kw: Any) -> None:
        exhausted_persisted.append(kw)

    async def _fake_record_llm(_session: Any, **kw: Any) -> None:
        usage_recorded.append(kw)

    async def _fake_persist_usage(_session: Any, **kw: Any) -> None:
        model_usage_persisted.append(kw)

    monkeypatch.setattr(summarizer, "persist_model_exhausted_safe", _fake_persist_exhausted)
    monkeypatch.setattr(summarizer, "record_llm_usage", _fake_record_llm)
    monkeypatch.setattr(summarizer, "persist_model_usage_safe", _fake_persist_usage)
    monkeypatch.setattr(summarizer.litellm, "completion_cost", lambda **_kw: 0.0)

    from_litellm_modes: list[Any] = []
    calls: list[dict[str, Any]] = []
    should_fail = [False]

    async def _fake_create_with_completion(**kwargs: Any) -> tuple[Any, Any]:
        calls.append(dict(kwargs))
        if should_fail[0]:
            raise RuntimeError("429 GenerateRequestsPerDay quota exceeded")
        parsed = summarizer._LlmClusterSummary(
            headline_en="Dhaka rain slows traffic",
            headline_bn="ঢাকায় বৃষ্টিতে যানজট",
            summary_en="Rain slowed Motijheel traffic [Prothom Alo].",
            summary_bn="সকালের বৃষ্টিতে মতিঝিলে যানজট হয়েছে [প্রথম আলো]।",
            what_changed_en="Initial report.",
            what_changed_bn="প্রাথমিক প্রতিবেদন।",
            claims=[],
        )
        return parsed, _dummy_usage_resp()

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(
            completions=SimpleNamespace(create_with_completion=_fake_create_with_completion)
        )
    )

    def _fake_from_litellm(_fn: Any, **kwargs: Any) -> Any:
        from_litellm_modes.append(kwargs.get("mode"))
        return fake_client

    monkeypatch.setattr(summarizer.instructor, "from_litellm", _fake_from_litellm)

    res = await summarizer._call_llm_summarizer(
        object(),  # type: ignore[arg-type]
        _make_two_outlet_articles(),
    )
    assert res is not None
    assert res.used_llm is True
    assert from_litellm_modes == [instructor.Mode.JSON]
    assert calls[0]["model"] == "openai/auto:bangla"
    assert calls[0]["api_base"] == "http://127.0.0.1:3010/v1"
    assert calls[0]["timeout"] >= 45.0

    should_fail[0] = True
    res_fail = await summarizer._call_llm_summarizer(
        object(),  # type: ignore[arg-type]
        _make_two_outlet_articles(),
    )
    assert res_fail is None
    assert llm_utils.is_model_daily_exhausted("openai/auto:bangla") is False
    assert llm_utils.is_model_in_cooldown("openai/auto:bangla") is True
    assert exhausted_persisted == []


async def test_pair_verifier_proxy_uses_verifier_override_and_api_base(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pair_verifier.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(pair_verifier.settings, "LLM_API_BASE", "http://127.0.0.1:3010/v1")
    monkeypatch.setattr(pair_verifier.settings, "CLOUD_LLM_MODEL", "auto:bangla")
    monkeypatch.setattr(pair_verifier.settings, "LLM_VERIFIER_MODEL", "auto:fast")
    monkeypatch.setattr(pair_verifier.settings, "LLM_INSTRUCTOR_MODE", "auto")
    monkeypatch.setattr(pair_verifier.settings, "LLM_API_KEY", "freellmapi-test")
    monkeypatch.setattr(pair_verifier.settings, "GREY_ZONE_VERIFIER", "hybrid")
    monkeypatch.setattr(pair_verifier.settings, "GREY_ZONE_LLM_ENABLED", True)

    from_litellm_modes: list[Any] = []
    calls: list[dict[str, Any]] = []

    async def _fake_create_with_completion(**kwargs: Any) -> tuple[Any, Any]:
        calls.append(dict(kwargs))
        return pair_verifier._LlmPairDecisionOutput(decision="same_event"), _dummy_usage_resp()

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(
            completions=SimpleNamespace(create_with_completion=_fake_create_with_completion)
        )
    )
    monkeypatch.setattr(
        pair_verifier.instructor,
        "from_litellm",
        lambda _fn, **kw: from_litellm_modes.append(kw.get("mode")) or fake_client,
    )
    monkeypatch.setattr(pair_verifier.litellm, "completion_cost", lambda **_kw: 0.0)

    t = datetime(2026, 12, 12, 10, 0, tzinfo=UTC)
    ctx = pair_verifier.PairContext(
        title_a="Flood relief distributed in Dhaka",
        body_a="Relief teams arrived in Dhaka neighborhoods.",
        lang_a="en",
        pub_a=t,
        district_a="BD3026",
        title_b="Emergency shelter opened in Dhaka",
        body_b="Volunteers assisted families in Dhaka.",
        lang_b="en",
        pub_b=t,
        district_b="BD3026",
        cos_title=0.72,
        cos_body=0.75,
        sem_score=0.76,
    )
    decision = await pair_verifier.HybridLlmPairVerifier().verify(None, ctx)
    assert decision == "same_event"
    assert from_litellm_modes == [instructor.Mode.JSON]
    assert calls[0]["model"] == "openai/auto:fast"
    assert calls[0]["api_base"] == "http://127.0.0.1:3010/v1"


async def test_alert_single_proxy_passes_api_base_and_parses_fenced_json(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(alert_normalizer.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(alert_normalizer.settings, "LLM_API_BASE", "http://127.0.0.1:3010/v1")
    monkeypatch.setattr(alert_normalizer.settings, "CLOUD_LLM_MODEL", "auto:bangla")
    monkeypatch.setattr(alert_normalizer.settings, "LLM_ALERT_MODEL", "")
    monkeypatch.setattr(alert_normalizer.settings, "LLM_API_KEY", "freellmapi-test")

    calls: list[dict[str, Any]] = []

    async def _fake_acompletion(**kwargs: Any) -> Any:
        calls.append(dict(kwargs))
        fenced = (
            '```json\n{"headline":"শিরোনাম","summary":"সারাংশ","instruction":null}\n```'
        )
        return _dummy_usage_resp(fenced)

    async def _noop(*_args: Any, **_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(litellm, "acompletion", _fake_acompletion)
    monkeypatch.setattr(litellm, "completion_cost", lambda **_kw: 0.0)
    monkeypatch.setattr(alert_normalizer, "record_llm_usage", _noop)
    monkeypatch.setattr(alert_normalizer, "persist_model_usage_safe", _noop)

    payload = {
        "headline_en": "Heavy rain alert",
        "headline_bn": "Heavy rain alert",
        "summary_en": "Expect heavy rain.",
        "summary_bn": "Expect heavy rain.",
        "instruction_en": None,
        "instruction_bn": None,
    }
    out = await alert_normalizer.maybe_translate_alert_payload(
        object(),  # type: ignore[arg-type]
        payload,
        source_language="en",
    )
    assert calls[0]["model"] == "openai/auto:bangla"
    assert calls[0]["api_base"] == "http://127.0.0.1:3010/v1"
    assert out["headline_bn"] == "শিরোনাম"
    assert out["summary_bn"] == "সারাংশ"


async def test_alert_batch_proxy_uses_alert_override_and_json_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(alert_normalizer.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(alert_normalizer.settings, "LLM_API_BASE", "http://127.0.0.1:3010/v1")
    monkeypatch.setattr(alert_normalizer.settings, "CLOUD_LLM_MODEL", "auto:fast")
    monkeypatch.setattr(alert_normalizer.settings, "LLM_ALERT_MODEL", "auto:bangla")
    monkeypatch.setattr(alert_normalizer.settings, "LLM_INSTRUCTOR_MODE", "auto")
    monkeypatch.setattr(alert_normalizer.settings, "LLM_API_KEY", "freellmapi-test")

    from_litellm_modes: list[Any] = []
    calls: list[dict[str, Any]] = []

    async def _fake_create_with_completion(**kwargs: Any) -> tuple[Any, Any]:
        calls.append(dict(kwargs))
        parsed = alert_normalizer._TranslatedAlertBatch(
            items=[
                alert_normalizer._TranslatedAlertItem(
                    id="0",
                    headline="শিরোনাম ১",
                    summary="সারাংশ ১",
                    instruction=None,
                )
            ]
        )
        return parsed, _dummy_usage_resp()

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(
            completions=SimpleNamespace(create_with_completion=_fake_create_with_completion)
        )
    )
    monkeypatch.setattr(
        instructor,
        "from_litellm",
        lambda _fn, **kw: from_litellm_modes.append(kw.get("mode")) or fake_client,
    )
    monkeypatch.setattr(litellm, "completion_cost", lambda **_kw: 0.0)

    async def _noop(*_args: Any, **_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(alert_normalizer, "record_llm_usage", _noop)
    monkeypatch.setattr(alert_normalizer, "persist_model_usage_safe", _noop)

    payloads = [
        {
            "headline_en": "Storm warning",
            "headline_bn": "Storm warning",
            "summary_en": "Stay indoors.",
            "summary_bn": "Stay indoors.",
            "instruction_en": None,
            "instruction_bn": None,
        }
    ]
    out = await alert_normalizer.maybe_translate_alert_batch(
        object(),  # type: ignore[arg-type]
        payloads,
        source_language="en",
    )
    assert from_litellm_modes == [instructor.Mode.JSON]
    assert calls[0]["model"] == "openai/auto:bangla"
    assert calls[0]["api_base"] == "http://127.0.0.1:3010/v1"
    assert out[0]["headline_bn"] == "শিরোনাম ১"


def test_worker_cli_accepts_proxy_llm_profile() -> None:
    parsed = worker._parse_args(["--once", "--llm-profile", "proxy"])
    assert parsed.llm_profile == "proxy"


def test_summary_collector_and_renderer_support_proxy_profile() -> None:
    collector = SummaryCollector(
        mode="once",
        daily_budget_usd=2.0,
        log_file=None,
        llm_profile="proxy",
    )
    summary = collector.build_summary()
    assert summary.llm_profile == "proxy"
    assert summary.llm_quota_summary == ""

    rec_console = Console(record=True, width=120)
    render_final_summary(summary, console=rec_console)
    rendered = rec_console.export_text()
    assert "profile=proxy" in rendered
    assert "Quota" not in rendered


def test_build_llm_request_kwargs_disables_litellm_num_retries() -> None:
    """build_llm_request_kwargs disables both Instructor max_retries and LiteLLM num_retries."""
    model = "openai/auto:bangla-high-tpm"
    spec = llm_profiles.get_model_spec(
        model,
        llm_profiles.get_llm_profile("proxy", model),
    )
    kw = llm_utils.build_llm_request_kwargs(
        model,
        spec=spec,
        api_key="freellmapi-test",
        messages=[{"role": "user", "content": "hi"}],
        default_timeout=15.0,
        api_base="http://127.0.0.1:3010/v1",
    )
    assert kw["max_retries"] == 0
    assert kw["num_retries"] == 0
