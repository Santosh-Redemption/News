"""Unit tests for LLM key profiles, model registry, error classification, and quota pacing."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import litellm
import pytest
from pydantic import ValidationError

from app.config import Settings
from app.db.models import LlmModelDailyUsage
from app.pipeline import llm_profiles, llm_utils, pair_verifier, summarizer
from app.worker_telemetry import LlmCallEvent, subscribe, unsubscribe


@pytest.fixture(autouse=True)
def _reset_llm_utils_state() -> None:
    llm_utils.reset_model_cooldowns()
    if hasattr(pair_verifier, "reset_pair_verifier_tick_counters"):
        pair_verifier.reset_pair_verifier_tick_counters()


def test_llm_profiles_has_zero_ml_imports() -> None:
    forbidden = {"torch", "transformers", "sentence_transformers", "onnxruntime", "gliner"}
    source = open(llm_profiles.__file__, encoding="utf-8").read()
    for mod in forbidden:
        assert mod not in source


def test_settings_llm_profile_default_normalization_and_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("LLM_PROFILE", raising=False)
    assert Settings(_env_file=()).LLM_PROFILE == "paid"
    assert Settings(_env_file=(), LLM_PROFILE=" FREE ").LLM_PROFILE == "free"
    assert Settings(_env_file=(), LLM_PROFILE="Paid").LLM_PROFILE == "paid"
    with pytest.raises(ValidationError):
        Settings(_env_file=(), LLM_PROFILE="tier1")
    with pytest.raises(ValidationError):
        Settings(_env_file=(), LLM_PROFILE="   ")


def test_free_profile_registry_lanes_and_specs() -> None:
    prof = llm_profiles.get_llm_profile("free", primary_model="gemini/gemini-3.5-flash-lite")
    assert prof.name == "free"
    assert prof.enforce_usd_budget is False
    assert prof.coalesce_summaries_per_tick is True
    assert prof.summary_rpd_reserve_floor == 100
    assert prof.pair_verifier_gemma_cap_per_tick == 4
    assert prof.alert_backfill_cap_per_source == 10
    assert len(prof.models) == 8

    assert prof.lanes["summarizer"][:4] == [
        "gemini/gemini-3.5-flash-lite",
        "gemini/gemini-3.1-flash-lite",
        "gemini/gemma-4-31b-it",
        "gemini/gemma-4-26b-a4b-it",
    ]
    assert set(prof.lanes["summarizer"][4:]) == {
        "gemini/gemini-3.8-flash",
        "gemini/gemini-3.6-flash",
        "gemini/gemini-3-flash-preview",
        "gemini/gemini-4-hydrogen",
    }
    assert prof.lanes["alert_batch"] == [
        "gemini/gemma-4-31b-it",
        "gemini/gemma-4-26b-a4b-it",
        "gemini/gemini-3.5-flash-lite",
        "gemini/gemini-3.1-flash-lite",
    ]
    assert prof.lanes["alert_single"] == prof.lanes["alert_batch"]
    assert prof.lanes["pair_verifier"] == [
        "gemini/gemini-3.5-flash-lite",
        "gemini/gemini-3.1-flash-lite",
        "gemini/gemma-4-31b-it",
        "gemini/gemma-4-26b-a4b-it",
    ]

    gemma = prof.models["gemini/gemma-4-31b-it"]
    assert (gemma.rpm, gemma.tpm, gemma.rpd) == (30, 16_000, 14_400)
    assert gemma.timeout_s >= 35.0
    assert gemma.omit_temperature is False
    assert gemma.omit_thinking_params is True
    assert gemma.omit_max_tokens is True
    assert (gemma.alert_max_batch_items, gemma.alert_max_batch_chars) == (5, 3800)

    gemma26 = prof.models["gemini/gemma-4-26b-a4b-it"]
    assert (gemma26.rpm, gemma26.tpm, gemma26.rpd) == (30, 16_000, 14_400)
    assert gemma26.timeout_s >= 35.0
    assert gemma26.omit_thinking_params is True
    assert gemma26.omit_max_tokens is True

    flash = prof.models["gemini/gemini-3.5-flash-lite"]
    assert (flash.rpm, flash.tpm, flash.rpd) == (15, 250_000, 500)
    assert flash.timeout_s == 15.0
    assert flash.omit_temperature is True
    assert flash.omit_thinking_params is False
    assert flash.omit_max_tokens is False
    assert (flash.alert_max_batch_items, flash.alert_max_batch_chars) == (18, 18000)

    hydrogen = prof.models["gemini/gemini-4-hydrogen"]
    assert (hydrogen.rpm, hydrogen.tpm, hydrogen.rpd) == (5, 250_000, 20)
    assert hydrogen.omit_temperature is True
    assert "gemini/gemini-2.5-flash-lite" not in prof.models


def test_free_profile_honors_custom_free_primary_model_and_rejects_invalid_profile() -> None:
    prof = llm_profiles.get_llm_profile("free", primary_model="gemini/gemini-3.1-flash-lite")
    assert prof.lanes["summarizer"][0] == "gemini/gemini-3.1-flash-lite"
    assert prof.lanes["summarizer"][1] == "gemini/gemini-3.5-flash-lite"
    assert prof.lanes["pair_verifier"][:2] == [
        "gemini/gemini-3.1-flash-lite",
        "gemini/gemini-3.5-flash-lite",
    ]
    assert prof.lanes["alert_batch"][2:4] == [
        "gemini/gemini-3.1-flash-lite",
        "gemini/gemini-3.5-flash-lite",
    ]

    assert llm_profiles.get_llm_profile(" FREE ").name == "free"
    with pytest.raises(ValueError, match="LLM_PROFILE"):
        llm_profiles.get_llm_profile("tier1")


def test_paid_profile_preserves_primary_model_and_usd_budget() -> None:
    prof = llm_profiles.get_llm_profile("paid", primary_model="gpt-4o-mini")
    assert prof.name == "paid"
    assert prof.enforce_usd_budget is True
    assert prof.coalesce_summaries_per_tick is False
    assert prof.alert_backfill_cap_per_source == 20
    assert prof.lanes["summarizer"] == ["gpt-4o-mini"]
    gpt_spec = llm_profiles.get_model_spec("gpt-4o-mini", prof)
    assert (gpt_spec.rpm, gpt_spec.tpm, gpt_spec.rpd) == (None, None, None)
    assert gpt_spec.omit_temperature is False
    assert (gpt_spec.alert_max_batch_items, gpt_spec.alert_max_batch_chars) == (6, 5000)

    prof_gem = llm_profiles.get_llm_profile("paid", primary_model="gemini/gemini-3.5-flash-lite")
    assert prof_gem.lanes["summarizer"] == [
        "gemini/gemini-3.5-flash-lite",
        "gemini/gemini-3.1-flash-lite",
    ]

    fp1 = llm_profiles.compute_key_fingerprint("secret-key-a")
    fp2 = llm_profiles.compute_key_fingerprint("secret-key-b")
    fp1_ws = llm_profiles.compute_key_fingerprint("  secret-key-a \n")
    assert len(fp1) == 12 and fp1 != fp2 and fp1 == fp1_ws
    assert llm_profiles.compute_key_fingerprint("") == "none"
    assert llm_profiles.compute_key_fingerprint("   ") == "none"


def test_classify_llm_error_daily_vs_rpm_vs_503_vs_400() -> None:
    daily_json_exc = RuntimeError(
        '429 RESOURCE_EXHAUSTED: {"quotaMetric": '
        '"generativelanguage.googleapis.com/generate_content_free_tier_requests", '
        '"quotaId": "GenerateRequestsPerDayPerProjectPerModel-FreeTier", '
        '"retryDelay": "66894s"}'
    )
    c_daily_json = llm_utils.classify_llm_error(daily_json_exc)
    assert c_daily_json.kind == "daily_quota"
    assert c_daily_json.retry_after_s == pytest.approx(66894.0)

    daily_prose_exc = RuntimeError(
        "You exceeded your current quota. Please retry in 18h34m54.959s."
    )
    c_daily_prose = llm_utils.classify_llm_error(daily_prose_exc)
    assert c_daily_prose.kind == "daily_quota"
    assert c_daily_prose.retry_after_s == pytest.approx(66894.959, abs=0.01)

    rpm_exc = RuntimeError(
        "429 RESOURCE_EXHAUSTED: Rate limit reached. Please retry in 12.4s."
    )
    c_rpm = llm_utils.classify_llm_error(rpm_exc)
    assert c_rpm.kind == "rate_limit"
    assert c_rpm.retry_after_s == pytest.approx(12.4)

    rpm_no_delay_exc = litellm.RateLimitError(
        message="429 RESOURCE_EXHAUSTED: Too many requests",
        llm_provider="gemini",
        model="gemini/gemini-3.5-flash-lite",
    )
    c_rpm_no_delay = llm_utils.classify_llm_error(rpm_no_delay_exc)
    assert c_rpm_no_delay.kind == "rate_limit"
    assert c_rpm_no_delay.retry_after_s is None

    malformed_exc = RuntimeError('429 RESOURCE_EXHAUSTED "retryDelay": "not-a-duration"')
    c_malformed = llm_utils.classify_llm_error(malformed_exc)
    assert c_malformed.kind == "rate_limit"
    assert c_malformed.retry_after_s is None

    high_demand_exc = litellm.ServiceUnavailableError(
        message="503 UNAVAILABLE: This model is currently experiencing high demand",
        llm_provider="gemini",
        model="gemini/gemma-4-31b-it",
    )
    assert llm_utils.classify_llm_error(high_demand_exc).kind == "transient"
    assert llm_utils.classify_llm_error(TimeoutError("request timed out")).kind == "transient"

    bad_req_exc = litellm.BadRequestError(
        message="400 INVALID_ARGUMENT: Thinking budget is not supported for this model.",
        llm_provider="gemini",
        model="gemini/gemma-4-31b-it",
    )
    assert llm_utils.classify_llm_error(bad_req_exc).kind == "bad_request"

    assert llm_utils.classify_llm_error(ValueError("unexpected parse error")).kind == "other"


def test_pacific_time_helpers() -> None:
    # PST (UTC-8): 2026-12-10 07:59:59Z is still 2026-12-09 23:59:59 PT
    pst_before = datetime(2026, 12, 10, 7, 59, 59, tzinfo=UTC)
    assert llm_utils.current_pacific_date(pst_before) == date(2026, 12, 9)
    assert llm_utils.next_pacific_midnight_utc(pst_before) == datetime(
        2026, 12, 10, 8, 0, 0, tzinfo=UTC
    )

    pst_after = datetime(2026, 12, 10, 8, 0, 0, tzinfo=UTC)
    assert llm_utils.current_pacific_date(pst_after) == date(2026, 12, 10)
    assert llm_utils.next_pacific_midnight_utc(pst_after) == datetime(
        2026, 12, 11, 8, 0, 0, tzinfo=UTC
    )

    # PDT (UTC-7): 2026-07-10 06:30:00Z is 2026-07-09 23:30:00 PT
    pdt_before = datetime(2026, 7, 10, 6, 30, 0, tzinfo=UTC)
    assert llm_utils.current_pacific_date(pdt_before) == date(2026, 7, 9)
    assert llm_utils.next_pacific_midnight_utc(pdt_before) == datetime(
        2026, 7, 10, 7, 0, 0, tzinfo=UTC
    )


def test_record_model_error_parks_daily_quota_immediately_until_pt_midnight(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now_mono = [5000.0]
    monkeypatch.setattr(llm_utils.time, "monotonic", lambda: now_mono[0])

    events: list[Any] = []
    subscribe(events.append)
    try:
        # 1. Single daily_quota 429 immediately parks model without 3-failure threshold
        model_daily = "gemini/gemini-3.5-flash-lite"
        classified = llm_utils.record_model_error(
            model_daily,
            RuntimeError(
                '429 RESOURCE_EXHAUSTED "GenerateRequestsPerDay" "retryDelay": "66894s"'
            ),
        )
        assert classified.kind == "daily_quota"
        assert llm_utils.is_model_daily_exhausted(model_daily) is True
        assert llm_utils.is_model_in_cooldown(model_daily) is True
        assert model_daily in llm_utils.get_cooldown_snapshot()

        # 2. Single rate_limit 429 sets clamped short cooldown (15-60s, default 30s)
        model_rpm = "gemini/gemini-3.1-flash-lite"
        c_rpm = llm_utils.record_model_error(
            model_rpm,
            RuntimeError("429 RESOURCE_EXHAUSTED Please retry in 5s."),
        )
        assert c_rpm.kind == "rate_limit"
        assert llm_utils.is_model_in_cooldown(model_rpm) is True
        assert llm_utils.is_model_daily_exhausted(model_rpm) is False
        rem = llm_utils.get_cooldown_snapshot()[model_rpm]
        assert 15.0 <= rem <= 60.0

        # 3. Single 503 on Gemma 4 immediately sets 45s cooldown
        gemma = "gemini/gemma-4-31b-it"
        c_gemma = llm_utils.record_model_error(
            gemma,
            RuntimeError("503 UNAVAILABLE high demand"),
        )
        assert c_gemma.kind == "transient"
        assert llm_utils.is_model_in_cooldown(gemma) is True
        assert llm_utils.get_cooldown_snapshot()[gemma] == pytest.approx(45.0, abs=1.0)

        # 4. Single 503 on Gemini Flash-Lite waits for 2 consecutive failures
        flash38 = "gemini/gemini-3.8-flash"
        llm_utils.record_model_error(flash38, RuntimeError("503 UNAVAILABLE high demand"))
        assert llm_utils.is_model_in_cooldown(flash38) is False
        llm_utils.record_model_error(flash38, RuntimeError("503 UNAVAILABLE high demand"))
        assert llm_utils.is_model_in_cooldown(flash38) is True
        assert llm_utils.get_cooldown_snapshot()[flash38] == pytest.approx(45.0, abs=1.0)

        # 5. Single 404 NotFoundError immediately parks unavailable model until PT midnight
        deprecated = "gemini/gemini-2.5-flash-lite"
        c_nf = llm_utils.record_model_error(
            deprecated,
            RuntimeError(
                'litellm.NotFoundError: {"error": {"code": 404, '
                '"message": "This model models/gemini-2.5-flash-lite is no longer available", '
                '"status": "NOT_FOUND"}}'
            ),
        )
        assert c_nf.kind == "not_found"
        assert llm_utils.is_model_daily_exhausted(deprecated) is True
        assert llm_utils.is_model_in_cooldown(deprecated) is True

        assert any(
            isinstance(ev, LlmCallEvent) and ev.status == "cooldown" and ev.model == model_daily
            for ev in events
        )
    finally:
        unsubscribe(events.append)


def test_select_candidates_interleaves_ready_models_and_enforces_reserve_floor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now_mono = [10_000.0]
    monkeypatch.setattr(llm_utils.time, "monotonic", lambda: now_mono[0])

    prof = llm_profiles.get_llm_profile("free", primary_model="gemini/gemini-3.5-flash-lite")

    # Fill 3.5-flash-lite's 60s RPM window to effective cap (14 of 15)
    for _ in range(14):
        llm_utils.record_model_success("gemini/gemini-3.5-flash-lite", prompt_tokens=100)

    cands = llm_utils.select_candidates_for_task("summarizer", profile=prof, estimated_tokens=200)
    assert cands[0] == "gemini/gemini-3.1-flash-lite"
    assert cands.index("gemini/gemini-3.1-flash-lite") < cands.index("gemini/gemini-3.5-flash-lite")

    # Reset and push 3.5-flash-lite to 400 RPD used (100 remaining <= reserve_floor=100)
    llm_utils.reset_model_cooldowns()
    now_mono[0] += 120.0
    for _ in range(400):
        # Spread timestamps outside 60s window so RPM is not full
        now_mono[0] += 5.0
        llm_utils.record_model_success("gemini/gemini-3.5-flash-lite")
    now_mono[0] += 120.0

    assert llm_utils.get_model_rpd_used("gemini/gemini-3.5-flash-lite") == 400
    assert "gemini/gemini-3.5-flash-lite" in llm_utils.select_candidates_for_task(
        "summarizer", profile=prof
    )
    assert "gemini/gemini-3.5-flash-lite" not in llm_utils.select_candidates_for_task(
        "alert_batch", profile=prof
    )
    assert "gemini/gemini-3.5-flash-lite" not in llm_utils.select_candidates_for_task(
        "alert_single", profile=prof
    )
    assert "gemini/gemini-3.5-flash-lite" not in llm_utils.select_candidates_for_task(
        "pair_verifier", profile=prof
    )
    # 3.1-flash-lite still has full RPD so remains eligible for alert_batch
    assert "gemini/gemini-3.1-flash-lite" in llm_utils.select_candidates_for_task(
        "alert_batch", profile=prof
    )

    # pair_verifier drops Gemma 4 once pair_verifier_gemma_used >= 4
    pv_under = llm_utils.select_candidates_for_task(
        "pair_verifier", profile=prof, pair_verifier_gemma_used=3
    )
    assert "gemini/gemma-4-31b-it" in pv_under
    pv_at_cap = llm_utils.select_candidates_for_task(
        "pair_verifier", profile=prof, pair_verifier_gemma_used=4
    )
    assert "gemini/gemma-4-31b-it" not in pv_at_cap
    assert "gemini/gemma-4-26b-a4b-it" not in pv_at_cap


async def test_acquire_model_slot_respects_tpm_and_spills_when_wait_exceeds_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now_mono = [20_000.0]
    monkeypatch.setattr(llm_utils.time, "monotonic", lambda: now_mono[0])

    slept: list[float] = []

    async def _fake_sleep(sec: float) -> None:
        slept.append(sec)
        now_mono[0] += sec

    monkeypatch.setattr(llm_utils.asyncio, "sleep", _fake_sleep)

    prof = llm_profiles.get_llm_profile("free")
    gemma_spec = llm_profiles.get_model_spec("gemini/gemma-4-31b-it", prof)

    # Acquire two 7,200-token slots (= 14,400 effective TPM cap on 16,000 TPM)
    assert await llm_utils.acquire_model_slot(
        "gemini/gemma-4-31b-it", spec=gemma_spec, estimated_tokens=7_200, max_wait_s=5.0
    )
    llm_utils.record_model_success(
        "gemini/gemma-4-31b-it", prompt_tokens=5_000, completion_tokens=2_200
    )
    assert await llm_utils.acquire_model_slot(
        "gemini/gemma-4-31b-it", spec=gemma_spec, estimated_tokens=7_200, max_wait_s=5.0
    )
    llm_utils.record_model_success(
        "gemini/gemma-4-31b-it", prompt_tokens=5_000, completion_tokens=2_200
    )

    # Third call right away needs ~60s wait > max_wait_s=5.0 -> returns None immediately
    acquired = await llm_utils.acquire_model_slot(
        "gemini/gemma-4-31b-it", spec=gemma_spec, estimated_tokens=1_000, max_wait_s=5.0
    )
    assert acquired is None
    assert slept == []

    # Advance 58s so wait is 2s <= 5.0 -> sleeps ~2s and succeeds
    now_mono[0] += 58.0
    acquired_after = await llm_utils.acquire_model_slot(
        "gemini/gemma-4-31b-it", spec=gemma_spec, estimated_tokens=1_000, max_wait_s=5.0
    )
    assert isinstance(acquired_after, str) and len(acquired_after) > 0
    assert len(slept) == 1 and slept[0] == pytest.approx(2.0, abs=0.05)


def test_build_llm_request_kwargs_gemma4_and_gemini3_safety() -> None:
    prof = llm_profiles.get_llm_profile("free")
    msgs = [{"role": "user", "content": "Summarize Dhaka rain alert"}]

    gemma_spec = llm_profiles.get_model_spec("gemini/gemma-4-31b-it", prof)
    gemma_kw = llm_utils.build_llm_request_kwargs(
        "gemini/gemma-4-31b-it",
        spec=gemma_spec,
        api_key="test-key",
        messages=msgs,
        default_timeout=8,
        temperature=0.1,
        max_tokens=40,
        extra={
            "reasoning_effort": "low",
            "thinking": {"type": "disabled"},
            "response_format": {"type": "json_object"},
        },
    )
    assert gemma_kw["timeout"] >= 35.0
    assert gemma_kw["max_retries"] == 0
    assert gemma_kw["temperature"] == 0.1
    assert "max_tokens" not in gemma_kw
    assert "reasoning_effort" not in gemma_kw
    assert "thinking" not in gemma_kw
    assert gemma_kw["response_format"] == {"type": "json_object"}

    for gem_model in ("gemini/gemini-3.5-flash-lite", "gemini/gemini-4-hydrogen"):
        spec = llm_profiles.get_model_spec(gem_model, prof)
        kw = llm_utils.build_llm_request_kwargs(
            gem_model,
            spec=spec,
            api_key="test-key",
            messages=msgs,
            default_timeout=8,
            temperature=0.1,
            max_tokens=40,
            extra={"temperature": 0.2},
        )
        assert "temperature" not in kw
        assert kw["max_tokens"] == 40
        assert llm_utils.should_omit_temperature(gem_model) is True

    flash25_spec = llm_profiles.get_model_spec("gemini/gemini-2.5-flash-lite", prof)
    flash25_kw = llm_utils.build_llm_request_kwargs(
        "gemini/gemini-2.5-flash-lite",
        spec=flash25_spec,
        api_key="test-key",
        messages=msgs,
        default_timeout=12,
        temperature=0.1,
        max_tokens=40,
    )
    assert flash25_kw["temperature"] == 0.1
    assert flash25_kw["max_tokens"] == 40
    assert flash25_kw["timeout"] == 12

    flash35_spec = llm_profiles.get_model_spec("gemini/gemini-3.5-flash-lite", prof)
    flash35_pv_kw = llm_utils.build_llm_request_kwargs(
        "gemini/gemini-3.5-flash-lite",
        spec=flash35_spec,
        api_key="test-key",
        messages=msgs,
        default_timeout=12,
        temperature=0.0,
        max_tokens=40,
    )
    assert flash35_pv_kw["timeout"] == 15.0


def test_quota_snapshot_token_estimation_and_reset() -> None:
    prof = llm_profiles.get_llm_profile("free")
    assert llm_utils.estimate_messages_tokens([]) == 0
    assert llm_utils.estimate_messages_tokens([{"role": "user", "content": "Hello world"}]) > 0

    llm_utils.record_model_success(
        "gemini/gemini-3.5-flash-lite", prompt_tokens=300, completion_tokens=100
    )
    until = datetime.now(UTC) + timedelta(hours=5)
    llm_utils.mark_model_daily_exhausted_local("gemini/gemini-3.1-flash-lite", until_utc=until)

    snap = llm_utils.get_quota_snapshot(prof)
    assert snap["gemini/gemini-3.5-flash-lite"]["rpd_used"] == 1
    assert snap["gemini/gemini-3.5-flash-lite"]["rpd_limit"] == 500
    assert snap["gemini/gemini-3.5-flash-lite"]["rpm_used"] == 1
    assert snap["gemini/gemini-3.5-flash-lite"]["tpm_used"] == 400
    assert snap["gemini/gemini-3.1-flash-lite"]["daily_exhausted"] is True
    assert snap["gemini/gemini-3.1-flash-lite"]["in_cooldown"] is True

    llm_utils.reset_model_cooldowns()
    assert llm_utils.get_model_rpd_used("gemini/gemini-3.5-flash-lite") == 0
    assert llm_utils.is_model_daily_exhausted("gemini/gemini-3.1-flash-lite") is False


# ---------------------------------------------------------------------------
# Task 3 DB Bridge Tests
# ---------------------------------------------------------------------------


def test_llm_model_daily_usage_model_and_pk_scoping() -> None:
    assert LlmModelDailyUsage.__tablename__ == "llm_model_daily_usage"
    pk_cols = tuple(col.name for col in LlmModelDailyUsage.__table__.primary_key.columns)
    assert pk_cols == ("usage_date_pt", "profile", "key_fingerprint", "model")


async def test_hydrate_quota_state_isolates_free_vs_paid_and_key_swaps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    future_midnight = datetime.now(UTC) + timedelta(hours=10)
    fp_free_1 = llm_profiles.compute_key_fingerprint("key-free-1")
    today_pt = llm_utils.current_pacific_date()

    store: dict[tuple[date, str, str], dict[str, tuple[int, datetime | None]]] = {
        (today_pt, "free", fp_free_1): {
            "gemini/gemini-3.5-flash-lite": (500, future_midnight),
            "gemini/gemma-4-31b-it": (12, None),
        }
    }

    async def _fake_load(
        _session: Any,
        *,
        usage_date_pt: date,
        profile: str,
        key_fingerprint: str,
    ) -> dict[str, tuple[int, datetime | None]]:
        return dict(store.get((usage_date_pt, profile, key_fingerprint), {}))

    monkeypatch.setattr(llm_utils, "load_model_daily_usage", _fake_load)

    fake_session = object()
    await llm_utils.hydrate_model_quota_state(
        fake_session, profile_name="free", api_key="key-free-1"
    )
    assert llm_utils.get_model_rpd_used("gemini/gemini-3.5-flash-lite") == 500
    assert llm_utils.is_model_daily_exhausted("gemini/gemini-3.5-flash-lite") is True
    assert llm_utils.get_model_rpd_used("gemini/gemma-4-31b-it") == 12

    # Switching profile to "paid" must clear stale free exhaustion & counts
    await llm_utils.hydrate_model_quota_state(
        fake_session, profile_name="paid", api_key="key-free-1"
    )
    assert llm_utils.get_model_rpd_used("gemini/gemini-3.5-flash-lite") == 0
    assert llm_utils.is_model_daily_exhausted("gemini/gemini-3.5-flash-lite") is False

    # Hydrate free key-1 again, then swap to a different free API key
    await llm_utils.hydrate_model_quota_state(
        fake_session, profile_name="free", api_key="key-free-1"
    )
    assert llm_utils.is_model_daily_exhausted("gemini/gemini-3.5-flash-lite") is True

    await llm_utils.hydrate_model_quota_state(
        fake_session, profile_name="free", api_key="key-free-2"
    )
    assert llm_utils.get_model_rpd_used("gemini/gemini-3.5-flash-lite") == 0
    assert llm_utils.is_model_daily_exhausted("gemini/gemini-3.5-flash-lite") is False


async def test_db_quota_bridge_gracefully_handles_missing_session_or_table_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    until = datetime.now(UTC) + timedelta(hours=6)

    # session=None never raises
    await llm_utils.hydrate_model_quota_state(None, profile_name="free", api_key="k1")
    await llm_utils.persist_model_usage_safe(
        None,
        profile_name="free",
        api_key="k1",
        model="gemini/gemini-3.5-flash-lite",
        prompt_tokens=10,
        completion_tokens=5,
    )
    await llm_utils.persist_model_exhausted_safe(
        None,
        profile_name="free",
        api_key="k1",
        model="gemini/gemini-3.5-flash-lite",
        exhausted_until=until,
    )

    # Missing table / SQL error inside savepoint never raises and rolls back cleanly
    savepoint_entered = 0

    class _BrokenSession:
        @asynccontextmanager
        async def begin_nested(self):
            nonlocal savepoint_entered
            savepoint_entered += 1
            yield

        async def execute(self, *_args: Any, **_kwargs: Any) -> Any:
            raise RuntimeError('relation "llm_model_daily_usage" does not exist')

    broken = _BrokenSession()
    await llm_utils.hydrate_model_quota_state(broken, profile_name="free", api_key="k2")
    await llm_utils.persist_model_usage_safe(
        broken,
        profile_name="free",
        api_key="k2",
        model="gemini/gemini-3.5-flash-lite",
        prompt_tokens=10,
        completion_tokens=5,
    )
    await llm_utils.persist_model_exhausted_safe(
        broken,
        profile_name="free",
        api_key="k2",
        model="gemini/gemini-3.5-flash-lite",
        exhausted_until=until,
    )
    assert savepoint_entered == 3


async def test_db_quota_bridge_warns_when_error_invalidates_session(
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging

    until = datetime.now(UTC) + timedelta(hours=6)

    class _DeadConnSession:
        def __init__(self) -> None:
            self.is_active = True

        @asynccontextmanager
        async def begin_nested(self):
            self.is_active = False
            raise RuntimeError("connection was closed")
            yield  # pragma: no cover

    class _HealthyErrSession:
        def __init__(self) -> None:
            self.is_active = True

        @asynccontextmanager
        async def begin_nested(self):
            yield

        async def execute(self, *_args: Any, **_kwargs: Any) -> Any:
            raise RuntimeError("relation missing")

    dead = _DeadConnSession()
    with caplog.at_level(logging.DEBUG, logger="app.pipeline.llm_utils"):
        await llm_utils.hydrate_model_quota_state(dead, profile_name="free", api_key="k-dead")
        await llm_utils.persist_model_usage_safe(
            dead,
            profile_name="free",
            api_key="k-dead",
            model="gemini/gemini-3.5-flash-lite",
            prompt_tokens=10,
            completion_tokens=5,
        )
        await llm_utils.persist_model_exhausted_safe(
            dead,
            profile_name="free",
            api_key="k-dead",
            model="gemini/gemini-3.5-flash-lite",
            exhausted_until=until,
        )

    dead_warnings = [
        r
        for r in caplog.records
        if r.levelname == "WARNING" and "connection was closed" in r.message
    ]
    assert len(dead_warnings) == 3

    caplog.clear()
    healthy = _HealthyErrSession()
    with caplog.at_level(logging.DEBUG, logger="app.pipeline.llm_utils"):
        await llm_utils.hydrate_model_quota_state(healthy, profile_name="free", api_key="k-ok")
        await llm_utils.persist_model_usage_safe(
            healthy,
            profile_name="free",
            api_key="k-ok",
            model="gemini/gemini-3.5-flash-lite",
            prompt_tokens=10,
            completion_tokens=5,
        )
        await llm_utils.persist_model_exhausted_safe(
            healthy,
            profile_name="free",
            api_key="k-ok",
            model="gemini/gemini-3.5-flash-lite",
            exhausted_until=until,
        )

    assert [r for r in caplog.records if r.levelname == "WARNING"] == []
    assert len([r for r in caplog.records if r.levelname == "DEBUG"]) == 3


# ---------------------------------------------------------------------------
# Task 4 Summarizer & Pair Verifier Tests
# ---------------------------------------------------------------------------


def _make_two_outlet_articles() -> list[tuple[Any, Any]]:
    now = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)
    outlet_a = SimpleNamespace(
        id="outlet-a", name_en="Prothom Alo", name_bn="প্রথম আলো", scope="national"
    )
    outlet_b = SimpleNamespace(
        id="outlet-b", name_en="The Daily Star", name_bn="ডেইলি স্টার", scope="national"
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


def _dummy_usage_resp() -> SimpleNamespace:
    return SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content="{}"))],
        usage=SimpleNamespace(prompt_tokens=120, completion_tokens=60),
    )


async def test_summarizer_free_profile_parks_daily_429_and_spills_to_gemma4_with_safe_params(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(summarizer.settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(summarizer.settings, "LLM_API_KEY", "free-test-key")
    monkeypatch.setattr(summarizer.settings, "CLOUD_LLM_MODEL", "gemini/gemini-3.5-flash-lite")
    monkeypatch.setattr(summarizer.settings, "DAILY_LLM_BUDGET_USD", 0.01)

    async def _fake_high_spend(_session: Any) -> float:
        return 5.0

    usage_recorded: list[dict[str, Any]] = []
    exhausted_persisted: list[dict[str, Any]] = []
    model_usage_persisted: list[dict[str, Any]] = []

    async def _fake_record_llm(_session: Any, **kw: Any) -> None:
        usage_recorded.append(kw)

    async def _fake_persist_exhausted(_session: Any, **kw: Any) -> None:
        exhausted_persisted.append(kw)

    async def _fake_persist_usage(_session: Any, **kw: Any) -> None:
        model_usage_persisted.append(kw)

    monkeypatch.setattr(summarizer, "get_today_llm_spend_usd", _fake_high_spend)
    monkeypatch.setattr(summarizer, "record_llm_usage", _fake_record_llm)
    monkeypatch.setattr(summarizer, "persist_model_exhausted_safe", _fake_persist_exhausted)
    monkeypatch.setattr(summarizer, "persist_model_usage_safe", _fake_persist_usage)
    monkeypatch.setattr(summarizer.litellm, "completion_cost", lambda **_kw: 0.0)

    calls: list[dict[str, Any]] = []

    async def _fake_create_with_completion(**kwargs: Any) -> tuple[Any, Any]:
        calls.append(dict(kwargs))
        if kwargs["model"] == "gemini/gemini-3.5-flash-lite":
            raise RuntimeError(
                '429 RESOURCE_EXHAUSTED "GenerateRequestsPerDayPerProjectPerModel-FreeTier" '
                '"retryDelay": "66894s"'
            )
        if kwargs["model"] == "gemini/gemini-3.1-flash-lite":
            raise litellm.ServiceUnavailableError(
                message="503 UNAVAILABLE high demand",
                llm_provider="gemini",
                model=kwargs["model"],
            )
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
    monkeypatch.setattr(summarizer.instructor, "from_litellm", lambda _fn: fake_client)

    res = await summarizer._call_llm_summarizer(
        object(),  # type: ignore[arg-type]
        _make_two_outlet_articles(),
    )
    assert res is not None
    assert res.used_llm is True

    # Each failing model called ONLY once (no duplicate inner retry)
    assert [c["model"] for c in calls] == [
        "gemini/gemini-3.5-flash-lite",
        "gemini/gemini-3.1-flash-lite",
        "gemini/gemma-4-31b-it",
    ]
    assert llm_utils.is_model_daily_exhausted("gemini/gemini-3.5-flash-lite") is True
    assert len(exhausted_persisted) == 1
    assert exhausted_persisted[0]["model"] == "gemini/gemini-3.5-flash-lite"

    gemma_call = calls[2]
    assert gemma_call["timeout"] >= 35.0
    assert "reasoning_effort" not in gemma_call
    assert "thinking" not in gemma_call
    assert "max_tokens" not in gemma_call
    assert len(model_usage_persisted) == 1
    assert model_usage_persisted[0]["model"] == "gemini/gemma-4-31b-it"
    assert len(usage_recorded) == 1


async def test_apply_cluster_summary_require_llm_skips_mutation_on_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(summarizer.settings, "LLM_API_KEY", "")

    articles = _make_two_outlet_articles()

    async def _fake_list_articles(_session: Any, _cid: Any, **_kw: Any) -> Any:
        return articles

    async def _fake_list_revs(_session: Any, _cid: Any) -> list[Any]:
        return []

    outbox_calls: list[Any] = []

    async def _fake_outbox(*args: Any, **kwargs: Any) -> None:
        outbox_calls.append((args, kwargs))

    monkeypatch.setattr(summarizer, "list_cluster_articles", _fake_list_articles)
    monkeypatch.setattr(summarizer, "list_cluster_revisions", _fake_list_revs)
    monkeypatch.setattr(summarizer, "insert_outbox_event", _fake_outbox)

    added: list[Any] = []
    flushed = 0

    class _FakeSession:
        def add(self, obj: Any) -> None:
            added.append(obj)

        async def flush(self) -> None:
            nonlocal flushed
            flushed += 1

    cluster = SimpleNamespace(
        id=uuid4(),
        headline_en="Original headline",
        headline_bn="মূল শিরোনাম",
        summary_en="Original summary",
        summary_bn="মূল সারসংক্ষেপ",
        coverage_breakdown={},
        corroboration_index=0,
        fact_attributions=[],
        current_revision_no=0,
        event_time=datetime(2026, 12, 9, 12, 0, tzinfo=UTC),
        published_time=datetime(2026, 12, 9, 12, 0, tzinfo=UTC),
        location_precision="National",
        district_id=None,
        content_type="news",
    )

    updated = await summarizer.apply_cluster_summary_and_emit(
        _FakeSession(),  # type: ignore[arg-type]
        cluster,  # type: ignore[arg-type]
        trigger_article_ids=[articles[0][0].id],
        allow_llm=True,
        require_llm=True,
        force_revision=True,
    )
    assert updated is False
    assert added == []
    assert flushed == 0
    assert outbox_calls == []
    assert cluster.headline_en == "Original headline"

    # Also verify allow_llm=False skips _call_llm_summarizer completely
    def _boom(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("_call_llm_summarizer should not be called when allow_llm=False")

    monkeypatch.setattr(summarizer, "_call_llm_summarizer", _boom)
    synth = await summarizer.synthesize_cluster_summary(
        _FakeSession(),  # type: ignore[arg-type]
        articles,
        allow_llm=False,
    )
    assert synth.used_llm is False


async def test_pair_verifier_free_profile_respects_reserve_floor_and_gemma_tick_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now_mono = [30_000.0]
    monkeypatch.setattr(llm_utils.time, "monotonic", lambda: now_mono[0])

    monkeypatch.setattr(pair_verifier.settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(pair_verifier.settings, "LLM_API_KEY", "free-test-key")
    monkeypatch.setattr(pair_verifier.settings, "CLOUD_LLM_MODEL", "gemini/gemini-3.5-flash-lite")
    monkeypatch.setattr(pair_verifier.settings, "GREY_ZONE_VERIFIER", "hybrid")
    monkeypatch.setattr(pair_verifier.settings, "GREY_ZONE_LLM_ENABLED", True)
    monkeypatch.setattr(pair_verifier.settings, "DAILY_LLM_BUDGET_USD", 0.01)

    # Push both primary Flash-Lite models to <= 100 RPD remaining (400/500 used)
    for model in ("gemini/gemini-3.5-flash-lite", "gemini/gemini-3.1-flash-lite"):
        for _ in range(400):
            now_mono[0] += 5.0
            llm_utils.record_model_success(model)
    now_mono[0] += 120.0

    calls: list[dict[str, Any]] = []

    async def _fake_create_with_completion(**kwargs: Any) -> tuple[Any, Any]:
        calls.append(dict(kwargs))
        return pair_verifier._LlmPairDecisionOutput(decision="same_event"), _dummy_usage_resp()

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(
            completions=SimpleNamespace(create_with_completion=_fake_create_with_completion)
        )
    )
    monkeypatch.setattr(pair_verifier.instructor, "from_litellm", lambda _fn: fake_client)
    monkeypatch.setattr(pair_verifier.litellm, "completion_cost", lambda **_kw: 0.0)

    t = datetime(2026, 12, 9, 10, 0, tzinfo=UTC)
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

    verifier = pair_verifier.HybridLlmPairVerifier()
    for _ in range(4):
        now_mono[0] += 5.0
        decision = await verifier.verify(None, ctx)
        assert decision == "same_event"

    assert len(calls) == 4
    assert all(c["model"].startswith("gemini/gemma-4-") for c in calls)
    assert all("max_tokens" not in c for c in calls)
    assert all("reasoning_effort" not in c and "thinking" not in c for c in calls)
    assert all(c["timeout"] >= 35.0 for c in calls)

    # 5th call in same tick hits Gemma cap=4 and falls back to deterministic rules (zero LLM calls)
    decision_5 = await verifier.verify(None, ctx)
    assert len(calls) == 4
    assert decision_5 in ("same_event", "followup", "different")

    # Resetting tick counters allows Gemma 4 calls again
    pair_verifier.reset_pair_verifier_tick_counters()
    decision_6 = await verifier.verify(None, ctx)
    assert decision_6 == "same_event"
    assert len(calls) == 5


# ---------------------------------------------------------------------------
# Plan 02 Task 3: Typed Classifier, asyncio.Lock Pacing & Dynamic Tokens
# ---------------------------------------------------------------------------


def test_classify_llm_error_ignores_429_and_503_inside_model_response_id() -> None:
    """Validation/schema errors containing 429/503/not_found in ModelResponse must be schema."""
    import instructor.core.exceptions as ie
    from pydantic import BaseModel

    class FakeRespErr(Exception):
        status_code = None

    err = FakeRespErr(
        "ValidationError: ModelResponse(id='chatcmpl-1797460511429-gxr4oo') missing field"
    )
    classified = llm_utils.classify_llm_error(err)
    assert classified.kind == "schema"
    assert classified.retry_after_s is None

    nested = FakeRespErr(
        "ValidationError: ModelResponse(id='chatcmpl-503-not_found-429', "
        "choices=[Choices(text='429 resource_exhausted')]) bad json"
    )
    assert llm_utils.classify_llm_error(nested).kind == "schema"

    class _Dummy(BaseModel):
        required_field: str

    try:
        _Dummy.model_validate({})
    except ValidationError as pydantic_exc:
        assert llm_utils.classify_llm_error(pydantic_exc).kind == "schema"
        wrapped = ie.InstructorRetryException(
            "ModelResponse(id='chatcmpl-1797460511429-abc') failed validation",
            n_attempts=1,
            total_usage=None,
        )
        wrapped.__cause__ = pydantic_exc
        assert llm_utils.classify_llm_error(wrapped).kind == "schema"

    incomplete = ie.IncompleteOutputException(
        message="The output is incomplete due to a max_tokens length limit."
    )
    assert llm_utils.classify_llm_error(incomplete).kind == "schema"

    # Typed provider cause wrapped inside InstructorRetryException still classifies properly.
    rl_cause = litellm.RateLimitError(
        message="429 too many requests",
        llm_provider="gemini",
        model="gemini/gemini-3.5-flash-lite",
    )
    wrapped_rl = ie.InstructorRetryException(
        "failed after retries",
        n_attempts=1,
        total_usage=None,
    )
    wrapped_rl.__cause__ = rl_cause
    assert llm_utils.classify_llm_error(wrapped_rl).kind == "rate_limit"

    # Schema errors trigger ZERO provider-wide cooldown even after repeated failures.
    model = "openai/auto:bangla"
    for _ in range(5):
        c = llm_utils.record_model_error(model, err, allow_daily_parking=True)
        assert c.kind == "schema"
    assert llm_utils.is_model_in_cooldown(model) is False
    assert llm_utils.is_model_daily_exhausted(model) is False
    assert llm_utils._model_consecutive_failures.get(model, 0) == 0


@pytest.mark.asyncio
async def test_concurrent_cooldown_updates_are_monotonic_and_locked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """6 concurrent tasks serialize slot acquisition, use unique slot_ids, keep max cooldown."""
    import asyncio

    now_mono = [50_000.0]
    monkeypatch.setattr(llm_utils.time, "monotonic", lambda: now_mono[0])

    # 1. Six concurrent tasks competing for a tight RPM=3 (effective RPM=2) model.
    tight_spec = llm_profiles.ModelSpec(
        model="openai/tight",
        rpm=3,
        tpm=100_000,
        rpd=None,
        timeout_s=15.0,
        omit_temperature=False,
        omit_thinking_params=False,
        omit_max_tokens=False,
        alert_max_batch_items=5,
        alert_max_batch_chars=3800,
    )

    async def _try_acquire() -> str | None:
        return await llm_utils.acquire_model_slot(
            "openai/tight", spec=tight_spec, estimated_tokens=500, max_wait_s=0.0
        )

    slot_results = await asyncio.gather(*[_try_acquire() for _ in range(6)])
    acquired_ids = [s for s in slot_results if s is not None]
    assert len(acquired_ids) == 2
    assert all(isinstance(s, str) and len(s) > 0 for s in acquired_ids)
    assert len(set(acquired_ids)) == 2  # unique slot tokens

    # Reconciling slot #2 must update entry #2, NOT FIFO entry #1!
    slot_a, slot_b = acquired_ids[0], acquired_ids[1]
    assert llm_utils.reconcile_model_slot("openai/tight", slot_b, actual_tokens=999) is True
    window = list(llm_utils._model_request_window["openai/tight"])
    by_id = {entry.slot_id: entry for entry in window}
    assert by_id[slot_a].reserved is True and by_id[slot_a].tokens == 500
    assert by_id[slot_b].reserved is False and by_id[slot_b].tokens == 999
    # Unknown slot_id must not mutate any existing entry
    assert llm_utils.reconcile_model_slot("openai/tight", "nonexistent", actual_tokens=1) is False
    assert by_id[slot_a].reserved is True

    # 2. Monotonic max() cooldowns across 6 concurrent errors (shorter must never overwrite longer)
    model = "openai/auto:bangla"
    llm_utils.record_model_error(
        model,
        RuntimeError("429 Rate limit retry in 60s"),
        allow_daily_parking=False,
    )
    until_after_60 = llm_utils._model_cooldown_until[model]
    set_at_60 = now_mono[0]

    now_mono[0] += 1.0
    # Shorter single rate_limit error must never shrink the 60s window
    llm_utils.record_model_error(
        model,
        RuntimeError("429 Rate limit retry in 15s"),
        allow_daily_parking=False,
    )
    assert llm_utils._model_cooldown_until[model] == pytest.approx(until_after_60)

    # Shorter transient error (max 120s) must never shrink a longer active cooldown (200s)
    gemma = "gemini/gemma-4-31b-it"
    llm_utils._model_cooldown_until[gemma] = now_mono[0] + 200.0
    llm_utils.record_model_error(gemma, RuntimeError("503 UNAVAILABLE"))
    assert llm_utils._model_cooldown_until[gemma] == pytest.approx(now_mono[0] + 200.0)

    # Repeated failures may only extend cooldown monotonically, never shrink it
    prev_until = llm_utils._model_cooldown_until[model]
    for _ in range(6):
        llm_utils.record_model_error(
            model,
            RuntimeError("429 Rate limit retry in 15s"),
            allow_daily_parking=False,
        )
        llm_utils.record_model_error(
            model,
            RuntimeError("503 UNAVAILABLE"),
            allow_daily_parking=False,
        )
        cur_until = llm_utils._model_cooldown_until[model]
        assert cur_until >= prev_until
        prev_until = cur_until
    assert prev_until >= until_after_60

    # 3. Stale success (started before cooldown was set) must NOT clear active cooldown
    llm_utils.record_model_success(
        model,
        prompt_tokens=10,
        completion_tokens=5,
        request_started_at=set_at_60 - 2.0,
    )
    assert llm_utils.is_model_in_cooldown(model) is True
    assert llm_utils._model_cooldown_until[model] == pytest.approx(prev_until)
    assert llm_utils.get_model_rpd_used(model) == 1

    # Fresh success (started at/after latest cooldown was set) clears active cooldown
    latest_set_at = llm_utils._model_cooldown_set_at[model]
    llm_utils.record_model_success(
        model,
        prompt_tokens=10,
        completion_tokens=5,
        request_started_at=latest_set_at + 0.5,
    )
    assert llm_utils.is_model_in_cooldown(model) is False

    # 4. Decorrelated jitter added on wakeup in select_or_wait_candidates_for_task
    proxy_prof = llm_profiles.get_llm_profile("proxy", "auto:bangla")
    llm_utils.record_model_error(
        model,
        RuntimeError("429 Rate limit retry in 15s"),
        allow_daily_parking=False,
    )
    slept: list[float] = []

    async def _fake_sleep(sec: float) -> None:
        slept.append(sec)
        now_mono[0] += sec

    monkeypatch.setattr(llm_utils.asyncio, "sleep", _fake_sleep)
    monkeypatch.setattr(llm_utils.random, "uniform", lambda a, b: 0.63)
    recovered = await llm_utils.select_or_wait_candidates_for_task(
        "summarizer", profile=proxy_prof, max_cooldown_wait_s=30.0
    )
    assert recovered == [model]
    assert len(slept) == 1 and slept[0] == pytest.approx(15.63, abs=0.01)


@pytest.mark.asyncio
async def test_hydrate_quota_state_pt_midnight_preserves_active_cooldowns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PT-midnight rollover clears RPD counts but preserves active cooldowns and future parks."""
    now_mono = [80_000.0]
    monkeypatch.setattr(llm_utils.time, "monotonic", lambda: now_mono[0])

    day1 = date(2026, 12, 9)
    day2 = date(2026, 12, 10)
    current_day = [day1]
    monkeypatch.setattr(llm_utils, "current_pacific_date", lambda _dt=None: current_day[0])

    async def _fake_load(_session: Any, **_kw: Any) -> dict[str, tuple[int, datetime | None]]:
        return {}

    monkeypatch.setattr(llm_utils, "load_model_daily_usage", _fake_load)

    fake_session = object()
    await llm_utils.hydrate_model_quota_state(fake_session, profile_name="free", api_key="k1")
    llm_utils.record_model_success("gemini/gemini-3.5-flash-lite")
    llm_utils.record_model_error(
        "gemini/gemini-3.1-flash-lite",
        RuntimeError("429 Rate limit retry in 45s"),
    )
    future_park = datetime.now(UTC) + timedelta(hours=3)
    llm_utils.mark_model_daily_exhausted_local("gemini/gemini-3.8-flash", until_utc=future_park)

    assert llm_utils.get_model_rpd_used("gemini/gemini-3.5-flash-lite") == 1
    assert llm_utils.is_model_in_cooldown("gemini/gemini-3.1-flash-lite") is True
    assert llm_utils.is_model_daily_exhausted("gemini/gemini-3.8-flash") is True

    # Roll PT date forward while keeping same profile and API key
    current_day[0] = day2
    await llm_utils.hydrate_model_quota_state(fake_session, profile_name="free", api_key="k1")

    assert llm_utils.get_model_rpd_used("gemini/gemini-3.5-flash-lite") == 0
    assert llm_utils.is_model_in_cooldown("gemini/gemini-3.1-flash-lite") is True
    assert llm_utils.is_model_daily_exhausted("gemini/gemini-3.8-flash") is True


def test_proxy_dynamic_max_tokens_ignores_env_override() -> None:
    """Proxy enforces min(cap, max(4096, n*2400)) and treats positive env override as a floor."""
    proxy_prof = llm_profiles.get_llm_profile("proxy", "auto:bangla")
    proxy_spec = llm_profiles.get_model_spec("openai/auto:bangla", proxy_prof)
    assert proxy_spec.summary_max_output_tokens == 16_384

    proxy_settings = Settings(
        _env_file=None,
        LLM_PROFILE="proxy",
        LLM_SUMMARY_MAX_TOKENS=512,
    )
    assert proxy_settings.effective_summary_max_tokens(proxy_spec, batch_size=1) == 4096
    assert proxy_settings.effective_summary_max_tokens(proxy_spec, batch_size=3) == 7200
    assert proxy_settings.effective_summary_max_tokens(proxy_spec, batch_size=4) == 9600
    assert proxy_settings.effective_summary_max_tokens(proxy_spec, batch_size=7) == 16384
    assert proxy_settings.effective_summary_max_tokens(proxy_spec, batch_size=20) == 16384

    # With LLM_SUMMARY_MAX_TOKENS=20000 (above spec cap): capped at 16384
    proxy_high = Settings(_env_file=None, LLM_PROFILE="proxy", LLM_SUMMARY_MAX_TOKENS=20000)
    assert proxy_high.effective_summary_max_tokens(proxy_spec, batch_size=1) == 16384



