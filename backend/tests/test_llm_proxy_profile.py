"""Unit tests for FreeLLMAPI local proxy profile (LLM_PROFILE=proxy)."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from app.config import Settings
from app.pipeline import llm_profiles, llm_utils, pair_verifier


@pytest.fixture(autouse=True)
def _reset_llm_utils_state() -> None:
    llm_utils.reset_model_cooldowns()
    if hasattr(pair_verifier, "reset_pair_verifier_tick_counters"):
        pair_verifier.reset_pair_verifier_tick_counters()


def test_settings_proxy_profile_and_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LLM_PROFILE", raising=False)
    monkeypatch.delenv("LLM_API_BASE", raising=False)

    proxy_settings = Settings(_env_file=(), LLM_PROFILE=" PROXY ")
    assert proxy_settings.LLM_PROFILE == "proxy"
    assert proxy_settings.effective_llm_api_base == "http://127.0.0.1:3010/v1"
    assert proxy_settings.LLM_INSTRUCTOR_MODE == "auto"
    assert proxy_settings.llm_task_models == {}

    free_settings = Settings(_env_file=(), LLM_PROFILE="free", LLM_API_BASE="")
    assert free_settings.effective_llm_api_base is None

    paid_settings = Settings(_env_file=(), LLM_PROFILE="paid", LLM_API_BASE="")
    assert paid_settings.effective_llm_api_base is None

    custom_settings = Settings(
        _env_file=(),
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

    assert prof.lanes["summarizer"] == ["openai/auto:bangla"]
    assert prof.lanes["alert_batch"] == ["openai/auto:bangla"]
    assert prof.lanes["alert_single"] == ["openai/auto:bangla"]
    assert prof.lanes["pair_verifier"] == ["openai/auto:fast"]

    spec = prof.models["openai/auto:bangla"]
    assert spec.rpm is None
    assert spec.tpm is None
    assert spec.rpd is None
    assert spec.timeout_s == 45.0
    assert spec.alert_max_batch_items == 8
    assert spec.alert_max_batch_chars == 6000

    fallback_spec = llm_profiles.get_model_spec("openai/custom-alias", prof)
    assert fallback_spec.timeout_s == 45.0
    assert fallback_spec.alert_max_batch_items == 8
