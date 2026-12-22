"""Zero-dependency LLM key profile and model specification registry.

Defines immutable ``ModelSpec`` and ``LlmProfile`` descriptors for ``free`` and
``paid`` API keys so pipeline callers, quota routers, and telemetry can import
this module without loading heavy NLP or embedding libraries.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Literal

ProfileName = Literal["free", "paid", "proxy"]
TaskName = Literal["summarizer", "alert_batch", "alert_single", "pair_verifier"]
InstructorModeName = Literal["tools", "json", "md_json"]

DEFAULT_PROXY_API_BASE = "http://127.0.0.1:3010/v1"
DEFAULT_PROXY_MODEL = "openai/auto"

PRIMARY_FLASH_LITE_MODELS: tuple[str, ...] = (
    "gemini/gemini-3.5-flash-lite",
    "gemini/gemini-3.1-flash-lite",
)

GEMMA4_MODELS: tuple[str, ...] = (
    "gemini/gemma-4-31b-it",
    "gemini/gemma-4-26b-a4b-it",
)

RESERVE_GEMINI_MODELS: tuple[str, ...] = (
    "gemini/gemini-3.8-flash",
    "gemini/gemini-3.6-flash",
    "gemini/gemini-3-flash-preview",
    "gemini/gemini-4-hydrogen",
)


@dataclass(frozen=True, slots=True)
class ModelSpec:
    """Rate limits, timeout floor, parameter flags, and alert batch caps for one model."""

    model: str
    rpm: int | None
    tpm: int | None
    rpd: int | None
    timeout_s: float
    omit_temperature: bool
    omit_thinking_params: bool
    omit_max_tokens: bool
    alert_max_batch_items: int
    alert_max_batch_chars: int
    summary_max_batch_items: int = 1
    summary_max_batch_chars: int = 0
    summary_max_output_tokens: int | None = None


@dataclass(frozen=True, slots=True)
class LlmProfile:
    """Profile-level routing lanes, quota rules, and pipeline optimization knobs."""

    name: ProfileName
    enforce_usd_budget: bool
    coalesce_summaries_per_tick: bool
    summary_rpd_reserve_floor: int
    pair_verifier_gemma_cap_per_tick: int
    alert_backfill_cap_per_source: int
    models: dict[str, ModelSpec]
    lanes: dict[TaskName, list[str]]
    allow_daily_parking: bool = True
    default_instructor_mode: InstructorModeName | None = None
    summary_concurrency: int = 1
    summary_cooldown_wait_cap_s: float = 0.0


def is_gemma4_model(model: str) -> bool:
    """Return True when ``model`` refers to a Gemma 4 variant."""
    lowered = (model or "").lower()
    return "gemma-4-" in lowered or "gemma-4." in lowered


def _should_omit_temperature(model: str) -> bool:
    """Return True for Gemini 3+ and Gemini 4+ models that reject low temperatures."""
    lowered = (model or "").lower()
    return (
        "gemini-3." in lowered
        or "gemini-3-" in lowered
        or "gemini-4." in lowered
        or "gemini-4-" in lowered
    )


FREE_MODEL_SPECS: dict[str, ModelSpec] = {
    "gemini/gemini-3.5-flash-lite": ModelSpec(
        model="gemini/gemini-3.5-flash-lite",
        rpm=15,
        tpm=250_000,
        rpd=500,
        timeout_s=15.0,
        omit_temperature=True,
        omit_thinking_params=False,
        omit_max_tokens=False,
        alert_max_batch_items=18,
        alert_max_batch_chars=18_000,
    ),
    "gemini/gemini-3.1-flash-lite": ModelSpec(
        model="gemini/gemini-3.1-flash-lite",
        rpm=15,
        tpm=250_000,
        rpd=500,
        timeout_s=15.0,
        omit_temperature=True,
        omit_thinking_params=False,
        omit_max_tokens=False,
        alert_max_batch_items=18,
        alert_max_batch_chars=18_000,
    ),
    "gemini/gemma-4-31b-it": ModelSpec(
        model="gemini/gemma-4-31b-it",
        rpm=30,
        tpm=16_000,
        rpd=14_400,
        timeout_s=35.0,
        omit_temperature=False,
        omit_thinking_params=True,
        omit_max_tokens=True,
        alert_max_batch_items=5,
        alert_max_batch_chars=3_800,
    ),
    "gemini/gemma-4-26b-a4b-it": ModelSpec(
        model="gemini/gemma-4-26b-a4b-it",
        rpm=30,
        tpm=16_000,
        rpd=14_400,
        timeout_s=35.0,
        omit_temperature=False,
        omit_thinking_params=True,
        omit_max_tokens=True,
        alert_max_batch_items=5,
        alert_max_batch_chars=3_800,
    ),
    "gemini/gemini-3.8-flash": ModelSpec(
        model="gemini/gemini-3.8-flash",
        rpm=5,
        tpm=250_000,
        rpd=20,
        timeout_s=15.0,
        omit_temperature=True,
        omit_thinking_params=False,
        omit_max_tokens=False,
        alert_max_batch_items=18,
        alert_max_batch_chars=18_000,
    ),
    "gemini/gemini-3.6-flash": ModelSpec(
        model="gemini/gemini-3.6-flash",
        rpm=5,
        tpm=250_000,
        rpd=20,
        timeout_s=15.0,
        omit_temperature=True,
        omit_thinking_params=False,
        omit_max_tokens=False,
        alert_max_batch_items=18,
        alert_max_batch_chars=18_000,
    ),
    "gemini/gemini-3-flash-preview": ModelSpec(
        model="gemini/gemini-3-flash-preview",
        rpm=5,
        tpm=250_000,
        rpd=20,
        timeout_s=15.0,
        omit_temperature=True,
        omit_thinking_params=False,
        omit_max_tokens=False,
        alert_max_batch_items=18,
        alert_max_batch_chars=18_000,
    ),
    "gemini/gemini-4-hydrogen": ModelSpec(
        model="gemini/gemini-4-hydrogen",
        rpm=5,
        tpm=250_000,
        rpd=20,
        timeout_s=15.0,
        omit_temperature=True,
        omit_thinking_params=False,
        omit_max_tokens=False,
        alert_max_batch_items=18,
        alert_max_batch_chars=18_000,
    ),
}


def _build_default_model_spec(model: str) -> ModelSpec:
    """Build an unthrottled fallback ModelSpec with safe parameter flags."""
    gemma4 = is_gemma4_model(model)
    return ModelSpec(
        model=model,
        rpm=None,
        tpm=None,
        rpd=None,
        timeout_s=35.0 if gemma4 else 12.0,
        omit_temperature=_should_omit_temperature(model),
        omit_thinking_params=gemma4,
        omit_max_tokens=gemma4,
        alert_max_batch_items=5 if gemma4 else 6,
        alert_max_batch_chars=3_800 if gemma4 else 5_000,
    )


def _build_proxy_model_spec(model: str, *, timeout_s: float = 95.0) -> ModelSpec:
    """Build a proxy ModelSpec allowing multi-provider failover latency and high-TPM batches."""
    gemma4 = is_gemma4_model(model)
    return ModelSpec(
        model=model,
        rpm=None,
        tpm=None,
        rpd=None,
        timeout_s=timeout_s,
        omit_temperature=_should_omit_temperature(model),
        omit_thinking_params=gemma4,
        omit_max_tokens=gemma4,
        alert_max_batch_items=18,
        alert_max_batch_chars=18_000,
        summary_max_batch_items=3,
        summary_max_batch_chars=12_000,
        summary_max_output_tokens=16_384,
    )


def normalize_proxy_model(model: str) -> str:
    """Ensure proxy model aliases carry LiteLLM's ``openai/`` adapter prefix."""
    cleaned = (model or "").strip()
    if not cleaned:
        return DEFAULT_PROXY_MODEL
    if cleaned.startswith("openai/"):
        return cleaned
    return f"openai/{cleaned}"


def _prefer_in_tier(tier: tuple[str, ...], preferred: str) -> list[str]:
    """Return ``tier`` with ``preferred`` moved to index 0 if present."""
    if preferred in tier:
        return [preferred, *(m for m in tier if m != preferred)]
    return list(tier)


def _paid_candidate_models(primary_model: str) -> list[str]:
    """Match legacy paid-tier candidate ordering for a configured primary model."""
    models = [primary_model]
    if primary_model == "gemini/gemini-3.5-flash-lite":
        models.append("gemini/gemini-3.1-flash-lite")
    elif primary_model.startswith("gemini/"):
        models.append("gemini/gemini-3.5-flash-lite")
    return models


def get_llm_profile(
    profile_name: str,
    primary_model: str = "gemini/gemini-3.5-flash-lite",
    *,
    task_models: dict[str, str] | None = None,
) -> LlmProfile:
    """Return immutable ``LlmProfile`` for ``profile_name`` (``free``, ``paid``, ``proxy``)."""
    normalized = (profile_name or "").strip().lower()
    cleaned_primary = (primary_model or "gemini/gemini-3.5-flash-lite").strip()

    if normalized == "free":
        flash_lite = _prefer_in_tier(PRIMARY_FLASH_LITE_MODELS, cleaned_primary)
        gemma4 = _prefer_in_tier(GEMMA4_MODELS, cleaned_primary)
        reserve = _prefer_in_tier(RESERVE_GEMINI_MODELS, cleaned_primary)
        alert_lane = [*gemma4, *flash_lite]
        return LlmProfile(
            name="free",
            enforce_usd_budget=False,
            coalesce_summaries_per_tick=True,
            summary_rpd_reserve_floor=100,
            pair_verifier_gemma_cap_per_tick=4,
            alert_backfill_cap_per_source=10,
            models=dict(FREE_MODEL_SPECS),
            lanes={
                "summarizer": [*flash_lite, *gemma4, *reserve],
                "alert_batch": list(alert_lane),
                "alert_single": list(alert_lane),
                "pair_verifier": [*flash_lite, *gemma4],
            },
        )

    if normalized == "paid":
        paid_candidates = _paid_candidate_models(cleaned_primary)
        paid_models = {m: _build_default_model_spec(m) for m in paid_candidates}
        return LlmProfile(
            name="paid",
            enforce_usd_budget=True,
            coalesce_summaries_per_tick=False,
            summary_rpd_reserve_floor=0,
            pair_verifier_gemma_cap_per_tick=0,
            alert_backfill_cap_per_source=20,
            models=paid_models,
            lanes={
                "summarizer": list(paid_candidates),
                "alert_batch": list(paid_candidates),
                "alert_single": list(paid_candidates),
                "pair_verifier": list(paid_candidates),
            },
        )

    if normalized == "proxy":
        overrides = task_models or {}
        base_model = normalize_proxy_model(primary_model or "")
        tasks: tuple[TaskName, ...] = (
            "summarizer",
            "alert_batch",
            "alert_single",
            "pair_verifier",
        )
        lanes: dict[TaskName, list[str]] = {}
        proxy_models: dict[str, ModelSpec] = {}
        for task in tasks:
            raw_override = (overrides.get(task) or "").strip()
            resolved = normalize_proxy_model(raw_override) if raw_override else base_model
            lanes[task] = [resolved]
            if resolved not in proxy_models:
                task_timeout = 15.0 if task == "pair_verifier" else 95.0
                proxy_models[resolved] = _build_proxy_model_spec(resolved, timeout_s=task_timeout)
        return LlmProfile(
            name="proxy",
            enforce_usd_budget=False,
            coalesce_summaries_per_tick=True,
            summary_rpd_reserve_floor=0,
            pair_verifier_gemma_cap_per_tick=0,
            alert_backfill_cap_per_source=15,
            models=proxy_models,
            lanes=lanes,
            allow_daily_parking=False,
            default_instructor_mode="json",
            summary_concurrency=2,
            summary_cooldown_wait_cap_s=65.0,
        )

    raise ValueError(
        f"Unsupported LLM_PROFILE {profile_name!r}; expected 'free', 'paid', or 'proxy'"
    )


def get_model_spec(model: str, profile: LlmProfile | None = None) -> ModelSpec:
    """Resolve ``ModelSpec`` from ``profile``, free catalog, or safe defaults."""
    if profile is not None:
        spec = profile.models.get(model)
        if spec is not None:
            return spec
        if profile.name == "proxy":
            return _build_proxy_model_spec(model)
        if profile.name == "paid":
            return _build_default_model_spec(model)
    spec = FREE_MODEL_SPECS.get(model)
    if spec is not None:
        return spec
    return _build_default_model_spec(model)


def compute_key_fingerprint(api_key: str) -> str:
    """Return a non-reversible 12-char SHA-256 hex prefix of ``api_key``, or ``'none'``."""
    cleaned = (api_key or "").strip()
    if not cleaned:
        return "none"
    return hashlib.sha256(cleaned.encode("utf-8")).hexdigest()[:12]
