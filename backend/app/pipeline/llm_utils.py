"""Shared LLM candidate fallback, per-model cooldown, and parameter helpers.

Kept lightweight with zero ML dependencies so ``app.main`` and alert modules
can import it without pulling in embedding or NLP libraries.
"""

from __future__ import annotations

import logging
import time

from app.worker_telemetry import LlmCallEvent, emit

logger = logging.getLogger(__name__)

_DEFAULT_FAILURE_THRESHOLD = 3
_DEFAULT_COOLDOWN_SECONDS = 120.0

_model_consecutive_failures: dict[str, int] = {}
_model_cooldown_until: dict[str, float] = {}


def build_candidate_models(primary_model: str) -> list[str]:
    """Return ordered ``[primary_model, fallback_model]`` candidates for Gemini models."""
    models = [primary_model]
    if primary_model == "gemini/gemini-3.5-flash-lite":
        models.append("gemini/gemini-3.1-flash-lite")
    elif primary_model.startswith("gemini/"):
        models.append("gemini/gemini-3.5-flash-lite")
    return models


def is_model_in_cooldown(model: str) -> bool:
    """Return True when ``model`` is currently inside its failure cooldown window."""
    until = _model_cooldown_until.get(model, 0.0)
    if until <= 0.0:
        return False
    if time.monotonic() < until:
        return True
    _model_cooldown_until.pop(model, None)
    _model_consecutive_failures.pop(model, None)
    return False


def record_model_failure(
    model: str,
    *,
    threshold: int = _DEFAULT_FAILURE_THRESHOLD,
    cooldown_seconds: float = _DEFAULT_COOLDOWN_SECONDS,
) -> bool:
    """Increment failure count for ``model`` and activate cooldown once threshold is hit."""
    failures = _model_consecutive_failures.get(model, 0) + 1
    _model_consecutive_failures[model] = failures
    if failures >= threshold:
        _model_cooldown_until[model] = time.monotonic() + cooldown_seconds
        logger.warning(
            "LLM model %s failed %d consecutive times; cooling down %.0fs",
            model,
            failures,
            cooldown_seconds,
        )
        emit(
            LlmCallEvent(
                caller="llm_utils",
                model=model,
                status="cooldown",
                detail=f"{failures} failures, {cooldown_seconds:.0f}s cooldown",
            )
        )
        return True
    return False


def get_cooldown_snapshot() -> dict[str, float]:
    """Return {model: remaining_seconds} for all models currently in cooldown."""
    now = time.monotonic()
    active: dict[str, float] = {}
    for model, until in list(_model_cooldown_until.items()):
        remaining = until - now
        if remaining > 0.0:
            active[model] = round(remaining, 1)
        else:
            _model_cooldown_until.pop(model, None)
            _model_consecutive_failures.pop(model, None)
    return active


def record_model_success(model: str) -> None:
    """Reset consecutive failure count and cooldown state for ``model`` only."""
    _model_consecutive_failures.pop(model, None)
    _model_cooldown_until.pop(model, None)


def reset_model_cooldowns() -> None:
    """Clear all per-model failure counters and cooldown windows."""
    _model_consecutive_failures.clear()
    _model_cooldown_until.clear()


def should_omit_temperature(model: str) -> bool:
    """Return True for Gemini 3+ models that warn or reject temperatures below 1.0."""
    lowered = (model or "").lower()
    return "gemini-3." in lowered or "gemini-3-" in lowered
