"""Shared LLM candidate routing, error classification, quota pacing, and parameter helpers.

Kept lightweight with zero heavy ML dependencies so ``app.main`` and alert modules
can import it cleanly.
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
import re
import sys
import time
import uuid
from collections import deque
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any, Literal
from zoneinfo import ZoneInfo

from pydantic import ValidationError as PydanticValidationError

from app.db.repositories import (
    load_model_daily_usage,
    mark_model_daily_exhausted,
    record_model_daily_usage,
)
from app.pipeline.llm_profiles import (
    PRIMARY_FLASH_LITE_MODELS,
    LlmProfile,
    ModelSpec,
    TaskName,
    compute_key_fingerprint,
    get_model_spec,
    is_gemma4_model,
)
from app.worker_telemetry import LlmCallEvent, emit

logger = logging.getLogger(__name__)

LlmErrorKind = Literal[
    "daily_quota", "rate_limit", "transient", "bad_request", "not_found", "schema", "other"
]

_PT = ZoneInfo("America/Los_Angeles")
_DEFAULT_FAILURE_THRESHOLD = 3
_DEFAULT_COOLDOWN_SECONDS = 120.0
_WINDOW_SECONDS = 60.0
_TRANSIENT_WINDOW_SECONDS = 120.0
_TRANSIENT_WINDOW_THRESHOLD = 3
_TRANSIENT_WINDOW_COOLDOWN_S = 30.0
_SHORT_WAIT_THRESHOLD_S = 5.0

_MODEL_RESPONSE_MARKER = "ModelResponse("
_WORD_404_RE = re.compile(r"\b404\b")
_WORD_400_RE = re.compile(r"\b400\b")
_WORD_429_RE = re.compile(r"\b429\b")
_WORD_5XX_RE = re.compile(r"\b(?:500|502|503|504)\b")
_WORD_NOT_FOUND_RE = re.compile(r"\bnot_found\b")

_RETRY_DELAY_FIELD_RE = re.compile(
    r"""["']?retryDelay["']?\s*[:=]\s*["']?([^"',}\s]+)["']?""",
    re.IGNORECASE,
)
_RETRY_PROSE_RE = re.compile(
    r"""(?:retry\s+(?:in|after)|comes\s+back\s+in(?:\s+about)?)\s+"""
    r"""([0-9]+(?:\.[0-9]+)?\s*(?:hours?|hrs?|h|minutes?|mins?|ms|m|seconds?|secs?|s)"""
    r"""(?:\s*[0-9]+(?:\.[0-9]+)?\s*(?:minutes?|mins?|ms|m|seconds?|secs?|s))*)""",
    re.IGNORECASE,
)
_DURATION_PART_RE = re.compile(
    r"""([0-9]+(?:\.[0-9]+)?)\s*(hours?|hrs?|h|minutes?|mins?|ms|m|seconds?|secs?|s)""",
    re.IGNORECASE,
)


@dataclass(frozen=True, slots=True)
class ClassifiedLlmError:
    """Structured classification of an LLM provider exception."""

    kind: LlmErrorKind
    retry_after_s: float | None
    reason: str


@dataclass(slots=True)
class _WindowEntry:
    slot_id: str
    ts: float
    tokens: int
    reserved: bool = False


_model_consecutive_failures: dict[str, int] = {}
_model_cooldown_until: dict[str, float] = {}
_model_cooldown_set_at: dict[str, float] = {}
_model_daily_exhausted_until: dict[str, datetime] = {}
_model_rpd_calls: dict[str, int] = {}
_model_request_window: dict[str, deque[_WindowEntry]] = {}
_model_transient_window: dict[str, deque[float]] = {}
_model_last_pt_date: date | None = None
_active_quota_scope: tuple[date, str, str] | None = None
_STATE_LOCK: asyncio.Lock | None = None
_STATE_LOCK_LOOP: asyncio.AbstractEventLoop | None = None


def _get_state_lock() -> asyncio.Lock:
    """Return an asyncio.Lock bound to the currently running event loop."""
    global _STATE_LOCK, _STATE_LOCK_LOOP
    loop = asyncio.get_running_loop()
    if _STATE_LOCK is None or _STATE_LOCK_LOOP is not loop:
        _STATE_LOCK = asyncio.Lock()
        _STATE_LOCK_LOOP = loop
    return _STATE_LOCK


def current_pacific_date(now_utc: datetime | None = None) -> date:
    """Return the current calendar date in Google's Pacific Time quota zone."""
    dt = now_utc or datetime.now(UTC)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(_PT).date()


def next_pacific_midnight_utc(now_utc: datetime | None = None) -> datetime:
    """Return the next midnight in ``America/Los_Angeles`` converted to UTC."""
    dt = now_utc or datetime.now(UTC)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    pt_now = dt.astimezone(_PT)
    next_day = pt_now.date() + timedelta(days=1)
    pt_midnight = datetime(next_day.year, next_day.month, next_day.day, 0, 0, 0, tzinfo=_PT)
    return pt_midnight.astimezone(UTC)


def _ensure_pacific_day_current(now_utc: datetime | None = None) -> date:
    """Reset in-memory Pacific-day RPD counters when the Pacific calendar date rolls over."""
    global _model_last_pt_date
    dt = now_utc or datetime.now(UTC)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    today_pt = current_pacific_date(dt)
    if _model_last_pt_date is not None and _model_last_pt_date != today_pt:
        _model_rpd_calls.clear()
        for model, until in list(_model_daily_exhausted_until.items()):
            if dt >= until:
                _model_daily_exhausted_until.pop(model, None)
    _model_last_pt_date = today_pt
    return today_pt


def _parse_duration_str(raw: str) -> float | None:
    """Parse duration tokens like ``'66894s'``, ``'18h34m54.959s'``, or ``'12.4s'``."""
    text = (raw or "").strip()
    if not text:
        return None
    parts = list(_DURATION_PART_RE.finditer(text))
    if not parts:
        return None
    # Verify the entire stripped string consists only of duration parts + whitespace.
    consumed = "".join(m.group(0) for m in parts)
    if re.sub(r"\s+", "", consumed).lower() != re.sub(r"\s+", "", text).lower():
        return None

    total_s = 0.0
    for match in parts:
        value = float(match.group(1))
        unit = match.group(2).lower()
        if unit in ("h", "hr", "hrs", "hour", "hours"):
            total_s += value * 3600.0
        elif unit in ("m", "min", "mins", "minute", "minutes"):
            total_s += value * 60.0
        elif unit == "ms":
            total_s += value * 0.001
        else:
            total_s += value
    return total_s


def _extract_retry_after_seconds(text: str, exc: Exception) -> float | None:
    """Extract retry delay in seconds from JSON fields, prose messages, or HTTP headers."""
    field_match = _RETRY_DELAY_FIELD_RE.search(text)
    if field_match:
        parsed = _parse_duration_str(field_match.group(1))
        if parsed is not None:
            return parsed

    prose_match = _RETRY_PROSE_RE.search(text)
    if prose_match:
        parsed = _parse_duration_str(prose_match.group(1))
        if parsed is not None:
            return parsed

    response = getattr(exc, "response", None)
    headers = getattr(response, "headers", None) if response is not None else None
    if headers and hasattr(headers, "get"):
        retry_hdr = headers.get("retry-after") or headers.get("Retry-After")
        if retry_hdr is not None:
            try:
                val = float(str(retry_hdr).strip())
                if val >= 0.0:
                    return val
            except ValueError:
                parsed = _parse_duration_str(str(retry_hdr))
                if parsed is not None:
                    return parsed
    return None


def _strip_model_response_repr(text: str) -> str:
    """Remove serialized ``ModelResponse(...)`` repr blocks (balanced parens, quote-aware)."""
    if not text or _MODEL_RESPONSE_MARKER not in text:
        return text
    out: list[str] = []
    i = 0
    n = len(text)
    marker_len = len(_MODEL_RESPONSE_MARKER)
    while i < n:
        idx = text.find(_MODEL_RESPONSE_MARKER, i)
        if idx == -1:
            out.append(text[i:])
            break
        out.append(text[i:idx])
        depth = 1
        j = idx + marker_len
        in_quote: str | None = None
        escaped = False
        while j < n and depth > 0:
            ch = text[j]
            if in_quote is not None:
                if escaped:
                    escaped = False
                elif ch == "\\":
                    escaped = True
                elif ch == in_quote:
                    in_quote = None
            else:
                if ch in ("'", '"'):
                    in_quote = ch
                elif ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
            j += 1
        i = j
    return "".join(out)


def _extract_error_text(exc: Exception) -> str:
    """Combine exception string, message, and response body with ModelResponse metadata stripped."""
    pieces: list[str] = [_strip_model_response_repr(str(exc))]
    for attr in ("message", "body"):
        val = getattr(exc, attr, None)
        if val:
            pieces.append(_strip_model_response_repr(str(val)))
    response = getattr(exc, "response", None)
    if response is not None:
        resp_text = getattr(response, "text", None)
        if isinstance(resp_text, str) and resp_text:
            pieces.append(_strip_model_response_repr(resp_text))
    return " ".join(pieces)


def _loaded_litellm_and_instructor_types() -> tuple[
    dict[str, type[Any]], dict[str, tuple[type[Any], ...]]
]:
    """Return already-imported litellm/instructor exception classes without importing them."""
    litellm_mod = sys.modules.get("litellm")
    litellm_types: dict[str, type[Any]] = {}
    if litellm_mod is not None:
        for name in (
            "RateLimitError",
            "ServiceUnavailableError",
            "BadGatewayError",
            "NotFoundError",
            "Timeout",
            "APITimeoutError",
            "BadRequestError",
            "ContextWindowExceededError",
            "InternalServerError",
            "APIConnectionError",
            "JSONSchemaValidationError",
        ):
            cls = getattr(litellm_mod, name, None)
            if isinstance(cls, type):
                litellm_types[name] = cls

    instructor_buckets: dict[str, list[type[Any]]] = {}
    for mod_name in (
        "instructor.v2.core.errors",
        "instructor.core.exceptions",
        "instructor.exceptions",
    ):
        ie_mod = sys.modules.get(mod_name)
        if ie_mod is None:
            continue
        for name in (
            "InstructorRetryException",
            "IncompleteOutputException",
            "ValidationError",
            "ResponseParsingError",
            "AsyncValidationError",
        ):
            cls = getattr(ie_mod, name, None)
            if isinstance(cls, type):
                bucket = instructor_buckets.setdefault(name, [])
                if cls not in bucket:
                    bucket.append(cls)

    instructor_types = {name: tuple(classes) for name, classes in instructor_buckets.items()}
    return litellm_types, instructor_types


_BISECT_ERROR_TOKENS = (
    "max_tokens",
    "truncat",
    "incomplete",
    "length limit",
    "context length",
    "context_length",
    "context window",
    "context_too_large",
    "too many tokens",
    "maximum context",
)


_PURE_GATEWAY_BISECT_POS_TOKENS = (
    "format_ignored",
    "finish_reason=length",
    "truncated json",
    "context_too_large",
    "context window",
    "context_length",
)
_PURE_GATEWAY_BISECT_NEG_TOKENS = (
    "upstream_error",
    "rate_limited",
    "daily_quota_exhausted",
    "timeout",
    "timed out",
    "overloaded",
    "high demand",
    "503",
    "429",
)


def _is_pure_size_or_format_gateway_error(exc: Exception) -> bool:
    """Return True for gateway errors caused purely by truncation/format or context size."""
    texts: list[str] = []
    seen: set[int] = set()
    stack: list[Exception] = [exc]
    while stack:
        node = stack.pop()
        node_id = id(node)
        if node_id in seen:
            continue
        seen.add(node_id)
        texts.append(_extract_error_text(node).lower())
        if isinstance(node.__cause__, Exception):
            stack.append(node.__cause__)
        if isinstance(node.__context__, Exception):
            stack.append(node.__context__)
        failed_attempts = getattr(node, "failed_attempts", None) or ()
        for attempt in failed_attempts:
            att_exc = getattr(attempt, "exception", None)
            if isinstance(att_exc, Exception):
                stack.append(att_exc)
    combined = " ".join(texts)
    return any(pos in combined for pos in _PURE_GATEWAY_BISECT_POS_TOKENS) and not any(
        neg in combined for neg in _PURE_GATEWAY_BISECT_NEG_TOKENS
    )


def should_bisect_batch_error(
    classified: ClassifiedLlmError | None,
    exc: Exception | None,
) -> bool:
    """Bisect multi-item batches on schema/truncation/context-size errors, never outages."""
    if classified is None:
        return False
    if (
        classified.kind == "transient"
        and exc is not None
        and _is_pure_size_or_format_gateway_error(exc)
    ):
        return True
    if classified.kind in ("rate_limit", "daily_quota", "transient", "not_found"):
        return False
    if classified.kind == "schema":
        return True
    if exc is not None:
        if type(exc).__name__ == "ContextWindowExceededError":
            return True
        low = str(exc).lower()
        if any(tok in low for tok in _BISECT_ERROR_TOKENS):
            return True
    return False


def _extract_status_code(exc: Exception) -> int | None:
    """Extract numeric HTTP status code from exception or attached response."""
    status_code = getattr(exc, "status_code", None)
    if status_code is None:
        response = getattr(exc, "response", None)
        status_code = getattr(response, "status_code", None) if response is not None else None
    if isinstance(status_code, int):
        return status_code
    return None


def classify_llm_error(
    exc: Exception,
    *,
    _seen: set[int] | None = None,
) -> ClassifiedLlmError:
    """Classify an LLM exception using typed errors first, never unanchored response IDs."""
    seen = set() if _seen is None else _seen
    exc_id = id(exc)
    if exc_id in seen:
        return ClassifiedLlmError(kind="other", retry_after_s=None, reason="cyclic exception")
    seen.add(exc_id)

    litellm_types, instructor_types = _loaded_litellm_and_instructor_types()

    cls_name = type(exc).__name__
    retry_exc_cls = instructor_types.get("InstructorRetryException")
    is_retry_wrapper = (
        (retry_exc_cls is not None and isinstance(exc, retry_exc_cls))
        or cls_name == "InstructorRetryException"
        or (hasattr(exc, "failed_attempts") and hasattr(exc, "n_attempts"))
    )
    if is_retry_wrapper:
        # Inspect wrapped cause/context or failed attempts for genuine provider errors first.
        candidate_causes: list[Exception] = []
        if isinstance(exc.__cause__, Exception):
            candidate_causes.append(exc.__cause__)
        if isinstance(exc.__context__, Exception):
            candidate_causes.append(exc.__context__)
        failed_attempts = getattr(exc, "failed_attempts", None) or ()
        for attempt in reversed(failed_attempts):
            att_exc = getattr(attempt, "exception", None)
            if isinstance(att_exc, Exception):
                candidate_causes.append(att_exc)
        for cause in candidate_causes:
            if id(cause) in seen:
                continue
            cause_cls = classify_llm_error(cause, _seen=seen)
            if cause_cls.kind in (
                "daily_quota",
                "rate_limit",
                "transient",
                "not_found",
                "bad_request",
            ):
                return cause_cls
        return ClassifiedLlmError(
            kind="schema",
            retry_after_s=None,
            reason="instructor retry/validation error",
        )

    cls_lower = cls_name.lower()
    text = _extract_error_text(exc)
    lowered = text.lower()
    status_code = _extract_status_code(exc)
    retry_after_s = _extract_retry_after_seconds(text, exc)

    # 1. Explicit 404 / NotFoundError (deprecated or unavailable model)
    nf_cls = litellm_types.get("NotFoundError")
    if (
        status_code == 404
        or (nf_cls is not None and isinstance(exc, nf_cls))
        or "notfound" in cls_lower
    ):
        return ClassifiedLlmError(
            kind="not_found",
            retry_after_s=None,
            reason="model not found / unavailable (404)",
        )

    # 2. Explicit 400 / BadRequestError
    br_cls = litellm_types.get("BadRequestError")
    if (
        status_code == 400
        or (br_cls is not None and isinstance(exc, br_cls))
        or any(
            tok in cls_lower for tok in ("badrequest", "invalidrequest", "unprocessableentity")
        )
    ):
        return ClassifiedLlmError(
            kind="bad_request", retry_after_s=None, reason="bad request (400)"
        )

    # 3. Timeouts (typed)
    to_cls = litellm_types.get("Timeout")
    api_to_cls = litellm_types.get("APITimeoutError")
    if (
        isinstance(exc, (TimeoutError, asyncio.TimeoutError))
        or (to_cls is not None and isinstance(exc, to_cls))
        or (api_to_cls is not None and isinstance(exc, api_to_cls))
        or "timeout" in cls_lower
    ):
        return ClassifiedLlmError(kind="transient", retry_after_s=retry_after_s, reason="timeout")

    # 4. Typed 429 / RateLimitError
    rl_cls = litellm_types.get("RateLimitError")
    is_daily_indicator = (
        "perday" in lowered
        or "requestsperday" in lowered
        or ("daily" in lowered and "quota" in lowered)
    )
    if (
        status_code == 429
        or (rl_cls is not None and isinstance(exc, rl_cls))
        or "ratelimit" in cls_lower
    ):
        if is_daily_indicator or (retry_after_s is not None and retry_after_s >= 300.0):
            return ClassifiedLlmError(
                kind="daily_quota",
                retry_after_s=retry_after_s,
                reason="daily quota exhausted",
            )
        return ClassifiedLlmError(
            kind="rate_limit",
            retry_after_s=retry_after_s,
            reason="rate limit (RPM/TPM)",
        )

    # 5. Typed 5xx / BadGateway / ServiceUnavailable / InternalServer / APIConnection
    su_cls = litellm_types.get("ServiceUnavailableError")
    bg_cls = litellm_types.get("BadGatewayError")
    is_cls = litellm_types.get("InternalServerError")
    conn_cls = litellm_types.get("APIConnectionError")
    if (
        status_code in (500, 502, 503, 504)
        or isinstance(exc, ConnectionError)
        or (su_cls is not None and isinstance(exc, su_cls))
        or (bg_cls is not None and isinstance(exc, bg_cls))
        or (is_cls is not None and isinstance(exc, is_cls))
        or (conn_cls is not None and isinstance(exc, conn_cls))
        or any(
            tok in cls_lower
            for tok in ("serviceunavailable", "badgateway", "internalserver", "apiconnection")
        )
    ):
        return ClassifiedLlmError(
            kind="transient",
            retry_after_s=retry_after_s,
            reason="service unavailable / transient",
        )

    # 6. Schema / validation / incomplete-output errors (zero provider-wide cooldown)
    incomplete_cls = instructor_types.get("IncompleteOutputException")
    inst_val_cls = instructor_types.get("ValidationError")
    resp_parse_cls = instructor_types.get("ResponseParsingError")
    async_val_cls = instructor_types.get("AsyncValidationError")
    json_schema_cls = litellm_types.get("JSONSchemaValidationError")
    if (
        isinstance(exc, (PydanticValidationError, json.JSONDecodeError))
        or (incomplete_cls is not None and isinstance(exc, incomplete_cls))
        or (inst_val_cls is not None and isinstance(exc, inst_val_cls))
        or (resp_parse_cls is not None and isinstance(exc, resp_parse_cls))
        or (async_val_cls is not None and isinstance(exc, async_val_cls))
        or (json_schema_cls is not None and isinstance(exc, json_schema_cls))
        or cls_name in (
            "IncompleteOutputException",
            "ValidationError",
            "InstructorRetryException",
            "ResponseParsingError",
            "AsyncValidationError",
            "JSONDecodeError",
        )
        or "validationerror" in lowered
        or "incompleteoutputexception" in lowered
        or "output is incomplete" in lowered
        or ("max_tokens" in lowered and ("incomplete" in lowered or "truncat" in lowered))
    ):
        return ClassifiedLlmError(
            kind="schema",
            retry_after_s=None,
            reason=f"schema/validation ({cls_name})",
        )

    # 7. Anchored text-based fallbacks (after stripping ModelResponse metadata)
    if _WORD_NOT_FOUND_RE.search(lowered) or "no longer available" in lowered:
        return ClassifiedLlmError(
            kind="not_found",
            retry_after_s=None,
            reason="model not found / unavailable (404)",
        )

    if "timed out" in lowered:
        return ClassifiedLlmError(kind="transient", retry_after_s=retry_after_s, reason="timeout")

    is_text_429 = (
        "resource_exhausted" in lowered
        or bool(_WORD_429_RE.search(lowered))
        or is_daily_indicator
        or "exceeded your current quota" in lowered
        or "rate limit" in lowered
        or "too many requests" in lowered
    )
    if is_text_429:
        if is_daily_indicator or (retry_after_s is not None and retry_after_s >= 300.0):
            return ClassifiedLlmError(
                kind="daily_quota",
                retry_after_s=retry_after_s,
                reason="daily quota exhausted",
            )
        return ClassifiedLlmError(
            kind="rate_limit",
            retry_after_s=retry_after_s,
            reason="rate limit (RPM/TPM)",
        )

    if _WORD_5XX_RE.search(lowered) or any(
        tok in lowered
        for tok in (
            "unavailable",
            "high demand",
            "overloaded",
            "temporarily unavailable",
            "connection error",
        )
    ):
        return ClassifiedLlmError(
            kind="transient",
            retry_after_s=retry_after_s,
            reason="service unavailable / transient",
        )

    if "invalid_argument" in lowered or "bad request" in lowered or _WORD_400_RE.search(lowered):
        return ClassifiedLlmError(
            kind="bad_request", retry_after_s=None, reason="bad request (400)"
        )

    # 8. Prose retry delay without explicit 429 keyword (e.g. "Please retry in 18h34m...")
    if retry_after_s is not None:
        if retry_after_s >= 300.0:
            return ClassifiedLlmError(
                kind="daily_quota",
                retry_after_s=retry_after_s,
                reason="daily quota exhausted (long retry delay)",
            )
        return ClassifiedLlmError(
            kind="rate_limit",
            retry_after_s=retry_after_s,
            reason="rate limit (retry delay)",
        )

    return ClassifiedLlmError(kind="other", retry_after_s=None, reason=cls_name)


def estimate_messages_tokens(messages: Sequence[dict[str, Any]]) -> int:
    """Fast zero-dependency token estimate for RPM/TPM pacing."""
    if not messages:
        return 0
    total_chars = 0
    for msg in messages:
        content = msg.get("content", "")
        if isinstance(content, str):
            total_chars += len(content)
        elif content is not None:
            total_chars += len(str(content))
    return max(1, total_chars // 3 + 16 * len(messages))


def build_candidate_models(primary_model: str) -> list[str]:
    """Return ordered ``[primary_model, fallback_model]`` candidates for Gemini models."""
    models = [primary_model]
    if primary_model == "gemini/gemini-3.5-flash-lite":
        models.append("gemini/gemini-3.1-flash-lite")
    elif primary_model.startswith("gemini/"):
        models.append("gemini/gemini-3.5-flash-lite")
    return models


def is_model_daily_exhausted(model: str, *, now_utc: datetime | None = None) -> bool:
    """Return True when ``model`` is parked until its daily quota reset."""
    dt = now_utc or datetime.now(UTC)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    until = _model_daily_exhausted_until.get(model)
    if until is None:
        return False
    if dt < until:
        return True
    _model_daily_exhausted_until.pop(model, None)
    return False


def get_model_daily_exhausted_until(
    model: str,
    *,
    now_utc: datetime | None = None,
) -> datetime | None:
    """Return the active UTC ``exhausted_until`` timestamp for ``model``, or None."""
    if not is_model_daily_exhausted(model, now_utc=now_utc):
        return None
    return _model_daily_exhausted_until.get(model)


def get_model_rpd_used(model: str) -> int:
    """Return the locally tracked Pacific-day call count for ``model``."""
    _ensure_pacific_day_current()
    return _model_rpd_calls.get(model, 0)


def mark_model_daily_exhausted_local(model: str, *, until_utc: datetime) -> None:
    """Park ``model`` locally until ``until_utc`` (retaining any later existing timestamp)."""
    _ensure_pacific_day_current()
    if until_utc.tzinfo is None:
        until_utc = until_utc.replace(tzinfo=UTC)
    existing = _model_daily_exhausted_until.get(model)
    if existing is None or until_utc > existing:
        _model_daily_exhausted_until[model] = until_utc


def is_model_in_cooldown(model: str) -> bool:
    """Return True when ``model`` is parked for daily quota or inside a failure cooldown window."""
    if is_model_daily_exhausted(model):
        return True
    until = _model_cooldown_until.get(model, 0.0)
    if until <= 0.0:
        return False
    if time.monotonic() < until:
        return True
    _model_cooldown_until.pop(model, None)
    _model_cooldown_set_at.pop(model, None)
    _model_consecutive_failures.pop(model, None)
    return False


def _extend_cooldown(model: str, cooldown_seconds: float, *, now_mono: float | None = None) -> None:
    """Monotonically extend ``model`` cooldown without overwriting a longer active window."""
    ts = time.monotonic() if now_mono is None else now_mono
    new_until = ts + cooldown_seconds
    prev_until = _model_cooldown_until.get(model, 0.0)
    if prev_until <= ts or new_until > prev_until:
        _model_cooldown_until[model] = max(prev_until, new_until)
        _model_cooldown_set_at[model] = max(_model_cooldown_set_at.get(model, 0.0), ts)


def reconcile_model_slot(
    model: str,
    slot_id: str | None = None,
    actual_tokens: int | None = None,
) -> bool:
    """Reconcile a reserved sliding-window entry by ``slot_id`` (or oldest reserved if None)."""
    window = _model_request_window.get(model)
    if not window:
        return False
    if slot_id is not None:
        for entry in window:
            if entry.slot_id == slot_id:
                entry.reserved = False
                if actual_tokens is not None and actual_tokens > 0:
                    entry.tokens = actual_tokens
                return True
        return False
    for entry in window:
        if entry.reserved:
            entry.reserved = False
            if actual_tokens is not None and actual_tokens > 0:
                entry.tokens = actual_tokens
            return True
    return False


def _reconcile_pending_slot(model: str, actual_tokens: int | None = None) -> bool:
    """Reconcile the oldest reserved sliding-window entry for ``model`` if one exists."""
    return reconcile_model_slot(model, None, actual_tokens=actual_tokens)


def _prune_window(model: str, now_mono: float) -> deque[_WindowEntry]:
    """Drop sliding-window entries older than 60 seconds and return the deque."""
    window = _model_request_window.get(model)
    if window is None:
        window = deque()
        _model_request_window[model] = window
        return window
    cutoff = now_mono - _WINDOW_SECONDS
    while window and window[0].ts <= cutoff:
        window.popleft()
    return window


def _effective_rpm(rpm: int | None) -> int | None:
    if rpm is None:
        return None
    if rpm <= 15:
        return max(1, rpm - 1)
    return max(1, int(rpm * 0.9))


def _effective_tpm(tpm: int | None) -> int | None:
    if tpm is None:
        return None
    return max(1, int(tpm * 0.9))


def _compute_slot_wait_seconds(
    model: str,
    spec: ModelSpec,
    estimated_tokens: int,
    now_mono: float,
) -> float:
    """Return seconds to wait before ``model`` has an RPM and TPM slot available."""
    window = _prune_window(model, now_mono)
    eff_rpm = _effective_rpm(spec.rpm)
    eff_tpm = _effective_tpm(spec.tpm)

    wait_rpm = 0.0
    if eff_rpm is not None and len(window) >= eff_rpm:
        oldest_needed = window[len(window) - eff_rpm]
        wait_rpm = max(0.0, (oldest_needed.ts + _WINDOW_SECONDS) - now_mono)

    wait_tpm = 0.0
    if eff_tpm is not None and window:
        used_tokens = sum(entry.tokens for entry in window)
        needed_tokens = max(0, int(estimated_tokens))
        over_cap = (
            used_tokens + needed_tokens > eff_tpm
            if needed_tokens > 0
            else used_tokens >= eff_tpm
        )
        if over_cap:
            remaining = used_tokens
            for entry in window:
                remaining -= entry.tokens
                wait_tpm = max(0.0, (entry.ts + _WINDOW_SECONDS) - now_mono)
                if (
                    remaining + needed_tokens <= eff_tpm
                    if needed_tokens > 0
                    else remaining < eff_tpm
                ):
                    break

    return max(wait_rpm, wait_tpm)


def _model_tier_key(model: str) -> str:
    if model in PRIMARY_FLASH_LITE_MODELS:
        return "flash_lite"
    if is_gemma4_model(model):
        return "gemma4"
    return "other"


def select_candidates_for_task(
    task: TaskName,
    *,
    profile: LlmProfile,
    estimated_tokens: int = 0,
    pair_verifier_gemma_used: int = 0,
) -> list[str]:
    """Select and order eligible candidates using quota, reserve-floor, and RPM/TPM readiness."""
    _ensure_pacific_day_current()
    lane = profile.lanes.get(task, [])
    if not lane:
        return []

    now_mono = time.monotonic()
    eligible: list[tuple[int, str, float]] = []

    for idx, model in enumerate(lane):
        if is_model_in_cooldown(model):
            continue
        spec = get_model_spec(model, profile)

        if spec.rpd is not None:
            remaining_rpd = spec.rpd - _model_rpd_calls.get(model, 0)
            if remaining_rpd <= 0:
                continue
            if (
                task != "summarizer"
                and profile.summary_rpd_reserve_floor > 0
                and model in PRIMARY_FLASH_LITE_MODELS
                and remaining_rpd <= profile.summary_rpd_reserve_floor
            ):
                continue

        if (
            task == "pair_verifier"
            and profile.pair_verifier_gemma_cap_per_tick > 0
            and is_gemma4_model(model)
            and pair_verifier_gemma_used >= profile.pair_verifier_gemma_cap_per_tick
        ):
            continue

        wait_s = _compute_slot_wait_seconds(model, spec, estimated_tokens, now_mono)
        eligible.append((idx, model, wait_s))

    if not eligible:
        return []

    # Group consecutive eligible models by tier so ready models within a tier interleave
    # before short waits, while long waits spill to the next ready tier.
    ordered: list[str] = []
    waiting_long: list[tuple[float, int, str]] = []

    tier_groups: list[list[tuple[int, str, float]]] = []
    current_key: str | None = None
    for item in eligible:
        key = _model_tier_key(item[1])
        if key != current_key:
            tier_groups.append([item])
            current_key = key
        else:
            tier_groups[-1].append(item)

    for group in tier_groups:
        ready_now = [m for _, m, w in group if w <= 0.0]
        waiting_short = sorted(
            ((w, idx, m) for idx, m, w in group if 0.0 < w <= _SHORT_WAIT_THRESHOLD_S),
            key=lambda t: (t[0], t[1]),
        )
        for idx, m, w in group:
            if w > _SHORT_WAIT_THRESHOLD_S:
                waiting_long.append((w, idx, m))

        ordered.extend(ready_now)
        ordered.extend(m for _, _, m in waiting_short)

    waiting_long.sort(key=lambda t: (t[0], t[1]))
    ordered.extend(m for _, _, m in waiting_long)
    return ordered


async def select_or_wait_candidates_for_task(
    task: TaskName,
    *,
    profile: LlmProfile,
    estimated_tokens: int = 0,
    pair_verifier_gemma_used: int = 0,
    max_cooldown_wait_s: float = 0.0,
    exclude_models: set[str] | frozenset[str] | None = None,
) -> list[str]:
    """Select candidates for ``task``, optionally waiting out short cooldowns with jitter."""
    excluded = set(exclude_models) if exclude_models else set()
    async with _get_state_lock():
        candidates = [
            m
            for m in select_candidates_for_task(
                task,
                profile=profile,
                estimated_tokens=estimated_tokens,
                pair_verifier_gemma_used=pair_verifier_gemma_used,
            )
            if m not in excluded
        ]
        if candidates or max_cooldown_wait_s <= 0.0:
            return candidates

        lane = profile.lanes.get(task, [])
        now_mono = time.monotonic()
        min_remaining: float | None = None
        for model in lane:
            if model in excluded or is_model_daily_exhausted(model):
                continue
            until = _model_cooldown_until.get(model, 0.0)
            rem = until - now_mono
            if rem > 0.0 and (min_remaining is None or rem < min_remaining):
                min_remaining = rem

        if min_remaining is None or min_remaining > max_cooldown_wait_s:
            return []

    jitter = random.uniform(0.15, 0.85)
    logger.info(
        "All %s LLM candidates in cooldown; waiting %.2fs for recovery...",
        task,
        min_remaining + jitter,
    )
    await asyncio.sleep(min_remaining + jitter)
    async with _get_state_lock():
        return [
            m
            for m in select_candidates_for_task(
                task,
                profile=profile,
                estimated_tokens=estimated_tokens,
                pair_verifier_gemma_used=pair_verifier_gemma_used,
            )
            if m not in excluded
        ]


async def acquire_model_slot(
    model: str,
    *,
    spec: ModelSpec,
    estimated_tokens: int = 0,
    max_wait_s: float = 5.0,
) -> str | None:
    """Acquire an RPM/TPM sliding-window slot under lock and return its unique ``slot_id``."""
    deadline = time.monotonic() + max(0.0, float(max_wait_s))
    for _ in range(8):
        async with _get_state_lock():
            _ensure_pacific_day_current()
            if is_model_in_cooldown(model):
                return None
            if spec.rpd is not None and _model_rpd_calls.get(model, 0) >= spec.rpd:
                return None

            now_mono = time.monotonic()
            wait_s = _compute_slot_wait_seconds(model, spec, estimated_tokens, now_mono)
            if wait_s <= 0.0:
                slot_id = uuid.uuid4().hex
                window = _prune_window(model, now_mono)
                window.append(
                    _WindowEntry(
                        slot_id=slot_id,
                        ts=now_mono,
                        tokens=max(0, int(estimated_tokens)),
                        reserved=True,
                    )
                )
                return slot_id
            remaining_budget = deadline - now_mono
            if wait_s > remaining_budget:
                return None
        await asyncio.sleep(wait_s)
    return None


def _record_model_failure_inner(
    model: str,
    *,
    threshold: int,
    cooldown_seconds: float,
) -> bool:
    """Increment failure count for ``model`` and activate cooldown once threshold is hit."""
    failures = _model_consecutive_failures.get(model, 0) + 1
    _model_consecutive_failures[model] = failures
    if failures >= threshold:
        _extend_cooldown(model, cooldown_seconds)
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


def record_model_failure(
    model: str,
    *,
    threshold: int = _DEFAULT_FAILURE_THRESHOLD,
    cooldown_seconds: float = _DEFAULT_COOLDOWN_SECONDS,
    slot_id: str | None = None,
) -> bool:
    """Increment failure count for ``model`` and activate cooldown once threshold is hit."""
    reconcile_model_slot(model, slot_id)
    return _record_model_failure_inner(
        model, threshold=threshold, cooldown_seconds=cooldown_seconds
    )


def record_model_error(
    model: str,
    exc: Exception,
    *,
    spec: ModelSpec | None = None,
    allow_daily_parking: bool = True,
    slot_id: str | None = None,
    request_started_at: float | None = None,
) -> ClassifiedLlmError:
    """Classify ``exc`` and apply error-aware parking or cooldown policy for ``model``."""
    del spec  # Reserved for future per-model error policy tuning.
    reconcile_model_slot(model, slot_id)
    classified = classify_llm_error(exc)

    if classified.kind == "schema":
        logger.debug(
            "LLM model %s schema/validation error (%s); skipping provider cooldown",
            model,
            classified.reason,
        )
        return classified

    now_mono = time.monotonic()
    cooldown_set_at = _model_cooldown_set_at.get(model, 0.0)
    is_stale_wave = (
        request_started_at is not None
        and cooldown_set_at > 0.0
        and request_started_at < cooldown_set_at
        and is_model_in_cooldown(model)
    )

    if not allow_daily_parking and classified.kind in ("daily_quota", "not_found"):
        cooldown_s = 60.0
        if is_stale_wave:
            _extend_cooldown(model, cooldown_s, now_mono=now_mono)
            return classified
        _model_consecutive_failures[model] = _model_consecutive_failures.get(model, 0) + 1
        _extend_cooldown(model, cooldown_s, now_mono=now_mono)
        logger.warning(
            "Proxy LLM model %s hit %s; cooling down %.0fs without daily parking",
            model,
            classified.kind,
            cooldown_s,
        )
        emit(
            LlmCallEvent(
                caller="llm_utils",
                model=model,
                status="cooldown",
                detail=f"proxy {classified.kind}, {cooldown_s:.0f}s cooldown",
            )
        )
        return classified

    if classified.kind == "daily_quota":
        now_utc = datetime.now(UTC)
        midnight_utc = next_pacific_midnight_utc(now_utc)
        if classified.retry_after_s is not None and classified.retry_after_s > 0.0:
            until_utc = max(now_utc + timedelta(seconds=classified.retry_after_s), midnight_utc)
        else:
            until_utc = midnight_utc
        mark_model_daily_exhausted_local(model, until_utc=until_utc)
        _model_cooldown_set_at[model] = max(_model_cooldown_set_at.get(model, 0.0), now_mono)
        _model_consecutive_failures.pop(model, None)
        logger.warning(
            "LLM model %s hit daily quota; parking until %s",
            model,
            until_utc.isoformat(),
        )
        emit(
            LlmCallEvent(
                caller="llm_utils",
                model=model,
                status="cooldown",
                detail=f"daily quota exhausted until {until_utc.isoformat()}",
            )
        )
        return classified

    if classified.kind == "rate_limit":
        raw_delay = classified.retry_after_s if classified.retry_after_s is not None else 30.0
        cooldown_s = max(15.0, min(60.0, raw_delay))
        if is_stale_wave:
            _extend_cooldown(model, cooldown_s, now_mono=now_mono)
            return classified
        _model_consecutive_failures[model] = _model_consecutive_failures.get(model, 0) + 1
        _extend_cooldown(model, cooldown_s, now_mono=now_mono)
        logger.warning(
            "LLM model %s hit rate limit; cooling down %.0fs",
            model,
            cooldown_s,
        )
        emit(
            LlmCallEvent(
                caller="llm_utils",
                model=model,
                status="cooldown",
                detail=f"rate limit, {cooldown_s:.0f}s cooldown",
            )
        )
        return classified

    if classified.kind == "transient":
        if is_stale_wave:
            return classified
        tw = _model_transient_window.setdefault(model, deque())
        cutoff = now_mono - _TRANSIENT_WINDOW_SECONDS
        while tw and tw[0] <= cutoff:
            tw.popleft()
        tw.append(now_mono)
        failures = _model_consecutive_failures.get(model, 0) + 1
        _model_consecutive_failures[model] = failures
        threshold = 1 if is_gemma4_model(model) else 2
        if failures >= threshold:
            step = failures - threshold
            cooldown_s = min(120.0, 45.0 * (2**step))
            _extend_cooldown(model, cooldown_s, now_mono=now_mono)
            logger.warning(
                "LLM model %s transient failure #%d; cooling down %.0fs",
                model,
                failures,
                cooldown_s,
            )
            emit(
                LlmCallEvent(
                    caller="llm_utils",
                    model=model,
                    status="cooldown",
                    detail=f"transient ({failures} failures), {cooldown_s:.0f}s cooldown",
                )
            )
        elif len(tw) >= _TRANSIENT_WINDOW_THRESHOLD:
            _extend_cooldown(model, _TRANSIENT_WINDOW_COOLDOWN_S, now_mono=now_mono)
            logger.warning(
                "LLM model %s hit %d transient failures in %.0fs window; cooling down %.0fs",
                model,
                len(tw),
                _TRANSIENT_WINDOW_SECONDS,
                _TRANSIENT_WINDOW_COOLDOWN_S,
            )
            emit(
                LlmCallEvent(
                    caller="llm_utils",
                    model=model,
                    status="cooldown",
                    detail=(
                        f"transient ({len(tw)} in {_TRANSIENT_WINDOW_SECONDS:.0f}s), "
                        f"{_TRANSIENT_WINDOW_COOLDOWN_S:.0f}s cooldown"
                    ),
                )
            )
        return classified

    if classified.kind == "not_found":
        until_utc = next_pacific_midnight_utc(datetime.now(UTC))
        mark_model_daily_exhausted_local(model, until_utc=until_utc)
        _model_cooldown_set_at[model] = max(_model_cooldown_set_at.get(model, 0.0), now_mono)
        _model_consecutive_failures.pop(model, None)
        logger.warning(
            "LLM model %s returned 404/unavailable; parking until %s",
            model,
            until_utc.isoformat(),
        )
        emit(
            LlmCallEvent(
                caller="llm_utils",
                model=model,
                status="cooldown",
                detail=f"model unavailable (404) until {until_utc.isoformat()}",
            )
        )
        return classified

    if classified.kind == "bad_request":
        if is_stale_wave:
            return classified
        _record_model_failure_inner(model, threshold=3, cooldown_seconds=60.0)
        return classified

    if is_stale_wave:
        return classified
    _record_model_failure_inner(
        model,
        threshold=_DEFAULT_FAILURE_THRESHOLD,
        cooldown_seconds=_DEFAULT_COOLDOWN_SECONDS,
    )
    return classified


def get_cooldown_snapshot() -> dict[str, float]:
    """Return ``{model: remaining_seconds}`` for all cooled-down or daily-parked models."""
    now_mono = time.monotonic()
    now_utc = datetime.now(UTC)
    active: dict[str, float] = {}

    for model, until in list(_model_cooldown_until.items()):
        remaining = until - now_mono
        if remaining > 0.0:
            active[model] = round(remaining, 1)
        else:
            _model_cooldown_until.pop(model, None)
            _model_cooldown_set_at.pop(model, None)
            _model_consecutive_failures.pop(model, None)

    for model, until_utc in list(_model_daily_exhausted_until.items()):
        remaining = (until_utc - now_utc).total_seconds()
        if remaining > 0.0:
            active[model] = max(active.get(model, 0.0), round(remaining, 1))
        else:
            _model_daily_exhausted_until.pop(model, None)

    return active


def record_model_success(
    model: str,
    *,
    prompt_tokens: int = 0,
    completion_tokens: int = 0,
    slot_id: str | None = None,
    request_started_at: float | None = None,
) -> None:
    """Reset cooldown (unless stale) and record RPD and RPM/TPM usage for ``model``."""
    _ensure_pacific_day_current()
    cooldown_set_at = _model_cooldown_set_at.get(model, 0.0)
    is_stale_success = (
        request_started_at is not None
        and cooldown_set_at > 0.0
        and request_started_at < cooldown_set_at
    )
    if not is_stale_success:
        _model_consecutive_failures.pop(model, None)
        _model_cooldown_until.pop(model, None)
        _model_cooldown_set_at.pop(model, None)
        _model_daily_exhausted_until.pop(model, None)

    _model_rpd_calls[model] = _model_rpd_calls.get(model, 0) + 1

    total_tokens = max(0, int(prompt_tokens)) + max(0, int(completion_tokens))
    now_mono = time.monotonic()
    window = _prune_window(model, now_mono)
    if not reconcile_model_slot(model, slot_id, actual_tokens=total_tokens):
        window.append(
            _WindowEntry(
                slot_id=slot_id or uuid.uuid4().hex,
                ts=now_mono,
                tokens=total_tokens,
                reserved=False,
            )
        )


def reset_model_cooldowns() -> None:
    """Clear all per-model failure counters, cooldowns, daily parks, RPD, and RPM/TPM windows."""
    global _model_last_pt_date, _active_quota_scope, _STATE_LOCK, _STATE_LOCK_LOOP
    _model_consecutive_failures.clear()
    _model_cooldown_until.clear()
    _model_cooldown_set_at.clear()
    _model_daily_exhausted_until.clear()
    _model_rpd_calls.clear()
    _model_request_window.clear()
    _model_transient_window.clear()
    _model_last_pt_date = None
    _active_quota_scope = None
    _STATE_LOCK = None
    _STATE_LOCK_LOOP = None


@asynccontextmanager
async def _maybe_savepoint(session: Any) -> AsyncIterator[None]:
    """Use a nested savepoint when supported so DB errors never poison the outer transaction."""
    begin_nested = getattr(session, "begin_nested", None)
    if callable(begin_nested):
        async with begin_nested():
            yield
    else:
        yield


def _log_quota_db_error(session: Any, action: str, exc: Exception) -> None:
    """Escalate session-invalidating DB errors to WARNING; keep savepoint misses at DEBUG."""
    if not getattr(session, "is_active", True):
        logger.warning(
            "Skipping %s after session-invalidating DB error (%s): %s",
            action,
            type(exc).__name__,
            exc,
        )
    else:
        logger.debug("Skipping %s (%s): %s", action, type(exc).__name__, exc)


async def hydrate_model_quota_state(
    session: Any | None,
    *,
    profile_name: str,
    api_key: str,
) -> None:
    """Load Pacific-Time per-model usage/exhaustion from DB without wiping active cooldowns."""
    global _active_quota_scope
    norm_profile = (profile_name or "paid").strip().lower()
    key_fp = compute_key_fingerprint(api_key)
    async with _get_state_lock():
        today_pt = _ensure_pacific_day_current()
        scope = (today_pt, norm_profile, key_fp)
        prev_scope = _active_quota_scope
        if prev_scope is None or (prev_scope[1], prev_scope[2]) != (norm_profile, key_fp):
            # Profile or API key changed: reset all scoped quota and cooldown state.
            _model_rpd_calls.clear()
            _model_daily_exhausted_until.clear()
            _model_cooldown_until.clear()
            _model_cooldown_set_at.clear()
            _model_consecutive_failures.clear()
            _model_request_window.clear()
            _model_transient_window.clear()
            _active_quota_scope = scope
        elif prev_scope[0] != today_pt:
            # PT-midnight rollover with same profile & key: clear RPD only, keep active cooldowns.
            _model_rpd_calls.clear()
            now_utc = datetime.now(UTC)
            for model, until in list(_model_daily_exhausted_until.items()):
                if now_utc >= until:
                    _model_daily_exhausted_until.pop(model, None)
            now_mono = time.monotonic()
            for model, until_mono in list(_model_cooldown_until.items()):
                if now_mono >= until_mono:
                    _model_cooldown_until.pop(model, None)
                    _model_cooldown_set_at.pop(model, None)
                    _model_consecutive_failures.pop(model, None)
            _active_quota_scope = scope

    if session is None:
        return

    try:
        async with _maybe_savepoint(session):
            rows = await load_model_daily_usage(
                session,
                usage_date_pt=today_pt,
                profile=norm_profile,
                key_fingerprint=key_fp,
            )
    except Exception as exc:
        _log_quota_db_error(session, "quota DB hydration", exc)
        return

    now_utc = datetime.now(UTC)
    async with _get_state_lock():
        for model, (calls, exhausted_until) in rows.items():
            _model_rpd_calls[model] = max(_model_rpd_calls.get(model, 0), int(calls))
            if exhausted_until is not None:
                until_utc = (
                    exhausted_until.replace(tzinfo=UTC)
                    if exhausted_until.tzinfo is None
                    else exhausted_until
                )
                if until_utc > now_utc:
                    mark_model_daily_exhausted_local(model, until_utc=until_utc)


async def persist_model_usage_safe(
    session: Any | None,
    *,
    profile_name: str,
    api_key: str,
    model: str,
    prompt_tokens: int,
    completion_tokens: int,
) -> None:
    """Persist per-model Pacific-Time usage to DB, swallowing missing-session/table errors."""
    if session is None:
        return
    today_pt = current_pacific_date()
    norm_profile = (profile_name or "paid").strip().lower()
    key_fp = compute_key_fingerprint(api_key)
    try:
        async with _maybe_savepoint(session):
            await record_model_daily_usage(
                session,
                usage_date_pt=today_pt,
                profile=norm_profile,
                key_fingerprint=key_fp,
                model=model,
                prompt_tokens=max(0, int(prompt_tokens)),
                completion_tokens=max(0, int(completion_tokens)),
            )
    except Exception as exc:
        _log_quota_db_error(session, "quota usage persistence", exc)


async def persist_model_exhausted_safe(
    session: Any | None,
    *,
    profile_name: str,
    api_key: str,
    model: str,
    exhausted_until: datetime,
) -> None:
    """Persist per-model daily-exhaustion lock to DB, swallowing missing-session/table errors."""
    if session is None:
        return
    today_pt = current_pacific_date()
    norm_profile = (profile_name or "paid").strip().lower()
    key_fp = compute_key_fingerprint(api_key)
    until_utc = (
        exhausted_until.replace(tzinfo=UTC)
        if exhausted_until.tzinfo is None
        else exhausted_until
    )
    try:
        async with _maybe_savepoint(session):
            await mark_model_daily_exhausted(
                session,
                usage_date_pt=today_pt,
                profile=norm_profile,
                key_fingerprint=key_fp,
                model=model,
                exhausted_until=until_utc,
            )
    except Exception as exc:
        _log_quota_db_error(session, "quota exhaustion persistence", exc)


def should_omit_temperature(model: str) -> bool:
    """Return True for Gemini 3+ and 4+ models that warn or reject temperatures below 1.0."""
    lowered = (model or "").lower()
    return (
        "gemini-3." in lowered
        or "gemini-3-" in lowered
        or "gemini-4." in lowered
        or "gemini-4-" in lowered
    )


def build_llm_request_kwargs(
    model: str,
    *,
    spec: ModelSpec,
    api_key: str,
    messages: Sequence[dict[str, Any]],
    default_timeout: float,
    temperature: float | None = None,
    max_tokens: int | None = None,
    api_base: str | None = None,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build safe LiteLLM/Instructor request kwargs enforcing per-model parameter rules."""
    kwargs: dict[str, Any] = {}
    if extra:
        kwargs.update(extra)

    kwargs["model"] = model
    kwargs["api_key"] = api_key
    kwargs["messages"] = list(messages)
    kwargs["timeout"] = max(default_timeout, spec.timeout_s)
    kwargs["max_retries"] = 0
    # Disable LiteLLM/OpenAI SDK retries so outer wait_for stays exact.
    kwargs["num_retries"] = 0
    if api_base and "api_base" not in kwargs:
        cleaned_base = api_base.strip()
        if cleaned_base:
            kwargs["api_base"] = cleaned_base

    omit_temp = spec.omit_temperature or should_omit_temperature(model)
    if omit_temp:
        kwargs.pop("temperature", None)
    elif temperature is not None:
        kwargs["temperature"] = temperature

    omit_max_tok = spec.omit_max_tokens or is_gemma4_model(model)
    if omit_max_tok:
        kwargs.pop("max_tokens", None)
    elif max_tokens is not None:
        kwargs["max_tokens"] = max_tokens

    omit_thinking = spec.omit_thinking_params or is_gemma4_model(model)
    if omit_thinking:
        kwargs.pop("reasoning_effort", None)
        kwargs.pop("thinking", None)

    return kwargs


_MARKDOWN_JSON_FENCE_RE = re.compile(
    r"^\s*```(?:json)?\s*\r?\n?(.*?)\r?\n?\s*```\s*$",
    re.DOTALL | re.IGNORECASE,
)


def strip_json_markdown_fences(raw_text: str) -> str:
    """Strip an outer markdown code fence (```json ... ```) from LLM JSON output."""
    text = (raw_text or "").strip()
    match = _MARKDOWN_JSON_FENCE_RE.match(text)
    if match:
        return match.group(1).strip()
    return text


def resolve_instructor_mode(
    configured_mode: str | None,
    profile: LlmProfile,
) -> str | None:
    """Resolve effective Instructor mode name from config override and active profile."""
    cleaned = (configured_mode or "").strip().lower()
    if not cleaned or cleaned == "auto":
        return profile.default_instructor_mode
    if cleaned in ("tools", "json", "md_json"):
        return cleaned
    return profile.default_instructor_mode


def build_instructor_client(
    instructor_module: Any,
    acompletion_fn: Any,
    *,
    mode_name: str | None,
) -> Any:
    """Build an Instructor client, passing ``mode=`` only when explicitly selected."""
    if mode_name is None:
        return instructor_module.from_litellm(acompletion_fn)
    mode_map = {
        "tools": instructor_module.Mode.TOOLS,
        "json": instructor_module.Mode.JSON,
        "md_json": instructor_module.Mode.MD_JSON,
    }
    mode = mode_map.get(mode_name)
    if mode is None:
        return instructor_module.from_litellm(acompletion_fn)
    return instructor_module.from_litellm(acompletion_fn, mode=mode)


def get_quota_snapshot(profile: LlmProfile) -> dict[str, dict[str, Any]]:
    """Return per-model RPD, RPM, TPM, and cooldown/parked telemetry for ``profile``."""
    _ensure_pacific_day_current()
    now_mono = time.monotonic()
    now_utc = datetime.now(UTC)
    snapshot: dict[str, dict[str, Any]] = {}

    for model, spec in profile.models.items():
        window = _prune_window(model, now_mono)
        rpm_used = len(window)
        tpm_used = sum(entry.tokens for entry in window)
        rpd_used = _model_rpd_calls.get(model, 0)
        exhausted = is_model_daily_exhausted(model, now_utc=now_utc)
        exhausted_until = _model_daily_exhausted_until.get(model) if exhausted else None
        cd_until = _model_cooldown_until.get(model, 0.0)
        cd_remaining = round(max(0.0, cd_until - now_mono), 1) if cd_until > now_mono else 0.0

        snapshot[model] = {
            "rpd_used": rpd_used,
            "rpd_limit": spec.rpd,
            "rpm_used": rpm_used,
            "rpm_limit": spec.rpm,
            "tpm_used": tpm_used,
            "tpm_limit": spec.tpm,
            "daily_exhausted": exhausted,
            "exhausted_until": exhausted_until.isoformat() if exhausted_until else None,
            "cooldown_remaining_s": cd_remaining,
            "in_cooldown": exhausted or cd_remaining > 0.0,
        }

    return snapshot
