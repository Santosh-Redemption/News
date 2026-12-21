"""Alert normalization, priority scoring, multi-district geocoding, and optional LLM translation."""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db.models import AlertSource
from app.db.repositories import get_today_llm_spend_usd, record_llm_usage
from app.pipeline.alerts import (
    BST,
    RawAlertItem,
    normalize_certainty,
    normalize_severity,
    normalize_urgency,
)
from app.pipeline.geocoder import GeoGazetteer
from app.pipeline.llm_profiles import ModelSpec, get_llm_profile, get_model_spec
from app.pipeline.llm_utils import (
    acquire_model_slot,
    build_instructor_client,
    build_llm_request_kwargs,
    estimate_messages_tokens,
    get_model_daily_exhausted_until,
    persist_model_exhausted_safe,
    persist_model_usage_safe,
    reconcile_model_slot,
    record_model_error,
    record_model_success,
    resolve_instructor_mode,
    select_candidates_for_task,
    select_or_wait_candidates_for_task,
    strip_json_markdown_fences,
)
from app.pipeline.normalize import normalize_bangla
from app.worker_telemetry import LlmCallEvent, emit

logger = logging.getLogger(__name__)
_DEFAULT_SELECT_CANDIDATES_FOR_TASK = select_candidates_for_task

_BANGLA_SCRIPT_RE = re.compile(r"[\u0980-\u09ff]")
_LATIN_LETTER_RE = re.compile(r"[A-Za-z]")
_HAOR_DISTRICT_IDS: tuple[str, ...] = (
    "BD6090",  # Sunamganj
    "BD6091",  # Sylhet
    "BD6036",  # Habiganj
    "BD6058",  # Moulvibazar
    "BD3048",  # Kishoreganj
    "BD4572",  # Netrakona
    "BD2012",  # Brahmanbaria
)
_FALLBACK_INPUT_PRICE_PER_1M = 0.15
_FALLBACK_OUTPUT_PRICE_PER_1M = 0.60

_USF_PARAM_BN: dict[int, str] = {
    1: "বৃষ্টিপাত",
    9: "দমকা হাওয়া",
    21: "তাপপ্রবাহ",
    22: "শৈত্যপ্রবাহ",
}
_USF_CATEGORY_BN: dict[str, str] = {
    "light": "হালকা",
    "mild": "মৃদু",
    "moderate": "মাঝারি",
    "moderately heavy": "মাঝারি থেকে ভারী",
    "heavy": "ভারী",
    "very heavy": "অতি ভারী",
    "severe": "তীব্র",
    "very severe": "অতি তীব্র",
    "extreme": "চরম",
}


class _TranslatedAlertItem(BaseModel):
    id: str
    headline: str = ""
    summary: str = ""
    instruction: str | None = None


class _TranslatedAlertBatch(BaseModel):
    items: list[_TranslatedAlertItem] = Field(default_factory=list)


def _point_wkt(coords: tuple[float, float] | None) -> str | None:
    """Format (lon, lat) tuple as EWKT point for GeoAlchemy2."""
    if coords is None:
        return None
    lon, lat = coords
    return f"SRID=4326;POINT({lon} {lat})"


def _ensure_utc(dt: datetime | None, *, default: datetime | None = None) -> datetime | None:
    """Normalize datetime to timezone-aware UTC (treating naive values as Asia/Dhaka)."""
    if dt is None:
        return default
    aware = dt if dt.tzinfo is not None else dt.replace(tzinfo=BST)
    return aware.astimezone(UTC)


def compute_is_high_priority(severity: str, urgency: str, priority_tier: int) -> bool:
    """Return True for severe/extreme alerts or tier-1 immediate/expected non-minor alerts."""
    sev = (severity or "").strip().lower()
    urg = (urgency or "").strip().lower()
    if sev in {"extreme", "severe"}:
        return True
    if sev == "minor":
        return False
    return priority_tier == 1 and urg in {"immediate", "expected"}


def normalize_and_geocode_alert(
    raw: RawAlertItem,
    source: AlertSource,
    gazetteer: GeoGazetteer,
) -> dict[str, Any]:
    """Normalize a RawAlertItem into a DB-ready Alert upsert payload with geocoding."""
    now_utc = datetime.now(UTC)
    raw_payload = dict(raw.raw_payload or {})
    cfg = source.adapter_config or {}

    title_norm = normalize_bangla(raw.title or "") or normalize_bangla(source.name_en)
    summary_norm = normalize_bangla(raw.summary or "") or title_norm
    instr_norm = normalize_bangla(raw.instruction) if raw.instruction else None
    if instr_norm == "":
        instr_norm = None

    headline_en = normalize_bangla(str(raw_payload.get("headline_en") or "")) or title_norm
    headline_bn = normalize_bangla(str(raw_payload.get("headline_bn") or "")) or title_norm
    summary_en = normalize_bangla(str(raw_payload.get("summary_en") or "")) or summary_norm
    summary_bn = normalize_bangla(str(raw_payload.get("summary_bn") or "")) or summary_norm
    instruction_en = (
        normalize_bangla(str(raw_payload.get("instruction_en") or ""))
        if raw_payload.get("instruction_en")
        else instr_norm
    )
    instruction_bn = (
        normalize_bangla(str(raw_payload.get("instruction_bn") or ""))
        if raw_payload.get("instruction_bn")
        else instr_norm
    )

    severity = normalize_severity(raw.severity, source.default_severity)
    urgency_default = "expected" if source.priority_tier == 1 else "unknown"
    urgency = normalize_urgency(raw.urgency, urgency_default)
    certainty = normalize_certainty(raw.certainty, "unknown")
    is_high_priority = compute_is_high_priority(severity, urgency, int(source.priority_tier))

    area_tokens = [
        normalize_bangla(str(area))
        for area in (raw.area_names or [])
        if str(area).strip()
    ]
    area_text = ", ".join(dict.fromkeys(a for a in area_tokens if a))
    geo_title = f"{title_norm} — {area_text}" if area_text else title_norm
    geo_body = f"{area_text}\n{summary_norm}".strip() if area_text else summary_norm
    default_district_id = raw_payload.get("explicit_district_id") or cfg.get("default_district_id")

    geo_res = gazetteer.geocode(
        geo_title,
        geo_body,
        language=source.language,
        outlet_district_id=str(default_district_id) if default_district_id else None,
    )

    affected_ids = list(dict.fromkeys(d for d in geo_res.extracted_district_ids if d))
    if not affected_ids:
        combined_geo_lower = f"{geo_title}\n{geo_body}".lower()
        if "haor" in combined_geo_lower or "হাওর" in combined_geo_lower:
            affected_ids = [d_id for d_id in _HAOR_DISTRICT_IDS if d_id in gazetteer.districts]

    primary_district_id = geo_res.district_id
    if primary_district_id and primary_district_id not in affected_ids:
        affected_ids.insert(0, primary_district_id)
    elif primary_district_id is None and affected_ids:
        primary_district_id = affected_ids[0]

    if raw.coordinates is not None:
        coords: tuple[float, float] | None = (
            float(raw.coordinates[0]),
            float(raw.coordinates[1]),
        )
        location_precision = "Exact"
    else:
        coords = geo_res.coordinates
        raw_precision = geo_res.location_precision
        if raw_precision == "Upazila":
            location_precision = "District-wide"
        elif raw_precision in {"Exact", "District-wide", "National"}:
            location_precision = raw_precision
        else:
            location_precision = "National"

        if location_precision == "National" and affected_ids:
            dist_coords = [
                gazetteer.districts[d_id].dc_coordinates
                for d_id in affected_ids
                if d_id in gazetteer.districts
            ]
            if dist_coords:
                coords = (
                    sum(c[0] for c in dist_coords) / len(dist_coords),
                    sum(c[1] for c in dist_coords) / len(dist_coords),
                )
                location_precision = "District-wide"

    if location_precision == "National" and raw.coordinates is None:
        primary_district_id = None
        coords = None

    template_meta = raw_payload.get("template_meta")
    if isinstance(template_meta, dict) and template_meta.get("kind") in {"usf_bmd", "usgs_quake"}:
        rendered = _render_deterministic_alert_bn(
            template_meta,
            gazetteer=gazetteer,
            primary_district_id=primary_district_id,
        )
        if rendered is not None:
            tmpl_hl_bn, tmpl_sum_bn = rendered
            if not raw_payload.get("headline_bn") and tmpl_hl_bn and tmpl_hl_bn != headline_en:
                headline_bn = tmpl_hl_bn
            if not raw_payload.get("summary_bn") and tmpl_sum_bn and tmpl_sum_bn != summary_en:
                summary_bn = tmpl_sum_bn

    issued_at = _ensure_utc(raw.issued_at, default=now_utc) or now_utc
    expires_at = _ensure_utc(raw.expires_at, default=None)
    is_active = expires_at is None or expires_at > now_utc

    return {
        "source_id": source.id,
        "external_id": str(raw.external_id),
        "alert_category": source.alert_category,
        "severity": severity,
        "urgency": urgency,
        "certainty": certainty,
        "is_high_priority": is_high_priority,
        "headline_en": headline_en,
        "headline_bn": headline_bn,
        "summary_en": summary_en,
        "summary_bn": summary_bn,
        "instruction_en": instruction_en or None,
        "instruction_bn": instruction_bn or None,
        "source_url": raw.source_url or source.source_url,
        "affected_district_ids": affected_ids,
        "primary_district_id": primary_district_id,
        "location_precision": location_precision,
        "geom": _point_wkt(coords),
        "issued_at": issued_at,
        "expires_at": expires_at,
        "is_active": is_active,
        "raw_payload": raw_payload,
    }


def _resolve_district_bn(
    gazetteer: GeoGazetteer,
    district_id: str | None,
    fallback_name: str = "",
) -> tuple[str, bool]:
    """Return ``(district_bn, resolved_from_gazetteer)`` from ``gazetteer.districts``."""
    cleaned_id = str(district_id or "").strip()
    entry = gazetteer.districts.get(cleaned_id) if cleaned_id else None
    if entry is not None:
        raw_bn = getattr(entry, "name_bn", None) or getattr(entry, "name_bn_norm", None) or ""
        name_bn = normalize_bangla(str(raw_bn).strip())
        if name_bn:
            return name_bn, True
    fb = normalize_bangla(fallback_name.strip())
    return (fb or "বাংলাদেশ"), False


def _fmt_metric_bn(label: str, val: Any, unit_suffix: str) -> str | None:
    """Format one numeric metric in Bangla if present."""
    if val is None or str(val).strip() == "":
        return None
    return f"{label} {val}{unit_suffix}"


def _render_deterministic_alert_bn(
    template_meta: dict[str, Any],
    *,
    gazetteer: GeoGazetteer,
    primary_district_id: str | None,
) -> tuple[str, str] | None:
    """Render deterministic Bangla ``(headline_bn, summary_bn)`` for BMD/USGS alerts."""
    kind = str(template_meta.get("kind") or "").strip()
    if kind == "usf_bmd":
        raw_param = template_meta.get("param_id")
        try:
            param_id = int(raw_param) if raw_param is not None else -1
        except (TypeError, ValueError):
            param_id = -1
        hazard_bn = _USF_PARAM_BN.get(param_id, "আবহাওয়া")

        cat_raw = normalize_bangla(str(template_meta.get("category") or "").strip())
        cat_bn = _USF_CATEGORY_BN.get(cat_raw.lower(), cat_raw)
        hazard_phrase = f"{cat_bn} {hazard_bn}".strip() if cat_bn else hazard_bn

        district_id = str(
            template_meta.get("explicit_district_id") or primary_district_id or ""
        ).strip()
        district_bn, _ = _resolve_district_bn(
            gazetteer,
            district_id,
            fallback_name=str(template_meta.get("district") or ""),
        )

        headline_bn = normalize_bangla(f"{hazard_phrase} সতর্কতা — {district_bn}")

        step_start = str(template_meta.get("step_start") or "").strip()
        step_end = str(template_meta.get("step_end") or step_start).strip()
        period_part = (
            f" ({step_start} থেকে {step_end})"
            if step_start and step_end
            else (f" ({step_start or step_end})" if (step_start or step_end) else "")
        )

        unit = normalize_bangla(str(template_meta.get("unit") or "").strip())
        unit_suffix = f" {unit}" if unit else ""
        metric_parts = [
            part
            for part in (
                _fmt_metric_bn("সর্বনিম্ন", template_meta.get("val_min"), unit_suffix),
                _fmt_metric_bn("গড়", template_meta.get("val_avg"), unit_suffix),
                _fmt_metric_bn("সর্বোচ্চ", template_meta.get("val_max"), unit_suffix),
            )
            if part
        ]
        thr_part = _fmt_metric_bn("সীমা", template_meta.get("threshold"), unit_suffix)
        detail_parts = []
        if metric_parts:
            detail_parts.append(", ".join(metric_parts))
        if thr_part:
            detail_parts.append(thr_part)
        metrics_clause = f" ({'; '.join(detail_parts)})" if detail_parts else ""

        summary_bn = normalize_bangla(
            f"বাংলাদেশ আবহাওয়া অধিদপ্তরের পূর্বাভাস{period_part} অনুযায়ী "
            f"{district_bn} জেলায় {hazard_phrase} সতর্কতা জারি করা হয়েছে{metrics_clause}।"
        )
        return headline_bn, summary_bn

    if kind == "usgs_quake":
        raw_mag = template_meta.get("mag")
        try:
            mag_val = float(raw_mag) if raw_mag is not None else None
        except (TypeError, ValueError):
            mag_val = None
        raw_depth = template_meta.get("depth_km")
        try:
            depth_val = float(raw_depth) if raw_depth is not None else None
        except (TypeError, ValueError):
            depth_val = None
        place = normalize_bangla(str(template_meta.get("place") or "").strip())

        district_bn, resolved_dist = _resolve_district_bn(
            gazetteer,
            primary_district_id,
            fallback_name=place,
        )
        loc_label = district_bn if resolved_dist else (place or "বাংলাদেশ অঞ্চল")

        if mag_val is not None:
            mag_str = f"{mag_val:.1f}"
            headline_bn = normalize_bangla(f"{mag_str} মাত্রার ভূমিকম্প — {loc_label}")
        else:
            headline_bn = normalize_bangla(f"ভূমিকম্প সতর্কতা — {loc_label}")

        place_desc = place or loc_label
        if resolved_dist and place and district_bn not in place:
            place_desc = f"{place} ({district_bn})"
        depth_clause = (
            f" এবং এর গভীরতা ছিল {depth_val:.1f} কিমি" if depth_val is not None else ""
        )
        if mag_val is not None:
            summary_bn = normalize_bangla(
                f"{place_desc} এলাকায় {mag_val:.1f} মাত্রার ভূমিকম্প অনুভূত হয়েছে{depth_clause}।"
            )
        else:
            summary_bn = normalize_bangla(
                f"{place_desc} এলাকায় ভূমিকম্প রেকর্ড করা হয়েছে{depth_clause}।"
            )
        return headline_bn, summary_bn

    return None


def _payload_needs_translation(payload: dict[str, Any]) -> bool:
    """Return True when headline, summary, or instruction fields are mirrored text."""
    return (
        payload["headline_en"] == payload["headline_bn"]
        or payload["summary_en"] == payload["summary_bn"]
        or (
            bool(payload.get("instruction_en"))
            and payload.get("instruction_en") == payload.get("instruction_bn")
        )
    )


def _detect_translation_direction(
    payload: dict[str, Any],
    default_source_language: str,
) -> tuple[str, str]:
    """Return ``(src_lang, target_lang)`` using majority Bangla script count."""
    sample_parts: list[str] = []
    if payload.get("headline_en") == payload.get("headline_bn"):
        sample_parts.append(str(payload.get("headline_en") or ""))
    if payload.get("summary_en") == payload.get("summary_bn"):
        sample_parts.append(str(payload.get("summary_en") or ""))
    if (
        payload.get("instruction_en")
        and payload.get("instruction_en") == payload.get("instruction_bn")
    ):
        sample_parts.append(str(payload.get("instruction_en") or ""))
    sample = " ".join(sample_parts) or (
        f"{payload.get('headline_en', '')} {payload.get('summary_en', '')}"
    )

    bn_count = len(_BANGLA_SCRIPT_RE.findall(sample))
    latin_count = len(_LATIN_LETTER_RE.findall(sample))
    if bn_count > latin_count:
        src_lang = "bn"
    elif latin_count > bn_count:
        src_lang = "en"
    else:
        src_lang = "bn" if default_source_language == "bn" else "en"
    target_lang = "en" if src_lang == "bn" else "bn"
    return src_lang, target_lang


def _estimate_alert_item_chars(payload: dict[str, Any], src_lang: str) -> int:
    """Return serialized JSON character cost of one alert item in a batch payload."""
    return len(
        json.dumps(
            {
                "id": "00",
                "headline": payload[f"headline_{src_lang}"],
                "summary": payload[f"summary_{src_lang}"],
                "instruction": payload.get(f"instruction_{src_lang}"),
            },
            ensure_ascii=False,
        )
    )


def _effective_batch_limits(
    spec: ModelSpec,
    *,
    caller_max_items: int | None,
    caller_max_chars: int | None,
) -> tuple[int, int]:
    """Resolve effective ``(max_items, max_chars)`` enforcing compact-TPM caps."""
    is_compact_tpm = spec.tpm is not None and spec.tpm <= 32_000
    if caller_max_items is None:
        max_items = spec.alert_max_batch_items
    elif is_compact_tpm:
        max_items = min(caller_max_items, spec.alert_max_batch_items)
    else:
        max_items = caller_max_items

    if caller_max_chars is None:
        max_chars = spec.alert_max_batch_chars
    elif is_compact_tpm:
        max_chars = min(caller_max_chars, spec.alert_max_batch_chars)
    else:
        max_chars = caller_max_chars

    return max(1, max_items), max(1, max_chars)


def _slice_alert_batch(
    pending: Sequence[dict[str, Any]],
    src_lang: str,
    *,
    max_items: int,
    max_chars: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Slice leading items fitting within ``(max_items, max_chars)`` (always >= 1 item)."""
    batch: list[dict[str, Any]] = []
    current_chars = 2  # JSON array brackets "[]"
    for idx, payload in enumerate(pending):
        item_chars = _estimate_alert_item_chars(payload, src_lang) + (2 if batch else 0)
        if batch and (len(batch) >= max_items or current_chars + item_chars > max_chars):
            return batch, list(pending[idx:])
        batch.append(payload)
        current_chars += item_chars
    return batch, []


def _build_batch_messages(
    batch: Sequence[dict[str, Any]],
    *,
    src_lang: str,
    target_name: str,
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Build ``(by_id, batch_inputs, messages)`` for one alert translation batch."""
    by_id: dict[str, dict[str, Any]] = {}
    batch_inputs: list[dict[str, Any]] = []
    for idx, payload in enumerate(batch):
        item_id = str(idx)
        by_id[item_id] = payload
        batch_inputs.append(
            {
                "id": item_id,
                "headline": payload[f"headline_{src_lang}"],
                "summary": payload[f"summary_{src_lang}"],
                "instruction": payload.get(f"instruction_{src_lang}"),
            }
        )
    messages = [
        {
            "role": "system",
            "content": (
                "Translate every official public safety alert in the JSON array into "
                f"concise {target_name}. Return items preserving each item's exact 'id' "
                "with translated headline, summary, and instruction (string or null). "
                "Preserve all numbers, dates, and place names accurately."
            ),
        },
        {"role": "user", "content": json.dumps(batch_inputs, ensure_ascii=False)},
    ]
    return by_id, batch_inputs, messages


def _apply_translated_batch(
    parsed: _TranslatedAlertBatch,
    by_id: dict[str, dict[str, Any]],
    *,
    src_lang: str,
    target_lang: str,
) -> set[str]:
    """Apply translated alert fields in place and return matched item IDs."""
    applied_ids: set[str] = set()
    for tr_item in getattr(parsed, "items", []) or []:
        item_id = str(getattr(tr_item, "id", "") or "").strip()
        target_payload = by_id.get(item_id)
        if target_payload is None:
            continue
        tr_headline = normalize_bangla(str(getattr(tr_item, "headline", "") or ""))
        tr_summary = normalize_bangla(str(getattr(tr_item, "summary", "") or ""))
        tr_instr_raw = getattr(tr_item, "instruction", None)
        tr_instr = normalize_bangla(str(tr_instr_raw)) if tr_instr_raw else None
        applied_field = False
        if tr_headline:
            target_payload[f"headline_{target_lang}"] = tr_headline
            applied_field = True
        if tr_summary:
            target_payload[f"summary_{target_lang}"] = tr_summary
            applied_field = True
        if target_payload.get(f"instruction_{src_lang}") and tr_instr:
            target_payload[f"instruction_{target_lang}"] = tr_instr
            applied_field = True
        if applied_field:
            applied_ids.add(item_id)
    return applied_ids


async def maybe_translate_alert_payload(
    session: AsyncSession,
    payload: dict[str, Any],
    *,
    source_language: str = "en",
) -> dict[str, Any]:
    """Optionally translate mirrored single-language fields when LLM_API_KEY & profile allow."""
    api_key = settings.LLM_API_KEY.strip()
    if not api_key:
        return payload

    if not _payload_needs_translation(payload):
        return payload

    src_lang, target_lang = _detect_translation_direction(payload, source_language)
    target_name = "English" if target_lang == "en" else "Bangla"

    try:
        src_headline = payload[f"headline_{src_lang}"]
        src_summary = payload[f"summary_{src_lang}"]
        src_instruction = payload.get(f"instruction_{src_lang}")

        prompt_obj = {
            "headline": src_headline,
            "summary": src_summary,
            "instruction": src_instruction,
        }
        messages = [
            {
                "role": "system",
                "content": (
                    "Translate the official public safety alert JSON into concise "
                    f"{target_name}. Return valid JSON with keys: headline, summary, "
                    "instruction (string or null). Preserve all numbers, dates, and "
                    "place names accurately."
                ),
            },
            {"role": "user", "content": json.dumps(prompt_obj, ensure_ascii=False)},
        ]
        estimated_tokens = estimate_messages_tokens(messages)
        profile = get_llm_profile(
            settings.LLM_PROFILE,
            settings.CLOUD_LLM_MODEL,
            task_models=settings.llm_task_models,
        )
        candidate_models = select_candidates_for_task(
            "alert_single",
            profile=profile,
            estimated_tokens=estimated_tokens,
        )
        if not candidate_models:
            lane_models = profile.lanes.get("alert_single") or [settings.CLOUD_LLM_MODEL]
            emit(
                LlmCallEvent(
                    caller="alert_bilingual",
                    model=lane_models[0],
                    status="cooldown",
                    items=1,
                    detail="no_candidates",
                )
            )
            return payload

        if profile.enforce_usd_budget:
            today_spend = await get_today_llm_spend_usd(session)
            if today_spend >= settings.DAILY_LLM_BUDGET_USD:
                emit(
                    LlmCallEvent(
                        caller="alert_bilingual",
                        model=candidate_models[0],
                        status="budget_skip",
                        items=1,
                        detail=f"${today_spend:.4f} >= ${settings.DAILY_LLM_BUDGET_USD:.2f}",
                    )
                )
                return payload

        import litellm

        litellm.drop_params = True
        api_base = settings.effective_llm_api_base

        resp: Any = None
        parsed: dict[str, Any] | None = None
        last_exc: Exception | None = None
        used_model: str = ""
        used_slot_id: str | None = None
        used_req_started_at: float | None = None
        for candidate_model in candidate_models:
            spec = get_model_spec(candidate_model, profile)
            slot_id = await acquire_model_slot(
                candidate_model,
                spec=spec,
                estimated_tokens=estimated_tokens,
            )
            if not slot_id:
                continue

            llm_kwargs = build_llm_request_kwargs(
                candidate_model,
                spec=spec,
                api_key=api_key,
                messages=messages,
                default_timeout=12,
                temperature=0.1,
                api_base=api_base,
                extra={"response_format": {"type": "json_object"}},
            )
            req_started_at = time.monotonic()
            try:
                candidate_resp = await asyncio.wait_for(
                    litellm.acompletion(**llm_kwargs),
                    timeout=float(llm_kwargs["timeout"]) + 2.0,
                )
                content = candidate_resp.choices[0].message.content  # type: ignore[union-attr]
                candidate_parsed = json.loads(strip_json_markdown_fences(str(content)))
                if not isinstance(candidate_parsed, dict):
                    raise ValueError("Alert translation response JSON must be an object")
                resp = candidate_resp
                parsed = candidate_parsed
                used_model = candidate_model
                used_slot_id = slot_id
                used_req_started_at = req_started_at
                break
            except Exception as exc:
                last_exc = exc
                classified = record_model_error(
                    candidate_model,
                    exc,
                    spec=spec,
                    allow_daily_parking=profile.allow_daily_parking,
                    slot_id=slot_id,
                    request_started_at=req_started_at,
                )
                if profile.allow_daily_parking and classified.kind in ("daily_quota", "not_found"):
                    until_utc = get_model_daily_exhausted_until(candidate_model)
                    if until_utc is not None:
                        await persist_model_exhausted_safe(
                            session,
                            profile_name=profile.name,
                            api_key=api_key,
                            model=candidate_model,
                            exhausted_until=until_utc,
                        )
                emit(
                    LlmCallEvent(
                        caller="alert_bilingual",
                        model=candidate_model,
                        status="error",
                        items=1,
                        detail=str(exc) or type(exc).__name__,
                    )
                )
                logger.warning(
                    "Alert bilingual translation failed for %s: %s",
                    candidate_model,
                    exc,
                )

        if resp is None or parsed is None:
            emit(
                LlmCallEvent(
                    caller="alert_bilingual",
                    model=candidate_models[0],
                    status="fallback",
                    items=1,
                    detail=str(last_exc) if last_exc is not None else "offline_fallback",
                )
            )
            logger.warning(
                "Alert bilingual translation failed; keeping offline text: %s",
                last_exc,
            )
            return payload

        usage = getattr(resp, "usage", None)
        prompt_tokens = int(getattr(usage, "prompt_tokens", 0) or 0)
        completion_tokens = int(getattr(usage, "completion_tokens", 0) or 0)
        active_model = used_model or candidate_models[0]
        record_model_success(
            active_model,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            slot_id=used_slot_id,
            request_started_at=used_req_started_at,
        )
        await persist_model_usage_safe(
            session,
            profile_name=profile.name,
            api_key=api_key,
            model=active_model,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
        )
        try:
            cost_usd = float(litellm.completion_cost(completion_response=resp))
        except Exception:
            cost_usd = (
                (prompt_tokens * _FALLBACK_INPUT_PRICE_PER_1M)
                + (completion_tokens * _FALLBACK_OUTPUT_PRICE_PER_1M)
            ) / 1_000_000.0
        try:
            begin_nested = getattr(session, "begin_nested", None)
            if callable(begin_nested):
                async with begin_nested():
                    await record_llm_usage(
                        session,
                        prompt_tokens=prompt_tokens,
                        completion_tokens=completion_tokens,
                        cost_usd=cost_usd,
                    )
            else:
                await record_llm_usage(
                    session,
                    prompt_tokens=prompt_tokens,
                    completion_tokens=completion_tokens,
                    cost_usd=cost_usd,
                )
        except Exception as exc:
            logger.warning("Failed to record alert translation usage: %s", exc)
        emit(
            LlmCallEvent(
                caller="alert_bilingual",
                model=active_model,
                status="ok",
                items=1,
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                cost_usd=cost_usd,
            )
        )

        tr_headline = normalize_bangla(str(parsed.get("headline") or ""))
        tr_summary = normalize_bangla(str(parsed.get("summary") or ""))
        tr_instr_raw = parsed.get("instruction")
        tr_instr = normalize_bangla(str(tr_instr_raw)) if tr_instr_raw else None

        if tr_headline:
            payload[f"headline_{target_lang}"] = tr_headline
        if tr_summary:
            payload[f"summary_{target_lang}"] = tr_summary
        if src_instruction and tr_instr:
            payload[f"instruction_{target_lang}"] = tr_instr
    except Exception as exc:
        logger.warning("Alert bilingual translation failed; keeping offline text: %s", exc)

    return payload


async def maybe_translate_alert_batch(
    session: AsyncSession,
    payloads: list[dict[str, Any]],
    *,
    source_language: str = "en",
    max_batch_items: int | None = None,
    max_batch_chars: int | None = None,
    timeout: float = 22.0,
) -> list[dict[str, Any]]:
    """Batch-translate untranslated alert payloads with model-adaptive slicing and re-slicing."""
    if not payloads:
        return payloads

    api_key = settings.LLM_API_KEY.strip()
    if not api_key:
        return payloads

    grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for payload in payloads:
        if not _payload_needs_translation(payload):
            continue
        direction = _detect_translation_direction(payload, source_language)
        grouped.setdefault(direction, []).append(payload)

    if not grouped:
        return payloads

    owns_tx = isinstance(session, AsyncSession) and not session.in_transaction()

    profile = get_llm_profile(
        settings.LLM_PROFILE,
        settings.CLOUD_LLM_MODEL,
        task_models=settings.llm_task_models,
    )

    async def _pick_alert_candidates(
        *, estimated_tokens: int = 0, exclude_models: set[str] | None = None
    ) -> list[str]:
        if (
            select_candidates_for_task is _DEFAULT_SELECT_CANDIDATES_FOR_TASK
            and profile.summary_cooldown_wait_cap_s > 0.0
        ):
            return await select_or_wait_candidates_for_task(
                "alert_batch",
                profile=profile,
                estimated_tokens=estimated_tokens,
                max_cooldown_wait_s=profile.summary_cooldown_wait_cap_s,
                exclude_models=exclude_models,
            )
        excluded = exclude_models or set()
        return [
            m
            for m in select_candidates_for_task(
                "alert_batch",
                profile=profile,
                estimated_tokens=estimated_tokens,
            )
            if m not in excluded
        ]

    initial_candidates = await _pick_alert_candidates()
    if not initial_candidates:
        return payloads

    if profile.enforce_usd_budget:
        try:
            today_spend = await get_today_llm_spend_usd(session)
            if owns_tx and session.in_transaction():
                await session.commit()
            if today_spend >= settings.DAILY_LLM_BUDGET_USD:
                emit(
                    LlmCallEvent(
                        caller="alert_batch",
                        model=initial_candidates[0],
                        status="budget_skip",
                        items=len(payloads),
                        detail=f"${today_spend:.4f} >= ${settings.DAILY_LLM_BUDGET_USD:.2f}",
                    )
                )
                return payloads
        except Exception as exc:
            logger.warning(
                "Alert batch translation budget check failed; keeping offline text: %s",
                exc,
            )
            return payloads

    import instructor
    import litellm

    litellm.drop_params = True
    client = build_instructor_client(
        instructor,
        litellm.acompletion,
        mode_name=resolve_instructor_mode(settings.LLM_INSTRUCTOR_MODE, profile),
    )
    api_base = settings.effective_llm_api_base

    async def _call_candidate_on_chunk(
        candidate_model: str,
        chunk: list[dict[str, Any]],
        *,
        src_lang: str,
        target_lang: str,
        target_name: str,
    ) -> tuple[bool, set[str], Exception | None]:
        spec = get_model_spec(candidate_model, profile)
        by_id, batch_inputs, messages = _build_batch_messages(
            chunk, src_lang=src_lang, target_name=target_name
        )
        estimated_tokens = estimate_messages_tokens(messages)
        slot_id = await acquire_model_slot(
            candidate_model,
            spec=spec,
            estimated_tokens=estimated_tokens,
        )
        if not slot_id:
            return False, set(), None

        llm_kwargs = build_llm_request_kwargs(
            candidate_model,
            spec=spec,
            api_key=api_key,
            messages=messages,
            default_timeout=timeout,
            temperature=0.1,
            max_tokens=4096 if profile.name == "proxy" else None,
            api_base=api_base,
            extra={"response_model": _TranslatedAlertBatch},
        )
        req_started_at = time.monotonic()
        try:
            parsed, raw_completion = await asyncio.wait_for(
                client.chat.completions.create_with_completion(**llm_kwargs),
                timeout=float(llm_kwargs["timeout"]) + 2.0,
            )
        except Exception as exc:
            classified = record_model_error(
                candidate_model,
                exc,
                spec=spec,
                allow_daily_parking=profile.allow_daily_parking,
                slot_id=slot_id,
                request_started_at=req_started_at,
            )
            if profile.allow_daily_parking and classified.kind in ("daily_quota", "not_found"):
                until_utc = get_model_daily_exhausted_until(candidate_model)
                if until_utc is not None:
                    await persist_model_exhausted_safe(
                        session,
                        profile_name=profile.name,
                        api_key=api_key,
                        model=candidate_model,
                        exhausted_until=until_utc,
                    )
                    if owns_tx and session.in_transaction():
                        try:
                            await session.commit()
                        except Exception:
                            pass
            emit(
                LlmCallEvent(
                    caller="alert_batch",
                    model=candidate_model,
                    status="error",
                    items=len(batch_inputs),
                    detail=str(exc) or type(exc).__name__,
                )
            )
            logger.warning(
                "Alert batch translation failed for %s: %s",
                candidate_model,
                exc,
            )
            return False, set(), exc

        if parsed is None or not getattr(parsed, "items", None):
            reconcile_model_slot(candidate_model, slot_id)
            err = RuntimeError("Alert batch translation returned 0 items")
            emit(
                LlmCallEvent(
                    caller="alert_batch",
                    model=candidate_model,
                    status="error",
                    items=len(batch_inputs),
                    detail="empty_translation_response",
                )
            )
            logger.warning(
                "Alert batch translation returned 0 items for %s; failing closed",
                candidate_model,
            )
            return False, set(), err

        applied_ids = _apply_translated_batch(
            parsed, by_id, src_lang=src_lang, target_lang=target_lang
        )
        if not applied_ids:
            reconcile_model_slot(candidate_model, slot_id)
            err = RuntimeError("Alert batch translation matched 0 batch items")
            emit(
                LlmCallEvent(
                    caller="alert_batch",
                    model=candidate_model,
                    status="error",
                    items=len(batch_inputs),
                    detail="unmatched_translation_response",
                )
            )
            logger.warning(
                "Alert batch translation matched 0 items for %s; failing closed",
                candidate_model,
            )
            return False, set(), err

        usage = getattr(raw_completion, "usage", None)
        prompt_tokens = int(getattr(usage, "prompt_tokens", 0) or 0)
        completion_tokens = int(getattr(usage, "completion_tokens", 0) or 0)
        record_model_success(
            candidate_model,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            slot_id=slot_id,
            request_started_at=req_started_at,
        )
        await persist_model_usage_safe(
            session,
            profile_name=profile.name,
            api_key=api_key,
            model=candidate_model,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
        )
        try:
            cost_usd = float(litellm.completion_cost(completion_response=raw_completion))
        except Exception:
            cost_usd = (
                (prompt_tokens * _FALLBACK_INPUT_PRICE_PER_1M)
                + (completion_tokens * _FALLBACK_OUTPUT_PRICE_PER_1M)
            ) / 1_000_000.0
        try:
            begin_nested = getattr(session, "begin_nested", None)
            if callable(begin_nested):
                async with begin_nested():
                    await record_llm_usage(
                        session,
                        prompt_tokens=prompt_tokens,
                        completion_tokens=completion_tokens,
                        cost_usd=cost_usd,
                    )
            else:
                await record_llm_usage(
                    session,
                    prompt_tokens=prompt_tokens,
                    completion_tokens=completion_tokens,
                    cost_usd=cost_usd,
                )
        except Exception as exc:
            logger.warning("Failed to record batch alert translation usage: %s", exc)
        if owns_tx and session.in_transaction():
            try:
                await session.commit()
            except Exception:
                pass
        emit(
            LlmCallEvent(
                caller="alert_batch",
                model=candidate_model,
                status="ok",
                items=len(applied_ids),
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                cost_usd=cost_usd,
            )
        )
        return True, applied_ids, None

    for (src_lang, target_lang), group_items in grouped.items():
        target_name = "English" if target_lang == "en" else "Bangla"
        pending: list[dict[str, Any]] = list(group_items)

        while pending:
            first_est = max(64, _estimate_alert_item_chars(pending[0], src_lang) // 3 + 64)
            active_candidates = await _pick_alert_candidates(estimated_tokens=first_est)
            if not active_candidates:
                return payloads

            lead_spec = get_model_spec(active_candidates[0], profile)
            lead_items, lead_chars = _effective_batch_limits(
                lead_spec,
                caller_max_items=max_batch_items,
                caller_max_chars=max_batch_chars,
            )
            batch, rest = _slice_alert_batch(
                pending, src_lang, max_items=lead_items, max_chars=lead_chars
            )

            # Process `batch`; if a large-TPM model fails and spills to a compact-TPM model,
            # re-slice `sub_pending` to the fallback model's caps without retrying failed models.
            sub_pending: list[dict[str, Any]] = list(batch)
            failed_models: set[str] = set()
            last_exc: Exception | None = None

            while sub_pending:
                sub_est = max(64, _estimate_alert_item_chars(sub_pending[0], src_lang) // 3 + 64)
                sub_candidates = await _pick_alert_candidates(
                    estimated_tokens=sub_est,
                    exclude_models=failed_models,
                )
                if not sub_candidates:
                    logger.warning(
                        "Alert batch translation failed across candidates; offline fallback: %s",
                        last_exc,
                    )
                    break

                progressed = False
                for cand in sub_candidates:
                    cand_spec = get_model_spec(cand, profile)
                    cand_items, cand_chars = _effective_batch_limits(
                        cand_spec,
                        caller_max_items=max_batch_items,
                        caller_max_chars=max_batch_chars,
                    )
                    chunk, sub_overflow = _slice_alert_batch(
                        sub_pending, src_lang, max_items=cand_items, max_chars=cand_chars
                    )
                    ok, applied_ids, exc = await _call_candidate_on_chunk(
                        cand,
                        chunk,
                        src_lang=src_lang,
                        target_lang=target_lang,
                        target_name=target_name,
                    )
                    if ok:
                        unapplied = [
                            p for idx, p in enumerate(chunk) if str(idx) not in applied_ids
                        ]
                        sub_pending = unapplied + sub_overflow
                        progressed = True
                        break
                    if exc is not None:
                        last_exc = exc
                    failed_models.add(cand)

                if not progressed:
                    logger.warning(
                        "Alert batch translation failed across candidates; offline fallback: %s",
                        last_exc,
                    )
                    break

            pending = rest

    return payloads
