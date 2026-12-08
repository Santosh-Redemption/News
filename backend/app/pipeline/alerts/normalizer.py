"""Alert normalization, priority scoring, multi-district geocoding, and optional LLM translation."""

from __future__ import annotations

import json
import logging
import re
from datetime import UTC, datetime
from typing import Any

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
from app.pipeline.normalize import normalize_bangla

logger = logging.getLogger(__name__)

_BANGLA_SCRIPT_RE = re.compile(r"[\u0980-\u09ff]")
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


async def maybe_translate_alert_payload(
    session: AsyncSession,
    payload: dict[str, Any],
    *,
    source_language: str = "en",
) -> dict[str, Any]:
    """Optionally translate mirrored single-language fields when LLM_API_KEY & budget allow."""
    api_key = settings.LLM_API_KEY.strip()
    if not api_key:
        return payload

    if (
        payload["headline_en"] != payload["headline_bn"]
        and payload["summary_en"] != payload["summary_bn"]
    ):
        return payload

    has_bangla = bool(
        _BANGLA_SCRIPT_RE.search(f"{payload['headline_en']} {payload['summary_en']}")
    )
    src_lang = "bn" if (has_bangla or source_language == "bn") else "en"
    target_lang = "en" if src_lang == "bn" else "bn"
    target_name = "English" if target_lang == "en" else "Bangla"

    try:
        today_spend = await get_today_llm_spend_usd(session)
        if today_spend >= settings.DAILY_LLM_BUDGET_USD:
            return payload

        import litellm

        litellm.drop_params = True
        src_headline = payload[f"headline_{src_lang}"]
        src_summary = payload[f"summary_{src_lang}"]
        src_instruction = payload.get(f"instruction_{src_lang}")

        prompt_obj = {
            "headline": src_headline,
            "summary": src_summary,
            "instruction": src_instruction,
        }
        resp = await litellm.acompletion(
            model=settings.CLOUD_LLM_MODEL,
            api_key=api_key,
            messages=[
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
            ],
            response_format={"type": "json_object"},
            temperature=0.1,
            timeout=10,
        )

        usage = getattr(resp, "usage", None)
        prompt_tokens = int(getattr(usage, "prompt_tokens", 0) or 0)
        completion_tokens = int(getattr(usage, "completion_tokens", 0) or 0)
        try:
            cost_usd = float(litellm.completion_cost(completion_response=resp))
        except Exception:
            cost_usd = (
                (prompt_tokens * _FALLBACK_INPUT_PRICE_PER_1M)
                + (completion_tokens * _FALLBACK_OUTPUT_PRICE_PER_1M)
            ) / 1_000_000.0
        await record_llm_usage(
            session,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            cost_usd=cost_usd,
        )

        content = resp.choices[0].message.content  # type: ignore[union-attr]
        parsed = json.loads(str(content))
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
