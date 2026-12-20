"""JSON API adapter supporting USGS FDSNWS GeoJSON and generic JSON path extraction."""

from __future__ import annotations

import asyncio
import logging
import re
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

from app.db.models import AlertSource
from app.pipeline.alerts import (
    BST,
    DEFAULT_REQUEST_HEADERS,
    AdapterFetchResult,
    RawAlertItem,
    fetch_source_response,
    normalize_certainty,
    normalize_severity,
    normalize_urgency,
    parse_datetime_utc,
    resolve_default_ttl,
    sha256_external_id,
    strip_html_and_normalize,
)

logger = logging.getLogger(__name__)

_BD_PCODE_RE = re.compile(r"^(?:BD)?(\d{4})$", re.IGNORECASE)
_SEVERITY_RANK: dict[str, int] = {
    "extreme": 0,
    "severe": 1,
    "moderate": 2,
    "minor": 3,
}

_USF_PARAM_LABELS: dict[int, str] = {
    1: "Rainfall",
    9: "Wind Speed",
    21: "Heatwave",
    22: "Coldwave",
}


def _get_by_path(obj: Any, path: str | None) -> Any:
    """Traverse dot-separated dict/list path safely, returning None if absent."""
    if obj is None or not path:
        return obj if not path else None
    curr = obj
    for part in path.split("."):
        if isinstance(curr, dict):
            if part not in curr:
                return None
            curr = curr[part]
        elif isinstance(curr, list) and part.isdigit():
            idx = int(part)
            if idx < 0 or idx >= len(curr):
                return None
            curr = curr[idx]
        else:
            return None
    return curr


def _parse_usgs_severity(mag: float | None, pager_alert: str, default: str) -> str:
    """Map earthquake magnitude and USGS PAGER alert level to Alert severity."""
    pager = pager_alert.strip().lower()
    if pager == "red":
        return "extreme"
    if mag is not None:
        if mag >= 6.0:
            return "extreme"
        if mag >= 4.5 or pager == "orange":
            return "severe"
        if mag >= 3.5:
            return "moderate"
        return "minor"
    if pager == "orange":
        return "severe"
    return normalize_severity(None, default)


def _parse_usgs_features(data: dict[str, Any], source: AlertSource) -> list[RawAlertItem]:
    """Parse USGS GeoJSON FeatureCollection into RawAlertItem instances."""
    cfg = source.adapter_config or {}
    max_items = max(1, int(cfg.get("max_items", 50)))
    min_mag = cfg.get("min_magnitude")
    bbox = cfg.get("bbox")  # optional [min_lon, min_lat, max_lon, max_lat]
    default_ttl = resolve_default_ttl(source)

    features = data.get("features")
    if not isinstance(features, list):
        return []

    items: list[RawAlertItem] = []
    for feature in features:
        if not isinstance(feature, dict):
            continue
        props = feature.get("properties") or {}
        geom = feature.get("geometry") or {}
        coords_raw = geom.get("coordinates") or []

        coords: tuple[float, float] | None = None
        depth_km: float | None = None
        if isinstance(coords_raw, list) and len(coords_raw) >= 2:
            try:
                lon = float(coords_raw[0])
                lat = float(coords_raw[1])
                coords = (lon, lat)
                if len(coords_raw) >= 3 and coords_raw[2] is not None:
                    depth_km = float(coords_raw[2])
            except (TypeError, ValueError):
                coords = None

        if bbox and isinstance(bbox, list) and len(bbox) == 4 and coords is not None:
            min_lon, min_lat, max_lon, max_lat = (float(x) for x in bbox)
            if not (min_lon <= coords[0] <= max_lon and min_lat <= coords[1] <= max_lat):
                continue

        raw_mag = props.get("mag")
        try:
            mag_val = float(raw_mag) if raw_mag is not None else None
        except (TypeError, ValueError):
            mag_val = None

        if min_mag is not None and mag_val is not None and mag_val < float(min_mag):
            continue

        place = strip_html_and_normalize(str(props.get("place") or ""))
        title = strip_html_and_normalize(str(props.get("title") or ""))
        if not title:
            mag_label = f"M {mag_val:.1f}" if mag_val is not None else "Earthquake"
            title = f"{mag_label} - {place}" if place else mag_label

        if place:
            depth_part = f" at {depth_km:.1f} km depth." if depth_km is not None else "."
            mag_text = f"Magnitude {mag_val}" if mag_val is not None else "Earthquake"
            summary = f"{mag_text} earthquake reported {place}{depth_part}"
        else:
            summary = title

        issued_at = parse_datetime_utc(props.get("time")) or datetime.now(UTC)
        expires_at = issued_at + default_ttl
        severity = _parse_usgs_severity(
            mag_val, str(props.get("alert") or ""), source.default_severity
        )
        ext_id = str(feature.get("id") or "").strip() or sha256_external_id(
            source.id, title, str(props.get("time") or "")
        )
        source_url = str(props.get("url") or "").strip() or source.source_url

        raw_copy = dict(feature)
        raw_copy["template_meta"] = {
            "kind": "usgs_quake",
            "mag": mag_val,
            "place": place,
            "depth_km": depth_km,
        }

        items.append(
            RawAlertItem(
                external_id=ext_id,
                title=title,
                summary=summary,
                instruction=None,
                source_url=source_url,
                issued_at=issued_at,
                expires_at=expires_at,
                severity=severity,
                urgency="immediate" if severity in {"extreme", "severe"} else "expected",
                certainty="observed",
                area_names=[place] if place else [],
                coordinates=coords,
                raw_payload=raw_copy,
            )
        )
        if len(items) >= max_items:
            break

    return items


def _coerce_coordinates(
    item: dict[str, Any],
    *,
    coordinates_path: str | None,
    lat_path: str | None,
    lon_path: str | None,
) -> tuple[float, float] | None:
    """Extract (lon, lat) from a generic JSON alert record."""
    if coordinates_path:
        raw_coords = _get_by_path(item, coordinates_path)
        if isinstance(raw_coords, list | tuple) and len(raw_coords) >= 2:
            try:
                return (float(raw_coords[0]), float(raw_coords[1]))
            except (TypeError, ValueError):
                pass
    if lat_path and lon_path:
        raw_lat = _get_by_path(item, lat_path)
        raw_lon = _get_by_path(item, lon_path)
        if raw_lat is not None and raw_lon is not None:
            try:
                return (float(raw_lon), float(raw_lat))
            except (TypeError, ValueError):
                pass
    return None


def _extract_lexical_text(value: Any, *, max_chars: int = 500) -> str:
    """Extract plain text from Payload CMS Lexical rich-text JSON trees."""
    chunks: list[str] = []

    def _walk(node: Any) -> None:
        if isinstance(node, dict):
            text_val = node.get("text")
            if isinstance(text_val, str) and text_val.strip():
                chunks.append(text_val)
            children = node.get("children")
            if isinstance(children, list):
                for child in children:
                    _walk(child)
            elif "root" in node and isinstance(node.get("root"), dict):
                _walk(node["root"])
        elif isinstance(node, list):
            for item in node:
                _walk(item)

    _walk(value)
    text = strip_html_and_normalize(" ".join(chunks))
    if max_chars > 0 and len(text) > max_chars:
        clipped = text[:max_chars].rsplit(" ", 1)[0].strip() or text[:max_chars].strip()
        return f"{clipped}…"
    return text


def _parse_generic_json(data: Any, source: AlertSource) -> list[RawAlertItem]:
    """Parse arbitrary JSON list/object feeds using adapter_config dot-paths."""
    cfg = source.adapter_config or {}
    items_path = cfg.get("items_path")
    records = _get_by_path(data, items_path) if items_path else data
    if not isinstance(records, list):
        return []

    max_items = max(1, int(cfg.get("max_items", 50)))
    id_path = str(cfg.get("id_path") or "id")
    title_path = str(cfg.get("title_path") or "title")
    summary_path = str(cfg.get("summary_path") or "summary")
    instruction_path = str(cfg.get("instruction_path") or "instruction")
    url_path = str(cfg.get("url_path") or "url")
    url_template = cfg.get("url_template")
    issued_path = str(cfg.get("issued_at_path") or "issued_at")
    expires_path = str(cfg.get("expires_at_path") or "expires_at")
    severity_path = str(cfg.get("severity_path") or "severity")
    urgency_path = str(cfg.get("urgency_path") or "urgency")
    certainty_path = str(cfg.get("certainty_path") or "certainty")
    area_path = str(cfg.get("area_path") or "area")
    date_format = cfg.get("date_format")
    coords_path = cfg.get("coordinates_path") or "coordinates"
    lat_path = cfg.get("lat_path")
    lon_path = cfg.get("lon_path")
    default_ttl = resolve_default_ttl(source)

    parsed: list[RawAlertItem] = []
    for rec in records:
        if not isinstance(rec, dict):
            continue
        title = strip_html_and_normalize(str(_get_by_path(rec, title_path) or ""))
        summary_raw = (
            _get_by_path(rec, summary_path)
            or _get_by_path(rec, "description")
            or title
        )
        if isinstance(summary_raw, dict) and (
            "root" in summary_raw or "children" in summary_raw
        ):
            summary = _extract_lexical_text(summary_raw) or title
        else:
            summary = strip_html_and_normalize(str(summary_raw or "")) or title
        if not title and not summary:
            continue
        if not title:
            title = summary

        instruction_val = _get_by_path(rec, instruction_path)
        instruction = strip_html_and_normalize(str(instruction_val)) if instruction_val else None

        url_val = _get_by_path(rec, url_path)
        if url_val:
            raw_url = str(url_val).strip()
            if url_template and not raw_url.startswith(("http://", "https://")):
                source_url = str(url_template).format(value=raw_url.lstrip("/"))
            else:
                source_url = raw_url
        else:
            source_url = source.source_url

        issued_raw = (
            _get_by_path(rec, issued_path)
            or _get_by_path(rec, "published_at")
            or _get_by_path(rec, "date")
        )
        issued_at = parse_datetime_utc(issued_raw, date_format=date_format) or datetime.now(UTC)
        expires_at = (
            parse_datetime_utc(_get_by_path(rec, expires_path), date_format=date_format)
            or (issued_at + default_ttl)
        )

        severity = normalize_severity(
            str(_get_by_path(rec, severity_path) or ""), source.default_severity
        )
        urgency = normalize_urgency(
            str(_get_by_path(rec, urgency_path) or ""),
            "expected" if source.priority_tier == 1 else "unknown",
        )
        certainty = normalize_certainty(
            str(_get_by_path(rec, certainty_path) or ""), "observed"
        )

        area_val = _get_by_path(rec, area_path)
        if isinstance(area_val, list):
            area_names = [
                cleaned
                for a in area_val
                if (cleaned := strip_html_and_normalize(str(a)))
            ]
        elif area_val:
            cleaned_area = strip_html_and_normalize(str(area_val))
            area_names = [cleaned_area] if cleaned_area else []
        else:
            area_names = []

        raw_id = _get_by_path(rec, id_path)
        ext_id = (
            str(raw_id).strip()
            if raw_id is not None and str(raw_id).strip()
            else sha256_external_id(source.id, source_url, title)
        )

        coords = _coerce_coordinates(
            rec,
            coordinates_path=str(coords_path) if coords_path else None,
            lat_path=str(lat_path) if lat_path else None,
            lon_path=str(lon_path) if lon_path else None,
        )

        raw_rec = dict(rec)
        for key, val in list(raw_rec.items()):
            if isinstance(val, dict) and ("root" in val or "children" in val):
                raw_rec[key] = {
                    "format": "lexical_stripped",
                    "snippet": _extract_lexical_text(val, max_chars=240),
                }

        parsed.append(
            RawAlertItem(
                external_id=ext_id,
                title=title,
                summary=summary,
                instruction=instruction or None,
                source_url=source_url,
                issued_at=issued_at,
                expires_at=expires_at,
                severity=severity,
                urgency=urgency,
                certainty=certainty,
                area_names=area_names,
                coordinates=coords,
                raw_payload=raw_rec,
            )
        )
        if len(parsed) >= max_items:
            break

    return parsed


def _map_usf_severity(category: str, alert_level: int, default: str) -> str:
    """Map BMD USF hazard category and numeric alert level to Alert severity."""
    cat = category.strip().lower()
    if "very severe" in cat or "extreme" in cat or alert_level >= 5:
        return "extreme"
    if "severe" in cat or "very heavy" in cat or "heavy" in cat or alert_level >= 4:
        return "severe"
    if "moderate" in cat:
        return "moderate"
    if "mild" in cat or "light" in cat or alert_level <= 2:
        return "minor"
    return normalize_severity(None, default)


def _parse_usf_bmd_records(
    param_id: int,
    data: dict[str, Any],
    source: AlertSource,
    *,
    min_alert_level: int,
    max_items: int,
) -> list[RawAlertItem]:
    """Parse one usf.bmd.gov.bd weatheralert/{param}/{date} JSON payload."""
    rows = data.get("result")
    if not isinstance(rows, list):
        return []

    hazard_label = _USF_PARAM_LABELS.get(param_id, f"Weather Hazard {param_id}")
    items: list[RawAlertItem] = []
    for rec in rows:
        if not isinstance(rec, dict):
            continue
        try:
            alert_level = int(rec.get("alert") or 1)
        except (TypeError, ValueError):
            alert_level = 1
        cat_label = strip_html_and_normalize(str(rec.get("category") or ""))
        if alert_level < min_alert_level or cat_label.lower() in {"no alert", "no rain"}:
            continue

        district = strip_html_and_normalize(str(rec.get("district") or ""))
        pcode_raw = str(rec.get("ADM2_PCODE") or "").strip()
        pcode_match = _BD_PCODE_RE.match(pcode_raw)
        explicit_district_id = f"BD{pcode_match.group(1)}" if pcode_match else None
        forecast_date = str(rec.get("forecast_date") or datetime.now(BST).date().isoformat())
        step_start = str(rec.get("step_start") or forecast_date)
        step_end = str(rec.get("step_end") or step_start)

        severity = _map_usf_severity(cat_label, alert_level, source.default_severity)
        urgency = "immediate" if severity in {"extreme", "severe"} else "expected"
        title = f"{hazard_label} {cat_label} Alert — {district}".strip(" —")

        unit = strip_html_and_normalize(str(rec.get("unit") or ""))
        threshold = strip_html_and_normalize(str(rec.get("threshold") or ""))
        val_min = rec.get("val_min")
        val_avg = rec.get("val_avg")
        val_max = rec.get("val_max")
        summary = (
            f"BMD forecast ({step_start} to {step_end}) for {district}: "
            f"{cat_label} {hazard_label.lower()} warning "
            f"(min {val_min} {unit}, avg {val_avg} {unit}, max {val_max} {unit}; "
            f"threshold {threshold} {unit})."
        )

        issued_at = parse_datetime_utc(forecast_date) or datetime.now(UTC)
        exp_dt = parse_datetime_utc(step_end)
        expires_at = (
            exp_dt + timedelta(hours=23, minutes=59, seconds=59)
            if exp_dt is not None
            else issued_at + timedelta(days=1)
        )

        ext_key = explicit_district_id or district or str(len(items))
        raw_copy = dict(rec)
        if explicit_district_id:
            raw_copy["explicit_district_id"] = explicit_district_id
        raw_copy["template_meta"] = {
            "kind": "usf_bmd",
            "param_id": param_id,
            "category": cat_label,
            "district": district,
            "explicit_district_id": explicit_district_id,
            "step_start": step_start,
            "step_end": step_end,
            "val_min": val_min,
            "val_avg": val_avg,
            "val_max": val_max,
            "unit": unit,
            "threshold": threshold,
        }

        items.append(
            RawAlertItem(
                external_id=f"usf-{param_id}-{forecast_date}-{ext_key}",
                title=title,
                summary=summary,
                instruction=None,
                source_url=f"{source.source_url.rstrip('/')}/{param_id}/{forecast_date}",
                issued_at=issued_at,
                expires_at=expires_at,
                severity=severity,
                urgency=urgency,
                certainty="likely",
                area_names=[district] if district else [],
                coordinates=None,
                raw_payload=raw_copy,
            )
        )
        if len(items) >= max_items:
            break

    items.sort(
        key=lambda item: (_SEVERITY_RANK.get(item.severity or "minor", 4), item.title)
    )
    return items


class JsonApiAdapter:
    """Adapter for structured JSON/GeoJSON alert APIs."""

    async def _fetch_usf_bmd(
        self, client: httpx.AsyncClient, source: AlertSource
    ) -> AdapterFetchResult:
        """Fetch district-level Rainfall/Heatwave/Coldwave/Wind alerts from usf.bmd.gov.bd."""
        cfg = source.adapter_config or {}
        raw_params = cfg.get("params") or [1, 21, 22, 9]
        params = [int(p) for p in raw_params]
        min_alert_level = int(cfg.get("min_alert_level", 2))
        max_items = max(1, int(cfg.get("max_items", 200)))
        today_bst = datetime.now(BST).date().isoformat()
        timeout_raw = cfg.get("timeout_seconds")
        read_s = max(1.0, float(timeout_raw)) if timeout_raw is not None else 15.0
        req_timeout = httpx.Timeout(
            connect=min(10.0, read_s),
            read=read_s,
            write=10.0,
            pool=10.0,
        )

        base = source.source_url.rstrip("/")
        for suffix in ("/{param}/{date}", "/{param}"):
            if base.endswith(suffix):
                base = base[: -len(suffix)]

        async def _fetch_param(param_id: int) -> list[RawAlertItem]:
            url = f"{base}/{param_id}/{today_bst}"
            resp: httpx.Response | None = None
            for attempt in range(2):
                try:
                    resp = await client.get(
                        url, headers=DEFAULT_REQUEST_HEADERS, timeout=req_timeout
                    )
                    break
                except httpx.TransportError:
                    if attempt == 0:
                        await asyncio.sleep(1.0)
                        continue
                    raise
            assert resp is not None
            resp.raise_for_status()
            data = resp.json()
            if not isinstance(data, dict):
                return []
            return _parse_usf_bmd_records(
                param_id,
                data,
                source,
                min_alert_level=min_alert_level,
                max_items=max_items,
            )

        results = await asyncio.gather(
            *(_fetch_param(param_id) for param_id in params),
            return_exceptions=True,
        )
        collected: list[RawAlertItem] = []
        first_exc: Exception | None = None
        success_count = 0
        for param_id, res in zip(params, results, strict=True):
            if isinstance(res, Exception):
                if first_exc is None:
                    first_exc = res
                logger.warning(
                    "USF BMD fetch failed for %s param=%s: %s",
                    source.id,
                    param_id,
                    res,
                )
                continue
            success_count += 1
            collected.extend(res)

        if success_count == 0 and first_exc is not None:
            raise first_exc

        collected.sort(
            key=lambda item: (_SEVERITY_RANK.get(item.severity or "minor", 4), item.title)
        )
        return AdapterFetchResult(items=collected[:max_items], not_modified=False)

    async def fetch_result(
        self, client: httpx.AsyncClient, source: AlertSource
    ) -> AdapterFetchResult:
        """Fetch JSON feed and parse via usf_bmd, usgs_geojson, or generic path extraction."""
        cfg = source.adapter_config or {}
        preset = str(cfg.get("preset") or "").strip().lower()
        if preset == "usf_bmd":
            return await self._fetch_usf_bmd(client, source)

        resp, new_etag, new_last_mod, not_modified = await fetch_source_response(client, source)
        if not_modified or resp is None:
            return AdapterFetchResult(
                items=[],
                etag=new_etag,
                last_modified=new_last_mod,
                not_modified=True,
            )

        data = resp.json()
        if preset == "usgs_geojson" or (
            isinstance(data, dict)
            and data.get("type") == "FeatureCollection"
            and not cfg.get("items_path")
        ):
            items = _parse_usgs_features(data, source)
        else:
            items = _parse_generic_json(data, source)

        return AdapterFetchResult(
            items=items,
            etag=new_etag,
            last_modified=new_last_mod,
            not_modified=False,
        )

    async def fetch(
        self, client: httpx.AsyncClient, source: AlertSource
    ) -> list[RawAlertItem]:
        """Fetch and parse JSON API alert items."""
        return (await self.fetch_result(client, source)).items
