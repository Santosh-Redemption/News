"""JSON API adapter supporting USGS FDSNWS GeoJSON and generic JSON path extraction."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

from app.db.models import AlertSource
from app.pipeline.alerts import (
    AdapterFetchResult,
    RawAlertItem,
    fetch_source_response,
    normalize_certainty,
    normalize_severity,
    normalize_urgency,
    parse_datetime_utc,
    sha256_external_id,
    strip_html_and_normalize,
)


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
    ttl_hours = cfg.get("ttl_hours")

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
        expires_at = (
            issued_at + timedelta(hours=float(ttl_hours))
            if ttl_hours is not None
            else None
        )
        severity = _parse_usgs_severity(
            mag_val, str(props.get("alert") or ""), source.default_severity
        )
        ext_id = str(feature.get("id") or "").strip() or sha256_external_id(
            source.id, title, str(props.get("time") or "")
        )
        source_url = str(props.get("url") or "").strip() or source.source_url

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
                raw_payload=feature,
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
        summary = strip_html_and_normalize(str(summary_raw or "")) or title
        if not title and not summary:
            continue
        if not title:
            title = summary

        instruction_val = _get_by_path(rec, instruction_path)
        instruction = strip_html_and_normalize(str(instruction_val)) if instruction_val else None

        url_val = _get_by_path(rec, url_path)
        source_url = str(url_val).strip() if url_val else source.source_url

        issued_raw = (
            _get_by_path(rec, issued_path)
            or _get_by_path(rec, "published_at")
            or _get_by_path(rec, "date")
        )
        issued_at = parse_datetime_utc(issued_raw, date_format=date_format) or datetime.now(UTC)
        expires_at = parse_datetime_utc(
            _get_by_path(rec, expires_path), date_format=date_format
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
                raw_payload=rec,
            )
        )
        if len(parsed) >= max_items:
            break

    return parsed


class JsonApiAdapter:
    """Adapter for structured JSON/GeoJSON alert APIs."""

    async def fetch_result(
        self, client: httpx.AsyncClient, source: AlertSource
    ) -> AdapterFetchResult:
        """Fetch JSON feed and parse via USGS GeoJSON preset or generic path extraction."""
        resp, new_etag, new_last_mod, not_modified = await fetch_source_response(client, source)
        if not_modified or resp is None:
            return AdapterFetchResult(
                items=[],
                etag=new_etag,
                last_modified=new_last_mod,
                not_modified=True,
            )

        data = resp.json()
        cfg = source.adapter_config or {}
        preset = str(cfg.get("preset") or "").strip().lower()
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
