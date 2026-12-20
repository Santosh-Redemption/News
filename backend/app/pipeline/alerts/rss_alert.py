"""RSS/Atom alert feed adapter with keyword filtering and Bangla normalization."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

import feedparser
import httpx

from app.db.models import AlertSource
from app.pipeline.alerts import (
    AdapterFetchResult,
    RawAlertItem,
    fetch_source_response,
    parse_datetime_utc,
    resolve_default_ttl,
    sha256_external_id,
    strip_html_and_normalize,
)
from app.pipeline.normalize import normalize_bangla


def _extract_entry_tags(entry: Mapping[str, Any]) -> list[str]:
    """Extract normalized category/tag strings from a feedparser entry."""
    tags_out: list[str] = []
    tags = entry.get("tags")
    if isinstance(tags, list):
        for tag in tags:
            if isinstance(tag, Mapping):
                term = strip_html_and_normalize(str(tag.get("term") or tag.get("label") or ""))
                if term:
                    tags_out.append(term)
            elif isinstance(tag, str):
                cleaned = strip_html_and_normalize(tag)
                if cleaned:
                    tags_out.append(cleaned)
    cat = entry.get("category")
    if isinstance(cat, str):
        cleaned = strip_html_and_normalize(cat)
        if cleaned:
            tags_out.append(cleaned)
    return tags_out


def _extract_entry_coords(entry: Mapping[str, Any]) -> tuple[float, float] | None:
    """Extract optional GeoRSS or W3C geo (lon, lat) coordinates from an RSS entry."""
    georss_pt = entry.get("georss_point")
    if isinstance(georss_pt, str) and georss_pt.strip():
        parts = georss_pt.strip().split()
        if len(parts) >= 2:
            try:
                return (float(parts[1]), float(parts[0]))
            except ValueError:
                pass
    geo_lat = entry.get("geo_lat")
    geo_long = entry.get("geo_long")
    if geo_lat is not None and geo_long is not None:
        try:
            return (float(geo_long), float(geo_lat))
        except (TypeError, ValueError):
            pass
    return None


def parse_rss_alert_entries(content: bytes, source: AlertSource) -> list[RawAlertItem]:
    """Parse RSS/Atom bytes, apply optional keyword filters, and return RawAlertItem list."""
    cfg = source.adapter_config or {}
    max_items = max(1, int(cfg.get("max_items", 15)))
    raw_keywords = cfg.get("keywords_any")
    if raw_keywords is None:
        raw_keywords = cfg.get("include_keywords")
    include_keywords = [
        normalize_bangla(str(kw)).casefold()
        for kw in (raw_keywords or [])
        if str(kw).strip()
    ]
    exclude_keywords = [
        normalize_bangla(str(kw)).casefold()
        for kw in (cfg.get("exclude_keywords") or [])
        if str(kw).strip()
    ]
    default_area = strip_html_and_normalize(str(cfg.get("default_area_name") or ""))
    default_ttl = resolve_default_ttl(source)

    parsed = feedparser.parse(content)
    items: list[RawAlertItem] = []
    seen_ids: set[str] = set()

    for entry in parsed.entries:
        title = strip_html_and_normalize(str(entry.get("title") or ""))
        raw_desc = ""
        if entry.get("summary"):
            raw_desc = str(entry.get("summary"))
        elif entry.get("description"):
            raw_desc = str(entry.get("description"))
        elif entry.get("content"):
            c_list = entry.get("content") or []
            if isinstance(c_list, list) and c_list:
                raw_desc = str(c_list[0].get("value") or "")
        summary = strip_html_and_normalize(raw_desc) or title
        if not title:
            continue

        tags = _extract_entry_tags(entry)
        searchable = f"{title}\n{summary}\n{' '.join(tags)}".casefold()
        if include_keywords and not any(kw in searchable for kw in include_keywords):
            continue
        if exclude_keywords and any(kw in searchable for kw in exclude_keywords):
            continue

        link = str(entry.get("link") or "").strip() or None
        pub_raw = (
            entry.get("published_parsed")
            or entry.get("updated_parsed")
            or entry.get("published")
            or entry.get("updated")
        )
        issued_at = parse_datetime_utc(pub_raw) or datetime.now(UTC)

        raw_guid = str(entry.get("id") or entry.get("guid") or "").strip()
        ext_id = raw_guid or link or sha256_external_id(source.id, title)
        if ext_id in seen_ids:
            continue
        seen_ids.add(ext_id)

        coords = _extract_entry_coords(entry)
        items.append(
            RawAlertItem(
                external_id=ext_id,
                title=title,
                summary=summary,
                instruction=None,
                source_url=link or source.source_url,
                issued_at=issued_at,
                expires_at=issued_at + default_ttl,
                severity=source.default_severity,
                urgency="expected" if source.priority_tier == 1 else "unknown",
                certainty="observed",
                area_names=[default_area] if default_area else [],
                coordinates=coords,
                raw_payload={
                    "guid": raw_guid or None,
                    "link": link,
                    "tags": tags,
                    "published": str(entry.get("published") or entry.get("updated") or ""),
                },
            )
        )
        if len(items) >= max_items:
            break

    return items


class RssAlertAdapter:
    """Adapter for official WordPress / agency RSS and Atom alert feeds."""

    async def fetch_result(
        self, client: httpx.AsyncClient, source: AlertSource
    ) -> AdapterFetchResult:
        """Fetch RSS/Atom feed and return keyword-filtered alert items."""
        resp, new_etag, new_last_mod, not_modified = await fetch_source_response(client, source)
        if not_modified or resp is None:
            return AdapterFetchResult(
                items=[],
                etag=new_etag,
                last_modified=new_last_mod,
                not_modified=True,
            )

        items = parse_rss_alert_entries(resp.content, source)
        return AdapterFetchResult(
            items=items,
            etag=new_etag,
            last_modified=new_last_mod,
            not_modified=False,
        )

    async def fetch(
        self, client: httpx.AsyncClient, source: AlertSource
    ) -> list[RawAlertItem]:
        """Fetch and parse RSS/Atom alert items."""
        return (await self.fetch_result(client, source)).items
