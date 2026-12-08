"""OASIS Common Alerting Protocol (CAP v1.2) XML adapter (direct or RSS-linked)."""

from __future__ import annotations

import asyncio
import logging
import re
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urljoin

import feedparser
import httpx
from lxml import etree

from app.db.models import AlertSource
from app.pipeline.alerts import (
    AdapterFetchResult,
    RawAlertItem,
    fetch_source_response,
    local_tag_name,
    normalize_certainty,
    normalize_severity,
    normalize_urgency,
    parse_datetime_utc,
    sha256_external_id,
    strip_html_and_normalize,
)

logger = logging.getLogger(__name__)

_AREA_SPLIT_RE = re.compile(r"[,;\n]+")
_MAX_LINK_CONCURRENCY = 4


def _child_text(parent: etree._Element, tag_name: str) -> str:
    """Return normalized text of the first direct child matching tag_name (ns-agnostic)."""
    for child in parent:
        if local_tag_name(child.tag) == tag_name:
            raw = "".join(child.itertext())
            return strip_html_and_normalize(raw)
    return ""


def _parse_lat_lon_pair(token: str) -> tuple[float, float] | None:
    """Parse 'lat,lon' CAP coordinate string into (lon, lat)."""
    parts = [p.strip() for p in token.split(",")]
    if len(parts) < 2:
        return None
    try:
        lat = float(parts[0])
        lon = float(parts[1])
    except ValueError:
        return None
    if -90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0:
        return (lon, lat)
    return None


def _extract_cap_areas(info_el: etree._Element) -> tuple[list[str], tuple[float, float] | None]:
    """Extract deduplicated area descriptions and representative (lon, lat) from <area> tags."""
    area_names: list[str] = []
    seen_areas: set[str] = set()
    coords: tuple[float, float] | None = None

    for child in info_el:
        if local_tag_name(child.tag) != "area":
            continue
        desc = _child_text(child, "areadesc")
        if desc:
            for part in _AREA_SPLIT_RE.split(desc):
                cleaned = strip_html_and_normalize(part)
                if cleaned and cleaned.casefold() not in seen_areas:
                    seen_areas.add(cleaned.casefold())
                    area_names.append(cleaned)

        if coords is None:
            circle_raw = _child_text(child, "circle")
            if circle_raw:
                first_tok = circle_raw.split()[0]
                coords = _parse_lat_lon_pair(first_tok)

        if coords is None:
            polygon_raw = _child_text(child, "polygon")
            if polygon_raw:
                pts = [
                    pt
                    for tok in polygon_raw.split()
                    if (pt := _parse_lat_lon_pair(tok)) is not None
                ]
                if pts:
                    avg_lon = sum(p[0] for p in pts) / len(pts)
                    avg_lat = sum(p[1] for p in pts) / len(pts)
                    coords = (avg_lon, avg_lat)

    return area_names, coords


def parse_cap_xml(
    content: bytes,
    source: AlertSource,
    *,
    fallback_url: str | None = None,
) -> list[RawAlertItem]:
    """Parse OASIS CAP 1.1/1.2 XML bytes into RawAlertItem list using hardened XMLParser."""
    parser = etree.XMLParser(resolve_entities=False, no_network=True)
    root = etree.fromstring(content, parser=parser)
    if local_tag_name(root.tag) != "alert":
        return []

    identifier = _child_text(root, "identifier")
    sent_raw = _child_text(root, "sent")
    status = _child_text(root, "status")
    msg_type = _child_text(root, "msgtype")

    if status.lower() in {"draft", "system"}:
        return []

    info_nodes = [child for child in root if local_tag_name(child.tag) == "info"]
    if not info_nodes:
        return []

    parsed_infos: list[dict[str, Any]] = []
    for info_el in info_nodes:
        lang = (_child_text(info_el, "language") or source.language or "en")[:2].lower()
        event = _child_text(info_el, "event")
        headline = _child_text(info_el, "headline") or event
        description = _child_text(info_el, "description") or headline
        instruction = _child_text(info_el, "instruction") or None
        web = _child_text(info_el, "web") or fallback_url or source.source_url
        severity = normalize_severity(_child_text(info_el, "severity"), source.default_severity)
        urgency = normalize_urgency(_child_text(info_el, "urgency"), "unknown")
        certainty = normalize_certainty(_child_text(info_el, "certainty"), "unknown")
        issued_raw = (
            sent_raw
            or _child_text(info_el, "effective")
            or _child_text(info_el, "onset")
        )
        expires_raw = _child_text(info_el, "expires")
        issued_at = parse_datetime_utc(issued_raw) or datetime.now(UTC)
        expires_at = parse_datetime_utc(expires_raw)
        area_names, coords = _extract_cap_areas(info_el)

        if not headline and not description:
            continue

        parsed_infos.append(
            {
                "language": lang,
                "event": event,
                "title": headline or description,
                "summary": description or headline,
                "instruction": instruction,
                "source_url": web,
                "severity": severity,
                "urgency": urgency,
                "certainty": certainty,
                "issued_at": issued_at,
                "expires_at": expires_at,
                "area_names": area_names,
                "coordinates": coords,
            }
        )

    if not parsed_infos:
        return []

    # Merge bilingual <info> blocks under the same <identifier> into one bilingual item.
    langs = {entry["language"] for entry in parsed_infos}
    if len(parsed_infos) > 1 and len(langs) == len(parsed_infos):
        primary = next(
            (e for e in parsed_infos if e["language"] == (source.language or "en")[:2]),
            parsed_infos[0],
        )
        bilingual_fields: dict[str, Any] = {}
        merged_areas: list[str] = []
        seen_areas: set[str] = set()
        merged_coords = primary["coordinates"]
        for entry in parsed_infos:
            lang = entry["language"]
            if lang in {"en", "bn"}:
                bilingual_fields[f"headline_{lang}"] = entry["title"]
                bilingual_fields[f"summary_{lang}"] = entry["summary"]
                if entry["instruction"]:
                    bilingual_fields[f"instruction_{lang}"] = entry["instruction"]
            for area in entry["area_names"]:
                if area.casefold() not in seen_areas:
                    seen_areas.add(area.casefold())
                    merged_areas.append(area)
            if merged_coords is None and entry["coordinates"] is not None:
                merged_coords = entry["coordinates"]

        ext_id = identifier or sha256_external_id(
            source.id, primary["title"], primary["issued_at"].isoformat()
        )
        raw_payload: dict[str, Any] = {
            "identifier": identifier,
            "status": status,
            "msg_type": msg_type,
            "sent": sent_raw,
            **bilingual_fields,
        }
        return [
            RawAlertItem(
                external_id=ext_id,
                title=primary["title"],
                summary=primary["summary"],
                instruction=primary["instruction"],
                source_url=primary["source_url"],
                issued_at=primary["issued_at"],
                expires_at=primary["expires_at"],
                severity=primary["severity"],
                urgency=primary["urgency"],
                certainty=primary["certainty"],
                area_names=merged_areas,
                coordinates=merged_coords,
                raw_payload=raw_payload,
            )
        ]

    items: list[RawAlertItem] = []
    for idx, entry in enumerate(parsed_infos):
        base_id = identifier or sha256_external_id(
            source.id, entry["title"], entry["issued_at"].isoformat()
        )
        ext_id = base_id if len(parsed_infos) == 1 else f"{base_id}:{idx}"
        items.append(
            RawAlertItem(
                external_id=ext_id,
                title=entry["title"],
                summary=entry["summary"],
                instruction=entry["instruction"],
                source_url=entry["source_url"],
                issued_at=entry["issued_at"],
                expires_at=entry["expires_at"],
                severity=entry["severity"],
                urgency=entry["urgency"],
                certainty=entry["certainty"],
                area_names=entry["area_names"],
                coordinates=entry["coordinates"],
                raw_payload={
                    "identifier": identifier,
                    "status": status,
                    "msg_type": msg_type,
                    "sent": sent_raw,
                    "language": entry["language"],
                    "event": entry["event"],
                },
            )
        )
    return items


class CapXmlAdapter:
    """Adapter supporting direct OASIS CAP 1.2 XML and RSS feeds linking to CAP XML files."""

    async def fetch_result(
        self, client: httpx.AsyncClient, source: AlertSource
    ) -> AdapterFetchResult:
        """Fetch CAP XML or RSS-linked CAP XML items with conditional cache metadata."""
        resp, new_etag, new_last_mod, not_modified = await fetch_source_response(client, source)
        if not_modified or resp is None:
            return AdapterFetchResult(
                items=[],
                etag=new_etag,
                last_modified=new_last_mod,
                not_modified=True,
            )

        cfg = source.adapter_config or {}
        feed_mode = str(cfg.get("feed_mode") or "").strip().lower()
        max_items = max(1, int(cfg.get("max_items", 10)))

        # Detect direct <alert> vs RSS/Atom feed containing CAP links.
        parser = etree.XMLParser(resolve_entities=False, no_network=True)
        root_tag = ""
        try:
            root = etree.fromstring(resp.content, parser=parser)
            root_tag = local_tag_name(root.tag)
        except etree.XMLSyntaxError:
            if feed_mode != "rss_cap_links":
                raise

        if root_tag == "alert":
            items = parse_cap_xml(resp.content, source)
            return AdapterFetchResult(
                items=items[:max_items],
                etag=new_etag,
                last_modified=new_last_mod,
                not_modified=False,
            )

        if feed_mode == "rss_cap_links" or root_tag in {"rss", "feed", "rdf"}:
            parsed = feedparser.parse(resp.content)
            cap_urls: list[str] = []
            seen_urls: set[str] = set()
            for entry in parsed.entries:
                raw_link = str(entry.get("link") or "").strip()
                if not raw_link and entry.get("enclosures"):
                    raw_link = str(entry.enclosures[0].get("href") or "").strip()
                if not raw_link:
                    continue
                abs_url = urljoin(source.source_url, raw_link)
                if abs_url not in seen_urls:
                    seen_urls.add(abs_url)
                    cap_urls.append(abs_url)
                if len(cap_urls) >= max_items:
                    break

            if not cap_urls:
                return AdapterFetchResult(
                    items=[],
                    etag=new_etag,
                    last_modified=new_last_mod,
                    not_modified=False,
                )

            sem = asyncio.Semaphore(_MAX_LINK_CONCURRENCY)

            async def _fetch_cap_doc(cap_url: str) -> list[RawAlertItem]:
                async with sem:
                    sub_resp = await client.get(cap_url)
                    sub_resp.raise_for_status()
                    return parse_cap_xml(sub_resp.content, source, fallback_url=cap_url)

            results = await asyncio.gather(
                *(_fetch_cap_doc(u) for u in cap_urls),
                return_exceptions=True,
            )

            collected: list[RawAlertItem] = []
            first_exc: Exception | None = None
            success_count = 0
            for cap_url, res in zip(cap_urls, results, strict=True):
                if isinstance(res, Exception):
                    if first_exc is None:
                        first_exc = res
                    logger.warning(
                        "Failed fetching CAP item %s for %s: %s",
                        cap_url,
                        source.id,
                        res,
                    )
                    continue
                success_count += 1
                collected.extend(res)

            if success_count == 0 and first_exc is not None:
                raise first_exc

            return AdapterFetchResult(
                items=collected[:max_items],
                etag=new_etag,
                last_modified=new_last_mod,
                not_modified=False,
            )

        items = parse_cap_xml(resp.content, source)
        return AdapterFetchResult(
            items=items[:max_items],
            etag=new_etag,
            last_modified=new_last_mod,
            not_modified=False,
        )

    async def fetch(
        self, client: httpx.AsyncClient, source: AlertSource
    ) -> list[RawAlertItem]:
        """Fetch and parse CAP XML alert items."""
        return (await self.fetch_result(client, source)).items
