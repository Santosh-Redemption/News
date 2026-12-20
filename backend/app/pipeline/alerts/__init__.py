"""Official alert feed adapters, normalizer, and poller package."""

from __future__ import annotations

import asyncio
import hashlib
import html
import re
import time
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Protocol

import dateparser
import httpx
from lxml import html as lxml_html

from app.db.models import AlertSource
from app.pipeline.normalize import normalize_bangla

BST = timezone(timedelta(hours=6))

VALID_SEVERITIES: frozenset[str] = frozenset({"extreme", "severe", "moderate", "minor"})
VALID_URGENCIES: frozenset[str] = frozenset({"immediate", "expected", "future", "past", "unknown"})
VALID_CERTAINTIES: frozenset[str] = frozenset(
    {"observed", "likely", "possible", "unlikely", "unknown"}
)

DEFAULT_REQUEST_HEADERS: dict[str, str] = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36 "
        "AparajeyoNewsBot/1.0 (+https://news.aparajeyo.com)"
    ),
    "Accept": (
        "application/xml,text/xml,application/rss+xml,application/json,"
        "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8"
    ),
    "Accept-Language": "bn-BD,bn;q=0.9,en-US;q=0.8,en;q=0.7",
}

_WS_RE = re.compile(r"\s+")


@dataclass(slots=True)
class RawAlertItem:
    """Normalized intermediate alert item produced by source adapters."""

    external_id: str
    title: str
    summary: str
    instruction: str | None = None
    source_url: str | None = None
    issued_at: datetime | None = None
    expires_at: datetime | None = None
    severity: str | None = None
    urgency: str | None = None
    certainty: str | None = None
    area_names: list[str] = field(default_factory=list)
    coordinates: tuple[float, float] | None = None
    raw_payload: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class CancelledReference:
    """Reference to an earlier alert cancelled by an OASIS CAP Cancel message."""

    sender: str
    identifier: str
    sent: str | None = None


@dataclass(slots=True)
class AdapterFetchResult:
    """Adapter fetch output including HTTP conditional caching metadata."""

    items: list[RawAlertItem]
    etag: str | None = None
    last_modified: str | None = None
    not_modified: bool = False
    cancelled_references: list[CancelledReference] = field(default_factory=list)


class AlertAdapterProtocol(Protocol):
    """Protocol implemented by every official alert feed adapter."""

    async def fetch(
        self, client: httpx.AsyncClient, source: AlertSource
    ) -> list[RawAlertItem]:
        """Fetch and parse raw alert items for an AlertSource."""
        ...


def local_tag_name(tag: object) -> str:
    """Return lowercase XML/HTML local tag name without namespace prefix."""
    if not isinstance(tag, str):
        return ""
    if "}" in tag:
        return tag.rsplit("}", 1)[1].lower()
    return tag.lower()


def strip_html_and_normalize(raw: str | None) -> str:
    """Strip HTML tags, unescape entities, and apply Bangla Unicode normalization."""
    if not raw:
        return ""
    text = raw.strip()
    if "<" in text and ">" in text:
        try:
            doc = lxml_html.fromstring(text)
            text = doc.text_content()
        except Exception:
            text = re.sub(r"<[^>]+>", " ", text)
    cleaned = _WS_RE.sub(" ", html.unescape(text)).strip()
    return normalize_bangla(cleaned) if cleaned else ""


def parse_datetime_utc(
    raw: object,
    *,
    date_format: str | None = None,
) -> datetime | None:
    """Parse struct_time, epoch ms/s, strptime format, ISO, RFC2822, or freeform into UTC."""
    if raw is None:
        return None

    if isinstance(raw, time.struct_time):
        return datetime(*raw[:6], tzinfo=UTC)

    if isinstance(raw, datetime):
        dt = raw if raw.tzinfo is not None else raw.replace(tzinfo=BST)
        return dt.astimezone(UTC)

    if isinstance(raw, date):
        return datetime(raw.year, raw.month, raw.day, tzinfo=BST).astimezone(UTC)

    if isinstance(raw, int | float):
        val = float(raw)
        if abs(val) > 1e11:
            val /= 1000.0
        return datetime.fromtimestamp(val, tz=UTC)

    text_val = str(raw).strip()
    if not text_val:
        return None

    if date_format:
        try:
            dt = datetime.strptime(text_val, date_format)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=BST)
            return dt.astimezone(UTC)
        except ValueError:
            pass

    if text_val.isdigit():
        return parse_datetime_utc(int(text_val))

    try:
        iso_dt = datetime.fromisoformat(text_val.replace("Z", "+00:00"))
        if iso_dt.tzinfo is None:
            iso_dt = iso_dt.replace(tzinfo=BST)
        return iso_dt.astimezone(UTC)
    except ValueError:
        pass

    try:
        rfc_dt = parsedate_to_datetime(text_val)
        if rfc_dt.tzinfo is None:
            rfc_dt = rfc_dt.replace(tzinfo=BST)
        return rfc_dt.astimezone(UTC)
    except (TypeError, ValueError):
        pass

    parsed = dateparser.parse(
        text_val,
        settings={
            "TIMEZONE": "Asia/Dhaka",
            "RETURN_AS_TIMEZONE_AWARE": True,
        },
    )
    if parsed is not None:
        return parsed.astimezone(UTC)
    return None


def normalize_severity(raw: str | None, default: str) -> str:
    """Normalize severity to Alert DB check constraint values."""
    val = (raw or "").strip().lower()
    if val in VALID_SEVERITIES:
        return val
    fallback = (default or "moderate").strip().lower()
    return fallback if fallback in VALID_SEVERITIES else "moderate"


def normalize_urgency(raw: str | None, default: str = "unknown") -> str:
    """Normalize urgency to Alert DB check constraint values."""
    val = (raw or "").strip().lower()
    if val in VALID_URGENCIES:
        return val
    return default if default in VALID_URGENCIES else "unknown"


def normalize_certainty(raw: str | None, default: str = "unknown") -> str:
    """Normalize certainty to Alert DB check constraint values."""
    val = (raw or "").strip().lower()
    if val in VALID_CERTAINTIES:
        return val
    return default if default in VALID_CERTAINTIES else "unknown"


_CATEGORY_DEFAULT_TTL: dict[str, timedelta] = {
    "earthquake": timedelta(hours=24),
    "transport": timedelta(hours=12),
    "weather_cyclone": timedelta(hours=24),
    "flood": timedelta(hours=24),
    "multi_hazard": timedelta(hours=24),
    "power": timedelta(hours=24),
    "agriculture": timedelta(days=14),
    "health": timedelta(days=14),
    "cyber": timedelta(days=14),
    "fact_check": timedelta(days=14),
}

_SOURCE_DEFAULT_TTL: dict[str, timedelta] = {
    "usgs-bd-quakes": timedelta(hours=24),
    "dmp-traffic-alerts": timedelta(hours=12),
    "cirt-cyber-alerts": timedelta(days=14),
    "rumor-scanner": timedelta(days=14),
    "dismislab": timedelta(days=14),
    "fact-watch": timedelta(days=14),
    "bamis-ag-alerts": timedelta(days=14),
    "bmd-cap": timedelta(hours=24),
}


def resolve_default_ttl(source: AlertSource) -> timedelta:
    """Return configured or hazard-tiered default TTL for an alert source."""
    cfg = source.adapter_config or {}
    if cfg.get("ttl_hours") is not None:
        return timedelta(hours=max(0.01, float(cfg["ttl_hours"])))
    if cfg.get("ttl_days") is not None:
        return timedelta(days=max(0.01, float(cfg["ttl_days"])))
    if source.id in _SOURCE_DEFAULT_TTL:
        return _SOURCE_DEFAULT_TTL[source.id]
    category = (source.alert_category or "").strip().lower()
    return _CATEGORY_DEFAULT_TTL.get(category, timedelta(days=14))


def sha256_external_id(*parts: str) -> str:
    """Build deterministic SHA-256 hex digest from normalized string parts."""
    joined = "|".join(normalize_bangla(p) if p else "" for p in parts)
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()


async def fetch_source_response(
    client: httpx.AsyncClient,
    source: AlertSource,
) -> tuple[httpx.Response | None, str | None, str | None, bool]:
    """Perform conditional GET for an alert source, handling 304, retry, and error statuses."""
    headers: dict[str, str] = {}
    if source.last_etag:
        headers["If-None-Match"] = source.last_etag
    if source.last_modified:
        headers["If-Modified-Since"] = source.last_modified

    get_kwargs: dict[str, Any] = {"headers": headers or None}
    timeout_raw = (source.adapter_config or {}).get("timeout_seconds")
    if timeout_raw is not None:
        read_s = max(1.0, float(timeout_raw))
        get_kwargs["timeout"] = httpx.Timeout(
            connect=min(10.0, read_s),
            read=read_s,
            write=10.0,
            pool=10.0,
        )

    resp: httpx.Response | None = None
    for attempt in range(2):
        try:
            resp = await client.get(source.source_url, **get_kwargs)
            break
        except httpx.TransportError:
            if attempt == 0:
                await asyncio.sleep(1.0)
                continue
            raise

    assert resp is not None
    new_etag = resp.headers.get("etag") or source.last_etag
    new_last_mod = resp.headers.get("last-modified") or source.last_modified

    if resp.status_code == 304:
        return (None, new_etag, new_last_mod, True)

    resp.raise_for_status()
    return (resp, new_etag, new_last_mod, False)


def get_adapter(adapter_type: str) -> AlertAdapterProtocol:
    """Return an adapter instance for the given AlertSource.adapter_type."""
    from app.pipeline.alerts.cap_xml import CapXmlAdapter
    from app.pipeline.alerts.html_bulletin import HtmlBulletinAdapter
    from app.pipeline.alerts.json_api import JsonApiAdapter
    from app.pipeline.alerts.rss_alert import RssAlertAdapter

    registry: dict[str, AlertAdapterProtocol] = {
        "cap_xml": CapXmlAdapter(),
        "json_api": JsonApiAdapter(),
        "rss_alert": RssAlertAdapter(),
        "html_bulletin": HtmlBulletinAdapter(),
    }
    adapter = registry.get(adapter_type)
    if adapter is None:
        raise ValueError(f"Unsupported alert adapter_type: {adapter_type!r}")
    return adapter


__all__ = [
    "AdapterFetchResult",
    "AlertAdapterProtocol",
    "BST",
    "CancelledReference",
    "DEFAULT_REQUEST_HEADERS",
    "RawAlertItem",
    "VALID_CERTAINTIES",
    "VALID_SEVERITIES",
    "VALID_URGENCIES",
    "fetch_source_response",
    "get_adapter",
    "local_tag_name",
    "normalize_certainty",
    "normalize_severity",
    "normalize_urgency",
    "parse_datetime_utc",
    "resolve_default_ttl",
    "sha256_external_id",
    "strip_html_and_normalize",
]
