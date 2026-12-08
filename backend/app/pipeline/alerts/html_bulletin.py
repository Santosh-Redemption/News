"""HTML bulletin scraper adapter using lxml XPath/CSS selectors and Bangla normalization."""

from __future__ import annotations

import asyncio
import logging
import re
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urljoin

import httpx
from lxml import etree
from lxml import html as lxml_html

from app.db.models import AlertSource
from app.pipeline.alerts import (
    DEFAULT_REQUEST_HEADERS,
    AdapterFetchResult,
    RawAlertItem,
    fetch_source_response,
    normalize_severity,
    normalize_urgency,
    parse_datetime_utc,
    sha256_external_id,
    strip_html_and_normalize,
)

logger = logging.getLogger(__name__)

_MAX_DETAIL_CONCURRENCY = 4
_DEFAULT_ITEM_XPATH = "//article | //table//tbody//tr | //ul/li[a]"
_BANGLA_SCRIPT_RE = re.compile(r"[\u0980-\u09ff]")


def _css_segment_to_xpath(segment: str) -> str:
    """Convert a single simple CSS selector segment (tag#id.cls1.cls2) into XPath."""
    seg = segment.strip()
    if not seg:
        return "*"

    tag = "*"
    m_tag = re.match(r"^([a-zA-Z][a-zA-Z0-9_-]*)", seg)
    pos = 0
    if m_tag:
        tag = m_tag.group(1)
        pos = m_tag.end()

    predicates: list[str] = []
    rest = seg[pos:]
    for m_id in re.finditer(r"#([a-zA-Z0-9_-]+)", rest):
        predicates.append(f"@id='{m_id.group(1)}'")
    for m_cls in re.finditer(r"\.([a-zA-Z0-9_-]+)", rest):
        cls_name = m_cls.group(1)
        predicates.append(
            f"contains(concat(' ', normalize-space(@class), ' '), ' {cls_name} ')"
        )
    for m_attr in re.finditer(r"\[([a-zA-Z0-9_-]+)(?:=['\"]?([^'\"\]]+)['\"]?)?\]", rest):
        attr_name, attr_val = m_attr.group(1), m_attr.group(2)
        if attr_val is not None:
            predicates.append(f"@{attr_name}='{attr_val}'")
        else:
            predicates.append(f"@{attr_name}")
    for m_nth in re.finditer(r":nth-child\((\d+)\)", rest):
        predicates.append(m_nth.group(1))

    if predicates:
        return f"{tag}[{' and '.join(predicates)}]"
    return tag


def _css_to_xpath(selector: str, *, relative: bool = False) -> str:
    """Translate basic CSS selector chains ('div.card ul > li') to XPath."""
    alternatives: list[str] = []
    for raw_alt in selector.split(","):
        alt = raw_alt.strip()
        if not alt:
            continue
        # Tokenize combinators ('>' vs descendant space) cleanly.
        tokens = re.split(r"\s*(>)\s*|\s+", alt)
        parts: list[str] = []
        pending_axis = ".//" if relative else "//"
        for tok in tokens:
            if not tok:
                continue
            if tok == ">":
                pending_axis = "/" if parts else ("./" if relative else "/")
                continue
            parts.append(f"{pending_axis}{_css_segment_to_xpath(tok)}")
            pending_axis = "//"
        if parts:
            alternatives.append("".join(parts))
    return " | ".join(alternatives)


def _resolve_selector(
    cfg: dict[str, Any],
    xpath_key: str,
    css_keys: tuple[str, ...],
    *,
    relative: bool,
    default_xpath: str | None = None,
) -> str | None:
    """Resolve XPath expression directly or from CSS selector aliases."""
    xpath_val = cfg.get(xpath_key)
    if isinstance(xpath_val, str) and xpath_val.strip():
        return xpath_val.strip()
    for css_key in css_keys:
        css_val = cfg.get(css_key)
        if isinstance(css_val, str) and css_val.strip():
            converted = _css_to_xpath(css_val.strip(), relative=relative)
            if converted:
                return converted
    return default_xpath


def _parse_html_tree(content: bytes, text_fallback: str | None = None) -> lxml_html.HtmlElement:
    """Parse HTML bytes with explicit UTF-8 parser so Bangla script never misdecodes."""
    parser = lxml_html.HTMLParser(encoding="utf-8")
    try:
        doc = lxml_html.fromstring(content, parser=parser)
        if doc is not None:
            return doc
    except Exception:
        pass
    return lxml_html.fromstring(text_fallback or content.decode("utf-8", errors="replace"))


def _eval_xpath_text(node: etree._Element, expr: str | None) -> str:
    """Evaluate XPath expression on node and return normalized joined text."""
    if not expr:
        return ""
    res = node.xpath(expr)
    if isinstance(res, list):
        parts: list[str] = []
        for item in res:
            if isinstance(item, etree._Element):
                txt = " ".join(item.itertext())
            else:
                txt = str(item)
            cleaned = strip_html_and_normalize(txt)
            if cleaned:
                parts.append(cleaned)
        return strip_html_and_normalize(" ".join(parts))
    if res is None:
        return ""
    return strip_html_and_normalize(str(res))


def _eval_xpath_href(node: etree._Element, expr: str | None) -> str:
    """Evaluate link XPath/CSS expression and return first href/URL string."""
    if not expr:
        return ""
    res = node.xpath(expr)
    if isinstance(res, list):
        for item in res:
            if isinstance(item, etree._Element):
                href = item.get("href") or "".join(item.itertext())
                if href and href.strip():
                    return href.strip()
            elif isinstance(item, str) and item.strip():
                return item.strip()
        return ""
    return str(res).strip() if res else ""


def _extract_date_from_candidates(
    candidates: list[str],
    *,
    date_regex: str | None,
    date_format: str | None,
) -> tuple[datetime | None, str]:
    """Extract and parse bulletin date from candidate strings via optional regex/format."""
    for cand in candidates:
        if not cand:
            continue
        matched_str = cand
        if date_regex:
            m = re.search(date_regex, cand)
            if not m:
                continue
            matched_str = m.group(1) if m.groups() else m.group(0)
        parsed = parse_datetime_utc(matched_str, date_format=date_format)
        if parsed is not None:
            return parsed, matched_str
    return None, ""


async def _fetch_detail_fields(
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    link: str,
    *,
    detail_title_xpath: str | None,
    detail_body_xpath: str | None,
    detail_date_xpath: str | None,
) -> tuple[str, str, str]:
    """Fetch a linked bulletin detail page and extract title, body, and date strings."""
    async with sem:
        resp = await client.get(link, headers=DEFAULT_REQUEST_HEADERS)
        resp.raise_for_status()
    doc = _parse_html_tree(resp.content, resp.text)
    d_title = _eval_xpath_text(doc, detail_title_xpath)
    d_body = _eval_xpath_text(doc, detail_body_xpath)
    d_date = _eval_xpath_text(doc, detail_date_xpath)
    return d_title, d_body, d_date


class HtmlBulletinAdapter:
    """Adapter scraping structured HTML warning tables and lists via lxml selectors."""

    async def fetch_result(
        self, client: httpx.AsyncClient, source: AlertSource
    ) -> AdapterFetchResult:
        """Fetch HTML bulletin index (and optional detail pages) with Bangla normalization."""
        resp, new_etag, new_last_mod, not_modified = await fetch_source_response(client, source)
        if not_modified or resp is None:
            return AdapterFetchResult(
                items=[],
                etag=new_etag,
                last_modified=new_last_mod,
                not_modified=True,
            )

        cfg = source.adapter_config or {}
        max_items = max(1, int(cfg.get("max_items", 15)))
        item_xpath = _resolve_selector(
            cfg,
            "item_xpath",
            ("item_selector", "item_css"),
            relative=False,
            default_xpath=_DEFAULT_ITEM_XPATH,
        )
        title_xpath = _resolve_selector(
            cfg,
            "title_xpath",
            ("title_selector", "title_css"),
            relative=True,
            default_xpath=".//a | .",
        )
        summary_xpath = _resolve_selector(
            cfg, "summary_xpath", ("summary_selector", "summary_css"), relative=True
        )
        date_xpath = _resolve_selector(
            cfg, "date_xpath", ("date_selector", "date_css"), relative=True
        )
        link_xpath = _resolve_selector(
            cfg,
            "link_xpath",
            ("link_selector", "link_css"),
            relative=True,
            default_xpath=".//a/@href",
        )
        severity_xpath = _resolve_selector(
            cfg, "severity_xpath", ("severity_selector", "severity_css"), relative=True
        )
        urgency_xpath = _resolve_selector(
            cfg, "urgency_xpath", ("urgency_selector", "urgency_css"), relative=True
        )
        area_xpath = _resolve_selector(
            cfg, "area_xpath", ("area_selector", "area_css"), relative=True
        )

        detail_title_xpath = _resolve_selector(
            cfg, "detail_title_xpath", ("detail_title_selector",), relative=False
        )
        detail_body_xpath = _resolve_selector(
            cfg, "detail_body_xpath", ("detail_body_selector",), relative=False
        )
        detail_date_xpath = _resolve_selector(
            cfg, "detail_date_xpath", ("detail_date_selector",), relative=False
        )
        fetch_detail = bool(detail_title_xpath or detail_body_xpath or cfg.get("fetch_detail"))

        date_regex = str(cfg["date_regex"]) if cfg.get("date_regex") else None
        date_format = str(cfg["date_format"]) if cfg.get("date_format") else None
        default_area = strip_html_and_normalize(str(cfg.get("default_area_name") or ""))

        doc = _parse_html_tree(resp.content, resp.text)
        raw_nodes = doc.xpath(item_xpath) if item_xpath else []
        nodes = [n for n in raw_nodes if isinstance(n, etree._Element)]

        extracted_rows: list[dict[str, Any]] = []
        for node in nodes:
            title = _eval_xpath_text(node, title_xpath)
            if not title:
                continue
            raw_link = _eval_xpath_href(node, link_xpath)
            abs_link = urljoin(source.source_url, raw_link) if raw_link else ""
            summary = _eval_xpath_text(node, summary_xpath)
            date_text = _eval_xpath_text(node, date_xpath)
            node_text = strip_html_and_normalize(" ".join(node.itertext()))
            sev_raw = _eval_xpath_text(node, severity_xpath)
            urg_raw = _eval_xpath_text(node, urgency_xpath)
            area_raw = _eval_xpath_text(node, area_xpath)

            extracted_rows.append(
                {
                    "title": title,
                    "link": abs_link,
                    "summary": summary,
                    "date_text": date_text,
                    "node_text": node_text,
                    "severity_raw": sev_raw,
                    "urgency_raw": urg_raw,
                    "area_raw": area_raw,
                }
            )
            if len(extracted_rows) >= max_items:
                break

        detail_results: dict[int, tuple[str, str, str]] = {}
        if fetch_detail and extracted_rows:
            sem = asyncio.Semaphore(_MAX_DETAIL_CONCURRENCY)
            detail_jobs = [
                (idx, row["link"])
                for idx, row in enumerate(extracted_rows)
                if row["link"]
            ]
            if detail_jobs:
                fetched = await asyncio.gather(
                    *(
                        _fetch_detail_fields(
                            client,
                            sem,
                            link,
                            detail_title_xpath=detail_title_xpath,
                            detail_body_xpath=detail_body_xpath,
                            detail_date_xpath=detail_date_xpath,
                        )
                        for _, link in detail_jobs
                    ),
                    return_exceptions=True,
                )
                for (idx, link), res in zip(detail_jobs, fetched, strict=True):
                    if isinstance(res, Exception):
                        logger.warning(
                            "Detail page fetch failed for %s (%s): %s", source.id, link, res
                        )
                        continue
                    detail_results[idx] = res

        items: list[RawAlertItem] = []
        seen_ids: set[str] = set()
        now_utc = datetime.now(UTC)

        for idx, row in enumerate(extracted_rows):
            title = row["title"]
            summary = row["summary"]
            detail_date = ""
            extra_payload: dict[str, Any] = {}
            if idx in detail_results:
                d_title, d_body, d_date = detail_results[idx]
                if d_title:
                    if _BANGLA_SCRIPT_RE.search(d_title) and not _BANGLA_SCRIPT_RE.search(title):
                        extra_payload["headline_en"] = title
                        extra_payload["headline_bn"] = d_title
                        if not d_body and not summary:
                            summary = f"{title} — {d_title}"
                    title = d_title
                if d_body:
                    summary = d_body
                if d_date:
                    detail_date = d_date

            if not summary:
                summary = title

            date_candidates: list[str] = []
            if row["date_text"]:
                date_candidates.append(row["date_text"])
            if detail_date:
                date_candidates.append(detail_date)
            if not row["date_text"] and date_regex:
                date_candidates.extend([title, row["node_text"], summary])

            issued_at, date_anchor = _extract_date_from_candidates(
                date_candidates,
                date_regex=date_regex,
                date_format=date_format,
            )
            if issued_at is None:
                issued_at = now_utc

            link = row["link"]
            if link:
                ext_id = sha256_external_id(source.id, link, title)
            else:
                ext_id = sha256_external_id(source.id, title, date_anchor or summary[:120])

            if ext_id in seen_ids:
                continue
            seen_ids.add(ext_id)

            area_names: list[str] = []
            if row["area_raw"]:
                area_names.append(row["area_raw"])
            elif default_area:
                area_names.append(default_area)

            items.append(
                RawAlertItem(
                    external_id=ext_id,
                    title=title,
                    summary=summary,
                    instruction=None,
                    source_url=link or source.source_url,
                    issued_at=issued_at,
                    expires_at=None,
                    severity=normalize_severity(row["severity_raw"], source.default_severity),
                    urgency=normalize_urgency(
                        row["urgency_raw"],
                        "expected" if source.priority_tier == 1 else "unknown",
                    ),
                    certainty="observed",
                    area_names=area_names,
                    coordinates=None,
                    raw_payload={
                        "link": link or None,
                        "date_raw": date_anchor or row["date_text"] or None,
                        "index_title": row["title"],
                        **extra_payload,
                    },
                )
            )

        return AdapterFetchResult(
            items=items,
            etag=new_etag,
            last_modified=new_last_mod,
            not_modified=False,
        )

    async def fetch(
        self, client: httpx.AsyncClient, source: AlertSource
    ) -> list[RawAlertItem]:
        """Fetch and parse HTML bulletin alert items."""
        return (await self.fetch_result(client, source)).items
