"""Async tiered RSS, XML SitemapIndex, and Google News RSS feed ingestor."""

from __future__ import annotations

import asyncio
import gzip
import html
import logging
import re
import time
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import urlparse
from uuid import UUID, uuid4

import dateparser
import feedparser
import httpx
import newspaper
import numpy as np
import trafilatura
import zstandard as zstd
from datasketch import MinHash
from lxml import etree
from lxml import html as lxml_html
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import NewsArticle, Outlet
from app.pipeline.normalize import (
    is_junk_section_page,
    normalize_bangla,
    strip_article_boilerplate,
)

logger = logging.getLogger(__name__)

_BST = timezone(timedelta(hours=6))
_MINHASH_NUM_PERM = 128
_MINHASH_SEED = 1
_MINHASH_SCHEME: str | None = getattr(
    MinHash(num_perm=_MINHASH_NUM_PERM, seed=_MINHASH_SEED), "scheme", None
)

_DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36 "
        "AparajeyoNewsBot/1.0 (+https://news.aparajeyo.com)"
    ),
    "Accept": (
        "text/html,application/xhtml+xml,application/xml;q=0.9,"
        "application/rss+xml,application/atom+xml;q=0.9,*/*;q=0.8"
    ),
    "Accept-Language": "bn-BD,bn;q=0.9,en-US;q=0.8,en;q=0.7",
}

_HTTP_TIMEOUT = httpx.Timeout(connect=10.0, read=15.0, write=10.0, pool=10.0)
_BLOCKED_STATUS_CODES = {401, 403, 406, 429, 451}
_JS_GATE_MARKERS = (
    "just a moment",
    "attention required",
    "enable javascript",
    "checking your browser",
    "cf-browser-verification",
    "access denied",
    "please turn javascript on",
    "ddos protection by",
)
_EXCLUDED_SITEMAP_RE = re.compile(
    r"(category|tag|author|page|image|video|taxonomy|section|archive|misc)",
    re.IGNORECASE,
)
_NEWS_SITEMAP_RE = re.compile(r"(news[-_]?sitemap|sitemap[-_]?news|/news\.xml)", re.IGNORECASE)
_ARTICLE_SITEMAP_RE = re.compile(r"(post|article|story|stories|content|daily)", re.IGNORECASE)
_DIGITS_RE = re.compile(r"(\d+)")
_DATE_IN_URL_RE = re.compile(r"(20\d{2})[-_/]?(\d{2})?(?:[-_/]?(\d{2}))?")
_URL_DEDUP_BATCH_SIZE = 500


@dataclass(slots=True)
class _FeedCandidate:
    """Normalized candidate entry extracted from RSS, Sitemap, or Google News RSS."""

    url: str
    title: str
    published_time: datetime
    rss_snippet: str
    has_feed_date: bool = True
    rss_categories: list[str] = field(default_factory=list)


@dataclass(slots=True)
class _FetchedArticle:
    """Ready-to-insert article payload produced by async HTTP + thread extraction."""

    outlet_id: str
    url: str
    title: str
    title_norm: str
    body: str
    body_norm: str
    raw_html_zstd: bytes | None
    language: str
    published_time: datetime
    minhash_sig: bytes
    body_quality: str = "full"
    rss_categories: list[str] = field(default_factory=list)


@dataclass(slots=True)
class _OutletFeedFetch:
    """Intermediate feed-collection result prior to batched URL deduplication."""

    outlet: Outlet
    succeeded: bool
    new_etag: str | None
    new_last_modified: str | None
    candidates: list[_FeedCandidate]


@dataclass(slots=True)
class _OutletPollResult:
    """Outcome of polling a single outlet."""

    outlet_id: str
    succeeded: bool
    new_etag: str | None
    new_last_modified: str | None
    articles: list[_FetchedArticle]


class _DomainRateLimiter:
    """Per-domain concurrency semaphore and slot-reserved rate limiter."""

    def __init__(self, max_concurrency: int = 4) -> None:
        self._max_concurrency = max_concurrency
        self._semaphores: dict[str, asyncio.Semaphore] = {}
        self._locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._next_allowed: dict[str, float] = {}

    def _get_semaphore(self, domain: str) -> asyncio.Semaphore:
        sem = self._semaphores.get(domain)
        if sem is None:
            sem = asyncio.Semaphore(self._max_concurrency)
            self._semaphores[domain] = sem
        return sem

    async def acquire(self, url: str, rate_limit_rpm: int) -> asyncio.Semaphore:
        """Reserve next rate-limit slot under lock, sleep outside lock, then acquire sem."""
        domain = urlparse(url).netloc.lower() or "default"
        effective_rpm = (
            max(rate_limit_rpm, 120)
            if domain == "news.google.com"
            else max(1, rate_limit_rpm)
        )
        interval = 60.0 / float(effective_rpm)

        async with self._locks[domain]:
            now = time.monotonic()
            slot = max(now, self._next_allowed.get(domain, now))
            self._next_allowed[domain] = slot + interval
            wait_seconds = max(0.0, slot - now)

        if wait_seconds > 0.0:
            await asyncio.sleep(wait_seconds)

        sem = self._get_semaphore(domain)
        await sem.acquire()
        return sem


def compute_minhash_bytes(title_norm: str, body_norm: str) -> bytes:
    """Compute serialized 128-perm MinHash(seed=1) signature bytes (<u8)."""
    text_val = f"{title_norm}\n{body_norm}".strip()
    words = text_val.split()
    if len(words) < 12:
        if not text_val:
            shingles = [""]
        elif len(text_val) <= 5:
            shingles = [text_val]
        else:
            shingles = [text_val[i : i + 5] for i in range(len(text_val) - 4)]
    else:
        shingles = [" ".join(words[i : i + 4]) for i in range(len(words) - 3)]

    mh = MinHash(num_perm=_MINHASH_NUM_PERM, seed=_MINHASH_SEED)
    for shingle in shingles:
        mh.update(shingle.encode("utf-8"))
    return np.asarray(mh.hashvalues, dtype="<u8").tobytes()


def minhash_from_bytes(sig: bytes) -> MinHash:
    """Reconstruct a MinHash(seed=1) object from serialized <u8 signature bytes."""
    arr = np.frombuffer(sig, dtype="<u8").copy()
    if _MINHASH_SCHEME is not None:
        return MinHash(
            num_perm=len(arr),
            seed=_MINHASH_SEED,
            hashvalues=arr,
            scheme=_MINHASH_SCHEME,
        )
    return MinHash(num_perm=len(arr), seed=_MINHASH_SEED, hashvalues=arr)


def _strip_html_text(raw: str | None) -> str:
    """Strip HTML tags and unescape entities cleanly."""
    if not raw:
        return ""
    cleaned = raw.strip()
    if "<" in cleaned and ">" in cleaned:
        try:
            doc = lxml_html.fromstring(cleaned)
            cleaned = doc.text_content()
        except Exception:
            cleaned = re.sub(r"<[^>]+>", " ", cleaned)
    return re.sub(r"\s+", " ", html.unescape(cleaned)).strip()


def _try_parse_datetime_utc(raw: object) -> datetime | None:
    """Parse RSS struct_time, date/datetime, or ISO/RFC string into UTC, or None."""
    if raw is None:
        return None

    if isinstance(raw, time.struct_time):
        return datetime(*raw[:6], tzinfo=UTC)

    if isinstance(raw, datetime):
        if raw.tzinfo is not None:
            return raw.astimezone(UTC)
        return raw.replace(tzinfo=_BST).astimezone(UTC)

    if isinstance(raw, date):
        return datetime(raw.year, raw.month, raw.day, tzinfo=_BST).astimezone(UTC)

    text_val = str(raw).strip()
    if not text_val:
        return None

    # ISO-8601 fast path
    try:
        iso_dt = datetime.fromisoformat(text_val.replace("Z", "+00:00"))
        if iso_dt.tzinfo is None:
            iso_dt = iso_dt.replace(tzinfo=_BST)
        return iso_dt.astimezone(UTC)
    except ValueError:
        pass

    # RFC 2822 email date fast path
    try:
        rfc_dt = parsedate_to_datetime(text_val)
        if rfc_dt.tzinfo is None:
            rfc_dt = rfc_dt.replace(tzinfo=_BST)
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


def _parse_datetime_utc(raw: object, *, fallback: datetime | None = None) -> datetime:
    """Parse RSS struct_time or ISO/RFC datetime string into timezone-aware UTC."""
    parsed = _try_parse_datetime_utc(raw)
    if parsed is not None:
        return parsed
    return fallback or datetime.now(UTC)


def _is_js_gate_or_block(title: str | None, body: str | None, html_text: str) -> bool:
    """Detect Cloudflare / JS-wall / anti-bot interstitial pages."""
    combined = f"{title or ''}\n{body or ''}".lower()
    if any(marker in combined for marker in _JS_GATE_MARKERS):
        return True
    if not body and any(marker in html_text[:4000].lower() for marker in _JS_GATE_MARKERS):
        return True
    return False


def _extract_html_sync(
    html_text: str, url: str
) -> tuple[str | None, str | None, datetime | None]:
    """Extract title, body, and publish date using Trafilatura with Newspaper4k fallback."""
    extracted_title: str | None = None
    extracted_body: str | None = None
    extracted_date_raw: object = None

    try:
        doc = trafilatura.bare_extraction(
            html_text,
            url=url,
            include_comments=False,
            include_tables=False,
            with_metadata=True,
        )
        if doc is not None:
            if isinstance(doc, dict):
                extracted_title = doc.get("title")
                extracted_body = doc.get("text")
                extracted_date_raw = doc.get("date")
            else:
                extracted_title = getattr(doc, "title", None)
                extracted_body = getattr(doc, "text", None)
                extracted_date_raw = getattr(doc, "date", None)
    except Exception:
        logger.debug("Trafilatura bare_extraction failed for %s", url, exc_info=True)

    if not extracted_body or len(extracted_body.strip()) < 100:
        try:
            text_only = trafilatura.extract(
                html_text,
                url=url,
                include_comments=False,
                include_tables=False,
                no_fallback=False,
            )
            if text_only and len(text_only.strip()) > len((extracted_body or "").strip()):
                extracted_body = text_only.strip()
        except Exception:
            logger.debug("Trafilatura extract failed for %s", url, exc_info=True)

    if not extracted_body or len(extracted_body.strip()) < 100:
        try:
            art = newspaper.Article(url=url)
            art.download(input_html=html_text)
            art.parse()
            if art.title and not extracted_title:
                extracted_title = art.title.strip()
            if art.text and len(art.text.strip()) > len((extracted_body or "").strip()):
                extracted_body = art.text.strip()
            if art.publish_date and not extracted_date_raw:
                extracted_date_raw = art.publish_date
        except Exception:
            logger.debug("Newspaper4k fallback failed for %s", url, exc_info=True)

    extracted_date = _try_parse_datetime_utc(extracted_date_raw)

    return (
        extracted_title.strip() if extracted_title else None,
        extracted_body.strip() if extracted_body else None,
        extracted_date,
    )


def _compress_html_zstd(raw_bytes: bytes) -> bytes:
    """Compress raw HTML bytes using Zstandard."""
    compressor = zstd.ZstdCompressor(level=3)
    return compressor.compress(raw_bytes)


def _maybe_gunzip(content: bytes) -> bytes:
    """Decompress gzip payloads when XML sitemaps are served compressed."""
    if content[:2] == b"\x1f\x8b":
        try:
            return gzip.decompress(content)
        except Exception:
            return content
    return content


def _local_name(tag: object) -> str:
    """Return local XML tag name without namespace prefix."""
    if not isinstance(tag, str):
        return ""
    if "}" in tag:
        return tag.rsplit("}", 1)[1].lower()
    return tag.lower()


def _sitemap_priority(
    loc: str, lastmod: datetime | None, index: int
) -> tuple[int, int, float, int, int]:
    """Score sub-sitemap entries so newest news/article sitemaps sort first."""
    low = loc.lower()
    not_excluded = 0 if _EXCLUDED_SITEMAP_RE.search(low) else 1
    if _NEWS_SITEMAP_RE.search(low):
        kind_score = 3
    elif _ARTICLE_SITEMAP_RE.search(low):
        kind_score = 2
    else:
        kind_score = 1

    lastmod_ts = lastmod.timestamp() if lastmod is not None else 0.0
    date_match = _DATE_IN_URL_RE.search(low)
    date_num = 0
    if date_match:
        yr = int(date_match.group(1))
        mo = int(date_match.group(2) or 0)
        dy = int(date_match.group(3) or 0)
        date_num = yr * 10000 + mo * 100 + dy
    nums = _DIGITS_RE.findall(low.rsplit("/", 1)[-1])
    tail_num = int(nums[-1]) if nums else 0
    return (not_excluded, kind_score, lastmod_ts, max(date_num, tail_num), -index)


def _parse_sitemap_xml(content: bytes) -> tuple[str, list[tuple[str, datetime | None, str | None]]]:
    """Parse sitemapindex or urlset XML using safe lxml recovery parser."""
    raw = _maybe_gunzip(content)
    parser = etree.XMLParser(recover=True, resolve_entities=False, no_network=True)
    root = etree.fromstring(raw, parser=parser)
    if root is None:
        return ("unknown", [])

    root_tag = _local_name(root.tag)
    if root_tag == "sitemapindex":
        entries: list[tuple[str, datetime | None, str | None]] = []
        for child in root:
            if _local_name(child.tag) != "sitemap":
                continue
            loc = ""
            lastmod: datetime | None = None
            for sub in child:
                name = _local_name(sub.tag)
                if name == "loc" and sub.text:
                    loc = sub.text.strip()
                elif name == "lastmod" and sub.text:
                    lastmod = _try_parse_datetime_utc(sub.text.strip())
            if loc:
                entries.append((loc, lastmod, None))
        return ("sitemapindex", entries)

    if root_tag == "urlset":
        urls: list[tuple[str, datetime | None, str | None]] = []
        for child in root:
            if _local_name(child.tag) != "url":
                continue
            loc = ""
            lastmod: datetime | None = None
            news_title: str | None = None
            news_pub: datetime | None = None
            for sub in child:
                name = _local_name(sub.tag)
                if name == "loc" and sub.text:
                    loc = sub.text.strip()
                elif name == "lastmod" and sub.text:
                    lastmod = _try_parse_datetime_utc(sub.text.strip())
                elif name == "news":
                    for nchild in sub:
                        nname = _local_name(nchild.tag)
                        if nname == "title" and nchild.text:
                            news_title = _strip_html_text(nchild.text)
                        elif nname == "publication_date" and nchild.text:
                            news_pub = _try_parse_datetime_utc(nchild.text.strip())
            if loc:
                urls.append((loc, news_pub or lastmod, news_title))
        return ("urlset", urls)

    return ("unknown", [])


def _extract_rss_categories(entry: Mapping[str, Any]) -> list[str]:
    """Extract deduplicated category/tag terms from a feedparser entry."""
    raw_cats: list[str] = []
    tags = entry.get("tags")
    if isinstance(tags, list):
        for tag in tags:
            if isinstance(tag, Mapping):
                term = tag.get("term") or tag.get("label") or ""
                cleaned = _strip_html_text(str(term))
                if cleaned:
                    raw_cats.append(cleaned)
            elif isinstance(tag, str):
                cleaned = _strip_html_text(tag)
                if cleaned:
                    raw_cats.append(cleaned)
    single_cat = entry.get("category")
    if isinstance(single_cat, str):
        cleaned = _strip_html_text(single_cat)
        if cleaned:
            raw_cats.append(cleaned)

    seen: set[str] = set()
    deduped: list[str] = []
    for cat in raw_cats:
        key = cat.casefold()
        if key not in seen:
            seen.add(key)
            deduped.append(cat)
    return deduped


def _parse_rss_candidates(
    content: bytes,
    max_candidates: int,
    *,
    is_gnews: bool = False,
) -> list[_FeedCandidate]:
    """Parse RSS or Atom XML payload into normalized candidates."""
    parsed = feedparser.parse(content)
    candidates: list[_FeedCandidate] = []
    seen: set[str] = set()
    now_utc = datetime.now(UTC)

    for entry in parsed.entries[: max_candidates * 2]:
        link = str(entry.get("link") or "").strip()
        if not link or link in seen:
            continue
        seen.add(link)

        raw_title = str(entry.get("title") or "").strip()
        title = _strip_html_text(raw_title)
        if is_gnews and " - " in title:
            # Strip Google News trailing " - Outlet Name" suffix when present.
            head, _sep, tail = title.rpartition(" - ")
            if len(head) >= 12 and len(tail) <= 45:
                title = head.strip()

        raw_desc = ""
        if entry.get("summary"):
            raw_desc = str(entry.get("summary"))
        elif entry.get("description"):
            raw_desc = str(entry.get("description"))
        elif entry.get("content"):
            content_list = entry.get("content") or []
            if isinstance(content_list, list) and content_list:
                raw_desc = str(content_list[0].get("value") or "")
        snippet = _strip_html_text(raw_desc)
        if is_gnews and title and snippet.startswith(title):
            snippet = snippet[len(title) :].strip(" -–|\u00a0")

        pub_raw = (
            entry.get("published_parsed")
            or entry.get("updated_parsed")
            or entry.get("published")
            or entry.get("updated")
        )
        parsed_pub = _try_parse_datetime_utc(pub_raw)
        has_feed_date = parsed_pub is not None
        pub_dt = parsed_pub if parsed_pub is not None else now_utc
        if pub_dt > now_utc + timedelta(hours=24):
            pub_dt = now_utc
            has_feed_date = False

        rss_categories = _extract_rss_categories(entry)

        if not title:
            continue

        candidates.append(
            _FeedCandidate(
                url=link,
                title=title,
                published_time=pub_dt,
                rss_snippet=snippet,
                has_feed_date=has_feed_date,
                rss_categories=rss_categories,
            )
        )
        if len(candidates) >= max_candidates:
            break

    return candidates


async def _rate_limited_get(
    client: httpx.AsyncClient,
    limiter: _DomainRateLimiter,
    url: str,
    *,
    rate_limit_rpm: int,
    headers: dict[str, str] | None = None,
) -> httpx.Response:
    """Perform a polite per-domain rate-limited GET request."""
    sem = await limiter.acquire(url, rate_limit_rpm)
    try:
        return await client.get(url, headers=headers)
    finally:
        sem.release()


async def _collect_outlet_candidates(
    client: httpx.AsyncClient,
    limiter: _DomainRateLimiter,
    outlet: Outlet,
    max_candidates: int,
    *,
    bypass_conditional: bool = False,
) -> tuple[bool, str | None, str | None, list[_FeedCandidate]]:
    """Fetch an outlet's feed (conditional GET) and return parsed article candidates."""
    req_headers: dict[str, str] = {}
    if not bypass_conditional:
        if outlet.last_etag:
            req_headers["If-None-Match"] = outlet.last_etag
        if outlet.last_modified:
            req_headers["If-Modified-Since"] = outlet.last_modified

    try:
        resp = await _rate_limited_get(
            client,
            limiter,
            outlet.feed_url,
            rate_limit_rpm=outlet.rate_limit_rpm,
            headers=req_headers or None,
        )
    except Exception as exc:
        logger.warning("Feed fetch error for outlet %s (%s): %s", outlet.id, outlet.feed_url, exc)
        return (False, outlet.last_etag, outlet.last_modified, [])

    new_etag = resp.headers.get("etag") or outlet.last_etag
    new_last_mod = resp.headers.get("last-modified") or outlet.last_modified

    if resp.status_code == 304:
        return (True, new_etag, new_last_mod, [])

    if resp.status_code >= 400:
        logger.warning(
            "Feed HTTP %s for outlet %s (%s)", resp.status_code, outlet.id, outlet.feed_url
        )
        return (False, outlet.last_etag, outlet.last_modified, [])

    if outlet.feed_type in ("rss", "gnews_rss"):
        candidates = await asyncio.to_thread(
            _parse_rss_candidates,
            resp.content,
            max_candidates,
            is_gnews=(outlet.feed_type == "gnews_rss"),
        )
        return (True, new_etag, new_last_mod, candidates)

    if outlet.feed_type == "sitemap":
        kind, entries = await asyncio.to_thread(_parse_sitemap_xml, resp.content)
        url_entries: list[tuple[str, datetime | None, str | None]] = []

        if kind == "sitemapindex":
            scored = sorted(
                enumerate(entries),
                key=lambda pair: _sitemap_priority(pair[1][0], pair[1][1], pair[0]),
                reverse=True,
            )
            for _idx, (sub_url, _sub_lastmod, _) in scored[:3]:
                try:
                    sub_resp = await _rate_limited_get(
                        client,
                        limiter,
                        sub_url,
                        rate_limit_rpm=outlet.rate_limit_rpm,
                    )
                    if sub_resp.status_code >= 400:
                        continue
                    sub_kind, sub_entries = await asyncio.to_thread(
                        _parse_sitemap_xml, sub_resp.content
                    )
                    if sub_kind == "urlset" and sub_entries:
                        url_entries = sub_entries
                        break
                except Exception as exc:
                    logger.debug("Sub-sitemap fetch failed for %s: %s", sub_url, exc)
        elif kind == "urlset":
            url_entries = entries

        if not url_entries:
            return (True, new_etag, new_last_mod, [])

        # Prefer dated/latest URLs when lastmod or news publication_date is present.
        if any(dt is not None for _, dt, _ in url_entries):
            url_entries.sort(
                key=lambda item: item[1].timestamp() if item[1] is not None else 0.0,
                reverse=True,
            )

        now_utc = datetime.now(UTC)
        candidates = []
        seen_urls: set[str] = set()
        for url, dt, news_title in url_entries:
            parsed_url = urlparse(url)
            if not parsed_url.scheme.startswith("http") or parsed_url.path in ("", "/"):
                continue
            if url in seen_urls:
                continue
            seen_urls.add(url)
            has_feed_date = dt is not None
            pub_dt = dt if dt is not None else now_utc
            if pub_dt > now_utc + timedelta(hours=24):
                pub_dt = now_utc
                has_feed_date = False
            candidates.append(
                _FeedCandidate(
                    url=url,
                    title=news_title or "",
                    published_time=pub_dt,
                    rss_snippet="",
                    has_feed_date=has_feed_date,
                    rss_categories=[],
                )
            )
            if len(candidates) >= max_candidates:
                break
        return (True, new_etag, new_last_mod, candidates)

    logger.warning("Unknown feed_type %r for outlet %s", outlet.feed_type, outlet.id)
    return (False, outlet.last_etag, outlet.last_modified, [])


async def _fetch_and_build_article(
    client: httpx.AsyncClient,
    limiter: _DomainRateLimiter,
    outlet: Outlet,
    cand: _FeedCandidate,
    *,
    effective_rpm: int | None = None,
) -> _FetchedArticle | None:
    """Fetch article HTML, extract text in thread, compress HTML, and compute MinHash."""
    html_bytes: bytes | None = None
    extracted_title: str | None = None
    extracted_body: str | None = None
    extracted_date: object = None
    blocked_or_failed = False
    body_quality = "full"
    rpm_budget = effective_rpm if effective_rpm is not None else outlet.rate_limit_rpm

    # Google News RSS links always point to news.google.com JS-redirect shells;
    # use the clean RSS title + snippet directly without wasting a rate-limited GET.
    cand_host = urlparse(cand.url).netloc.lower()
    if outlet.feed_type == "gnews_rss" and "news.google.com" in cand_host:
        blocked_or_failed = True
        body_quality = "snippet"
    else:
        try:
            resp = await _rate_limited_get(
                client,
                limiter,
                cand.url,
                rate_limit_rpm=rpm_budget,
            )
            final_host = urlparse(str(resp.url)).netloc.lower()
            if resp.status_code in _BLOCKED_STATUS_CODES or resp.status_code >= 400:
                blocked_or_failed = True
            elif outlet.feed_type == "gnews_rss" and "news.google.com" in final_host:
                # Google News JS-redirect shell; avoid archiving shell HTML as article HTML.
                blocked_or_failed = True
                body_quality = "snippet"
            else:
                html_bytes = resp.content
                html_text = resp.text
                extracted_title, extracted_body, extracted_date = await asyncio.to_thread(
                    _extract_html_sync,
                    html_text,
                    str(resp.url),
                )
                if _is_js_gate_or_block(extracted_title, extracted_body, html_text):
                    blocked_or_failed = True
                    extracted_title = None
                    extracted_body = None
                    extracted_date = None
        except Exception as exc:
            logger.debug("Article fetch error for %s (%s): %s", outlet.id, cand.url, exc)
            blocked_or_failed = True

    title = (cand.title or extracted_title or "").strip()
    if extracted_title and (not cand.title or outlet.feed_type == "sitemap"):
        title = extracted_title.strip()

    body = strip_article_boilerplate(extracted_body or "")

    # Clean RSS/Google News snippet fallback when direct HTML is blocked/JS-gated/too short.
    if (blocked_or_failed or len(body) < 80) and outlet.feed_type in ("rss", "gnews_rss"):
        body_quality = "snippet"
        fallback_parts = [part for part in (cand.rss_snippet.strip(), cand.title.strip()) if part]
        if cand.rss_snippet.strip() and len(cand.rss_snippet.strip()) >= 40:
            body = cand.rss_snippet.strip()
        elif fallback_parts:
            body = " — ".join(dict.fromkeys(fallback_parts))
        if blocked_or_failed:
            html_bytes = None

    if not title or not body or len(body) < 20 or is_junk_section_page(title, body):
        return None

    published_time = cand.published_time
    if not cand.has_feed_date and extracted_date is not None:
        now_utc = datetime.now(UTC)
        parsed_html_dt = _parse_datetime_utc(extracted_date, fallback=published_time)
        if parsed_html_dt <= now_utc + timedelta(hours=24):
            published_time = parsed_html_dt

    title_norm = normalize_bangla(title)
    body_norm = normalize_bangla(body)
    if not title_norm or not body_norm:
        return None

    raw_html_zstd = (
        await asyncio.to_thread(_compress_html_zstd, html_bytes) if html_bytes is not None else None
    )
    minhash_sig = compute_minhash_bytes(title_norm, body_norm)

    return _FetchedArticle(
        outlet_id=outlet.id,
        url=cand.url,
        title=title,
        title_norm=title_norm,
        body=body,
        body_norm=body_norm,
        raw_html_zstd=raw_html_zstd,
        language=outlet.language,
        published_time=published_time,
        minhash_sig=minhash_sig,
        body_quality=body_quality,
        rss_categories=list(cand.rss_categories),
    )


async def _fetch_existing_urls(
    session: AsyncSession,
    candidate_urls: Sequence[str],
    *,
    batch_size: int = _URL_DEDUP_BATCH_SIZE,
) -> set[str]:
    """Query DB only for candidate URLs (in batches) to check which already exist."""
    unique_urls = list(dict.fromkeys(candidate_urls))
    if not unique_urls:
        return set()
    existing: set[str] = set()
    for start in range(0, len(unique_urls), batch_size):
        chunk = unique_urls[start : start + batch_size]
        res = await session.execute(
            select(NewsArticle.url).where(NewsArticle.url.in_(chunk))
        )
        existing.update(res.scalars().all())
    return existing


async def _fetch_outlet_articles(
    client: httpx.AsyncClient,
    limiter: _DomainRateLimiter,
    feed_result: _OutletFeedFetch,
    existing_urls: set[str],
    max_articles_per_outlet: int,
    *,
    target_date: date | None = None,
) -> _OutletPollResult:
    """Fetch HTML and build articles for fresh candidates of a single outlet."""
    outlet = feed_result.outlet
    if not feed_result.succeeded:
        return _OutletPollResult(
            outlet_id=outlet.id,
            succeeded=False,
            new_etag=feed_result.new_etag,
            new_last_modified=feed_result.new_last_modified,
            articles=[],
        )

    fresh_candidates = [c for c in feed_result.candidates if c.url not in existing_urls][
        :max_articles_per_outlet
    ]
    if not fresh_candidates:
        return _OutletPollResult(
            outlet_id=outlet.id,
            succeeded=True,
            new_etag=feed_result.new_etag,
            new_last_modified=feed_result.new_last_modified,
            articles=[],
        )

    effective_rpm = (
        max(outlet.rate_limit_rpm, 60)
        if target_date is not None
        else outlet.rate_limit_rpm
    )
    fetched_results = await asyncio.gather(
        *(
            _fetch_and_build_article(
                client,
                limiter,
                outlet,
                cand,
                effective_rpm=effective_rpm,
            )
            for cand in fresh_candidates
        ),
        return_exceptions=True,
    )

    articles: list[_FetchedArticle] = []
    for item in fetched_results:
        if isinstance(item, Exception):
            logger.debug("Unhandled fetch task error for %s: %s", outlet.id, item)
            continue
        if item is not None:
            articles.append(item)

    return _OutletPollResult(
        outlet_id=outlet.id,
        succeeded=True,
        new_etag=feed_result.new_etag,
        new_last_modified=feed_result.new_last_modified,
        articles=articles,
    )


async def _poll_single_outlet(
    client: httpx.AsyncClient,
    limiter: _DomainRateLimiter,
    outlet: Outlet,
    existing_urls: set[str],
    max_articles_per_outlet: int,
    *,
    target_date: date | None = None,
    bypass_conditional: bool = False,
) -> _OutletPollResult:
    """Poll one outlet end-to-end (feed -> new candidates -> concurrent HTML extraction)."""
    if target_date is not None:
        candidate_cap = max(max_articles_per_outlet * 2, 200)
    else:
        candidate_cap = min(max(max_articles_per_outlet * 2, 15), 30)
    ok, new_etag, new_last_mod, candidates = await _collect_outlet_candidates(
        client,
        limiter,
        outlet,
        candidate_cap,
        bypass_conditional=bypass_conditional or target_date is not None,
    )
    if ok and target_date is not None:
        candidates = [
            c
            for c in candidates
            if c.published_time.astimezone(_BST).date() == target_date
        ]
    feed_result = _OutletFeedFetch(
        outlet=outlet,
        succeeded=ok,
        new_etag=new_etag,
        new_last_modified=new_last_mod,
        candidates=candidates if ok else [],
    )
    return await _fetch_outlet_articles(
        client,
        limiter,
        feed_result,
        existing_urls,
        max_articles_per_outlet,
        target_date=target_date,
    )


async def poll_due_outlets(
    session: AsyncSession,
    force_all: bool = False,
    max_articles_per_outlet: int = 10,
    target_date: date | None = None,
) -> list[UUID]:
    """Poll active due outlets, extract & archive HTML, and insert ingested articles."""
    now_utc = datetime.now(UTC)
    outlets_res = await session.execute(
        select(Outlet)
        .where(Outlet.is_active.is_(True))
        .order_by(Outlet.tier.asc(), Outlet.id.asc())
    )
    all_outlets = list(outlets_res.scalars().all())

    due_outlets: list[Outlet] = []
    for outlet in all_outlets:
        if force_all or outlet.last_polled_at is None:
            due_outlets.append(outlet)
            continue
        next_due = outlet.last_polled_at + timedelta(minutes=outlet.poll_interval_minutes)
        if now_utc >= next_due:
            due_outlets.append(outlet)

    if not due_outlets:
        return []

    logger.info("Polling %d outlets (target_date=%s)...", len(due_outlets), target_date)
    limiter = _DomainRateLimiter(max_concurrency=4)
    bypass_conditional = force_all or target_date is not None
    candidate_cap = (
        max(max_articles_per_outlet * 2, 200)
        if target_date is not None
        else min(max(max_articles_per_outlet * 2, 15), 30)
    )

    async with httpx.AsyncClient(
        headers=_DEFAULT_HEADERS,
        timeout=_HTTP_TIMEOUT,
        follow_redirects=True,
    ) as client:
        # Phase 1: Fetch feed candidates concurrently across all due outlets.
        async def _collect_one(outlet: Outlet) -> _OutletFeedFetch:
            ok, new_etag, new_last_mod, candidates = await _collect_outlet_candidates(
                client,
                limiter,
                outlet,
                candidate_cap,
                bypass_conditional=bypass_conditional,
            )
            if ok and target_date is not None:
                candidates = [
                    c
                    for c in candidates
                    if c.published_time.astimezone(_BST).date() == target_date
                ]
            return _OutletFeedFetch(
                outlet=outlet,
                succeeded=ok,
                new_etag=new_etag,
                new_last_modified=new_last_mod,
                candidates=candidates if ok else [],
            )

        raw_feed_outputs = await asyncio.gather(
            *(_collect_one(outlet) for outlet in due_outlets),
            return_exceptions=True,
        )

        feed_results: list[_OutletFeedFetch] = []
        candidate_urls: list[str] = []
        for item in raw_feed_outputs:
            if isinstance(item, Exception):
                logger.warning("Unexpected outlet feed exception: %s", item)
                continue
            feed_results.append(item)
            if item.succeeded:
                for cand in item.candidates:
                    candidate_urls.append(cand.url)

        # Phase 2: Query ONLY candidate URLs against DB in batches.
        existing_urls = await _fetch_existing_urls(session, candidate_urls)

        # Phase 3: Fetch article HTML concurrently only for new candidate URLs.
        poll_outputs = await asyncio.gather(
            *(
                _fetch_outlet_articles(
                    client,
                    limiter,
                    feed_res,
                    existing_urls,
                    max_articles_per_outlet,
                    target_date=target_date,
                )
                for feed_res in feed_results
            ),
            return_exceptions=True,
        )

    outlet_by_id = {o.id: o for o in due_outlets}
    inserted_ids: list[UUID] = []
    batch_seen_urls: set[str] = set(existing_urls)
    polled_ts = datetime.now(UTC)
    has_body_quality = hasattr(NewsArticle, "body_quality")
    has_rss_categories = hasattr(NewsArticle, "rss_categories")

    for result in poll_outputs:
        if isinstance(result, Exception):
            logger.warning("Unexpected outlet poll exception: %s", result)
            continue

        outlet = outlet_by_id[result.outlet_id]
        outlet.last_polled_at = polled_ts
        if result.succeeded:
            outlet.consecutive_failures = 0
            outlet.last_etag = result.new_etag
            outlet.last_modified = result.new_last_modified
        else:
            outlet.consecutive_failures += 1

        for art in result.articles:
            if art.url in batch_seen_urls:
                continue
            batch_seen_urls.add(art.url)

            article_id = uuid4()
            insert_values: dict[str, Any] = {
                "id": article_id,
                "outlet_id": art.outlet_id,
                "url": art.url,
                "title": art.title,
                "title_norm": art.title_norm,
                "body": art.body,
                "body_norm": art.body_norm,
                "raw_html_zstd": art.raw_html_zstd,
                "language": art.language,
                "published_time": art.published_time,
                "minhash_sig": art.minhash_sig,
                "pipeline_status": "ingested",
            }
            if has_body_quality:
                insert_values["body_quality"] = art.body_quality
            if has_rss_categories:
                insert_values["rss_categories"] = art.rss_categories

            stmt = (
                pg_insert(NewsArticle)
                .values(**insert_values)
                .on_conflict_do_nothing(index_elements=[NewsArticle.url])
                .returning(NewsArticle.id)
            )
            res = await session.execute(stmt)
            created_id = res.scalar_one_or_none()
            if created_id is not None:
                inserted_ids.append(created_id)

    await session.flush()
    logger.info(
        "Polling finished: %d new articles inserted across %d outlets.",
        len(inserted_ids),
        len(due_outlets),
    )
    return inserted_ids
