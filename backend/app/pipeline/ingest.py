"""Async tiered RSS, XML SitemapIndex, and Google News RSS feed ingestor."""

from __future__ import annotations

import asyncio
import gzip
import html
import logging
import random
import re
import time
import zlib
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
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db.models import FeedFrontier, NewsArticle, Outlet, SeenUrl
from app.db.repositories import (
    bulk_insert_news_articles,
    dequeue_feed_frontier_batch,
    enqueue_feed_frontier_candidates,
    hash_url,
    list_outlet_ids_with_due_frontier,
    mark_feed_frontier_failed_or_retry,
    mark_feed_frontier_fetched,
    upsert_seen_urls,
)
from app.pipeline.classifier import classify_article
from app.pipeline.normalize import (
    clean_headline_for_matching,
    is_junk_section_page,
    normalize_bangla,
    strip_article_boilerplate,
)
from app.pipeline.scope_filter import check_article_scope, check_candidate_scope
from app.worker_telemetry import (
    JobEvent,
    OutletPollEvent,
    OutletPollSummaryEvent,
    StageEvent,
    emit,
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
_GNEWS_DOMAIN = "news.google.com"
_GNEWS_RPM = 30
_GNEWS_MAX_CONCURRENCY = 1
_GNEWS_JITTER_MAX_S = 0.35
_FEED_429_MAX_RETRIES = 2
_FEED_429_BASE_BACKOFF_S = 4.0
_FEED_429_MAX_BACKOFF_S = 30.0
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
_ARTICLE_INSERT_BATCH_SIZE = 200
_OUTLET_POLL_TIMEOUT_S = 45.0
_SITEMAP_SUB_FETCH_LIMIT = 5
_EMPTY_HTML_STRIP_CHARS = " \t\r\n\x00\ufeff"
_FAILED_FEED_RETRY_MINUTES = 10
_FUTURE_TIMESTAMP_TOLERANCE = timedelta(minutes=15)
MAX_EDIT_RECHECKS_PER_OUTLET = 2
_EDIT_RECHECK_JACCARD_THRESHOLD = 0.88
_EDIT_LASTMOD_MIN_DELTA = timedelta(minutes=10)
_EDIT_LASTMOD_WINDOW = timedelta(hours=48)
_EDIT_HEADLINE_WINDOW = timedelta(hours=24)
_BN_TO_EN_DIGITS = str.maketrans("০১২৩৪৫৬৭৮৯", "0123456789")
_NUMERIC_ANCHOR_RE = re.compile(r"\d+(?:\.\d+)?")
_WORD_TOKEN_RE = re.compile(r"[A-Za-z0-9]+|[\u0980-\u09FF]+", re.UNICODE)


@dataclass(slots=True)
class _FeedCandidate:
    """Normalized candidate entry extracted from RSS, Sitemap, or Google News RSS."""

    url: str
    title: str
    published_time: datetime
    rss_snippet: str
    has_feed_date: bool = True
    rss_categories: list[str] = field(default_factory=list)
    lastmod: datetime | None = None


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
    title_clean_norm: str = ""
    is_filtered: bool = False
    content_type: str = "news"
    subcategory: str | None = None
    filter_reason: str | None = None


@dataclass(slots=True)
class _EditableExistingCandidate:
    """Stored article flagged for bounded same-URL in-place edit re-check."""

    article_id: UUID
    outlet_id: str
    candidate: _FeedCandidate
    stored_title: str
    stored_title_clean_norm: str
    stored_minhash_sig: bytes
    stored_body_quality: str
    stored_published_time: datetime
    stored_content_updated_at: datetime | None
    stored_update_count: int
    cluster_id: UUID | None
    reason: str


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
    fetched_frontier_hashes: list[bytes] = field(default_factory=list)
    failed_frontier_hashes: list[bytes] = field(default_factory=list)


class _RateLimitPermit:
    """Releasable handle covering both per-domain and global semaphores."""

    __slots__ = ("_domain_sem", "_global_sem", "_released")

    def __init__(
        self, domain_sem: asyncio.Semaphore, global_sem: asyncio.Semaphore
    ) -> None:
        self._domain_sem = domain_sem
        self._global_sem = global_sem
        self._released = False

    def release(self) -> None:
        """Release both acquired semaphores once."""
        if self._released:
            return
        self._released = True
        try:
            self._global_sem.release()
        finally:
            self._domain_sem.release()


class _DomainRateLimiter:
    """Per-domain and global concurrency semaphore and slot-reserved rate limiter."""

    def __init__(
        self,
        max_concurrency: int = 4,
        max_global_concurrency: int = 20,
        *,
        gnews_rpm: int | None = None,
        gnews_max_concurrency: int | None = None,
        gnews_jitter_max_s: float | None = None,
    ) -> None:
        self._max_concurrency = max_concurrency
        self._max_global_concurrency = max_global_concurrency
        self._gnews_rpm = _GNEWS_RPM if gnews_rpm is None else gnews_rpm
        self._gnews_max_concurrency = max(
            1,
            _GNEWS_MAX_CONCURRENCY if gnews_max_concurrency is None else gnews_max_concurrency,
        )
        self._gnews_jitter_max_s = max(
            0.0,
            float(_GNEWS_JITTER_MAX_S if gnews_jitter_max_s is None else gnews_jitter_max_s),
        )
        self._global_semaphore = asyncio.Semaphore(max_global_concurrency)
        self._semaphores: dict[str, asyncio.Semaphore] = {}
        self._locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._next_allowed: dict[str, float] = {}
        self._cooldown_until: dict[str, float] = {}

    def _get_semaphore(self, domain: str) -> asyncio.Semaphore:
        sem = self._semaphores.get(domain)
        if sem is None:
            cap = (
                self._gnews_max_concurrency
                if domain == _GNEWS_DOMAIN
                else self._max_concurrency
            )
            sem = asyncio.Semaphore(cap)
            self._semaphores[domain] = sem
        return sem

    async def record_backoff(self, url: str, delay_s: float) -> float:
        """Push back the domain's next allowed slot and cooldown deadline."""
        domain = urlparse(url).netloc.lower() or "default"
        clamped = max(0.0, float(delay_s))
        async with self._locks[domain]:
            target = time.monotonic() + clamped
            self._cooldown_until[domain] = max(
                self._cooldown_until.get(domain, 0.0), target
            )
            self._next_allowed[domain] = max(
                self._next_allowed.get(domain, 0.0), target
            )
        return clamped

    async def acquire(self, url: str, rate_limit_rpm: int) -> _RateLimitPermit:
        """Serialize domain slot reservation, honor cooldowns, then acquire global sem."""
        domain = urlparse(url).netloc.lower() or "default"
        effective_rpm = (
            max(1, self._gnews_rpm)
            if domain == _GNEWS_DOMAIN
            else max(1, rate_limit_rpm)
        )
        interval = 60.0 / float(effective_rpm)
        if domain == _GNEWS_DOMAIN and self._gnews_jitter_max_s > 0.0:
            interval += random.uniform(0.0, self._gnews_jitter_max_s)

        async with self._locks[domain]:
            now = time.monotonic()
            seen_cooldown = self._cooldown_until.get(domain, 0.0)
            slot = max(now, self._next_allowed.get(domain, now), seen_cooldown)
            self._next_allowed[domain] = slot + interval
            wait_seconds = max(0.0, slot - now)

        if wait_seconds > 0.0:
            await asyncio.sleep(wait_seconds)

        latest_cooldown = self._cooldown_until.get(domain, 0.0)
        if latest_cooldown > seen_cooldown:
            extra_wait = latest_cooldown - time.monotonic()
            if extra_wait > 0.0:
                await asyncio.sleep(extra_wait)

        sem = self._get_semaphore(domain)
        await sem.acquire()
        try:
            await self._global_semaphore.acquire()
        except BaseException:
            sem.release()
            raise
        return _RateLimitPermit(sem, self._global_semaphore)


def compute_minhash_bytes(title_clean_norm: str, body_norm: str) -> bytes:
    """Compute serialized 128-perm MinHash(seed=1) signature bytes (<u8)."""
    text_val = f"{title_clean_norm}\n{body_norm}".strip()
    words = [
        tok.lower() if tok.isascii() else tok
        for tok in _WORD_TOKEN_RE.findall(text_val)
    ]
    if len(words) < 4:
        cleaned = " ".join(words)
        if not cleaned:
            shingles = [""]
        elif len(cleaned) <= 5:
            shingles = [cleaned]
        else:
            shingles = [cleaned[i : i + 5] for i in range(len(cleaned) - 4)]
    else:
        shingles = [" ".join(words[i : i + 3]) for i in range(len(words) - 2)]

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


_SHORT_FALLBACK_URL_RE = re.compile(r"(?:https?://|www\.)", re.IGNORECASE)
_SHORT_FALLBACK_SENT_END_RE = re.compile(
    r"[।?!]\s*$|[a-z0-9)\"']\.\s*$", re.IGNORECASE | re.UNICODE
)


def _fails_short_fallback_boilerplate_check(text: str) -> bool:
    """Return True if a <100-char newspaper4k fallback looks like nav/link boilerplate."""
    raw = (text or "").strip()
    if not raw:
        return True
    cleaned = strip_article_boilerplate(raw)
    if not cleaned or len(cleaned) < 20:
        return True

    lines = [ln.strip() for ln in raw.splitlines() if ln.strip()]
    if len(lines) >= 2:
        short_no_punct = sum(
            1
            for ln in lines
            if len(ln) <= 28
            and len(ln.split()) <= 4
            and _SHORT_FALLBACK_SENT_END_RE.search(ln) is None
        )
        avg_len = sum(len(ln) for ln in lines) / len(lines)
        has_sentence = any(_SHORT_FALLBACK_SENT_END_RE.search(ln) for ln in lines)
        if short_no_punct / len(lines) >= 0.60 or (not has_sentence and avg_len < 22):
            return True

    url_hits = len(_SHORT_FALLBACK_URL_RE.findall(raw))
    if url_hits >= 2 or (url_hits >= 1 and len(raw.split()) <= 8):
        return True
    return False


def _extract_html_sync(
    html_text: str, url: str
) -> tuple[str | None, str | None, datetime | None]:
    """Extract title, body, and publish date using Trafilatura with Newspaper4k fallback."""
    if not html_text or not html_text.strip(_EMPTY_HTML_STRIP_CHARS):
        return None, None, None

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
            favor_precision=True,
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
                favor_precision=True,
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
            raw_np = (art.text or "").strip()
            if raw_np and not (
                len(raw_np) < 100 and _fails_short_fallback_boilerplate_check(raw_np)
            ):
                cleaned_np = strip_article_boilerplate(raw_np)
                if cleaned_np and len(cleaned_np) > len((extracted_body or "").strip()):
                    extracted_body = cleaned_np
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
) -> tuple[int, float, int, int, int]:
    """Score sub-sitemap entries so freshest non-excluded sitemaps sort first."""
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
    return (not_excluded, lastmod_ts, kind_score, max(date_num, tail_num), -index)


def _parse_sitemap_xml(
    content: bytes,
) -> tuple[str, list[tuple[str, datetime | None, str | None, datetime | None]]]:
    """Parse sitemapindex or urlset XML using safe lxml recovery parser."""
    raw = _maybe_gunzip(content)
    parser = etree.XMLParser(recover=True, resolve_entities=False, no_network=True)
    root = etree.fromstring(raw, parser=parser)
    if root is None:
        return ("unknown", [])

    root_tag = _local_name(root.tag)
    if root_tag == "sitemapindex":
        entries: list[tuple[str, datetime | None, str | None, datetime | None]] = []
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
                entries.append((loc, lastmod, None, lastmod))
        return ("sitemapindex", entries)

    if root_tag == "urlset":
        urls: list[tuple[str, datetime | None, str | None, datetime | None]] = []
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
                urls.append((loc, news_pub or lastmod, news_title, lastmod))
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
        if pub_dt > now_utc + _FUTURE_TIMESTAMP_TOLERANCE:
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


def _format_exc(exc: BaseException) -> str:
    """Format an exception so empty-message errors still include type and details."""
    return f"{type(exc).__name__}: {exc}" if str(exc) else repr(exc)


def _parse_retry_after_seconds(resp: httpx.Response, *, default_s: float) -> float:
    """Parse HTTP Retry-After (seconds or HTTP-date), clamped to [1.0, _FEED_429_MAX_BACKOFF_S]."""
    raw = resp.headers.get("retry-after")
    parsed: float | None = None
    if raw:
        text = raw.strip()
        try:
            parsed = float(text)
        except ValueError:
            try:
                dt = parsedate_to_datetime(text)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=UTC)
                parsed = (dt.astimezone(UTC) - datetime.now(UTC)).total_seconds()
            except (TypeError, ValueError):
                parsed = None
    if parsed is None:
        parsed = default_s
    return max(1.0, min(parsed, _FEED_429_MAX_BACKOFF_S))


async def _rate_limited_get(
    client: httpx.AsyncClient,
    limiter: _DomainRateLimiter,
    url: str,
    *,
    rate_limit_rpm: int,
    headers: dict[str, str] | None = None,
) -> httpx.Response:
    """Perform a polite per-domain rate-limited GET request."""
    permit = await limiter.acquire(url, rate_limit_rpm)
    try:
        resp = await client.get(url, headers=headers)
        if resp.status_code == 429:
            backoff_s = _parse_retry_after_seconds(
                resp, default_s=_FEED_429_BASE_BACKOFF_S
            )
            await limiter.record_backoff(url, backoff_s)
        return resp
    finally:
        permit.release()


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

    resp: httpx.Response | None = None
    transport_retries = 0
    rate_limit_retries = 0
    while True:
        try:
            resp = await _rate_limited_get(
                client,
                limiter,
                outlet.feed_url,
                rate_limit_rpm=outlet.rate_limit_rpm,
                headers=req_headers or None,
            )
            if resp.status_code == 429 and rate_limit_retries < _FEED_429_MAX_RETRIES:
                default_backoff = min(
                    _FEED_429_BASE_BACKOFF_S * (2**rate_limit_retries),
                    _FEED_429_MAX_BACKOFF_S,
                )
                has_retry_after = bool(resp.headers.get("retry-after"))
                backoff_s = _parse_retry_after_seconds(resp, default_s=default_backoff)
                if not has_retry_after:
                    backoff_s = min(
                        backoff_s + random.uniform(0.0, 1.0),
                        _FEED_429_MAX_BACKOFF_S,
                    )
                await limiter.record_backoff(outlet.feed_url, backoff_s)
                rate_limit_retries += 1
                logger.debug(
                    "Feed HTTP 429 for outlet %s; backing off %.1fs (retry %d/%d)",
                    outlet.id,
                    backoff_s,
                    rate_limit_retries,
                    _FEED_429_MAX_RETRIES,
                )
                continue
            break
        except httpx.TransportError as exc:
            if transport_retries == 0:
                transport_retries += 1
                await asyncio.sleep(0.5)
                continue
            logger.warning(
                "Feed fetch error for outlet %s (%s): %s",
                outlet.id,
                outlet.feed_url,
                _format_exc(exc),
            )
            return (False, outlet.last_etag, outlet.last_modified, [])
        except Exception as exc:
            logger.warning(
                "Feed fetch error for outlet %s (%s): %s",
                outlet.id,
                outlet.feed_url,
                _format_exc(exc),
            )
            return (False, outlet.last_etag, outlet.last_modified, [])

    if resp is None:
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
        url_entries: list[tuple[str, datetime | None, str | None, datetime | None]] = []

        if kind == "sitemapindex":
            scored = sorted(
                enumerate(entries),
                key=lambda pair: _sitemap_priority(pair[1][0], pair[1][1], pair[0]),
                reverse=True,
            )
            seen_sub_urls: set[str] = set()
            for _idx, (sub_url, _sub_lastmod, _, _) in scored[:_SITEMAP_SUB_FETCH_LIMIT]:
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
                    if sub_kind != "urlset" or not sub_entries:
                        continue
                    if any(dt is not None for _, dt, _, _ in sub_entries):
                        sub_entries.sort(
                            key=lambda item: item[1].timestamp() if item[1] is not None else 0.0,
                            reverse=True,
                        )
                    else:
                        sub_entries.reverse()
                    for entry in sub_entries:
                        parsed_sub = urlparse(entry[0])
                        if not parsed_sub.scheme.startswith("http") or parsed_sub.path in ("", "/"):
                            continue
                        if entry[0] in seen_sub_urls:
                            continue
                        seen_sub_urls.add(entry[0])
                        url_entries.append(entry)
                    if len(seen_sub_urls) >= max_candidates:
                        break
                except Exception as exc:
                    logger.debug(
                        "Sub-sitemap fetch failed for %s: %s", sub_url, _format_exc(exc)
                    )
        elif kind == "urlset":
            url_entries = entries
            if not any(dt is not None for _, dt, _, _ in url_entries):
                url_entries.reverse()

        if not url_entries:
            return (True, new_etag, new_last_mod, [])

        # Prefer dated/latest URLs when lastmod or news publication_date is present.
        if any(dt is not None for _, dt, _, _ in url_entries):
            url_entries.sort(
                key=lambda item: item[1].timestamp() if item[1] is not None else 0.0,
                reverse=True,
            )

        now_utc = datetime.now(UTC)
        future_cutoff = now_utc + _FUTURE_TIMESTAMP_TOLERANCE
        candidates = []
        seen_urls: set[str] = set()
        for url, dt, news_title, entry_lastmod in url_entries:
            parsed_url = urlparse(url)
            if not parsed_url.scheme.startswith("http") or parsed_url.path in ("", "/"):
                continue
            if url in seen_urls:
                continue
            seen_urls.add(url)
            has_feed_date = dt is not None
            pub_dt = dt if dt is not None else now_utc
            if pub_dt > future_cutoff:
                pub_dt = now_utc
                has_feed_date = False
            safe_lastmod = (
                entry_lastmod
                if entry_lastmod is not None and entry_lastmod <= future_cutoff
                else None
            )
            candidates.append(
                _FeedCandidate(
                    url=url,
                    title=news_title or "",
                    published_time=pub_dt,
                    rss_snippet="",
                    has_feed_date=has_feed_date,
                    rss_categories=[],
                    lastmod=safe_lastmod,
                )
            )
            if len(candidates) >= max_candidates:
                break
        return (True, new_etag, new_last_mod, candidates)

    logger.warning("Unknown feed_type %r for outlet %s", outlet.feed_type, outlet.id)
    return (False, outlet.last_etag, outlet.last_modified, [])


def _clean_rss_snippet(snippet: str, title: str, outlet: Outlet) -> str:
    """Strip leading/trailing outlet names, domains, and duplicate titles from RSS snippets."""
    cleaned = re.sub(r"\s+", " ", (snippet or "")).strip(" -–—|:\u00a0")
    if not cleaned:
        return ""

    raw_domain = (outlet.domain or "").strip()
    bare_domain = raw_domain.lower().removeprefix("www.")
    outlet_markers = [
        m
        for m in dict.fromkeys(
            (
                outlet.name_en.strip() if outlet.name_en else "",
                outlet.name_bn.strip() if outlet.name_bn else "",
                normalize_bangla(outlet.name_bn) if outlet.name_bn else "",
                raw_domain,
                bare_domain,
            )
        )
        if m
    ]
    outlet_norm_set = {normalize_bangla(m).casefold() for m in outlet_markers}

    title_clean = clean_headline_for_matching(
        title,
        outlet_name_en=outlet.name_en,
        outlet_name_bn=outlet.name_bn,
        domain=outlet.domain,
    )
    title_variants = [
        v for v in dict.fromkeys((title.strip(), normalize_bangla(title), title_clean)) if v
    ]
    title_norm_set = {normalize_bangla(v).casefold() for v in title_variants}

    # Strip repeated leading/trailing title or publisher masthead tokens left by RSS/GNews.
    for _ in range(4):
        before = cleaned
        cleaned_norm = normalize_bangla(cleaned)
        cleaned_cf = cleaned_norm.casefold()
        if not cleaned_cf or cleaned_cf in outlet_norm_set or cleaned_cf in title_norm_set:
            return ""

        for prefix_candidate in (*title_variants, *outlet_markers):
            p_norm = normalize_bangla(prefix_candidate)
            if not p_norm:
                continue
            pat_lead = re.compile(
                rf"^{re.escape(p_norm)}(?:\s*[-–—|:]\s*|\s+|$)",
                re.IGNORECASE | re.UNICODE,
            )
            m_lead = pat_lead.match(cleaned_norm)
            if m_lead and m_lead.end() > 0:
                cleaned = cleaned_norm[m_lead.end() :].strip(" -–—|:\u00a0")
                break
        else:
            for suffix_candidate in (*outlet_markers, *title_variants):
                s_norm = normalize_bangla(suffix_candidate)
                if not s_norm:
                    continue
                pat_trail = re.compile(
                    rf"(?:^|\s*[-–—|:]\s*|\s+){re.escape(s_norm)}$",
                    re.IGNORECASE | re.UNICODE,
                )
                m_trail = pat_trail.search(cleaned_norm)
                if m_trail:
                    cleaned = cleaned_norm[: m_trail.start()].strip(" -–—|:\u00a0")
                    break

        if cleaned == before:
            break

    final_norm = normalize_bangla(cleaned)
    final_cf = final_norm.casefold()
    if not final_cf or final_cf in outlet_norm_set or final_cf in title_norm_set:
        return ""
    if any(
        len(final_cf) >= 20
        and final_cf in t_cf
        and len(final_cf) >= int(0.8 * len(t_cf))
        for t_cf in title_norm_set
    ):
        return ""
    return final_norm


def _extract_headline_numbers(text: str) -> set[str]:
    """Extract canonical numeric anchors from a headline, excluding calendar years."""
    if not text:
        return set()
    ascii_text = text.translate(_BN_TO_EN_DIGITS)
    anchors: set[str] = set()
    for raw_num in _NUMERIC_ANCHOR_RE.findall(ascii_text):
        if raw_num.isdigit() and len(raw_num) == 4 and 2020 <= int(raw_num) <= 2035:
            continue
        anchors.add(raw_num.lstrip("0") or "0")
    return anchors


def _is_material_inplace_edit(
    editable: _EditableExistingCandidate,
    refetched: _FetchedArticle,
) -> bool:
    """Return True if a re-fetched existing URL shows a material content or numeric edit."""
    if editable.stored_body_quality == "full" and refetched.body_quality == "snippet":
        return False
    if refetched.is_filtered:
        return True
    old_nums = _extract_headline_numbers(
        editable.stored_title_clean_norm or editable.stored_title
    )
    new_nums = _extract_headline_numbers(refetched.title_clean_norm or refetched.title)
    if old_nums != new_nums:
        return True
    if not editable.stored_minhash_sig or not refetched.minhash_sig:
        old_title = (editable.stored_title_clean_norm or editable.stored_title).strip().casefold()
        new_title = (refetched.title_clean_norm or refetched.title).strip().casefold()
        return bool(old_title and new_title and old_title != new_title)
    old_mh = minhash_from_bytes(editable.stored_minhash_sig)
    new_mh = minhash_from_bytes(refetched.minhash_sig)
    return float(old_mh.jaccard(new_mh)) < _EDIT_RECHECK_JACCARD_THRESHOLD


def _as_utc(dt: datetime) -> datetime:
    """Ensure datetime is timezone-aware UTC."""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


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
                if not html_bytes or not html_text.strip(_EMPTY_HTML_STRIP_CHARS):
                    blocked_or_failed = True
                else:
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
            logger.debug(
                "Article fetch error for %s (%s): %s",
                outlet.id,
                cand.url,
                _format_exc(exc),
            )
            blocked_or_failed = True

    title = (cand.title or extracted_title or "").strip()
    if extracted_title and (not cand.title or outlet.feed_type == "sitemap"):
        title = extracted_title.strip()

    body = strip_article_boilerplate(extracted_body or "")

    # Clean RSS/Google News snippet fallback when direct HTML is blocked/JS-gated/too short.
    if (blocked_or_failed or len(body) < 80) and outlet.feed_type in ("rss", "gnews_rss"):
        body_quality = "snippet"
        cleaned_snippet = _clean_rss_snippet(cand.rss_snippet, title, outlet)
        if len(cleaned_snippet) >= 40:
            body = cleaned_snippet
        else:
            body = title
        if blocked_or_failed:
            html_bytes = None

    if not title or not body or len(body) < 20 or is_junk_section_page(title, body):
        return None

    published_time = cand.published_time
    if not cand.has_feed_date and extracted_date is not None:
        now_utc = datetime.now(UTC)
        parsed_html_dt = _parse_datetime_utc(extracted_date, fallback=published_time)
        if parsed_html_dt <= now_utc + _FUTURE_TIMESTAMP_TOLERANCE:
            published_time = parsed_html_dt

    title_norm = normalize_bangla(title)
    body_norm = normalize_bangla(body)
    if not title_norm or not body_norm:
        return None

    title_clean_norm = (
        clean_headline_for_matching(
            title,
            outlet_name_en=outlet.name_en,
            outlet_name_bn=outlet.name_bn,
            domain=outlet.domain,
        )
        or title_norm
    )

    cls_res = classify_article(
        title,
        body,
        url=cand.url,
        rss_categories=cand.rss_categories,
        outlet_id=outlet.id,
    )
    scope = check_article_scope(
        title,
        body,
        url=cand.url,
        rss_categories=cand.rss_categories,
        outlet_id=outlet.id,
        classification=cls_res,
    )
    if not scope.in_scope:
        return _FetchedArticle(
            outlet_id=outlet.id,
            url=cand.url,
            title=title,
            title_norm=title_norm,
            body="",
            body_norm="",
            raw_html_zstd=None,
            language=outlet.language,
            published_time=published_time,
            minhash_sig=b"",
            body_quality=body_quality,
            rss_categories=list(cand.rss_categories),
            title_clean_norm=title_clean_norm,
            is_filtered=True,
            content_type=cls_res.content_type,
            subcategory=cls_res.subcategory,
            filter_reason=scope.reason,
        )

    raw_html_zstd = (
        await asyncio.to_thread(_compress_html_zstd, html_bytes)
        if settings.STORE_RAW_HTML and html_bytes is not None
        else None
    )
    minhash_sig = compute_minhash_bytes(title_clean_norm, body_norm)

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
        title_clean_norm=title_clean_norm,
        content_type=cls_res.content_type,
        subcategory=cls_res.subcategory,
    )


async def _fetch_existing_urls(
    session: AsyncSession,
    candidate_urls: Sequence[str],
    *,
    batch_size: int = _URL_DEDUP_BATCH_SIZE,
) -> set[str]:
    """Query news_articles and seen_urls in batches to find already-seen candidate URLs."""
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
        hash_to_url = {hash_url(u): u for u in chunk if u.strip()}
        if hash_to_url:
            seen_res = await session.execute(
                select(SeenUrl.url_hash).where(
                    SeenUrl.url_hash.in_(list(hash_to_url.keys()))
                )
            )
            for raw_hash in seen_res.scalars().all():
                if isinstance(raw_hash, (bytes, bytearray, memoryview)):
                    matched_url = hash_to_url.get(bytes(raw_hash))
                    if matched_url is not None:
                        existing.add(matched_url)
    return existing


async def _find_editable_existing_candidates(
    session: AsyncSession,
    candidates: Sequence[_FeedCandidate],
    *,
    outlets_by_url: Mapping[str, Outlet] | None = None,
    now_utc: datetime | None = None,
    max_per_outlet: int = MAX_EDIT_RECHECKS_PER_OUTLET,
    batch_size: int = _URL_DEDUP_BATCH_SIZE,
) -> list[_EditableExistingCandidate]:
    """Find stored URLs eligible for bounded same-URL in-place edit re-check.

    Triggers only when:
      1. cand.lastmod >= coalesce(content_updated_at, published_time) + 10m within 48h, OR
      2. cand.title is non-empty and its cleaned headline differs from stored title within 24h.
    Capped at max_per_outlet (default 2) per outlet per poll.
    """
    cand_by_url: dict[str, _FeedCandidate] = {}
    for cand in candidates:
        if cand.url and cand.url not in cand_by_url:
            cand_by_url[cand.url] = cand
    if not cand_by_url or max_per_outlet <= 0:
        return []

    now = _as_utc(now_utc) if now_utc is not None else datetime.now(UTC)
    cutoff_48h = now - _EDIT_LASTMOD_WINDOW
    cutoff_24h = now - _EDIT_HEADLINE_WINDOW

    urls = list(cand_by_url.keys())
    per_outlet_counts: dict[str, int] = defaultdict(int)
    editable: list[_EditableExistingCandidate] = []

    for start in range(0, len(urls), batch_size):
        chunk = urls[start : start + batch_size]
        stmt = select(
            NewsArticle.url,
            NewsArticle.id,
            NewsArticle.outlet_id,
            NewsArticle.title,
            NewsArticle.title_clean_norm,
            NewsArticle.published_time,
            NewsArticle.content_updated_at,
            NewsArticle.minhash_sig,
            NewsArticle.body_quality,
            NewsArticle.update_count,
            NewsArticle.cluster_id,
        ).where(
            NewsArticle.url.in_(chunk),
            NewsArticle.published_time >= cutoff_48h,
            NewsArticle.pipeline_status != "filtered",
            NewsArticle.minhash_sig != b"",
        )
        res = await session.execute(stmt)
        for row in res.all():
            # Guard against minimal test mocks returning scalar URL strings.
            if isinstance(row, str) or not isinstance(row, Sequence) or len(row) < 11:
                continue
            (
                url,
                article_id,
                outlet_id,
                stored_title,
                stored_title_clean_norm,
                stored_pub,
                stored_updated,
                stored_minhash_sig,
                stored_body_quality,
                stored_update_count,
                cluster_id,
            ) = row[:11]

            if per_outlet_counts[outlet_id] >= max_per_outlet:
                continue

            cand = cand_by_url.get(url)
            if cand is None or stored_pub is None:
                continue

            pub_utc = _as_utc(stored_pub)
            if pub_utc < cutoff_48h:
                continue

            baseline_ts = _as_utc(stored_updated) if stored_updated is not None else pub_utc
            outlet = outlets_by_url.get(url) if outlets_by_url else None

            reason: str | None = None
            if cand.lastmod is not None:
                lastmod_utc = _as_utc(cand.lastmod)
                if lastmod_utc >= baseline_ts + _EDIT_LASTMOD_MIN_DELTA:
                    reason = "lastmod"

            if reason is None and cand.title.strip() and pub_utc >= cutoff_24h:
                cand_clean = clean_headline_for_matching(
                    cand.title,
                    outlet_name_en=outlet.name_en if outlet else None,
                    outlet_name_bn=outlet.name_bn if outlet else None,
                    domain=outlet.domain if outlet else None,
                )
                stored_clean = stored_title_clean_norm or clean_headline_for_matching(
                    stored_title,
                    outlet_name_en=outlet.name_en if outlet else None,
                    outlet_name_bn=outlet.name_bn if outlet else None,
                    domain=outlet.domain if outlet else None,
                )
                if cand_clean and stored_clean and cand_clean != stored_clean:
                    reason = "headline_changed"

            if reason is None:
                continue

            per_outlet_counts[outlet_id] += 1
            editable.append(
                _EditableExistingCandidate(
                    article_id=article_id,
                    outlet_id=outlet_id,
                    candidate=cand,
                    stored_title=stored_title,
                    stored_title_clean_norm=stored_title_clean_norm or "",
                    stored_minhash_sig=stored_minhash_sig,
                    stored_body_quality=stored_body_quality or "full",
                    stored_published_time=pub_utc,
                    stored_content_updated_at=(
                        _as_utc(stored_updated) if stored_updated is not None else None
                    ),
                    stored_update_count=int(stored_update_count or 0),
                    cluster_id=cluster_id,
                    reason=reason,
                )
            )

    return editable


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

    unseen_candidates = [c for c in feed_result.candidates if c.url not in existing_urls]
    fresh_candidates: list[_FeedCandidate] = []
    gate1_skipped = 0
    for cand in unseen_candidates:
        if not check_candidate_scope(
            cand.url, cand.title, cand.rss_categories, outlet_id=outlet.id
        ).in_scope:
            gate1_skipped += 1
            continue
        fresh_candidates.append(cand)
        if len(fresh_candidates) >= max_articles_per_outlet:
            break
    if gate1_skipped:
        logger.debug(
            "Gate 1 skipped %d out-of-scope candidate(s) for outlet %s.",
            gate1_skipped,
            outlet.id,
        )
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


def _align_polled_timestamp(
    polled_ts: datetime,
    outlet_id: str,
    poll_interval_minutes: int,
) -> datetime:
    """Snap last_polled_at to a deterministic per-outlet phase slot <= polled_ts."""
    interval_s = max(60, int(poll_interval_minutes or 15) * 60)
    phase_s = zlib.crc32(outlet_id.encode("utf-8")) % interval_s
    ts_utc = _as_utc(polled_ts)
    epoch_s = int(ts_utc.timestamp())
    offset_s = (epoch_s - phase_s) % interval_s
    return datetime.fromtimestamp(epoch_s - offset_s, tz=UTC)


def _compute_feed_poll_timeout_s(
    outlet: Outlet,
    *,
    gnews_due_count: int = 1,
    base_timeout_s: float | None = None,
) -> float:
    """Compute per-outlet Phase 1 feed poll deadline including shared/sitemap pacing."""
    base = _OUTLET_POLL_TIMEOUT_S if base_timeout_s is None else float(base_timeout_s)
    is_gnews = (
        outlet.feed_type == "gnews_rss"
        or urlparse(outlet.feed_url).netloc.lower() == _GNEWS_DOMAIN
    )
    if is_gnews:
        gnews_slot_s = (60.0 / float(max(1, _GNEWS_RPM))) + _GNEWS_JITTER_MAX_S
        return base + max(0, gnews_due_count - 1) * gnews_slot_s
    if outlet.feed_type == "sitemap":
        sitemap_pacing_s = _SITEMAP_SUB_FETCH_LIMIT * (
            60.0 / float(max(1, outlet.rate_limit_rpm))
        )
        return base + sitemap_pacing_s
    return base


def _compute_html_fetch_timeout_s(
    row_count: int,
    effective_rpm: int,
    *,
    base_timeout_s: float | None = None,
) -> float:
    """Compute per-outlet Phase 2 HTML fetch deadline including mandatory rate-limit pacing."""
    base = _OUTLET_POLL_TIMEOUT_S if base_timeout_s is None else float(base_timeout_s)
    if row_count <= 1:
        return base
    pacing_s = (row_count - 1) * (60.0 / float(max(1, effective_rpm)))
    return base + pacing_s


async def poll_due_outlets(
    session: AsyncSession,
    force_all: bool = False,
    max_articles_per_outlet: int = 10,
    target_date: date | None = None,
    stagger_polls: bool = False,
    out_of_scope_edit_ids: list[UUID] | None = None,
) -> list[UUID]:
    """Poll active due outlets, extract & archive HTML, and insert ingested articles."""
    now_utc = datetime.now(UTC)
    outlets_res = await session.execute(
        select(Outlet)
        .where(Outlet.is_active.is_(True))
        .order_by(Outlet.scope.asc(), Outlet.id.asc())
    )
    all_outlets = list(outlets_res.scalars().all())
    frontier_due_ids = (
        await list_outlet_ids_with_due_frontier(session, now_utc=now_utc)
        if target_date is None
        else set()
    )
    # End the read transaction before Phase 1 HTTP feed polling (no idle-in-tx).
    if callable(getattr(session, "in_transaction", None)) and session.in_transaction() is True:
        await session.commit()

    due_outlets: list[Outlet] = []
    for outlet in all_outlets:
        if force_all or outlet.last_polled_at is None:
            due_outlets.append(outlet)
            continue
        next_due = outlet.last_polled_at + timedelta(minutes=outlet.poll_interval_minutes)
        if now_utc >= next_due:
            due_outlets.append(outlet)

    due_ids = {outlet.id for outlet in due_outlets}
    drain_only_outlets = [
        outlet
        for outlet in all_outlets
        if outlet.id not in due_ids and outlet.id in frontier_due_ids
    ]

    if not due_outlets and not drain_only_outlets:
        emit(
            StageEvent(
                stage="feed_poll",
                status="done",
                current=0,
                total=0,
                detail="0 due outlets",
                elapsed_s=0.0,
            )
        )
        emit(OutletPollSummaryEvent(0, 0, 0, 0, 0, 0, 0.0))
        return []

    poll_t0 = time.monotonic()
    total_due = len(due_sources := due_outlets)
    total_phase2 = total_due + len(drain_only_outlets)
    total_steps = total_phase2 * 3
    collected_done = 0
    fetched_done = 0
    start_detail = (
        f"{total_due} outlets, {len(drain_only_outlets)} drain-only"
        if drain_only_outlets
        else f"{total_due} outlets"
    )
    emit(
        StageEvent(
            "feed_poll",
            "started",
            current=0,
            total=total_steps,
            detail=start_detail,
        )
    )
    if drain_only_outlets:
        logger.info(
            "Polling %d outlets (%d drain-only frontier outlets, target_date=%s)...",
            total_due,
            len(drain_only_outlets),
            target_date,
        )
    else:
        logger.info("Polling %d outlets (target_date=%s)...", total_due, target_date)
    limiter = _DomainRateLimiter(max_concurrency=4)
    bypass_conditional = force_all or target_date is not None
    candidate_cap = (
        max(max_articles_per_outlet * 2, 200)
        if target_date is not None
        else min(max(max_articles_per_outlet * 2, 20), 50)
    )
    snippet_by_url: dict[str, str] = {}
    outlet_by_id = {o.id: o for o in (*due_sources, *drain_only_outlets)}

    async with httpx.AsyncClient(
        headers=_DEFAULT_HEADERS,
        timeout=_HTTP_TIMEOUT,
        follow_redirects=True,
    ) as client:
        # Phase 1: Fetch feed candidates concurrently across all due outlets.
        gnews_due_count = sum(
            1
            for o in due_sources
            if o.feed_type == "gnews_rss"
            or urlparse(o.feed_url).netloc.lower() == _GNEWS_DOMAIN
        )

        async def _collect_one(outlet: Outlet) -> _OutletFeedFetch:
            nonlocal collected_done
            feed_timeout_s = _compute_feed_poll_timeout_s(
                outlet, gnews_due_count=gnews_due_count
            )
            try:
                ok, new_etag, new_last_mod, candidates = await asyncio.wait_for(
                    _collect_outlet_candidates(
                        client,
                        limiter,
                        outlet,
                        candidate_cap,
                        bypass_conditional=bypass_conditional,
                    ),
                    timeout=feed_timeout_s,
                )
            except TimeoutError:
                logger.warning(
                    "Feed poll timed out after %.1fs for outlet %s (%s)",
                    feed_timeout_s,
                    outlet.id,
                    outlet.feed_url,
                )
                ok, new_etag, new_last_mod, candidates = (
                    False,
                    outlet.last_etag,
                    outlet.last_modified,
                    [],
                )
            if ok and target_date is not None:
                candidates = [
                    c
                    for c in candidates
                    if c.published_time.astimezone(_BST).date() == target_date
                ]
            collected_done += 1
            emit(
                StageEvent(
                    stage="feed_poll",
                    status="progress",
                    current=collected_done,
                    total=total_steps,
                    detail=f"feed {outlet.id}",
                    elapsed_s=time.monotonic() - poll_t0,
                )
            )
            return _OutletFeedFetch(
                outlet=outlet,
                succeeded=ok,
                new_etag=new_etag,
                new_last_modified=new_last_mod,
                candidates=candidates if ok else [],
            )

        raw_feed_outputs = await asyncio.gather(
            *(_collect_one(outlet) for outlet in due_sources),
            return_exceptions=True,
        )

        feed_results: list[_OutletFeedFetch] = []
        candidate_urls: list[str] = []
        cand_count_by_outlet: dict[str, int] = {}
        for item in raw_feed_outputs:
            if isinstance(item, Exception):
                logger.warning("Unexpected outlet feed exception: %s", item)
                continue
            feed_results.append(item)
            cand_count_by_outlet[item.outlet.id] = len(item.candidates)
            if item.succeeded:
                for cand in item.candidates:
                    candidate_urls.append(cand.url)
                    if cand.rss_snippet and cand.url not in snippet_by_url:
                        snippet_by_url[cand.url] = cand.rss_snippet

        # Phase 1b: Query news_articles + seen_urls in batches.
        emit(
            StageEvent(
                stage="feed_poll",
                status="progress",
                current=total_due,
                total=total_steps,
                detail=f"dedup {len(candidate_urls)} urls",
                elapsed_s=time.monotonic() - poll_t0,
            )
        )
        existing_urls = await _fetch_existing_urls(session, candidate_urls)

        # Durably enqueue ALL unseen Gate-1-passing candidates into feed_frontier
        # BEFORE advancing outlet ETag / Last-Modified.
        enqueued_total = 0
        for feed_res in feed_results:
            if not feed_res.succeeded or not feed_res.candidates:
                continue
            outlet = feed_res.outlet
            frontier_rows: list[dict[str, Any]] = []
            gate1_skipped = 0
            for cand in feed_res.candidates:
                if cand.url in existing_urls:
                    continue
                if not check_candidate_scope(
                    cand.url, cand.title, cand.rss_categories, outlet_id=outlet.id
                ).in_scope:
                    gate1_skipped += 1
                    continue
                frontier_rows.append(
                    {
                        "url": cand.url,
                        "title": cand.title or None,
                        "published_hint": cand.published_time if cand.has_feed_date else None,
                        "lastmod_hint": cand.lastmod,
                        "rss_categories": list(cand.rss_categories),
                    }
                )
            if gate1_skipped:
                logger.debug(
                    "Gate 1 skipped %d out-of-scope candidate(s) for outlet %s.",
                    gate1_skipped,
                    outlet.id,
                )
            if frontier_rows:
                enqueued_total += await enqueue_feed_frontier_candidates(
                    session,
                    outlet.id,
                    frontier_rows,
                    discovered_at=now_utc,
                )

        # Commit feed_frontier first so ETag/Last-Modified never advance past uncommitted work.
        await session.flush()
        await session.commit()

        # Advance ETag/Last-Modified for succeeded outlets; short 10m backoff on failures.
        ok_outlets = 0
        failed_outlets = 0
        phase1_ts = datetime.now(UTC)
        for feed_res in feed_results:
            outlet = outlet_by_id[feed_res.outlet.id]
            if feed_res.succeeded:
                outlet.last_polled_at = (
                    _align_polled_timestamp(
                        phase1_ts, outlet.id, outlet.poll_interval_minutes
                    )
                    if stagger_polls and target_date is None and not force_all
                    else phase1_ts
                )
                outlet.consecutive_failures = 0
                outlet.last_etag = feed_res.new_etag
                outlet.last_modified = feed_res.new_last_modified
                ok_outlets += 1
            else:
                outlet.consecutive_failures += 1
                target_next = phase1_ts + timedelta(minutes=_FAILED_FEED_RETRY_MINUTES)
                outlet.last_polled_at = target_next - timedelta(
                    minutes=max(1, int(outlet.poll_interval_minutes or 15))
                )
                failed_outlets += 1
        await session.flush()
        await session.commit()

        # Phase 1c: Check existing URLs for bounded in-place edits (max 2/outlet/poll).
        editable_candidates: list[_EditableExistingCandidate] = []
        if existing_urls and target_date is None:
            existing_cands: list[_FeedCandidate] = []
            outlets_by_url: dict[str, Outlet] = {}
            for feed_res in feed_results:
                if not feed_res.succeeded:
                    continue
                for cand in feed_res.candidates:
                    if cand.url in existing_urls and cand.url not in outlets_by_url:
                        existing_cands.append(cand)
                        outlets_by_url[cand.url] = feed_res.outlet
            if existing_cands:
                editable_candidates = await _find_editable_existing_candidates(
                    session,
                    existing_cands,
                    outlets_by_url=outlets_by_url,
                    now_utc=now_utc,
                )

        # Phase 2: Drain queued feed_frontier batches for succeeded outlets (including 304)
        # and active non-due outlets that still have due queued frontier work.
        phase2_targets = list(feed_results)
        for outlet in drain_only_outlets:
            phase2_targets.append(
                _OutletFeedFetch(
                    outlet=outlet,
                    succeeded=True,
                    new_etag=outlet.last_etag,
                    new_last_modified=outlet.last_modified,
                    candidates=[],
                )
            )
        queued_by_outlet: dict[str, list[FeedFrontier]] = {}
        drain_ts = datetime.now(UTC)
        for feed_res in phase2_targets:
            if not feed_res.succeeded:
                continue
            rows = await dequeue_feed_frontier_batch(
                session,
                feed_res.outlet.id,
                max_articles_per_outlet,
                now_utc=drain_ts,
            )
            if rows:
                queued_by_outlet[feed_res.outlet.id] = rows

        # End the DB transaction before Phase 2 HTTP HTML fetching & extraction.
        if callable(getattr(session, "in_transaction", None)) and session.in_transaction() is True:
            await session.commit()

        html_t0 = time.monotonic()
        emit(
            JobEvent(
                job_id="ingest:html_extract",
                kind="task",
                name="HTML fetch & extract",
                status="running",
                current=0,
                total=len(phase2_targets),
                detail=(
                    f"{enqueued_total} enqueued, "
                    f"{sum(len(v) for v in queued_by_outlet.values())} queued"
                ),
                parent="feed_poll",
            )
        )

        async def _fetch_frontier_outlet(feed_res: _OutletFeedFetch) -> _OutletPollResult:
            nonlocal fetched_done
            outlet = feed_res.outlet
            rows = queued_by_outlet.get(outlet.id, [])
            try:
                if not feed_res.succeeded or not rows:
                    return _OutletPollResult(
                        outlet_id=outlet.id,
                        succeeded=feed_res.succeeded,
                        new_etag=feed_res.new_etag,
                        new_last_modified=feed_res.new_last_modified,
                        articles=[],
                    )
                effective_rpm = (
                    max(outlet.rate_limit_rpm, 60)
                    if target_date is not None
                    else outlet.rate_limit_rpm
                )
                row_pairs: list[tuple[FeedFrontier, _FeedCandidate]] = [
                    (
                        row,
                        _FeedCandidate(
                            url=row.url,
                            title=row.title or "",
                            published_time=row.published_hint or drain_ts,
                            rss_snippet=snippet_by_url.get(row.url, ""),
                            has_feed_date=row.published_hint is not None,
                            rss_categories=list(row.rss_categories or []),
                            lastmod=row.lastmod_hint,
                        ),
                    )
                    for row in rows
                ]

                html_timeout_s = _compute_html_fetch_timeout_s(len(row_pairs), effective_rpm)
                task_pairs: list[tuple[FeedFrontier, asyncio.Task[Any]]] = [
                    (
                        row,
                        asyncio.create_task(
                            _fetch_and_build_article(
                                client,
                                limiter,
                                outlet,
                                cand,
                                effective_rpm=effective_rpm,
                            )
                        ),
                    )
                    for row, cand in row_pairs
                ]
                all_tasks = [task for _, task in task_pairs]
                try:
                    done, pending = await asyncio.wait(all_tasks, timeout=html_timeout_s)
                except BaseException:
                    for task in all_tasks:
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*all_tasks, return_exceptions=True)
                    raise

                if pending:
                    for task in pending:
                        task.cancel()
                    await asyncio.gather(*pending, return_exceptions=True)
                    logger.warning(
                        "HTML fetch timed out after %.1fs for outlet %s "
                        "(%d/%d completed, %d timed out)",
                        html_timeout_s,
                        outlet.id,
                        len(done),
                        len(task_pairs),
                        len(pending),
                    )

                articles: list[_FetchedArticle] = []
                fetched_hashes: list[bytes] = []
                failed_hashes: list[bytes] = []
                for row, task in task_pairs:
                    if task in pending or task.cancelled():
                        failed_hashes.append(row.url_hash)
                        continue
                    exc = task.exception()
                    if exc is not None:
                        logger.debug("Unhandled fetch task error for %s: %s", outlet.id, exc)
                        failed_hashes.append(row.url_hash)
                        continue
                    item = task.result()
                    if item is None:
                        failed_hashes.append(row.url_hash)
                        continue
                    articles.append(item)
                    fetched_hashes.append(row.url_hash)

                return _OutletPollResult(
                    outlet_id=outlet.id,
                    succeeded=True,
                    new_etag=feed_res.new_etag,
                    new_last_modified=feed_res.new_last_modified,
                    articles=articles,
                    fetched_frontier_hashes=fetched_hashes,
                    failed_frontier_hashes=failed_hashes,
                )
            finally:
                fetched_done += 1
                emit(
                    StageEvent(
                        stage="feed_poll",
                        status="progress",
                        current=total_due + fetched_done,
                        total=total_steps,
                        detail=f"html {outlet.id}",
                        elapsed_s=time.monotonic() - poll_t0,
                    )
                )

        try:
            poll_outputs = await asyncio.gather(
                *(_fetch_frontier_outlet(feed_res) for feed_res in phase2_targets),
                return_exceptions=True,
            )

            refetched_edits: list[tuple[_EditableExistingCandidate, _FetchedArticle]] = []
            if editable_candidates:
                edit_fetch_outputs = await asyncio.gather(
                    *(
                        _fetch_and_build_article(
                            client,
                            limiter,
                            outlet_by_id[ec.outlet_id],
                            ec.candidate,
                        )
                        for ec in editable_candidates
                        if ec.outlet_id in outlet_by_id
                    ),
                    return_exceptions=True,
                )
                valid_edit_cands = [
                    ec for ec in editable_candidates if ec.outlet_id in outlet_by_id
                ]
                for ec, fetched in zip(valid_edit_cands, edit_fetch_outputs, strict=False):
                    if isinstance(fetched, Exception) or fetched is None:
                        continue
                    refetched_edits.append((ec, fetched))
        except Exception as exc:
            emit(
                JobEvent(
                    job_id="ingest:html_extract",
                    kind="task",
                    name="HTML fetch & extract",
                    status="error",
                    current=fetched_done,
                    total=len(phase2_targets),
                    detail=str(exc) or type(exc).__name__,
                    elapsed_s=time.monotonic() - html_t0,
                    parent="feed_poll",
                )
            )
            raise

        emit(
            JobEvent(
                job_id="ingest:html_extract",
                kind="task",
                name="HTML fetch & extract",
                status="done",
                current=len(phase2_targets),
                total=len(phase2_targets),
                detail=f"{len(refetched_edits)} edits",
                elapsed_s=time.monotonic() - html_t0,
                parent="feed_poll",
            )
        )

    inserted_ids: list[UUID] = []
    filtered_count = 0
    updated_count = 0
    batch_seen_urls: set[str] = set(existing_urls)
    seen_url_entries: list[tuple[str, str, str]] = []
    all_fetched_hashes: list[bytes] = []
    all_failed_hashes: list[bytes] = []
    polled_ts = datetime.now(UTC)
    has_body_quality = hasattr(NewsArticle, "body_quality")
    has_rss_categories = hasattr(NewsArticle, "rss_categories")
    has_title_clean_norm = hasattr(NewsArticle, "title_clean_norm")
    has_content_type = hasattr(NewsArticle, "content_type")
    has_subcategory = hasattr(NewsArticle, "subcategory")

    pending_insert_rows: list[dict[str, Any]] = []
    pending_insert_meta: dict[str, tuple[str, str, bool]] = {}
    outlet_inserted_counts: dict[str, int] = defaultdict(int)
    outlet_filtered_counts: dict[str, int] = defaultdict(int)
    ok_poll_results: list[_OutletPollResult] = []

    for db_idx, result in enumerate(poll_outputs, start=1):
        if isinstance(result, Exception):
            logger.warning("Unexpected outlet poll exception: %s", result)
            emit(
                StageEvent(
                    stage="feed_poll",
                    status="progress",
                    current=min(total_steps, (total_due * 2) + db_idx),
                    total=total_steps,
                    detail="db error",
                    elapsed_s=time.monotonic() - poll_t0,
                )
            )
            continue

        outlet = outlet_by_id[result.outlet_id]
        all_fetched_hashes.extend(result.fetched_frontier_hashes)
        all_failed_hashes.extend(result.failed_frontier_hashes)
        ok_poll_results.append(result)

        for art in result.articles:
            if art.url in batch_seen_urls:
                continue
            batch_seen_urls.add(art.url)

            insert_values: dict[str, Any] = {
                "id": uuid4(),
                "outlet_id": art.outlet_id,
                "url": art.url,
                "title": art.title,
                "title_norm": art.title_norm,
                "body": "" if art.is_filtered else art.body,
                "body_norm": "" if art.is_filtered else art.body_norm,
                "raw_html_zstd": None if art.is_filtered else art.raw_html_zstd,
                "language": art.language,
                "published_time": art.published_time,
                "minhash_sig": b"" if art.is_filtered else art.minhash_sig,
                "pipeline_status": "filtered" if art.is_filtered else "ingested",
            }
            if has_body_quality:
                insert_values["body_quality"] = art.body_quality
            if has_rss_categories:
                insert_values["rss_categories"] = art.rss_categories
            if has_content_type:
                insert_values["content_type"] = art.content_type
            if has_subcategory:
                insert_values["subcategory"] = art.subcategory
            if has_title_clean_norm:
                insert_values["title_clean_norm"] = (
                    art.title_clean_norm
                    or clean_headline_for_matching(
                        art.title,
                        outlet_name_en=outlet.name_en,
                        outlet_name_bn=outlet.name_bn,
                        domain=outlet.domain,
                    )
                    or art.title_norm
                )

            pending_insert_rows.append(insert_values)
            pending_insert_meta[art.url] = (outlet.id, art.outlet_id, art.is_filtered)

    if pending_insert_rows:
        created_rows = await bulk_insert_news_articles(
            session,
            pending_insert_rows,
            chunk_size=_ARTICLE_INSERT_BATCH_SIZE,
        )
        for created_id, created_url in created_rows:
            meta = pending_insert_meta.get(created_url)
            if meta is None:
                continue
            poll_outlet_id, art_outlet_id, is_filtered = meta
            if is_filtered:
                filtered_count += 1
                outlet_filtered_counts[poll_outlet_id] += 1
                seen_url_entries.append((created_url, art_outlet_id, "filtered"))
            else:
                inserted_ids.append(created_id)
                outlet_inserted_counts[poll_outlet_id] += 1
                seen_url_entries.append((created_url, art_outlet_id, "fetched"))

    for db_idx, result in enumerate(ok_poll_results, start=1):
        outlet = outlet_by_id[result.outlet_id]
        emit(
            OutletPollEvent(
                outlet_id=outlet.id,
                feed_type=outlet.feed_type,
                status="ok" if result.succeeded else "error",
                candidates=cand_count_by_outlet.get(outlet.id, 0),
                inserted=outlet_inserted_counts.get(outlet.id, 0),
                filtered=outlet_filtered_counts.get(outlet.id, 0),
                error=(
                    ""
                    if result.succeeded
                    else f"consecutive_failures={outlet.consecutive_failures}"
                ),
            )
        )
        emit(
            StageEvent(
                stage="feed_poll",
                status="progress",
                current=min(total_steps, (total_due * 2) + db_idx),
                total=total_steps,
                detail=f"db {outlet.id}",
                elapsed_s=time.monotonic() - poll_t0,
            )
        )

    for ec, refetched in refetched_edits:
        if not _is_material_inplace_edit(ec, refetched):
            continue
        outlet = outlet_by_id[ec.outlet_id]
        clean_title = (
            refetched.title_clean_norm
            or clean_headline_for_matching(
                refetched.title,
                outlet_name_en=outlet.name_en,
                outlet_name_bn=outlet.name_bn,
                domain=outlet.domain,
            )
            or refetched.title_norm
        )
        update_values: dict[str, Any] = {
            "title": refetched.title,
            "title_norm": refetched.title_norm,
            "title_clean_norm": clean_title,
            "body": "" if refetched.is_filtered else refetched.body,
            "body_norm": "" if refetched.is_filtered else refetched.body_norm,
            "body_quality": refetched.body_quality,
            "minhash_sig": b"" if refetched.is_filtered else refetched.minhash_sig,
            "content_updated_at": polled_ts,
            "update_count": NewsArticle.update_count + 1,
            "pipeline_status": "filtered" if refetched.is_filtered else "ingested",
        }
        if has_content_type:
            update_values["content_type"] = refetched.content_type
        if has_subcategory:
            update_values["subcategory"] = refetched.subcategory
        if refetched.is_filtered:
            update_values["raw_html_zstd"] = None
            if ec.cluster_id is None:
                update_values["dense_embedding"] = None
                update_values["title_embedding"] = None
                update_values["is_wire_duplicate"] = False
                update_values["duplicate_of_article_id"] = None
            elif out_of_scope_edit_ids is not None:
                out_of_scope_edit_ids.append(ec.article_id)
            seen_url_entries.append((ec.candidate.url, ec.outlet_id, "filtered"))
            filtered_count += 1
        elif refetched.raw_html_zstd is not None:
            update_values["raw_html_zstd"] = refetched.raw_html_zstd
        await session.execute(
            update(NewsArticle)
            .where(NewsArticle.id == ec.article_id)
            .values(**update_values)
        )
        if not refetched.is_filtered:
            inserted_ids.append(ec.article_id)
            updated_count += 1

    if seen_url_entries:
        await upsert_seen_urls(session, seen_url_entries, seen_at=polled_ts)
    if all_fetched_hashes:
        await mark_feed_frontier_fetched(session, all_fetched_hashes)
    if all_failed_hashes:
        await mark_feed_frontier_failed_or_retry(
            session,
            all_failed_hashes,
            now_utc=polled_ts,
            base_backoff_minutes=_FAILED_FEED_RETRY_MINUTES,
        )

    await session.flush()
    poll_elapsed = time.monotonic() - poll_t0
    new_count = len(inserted_ids) - updated_count
    emit(
        OutletPollSummaryEvent(
            total_outlets=total_due,
            ok_outlets=ok_outlets,
            failed_outlets=failed_outlets,
            new_articles=new_count,
            filtered_tombstones=filtered_count,
            updated_edits=updated_count,
            duration_s=poll_elapsed,
        )
    )
    emit(
        StageEvent(
            stage="feed_poll",
            status="done",
            current=total_steps,
            total=total_steps,
            detail=f"{new_count} new, {updated_count} edits, {filtered_count} filtered",
            elapsed_s=poll_elapsed,
        )
    )
    logger.info(
        "Polling finished: %d new articles inserted, %d filtered tombstones, "
        "%d in-place edits updated across %d outlets.",
        new_count,
        filtered_count,
        updated_count,
        total_due,
    )
    return inserted_ids
