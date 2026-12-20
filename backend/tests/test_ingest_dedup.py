"""Unit tests for ingest.py (B6, RSS categories, body_quality, batched URL dedup)
and dedup_cluster.py (MinHashLSH WireDedupIndex, find_matching_cluster)."""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy import Column, DateTime
from sqlalchemy.dialects import postgresql

from app.db.models import NewsArticle, NewsCluster, Outlet
from app.pipeline import dedup_cluster, ingest
from app.pipeline.dedup_cluster import (
    CLUSTER_CANDIDATE_LIMIT,
    WireDedupIndex,
    check_wire_duplicate,
    find_matching_cluster,
)
from app.pipeline.ingest import (
    _collect_outlet_candidates,
    _DomainRateLimiter,
    _extract_html_sync,
    _FeedCandidate,
    _fetch_and_build_article,
    _fetch_existing_urls,
    _parse_rss_candidates,
    compute_minhash_bytes,
    poll_due_outlets,
)


def _make_outlet(
    *,
    outlet_id: str = "test-outlet",
    feed_type: str = "rss",
    feed_url: str = "https://example.com/rss.xml",
    language: str = "en",
    scope: str = "national",
) -> Outlet:
    return Outlet(
        id=outlet_id,
        name_en="Test Outlet",
        name_bn="টেস্ট আউটলেট",
        domain="example.com",
        feed_url=feed_url,
        feed_type=feed_type,
        language=language,
        scope=scope,
        poll_interval_minutes=15,
        rate_limit_rpm=600,
        consecutive_failures=0,
        is_active=True,
    )


def _make_article_stub(
    *,
    article_id: UUID | None = None,
    title: str,
    body: str,
    published_time: datetime,
    outlet_id: str = "test-outlet",
) -> NewsArticle:
    sig = compute_minhash_bytes(title.lower(), body.lower())
    return NewsArticle(
        id=article_id or uuid4(),
        outlet_id=outlet_id,
        url=f"https://example.com/articles/{uuid4()}",
        title=title,
        title_norm=title.lower(),
        body=body,
        body_norm=body.lower(),
        language="en",
        published_time=published_time,
        minhash_sig=sig,
        is_wire_duplicate=False,
        pipeline_status="ingested",
    )


# ---------------------------------------------------------------------------
# 1. B6: HTML publish date extraction & fallback
# ---------------------------------------------------------------------------


def test_extract_html_sync_trafilatura_dict_and_object_date(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_extract_html_sync extracts date from dict and object trafilatura docs."""
    long_body = "A major fire broke out in Gulshan commercial area early morning. " * 4

    monkeypatch.setattr(
        ingest.trafilatura,
        "bare_extraction",
        lambda *_a, **_kw: {
            "title": "Gulshan Fire",
            "text": long_body,
            "date": "2026-11-20T09:15:00+06:00",
        },
    )
    title, body, pub_dt = _extract_html_sync("<html></html>", "https://example.com/1")
    assert title == "Gulshan Fire"
    assert body == long_body.strip()
    assert pub_dt == datetime(2026, 11, 20, 3, 15, tzinfo=UTC)

    doc_obj = SimpleNamespace(title="Object Title", text=long_body, date="2026-11-19")
    monkeypatch.setattr(ingest.trafilatura, "bare_extraction", lambda *_a, **_kw: doc_obj)
    title2, body2, pub_dt2 = _extract_html_sync("<html></html>", "https://example.com/2")
    assert title2 == "Object Title"
    assert body2 == long_body.strip()
    # Date-only string interpreted in BST (+06:00) -> 18:00 UTC previous day
    assert pub_dt2 == datetime(2026, 11, 18, 18, 0, tzinfo=UTC)


def test_extract_html_sync_newspaper4k_publish_date_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When trafilatura returns short/empty body & no date, newspaper4k publish_date is used."""
    monkeypatch.setattr(ingest.trafilatura, "bare_extraction", lambda *_a, **_kw: None)
    monkeypatch.setattr(ingest.trafilatura, "extract", lambda *_a, **_kw: None)

    expected_dt = datetime(2026, 11, 18, 14, 30, tzinfo=UTC)

    class _FakeNewspaperArticle:
        def __init__(self, url: str) -> None:
            self.url = url
            self.title = "Newspaper Fallback Headline"
            self.text = "Detailed Dhaka traffic report from newspaper fallback. " * 4
            self.publish_date = expected_dt

        def download(self, *, input_html: str) -> None:
            assert input_html

        def parse(self) -> None:
            return None

    monkeypatch.setattr(ingest.newspaper, "Article", _FakeNewspaperArticle)
    title, body, pub_dt = _extract_html_sync("<html><body>hi</body></html>", "https://example.com/3")
    assert title == "Newspaper Fallback Headline"
    assert body is not None and len(body) > 100
    assert pub_dt == expected_dt


@pytest.mark.asyncio
async def test_b6_html_date_fallback_when_feed_has_no_date(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When has_feed_date is False, HTML-extracted publish date replaces now()."""
    html_dt = datetime(2026, 11, 15, 7, 30, tzinfo=UTC)
    long_body = "Heavy rainfall caused waterlogging across Chattogram port road today. " * 4

    monkeypatch.setattr(
        ingest,
        "_extract_html_sync",
        lambda _html, _url: ("Chattogram Waterlogging", long_body, html_dt),
    )

    transport = httpx.MockTransport(
        lambda req: httpx.Response(200, text="<html><body>article</body></html>", request=req)
    )
    outlet = _make_outlet(feed_type="rss")
    limiter = _DomainRateLimiter(max_concurrency=4)
    fallback_now = datetime(2026, 12, 5, 10, 0, tzinfo=UTC)

    cand_no_date = _FeedCandidate(
        url="https://example.com/no-date",
        title="Chattogram Waterlogging",
        published_time=fallback_now,
        rss_snippet="Short summary",
        has_feed_date=False,
        rss_categories=["Weather", "Chattogram"],
    )
    cand_with_date = _FeedCandidate(
        url="https://example.com/with-date",
        title="Chattogram Waterlogging",
        published_time=datetime(2026, 11, 22, 12, 0, tzinfo=UTC),
        rss_snippet="Short summary",
        has_feed_date=True,
        rss_categories=["Weather"],
    )

    async with httpx.AsyncClient(transport=transport) as client:
        art_no_date = await _fetch_and_build_article(client, limiter, outlet, cand_no_date)
        art_with_date = await _fetch_and_build_article(client, limiter, outlet, cand_with_date)

    assert art_no_date is not None
    assert art_no_date.published_time == html_dt
    assert art_no_date.body_quality == "full"
    assert art_no_date.rss_categories == ["Weather", "Chattogram"]

    assert art_with_date is not None
    # Explicit feed date must NOT be overwritten by HTML date
    assert art_with_date.published_time == datetime(2026, 11, 22, 12, 0, tzinfo=UTC)


@pytest.mark.asyncio
async def test_b6_future_html_date_rejected_falls_back_to_now(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """HTML dates more than 24h in the future are ignored in favor of fallback time."""
    future_dt = datetime.now(UTC) + timedelta(days=5)
    long_body = "Transport workers called a strike on Dhaka-Sylhet highway this morning. " * 4

    monkeypatch.setattr(
        ingest,
        "_extract_html_sync",
        lambda _html, _url: ("Highway Strike", long_body, future_dt),
    )
    transport = httpx.MockTransport(
        lambda req: httpx.Response(200, text="<html><body>article</body></html>", request=req)
    )
    outlet = _make_outlet(feed_type="rss")
    limiter = _DomainRateLimiter(max_concurrency=4)
    fallback_now = datetime.now(UTC)
    cand = _FeedCandidate(
        url="https://example.com/future-html",
        title="Highway Strike",
        published_time=fallback_now,
        rss_snippet="",
        has_feed_date=False,
    )

    async with httpx.AsyncClient(transport=transport) as client:
        art = await _fetch_and_build_article(client, limiter, outlet, cand)

    assert art is not None
    assert art.published_time == fallback_now


# ---------------------------------------------------------------------------
# 2. RSS categories & body_quality="snippet"
# ---------------------------------------------------------------------------


def test_parse_rss_candidates_extracts_categories_and_has_feed_date() -> None:
    """_parse_rss_candidates populates rss_categories and accurate has_feed_date."""
    rss_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0">
      <channel>
        <title>Test News</title>
        <item>
          <title>Parliament passes new transport bill</title>
          <link>https://example.com/politics/bill</link>
          <description>Lawmakers approved the revised highway safety bill in Dhaka.</description>
          <pubDate>Thu, 20 Nov 2026 06:00:00 GMT</pubDate>
          <category>Politics</category>
          <category>Transport</category>
          <category>politics</category>
        </item>
        <item>
          <title>Flood alert issued in Sylhet</title>
          <link>https://example.com/weather/sylhet-flood</link>
          <description>Water levels in Surma river crossed danger mark.</description>
          <category><![CDATA[<b>Weather</b>]]></category>
          <category>Sylhet</category>
        </item>
      </channel>
    </rss>
    """
    candidates = _parse_rss_candidates(rss_xml, max_candidates=10)
    assert len(candidates) == 2

    first, second = candidates
    assert first.has_feed_date is True
    assert first.published_time == datetime(2026, 11, 20, 6, 0, tzinfo=UTC)
    assert first.rss_categories == ["Politics", "Transport"]

    assert second.has_feed_date is False
    assert second.rss_categories == ["Weather", "Sylhet"]


@pytest.mark.asyncio
async def test_body_quality_snippet_for_gnews_and_rss_fallback() -> None:
    """body_quality is 'snippet' for Google News shells and blocked RSS fallback."""
    requests_made: list[str] = []

    def _handler(req: httpx.Request) -> httpx.Response:
        requests_made.append(str(req.url))
        return httpx.Response(403, text="Access Denied", request=req)

    transport = httpx.MockTransport(_handler)
    limiter = _DomainRateLimiter(max_concurrency=4)
    now_utc = datetime(2026, 11, 20, 10, 0, tzinfo=UTC)

    gnews_outlet = _make_outlet(outlet_id="gnews-1", feed_type="gnews_rss")
    gnews_cand = _FeedCandidate(
        url="https://news.google.com/rss/articles/CBMiTestToken123",
        title="Metro rail service resumes in Dhaka",
        published_time=now_utc,
        rss_snippet=(
            "Dhaka Metro Rail operations resumed after a brief technical glitch at Farmgate."
        ),
        has_feed_date=True,
        rss_categories=["Transport"],
    )

    rss_outlet = _make_outlet(outlet_id="rss-blocked", feed_type="rss")
    rss_cand = _FeedCandidate(
        url="https://example.com/blocked-article",
        title="Factory fire in Gazipur",
        published_time=now_utc,
        rss_snippet=(
            "Three firefighting units rushed to a garments factory in Gazipur "
            "after a blaze broke out."
        ),
        has_feed_date=True,
        rss_categories=["Crime", "Gazipur"],
    )

    async with httpx.AsyncClient(transport=transport) as client:
        gnews_art = await _fetch_and_build_article(client, limiter, gnews_outlet, gnews_cand)
        rss_art = await _fetch_and_build_article(client, limiter, rss_outlet, rss_cand)

    assert gnews_art is not None
    assert gnews_art.body_quality == "snippet"
    assert gnews_art.raw_html_zstd is None
    assert gnews_art.rss_categories == ["Transport"]
    # GNews shell should not even perform an HTTP GET
    assert "https://news.google.com/rss/articles/CBMiTestToken123" not in requests_made

    assert rss_art is not None
    assert rss_art.body_quality == "snippet"
    assert rss_art.raw_html_zstd is None
    assert rss_art.rss_categories == ["Crime", "Gazipur"]
    assert "https://example.com/blocked-article" in requests_made


# ---------------------------------------------------------------------------
# 3. URL dedup query batching & two-phase poll_due_outlets
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_fetch_existing_urls_batches_queries() -> None:
    """_fetch_existing_urls queries only candidate URLs in chunks with WHERE IN."""
    executed_sql: list[str] = []

    class _FakeScalarResult:
        def __init__(self, values: list[str]) -> None:
            self._values = values

        def scalars(self) -> _FakeScalarResult:
            return self

        def all(self) -> list[str]:
            return self._values

    existing_in_db = {"https://example.com/2", "https://example.com/5"}

    async def _fake_execute(stmt: Any) -> _FakeScalarResult:
        compiled = stmt.compile(dialect=postgresql.dialect())
        sql_str = str(compiled)
        executed_sql.append(sql_str)
        if "FROM seen_urls" in sql_str:
            assert "WHERE seen_urls.url_hash IN" in sql_str
            return _FakeScalarResult([])
        assert "WHERE news_articles.url IN" in sql_str
        param_vals = set()
        for val in compiled.params.values():
            if isinstance(val, (list, tuple)):
                param_vals.update(val)
            elif isinstance(val, str):
                param_vals.add(val)
        return _FakeScalarResult(sorted(existing_in_db & param_vals))

    session = MagicMock()
    session.execute = AsyncMock(side_effect=_fake_execute)

    # Empty list -> 0 queries
    assert await _fetch_existing_urls(session, [], batch_size=2) == set()
    assert len(executed_sql) == 0

    urls = [
        "https://example.com/1",
        "https://example.com/2",
        "https://example.com/2",  # duplicate in input
        "https://example.com/3",
        "https://example.com/4",
        "https://example.com/5",
    ]
    found = await _fetch_existing_urls(session, urls, batch_size=2)
    assert found == existing_in_db
    # 5 unique URLs with batch_size=2 -> 3 news_articles + 3 seen_urls queries
    assert len(executed_sql) == 6


@pytest.mark.asyncio
async def test_poll_due_outlets_queries_only_candidate_urls_and_skips_existing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """poll_due_outlets fetches feeds first, queries only candidate URLs, skips existing HTML."""
    outlet = _make_outlet(outlet_id="prothom", feed_type="rss")
    now_utc = datetime(2026, 11, 20, 10, 0, tzinfo=UTC)

    cands = [
        _FeedCandidate(
            url="https://example.com/already-stored",
            title="Old Story Already Stored",
            published_time=now_utc,
            rss_snippet="Old story snippet that should never be fetched again.",
            has_feed_date=True,
            rss_categories=["National"],
        ),
        _FeedCandidate(
            url="https://example.com/brand-new",
            title="New Story In Dhaka",
            published_time=now_utc,
            rss_snippet="Fresh story snippet about Dhaka metro service.",
            has_feed_date=True,
            rss_categories=["Transport"],
        ),
    ]

    async def _fake_collect(
        *_args: Any, **_kwargs: Any
    ) -> tuple[bool, str | None, str | None, list[_FeedCandidate]]:
        return (True, '"etag-1"', "Thu, 20 Nov 2026 10:00:00 GMT", cands)

    fetched_urls: list[str] = []

    async def _fake_fetch_article(
        _client: Any,
        _limiter: Any,
        out: Outlet,
        cand: _FeedCandidate,
        **_kwargs: Any,
    ) -> ingest._FetchedArticle:
        fetched_urls.append(cand.url)
        body = "Full extracted article body about Dhaka metro service expansion today. " * 3
        return ingest._FetchedArticle(
            outlet_id=out.id,
            url=cand.url,
            title=cand.title,
            title_norm=cand.title.lower(),
            body=body,
            body_norm=body.lower(),
            raw_html_zstd=None,
            language=out.language,
            published_time=cand.published_time,
            minhash_sig=compute_minhash_bytes(cand.title.lower(), body.lower()),
            body_quality="full",
            rss_categories=list(cand.rss_categories),
        )

    monkeypatch.setattr(ingest, "_collect_outlet_candidates", _fake_collect)
    monkeypatch.setattr(ingest, "_fetch_and_build_article", _fake_fetch_article)

    executed_sql: list[str] = []
    inserted_row_id = uuid4()

    class _FakeResult:
        def __init__(self, rows: list[Any], single: Any = None, rowcount: int = 0) -> None:
            self._rows = rows
            self._single = single
            self.rowcount = rowcount

        def scalars(self) -> _FakeResult:
            return self

        def all(self) -> list[Any]:
            return self._rows

        def scalar_one_or_none(self) -> Any:
            return self._single

    queued_frontier: list[Any] = []

    async def _fake_execute(stmt: Any) -> _FakeResult:
        sql_str = str(stmt.compile(dialect=postgresql.dialect()))
        executed_sql.append(sql_str)
        if "FROM outlets" in sql_str:
            return _FakeResult([outlet])
        if "SELECT news_articles.url" in sql_str:
            # Must NEVER be an unbounded full-table scan
            assert "WHERE news_articles.url IN" in sql_str
            return _FakeResult(["https://example.com/already-stored"])
        if "FROM seen_urls" in sql_str:
            assert "WHERE seen_urls.url_hash IN" in sql_str
            return _FakeResult([])
        if "INSERT INTO feed_frontier" in sql_str:
            from app.db.models import FeedFrontier
            from app.db.repositories import hash_url

            queued_frontier.append(
                FeedFrontier(
                    url_hash=hash_url("https://example.com/brand-new"),
                    outlet_id=outlet.id,
                    url="https://example.com/brand-new",
                    title="New Story In Dhaka",
                    published_hint=now_utc,
                    lastmod_hint=None,
                    rss_categories=["Transport"],
                    status="queued",
                    attempts=0,
                    discovered_at=now_utc,
                    next_retry_at=now_utc,
                )
            )
            return _FakeResult([(queued_frontier[-1].url_hash,)])
        if "FROM feed_frontier" in sql_str:
            return _FakeResult(list(queued_frontier))
        if "UPDATE feed_frontier" in sql_str:
            return _FakeResult([])
        if "INSERT INTO seen_urls" in sql_str:
            return _FakeResult([])
        if "INSERT INTO news_articles" in sql_str:
            return _FakeResult([(inserted_row_id, "https://example.com/brand-new")])
        raise AssertionError(f"Unexpected SQL: {sql_str}")

    session = MagicMock()
    session.execute = AsyncMock(side_effect=_fake_execute)
    session.flush = AsyncMock()
    session.commit = AsyncMock()

    inserted = await poll_due_outlets(session, force_all=True, max_articles_per_outlet=5)

    assert inserted == [inserted_row_id]
    # Only the fresh URL was fetched; existing URL skipped before HTML fetch
    assert fetched_urls == ["https://example.com/brand-new"]
    assert any("WHERE news_articles.url IN" in s for s in executed_sql)
    assert outlet.consecutive_failures == 0
    assert outlet.last_etag == '"etag-1"'


# ---------------------------------------------------------------------------
# 4. WireDedupIndex MinHashLSH parity with brute force
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_wire_dedup_index_parity_and_tie_breaker() -> None:
    """WireDedupIndex matches brute-force check_wire_duplicate including tie-breaking."""
    base_time = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
    wire_title = "Massive fire breaks out at Mirpur chemical warehouse in Dhaka"
    wire_body = (
        "A massive fire broke out at a chemical warehouse in Mirpur section 11 in Dhaka "
        "early Thursday morning prompting twelve firefighting units from Fire Service and "
        "Civil Defence to rush to the scene and battle the flames for four hours while "
        "local residents evacuated nearby residential buildings safely."
    )
    near_copy_body = (
        "A massive fire broke out at a chemical warehouse in Mirpur section 11 in Dhaka "
        "early Thursday morning prompting twelve firefighting units from Fire Service and "
        "Civil Defence to rush to the scene and battle the flames for four hours while "
        "local residents evacuated nearby residential buildings."
    )
    unrelated_title = "Bangladesh cricket team announces squad for Sylhet test match"
    unrelated_body = (
        "The Bangladesh Cricket Board selection panel named a fifteen member test squad "
        "for the upcoming two match home series against Zimbabwe in Sylhet and Chattogram "
        "with two uncapped fast bowlers earning maiden national call ups."
    )

    id_earlier = UUID("00000000-0000-0000-0000-000000000010")
    id_later = UUID("00000000-0000-0000-0000-000000000001")
    id_same_time_high = UUID("00000000-0000-0000-0000-000000000020")
    id_same_time_low = UUID("00000000-0000-0000-0000-000000000002")
    id_too_old = UUID("00000000-0000-0000-0000-000000000003")
    id_unrelated = UUID("00000000-0000-0000-0000-000000000099")

    wire_sig = compute_minhash_bytes(wire_title.lower(), wire_body.lower())
    unrelated_sig = compute_minhash_bytes(unrelated_title.lower(), unrelated_body.lower())

    # Candidate rows simulating DB records: (id, sig, published_time)
    db_rows = [
        # Outside 48h window relative to target (base_time)
        (id_too_old, wire_sig, base_time - timedelta(hours=50)),
        # Earliest inside 48h window -> must win over later article
        (id_earlier, wire_sig, base_time - timedelta(hours=4)),
        # Later inside 48h window
        (id_later, wire_sig, base_time - timedelta(hours=2)),
        # Unrelated story
        (id_unrelated, unrelated_sig, base_time - timedelta(hours=1)),
    ]

    index = WireDedupIndex()
    for cid, csig, cpub in db_rows:
        index.add_article(cid, csig, cpub)
    # Re-adding existing ID is idempotent (must not raise ValueError)
    index.add_article(id_earlier, wire_sig, base_time - timedelta(hours=4))
    assert len(index) == len(db_rows)

    target_near = _make_article_stub(
        title=wire_title,
        body=near_copy_body,
        published_time=base_time,
    )
    target_unrelated = _make_article_stub(
        title="Central bank revises export credit policy for SMEs",
        body=(
            "Bangladesh Bank issued a fresh circular revising refinance scheme interest rates "
            "for small and medium enterprises operating across Rajshahi and Khulna divisions."
        ),
        published_time=base_time,
    )

    # Simulate brute-force session returning rows within 48h window
    cutoff = base_time - timedelta(hours=48)
    in_window_rows = [r for r in db_rows if r[2] >= cutoff]

    fake_session = MagicMock()
    fake_session.execute = AsyncMock(
        return_value=MagicMock(all=MagicMock(return_value=in_window_rows))
    )

    brute_match = await check_wire_duplicate(fake_session, target_near)
    lsh_match = await check_wire_duplicate(fake_session, target_near, lsh_index=index)
    assert brute_match == id_earlier
    assert lsh_match == brute_match

    # Unrelated article -> None in both
    assert await check_wire_duplicate(fake_session, target_unrelated) is None
    assert await check_wire_duplicate(fake_session, target_unrelated, lsh_index=index) is None

    # Self-match guard: an article present in the index must never match itself
    self_only_index = WireDedupIndex()
    self_only_index.add_article(target_near.id, target_near.minhash_sig, base_time)
    assert self_only_index.query(target_near) is None

    # Tie-breaker on equal published_time & equal similarity: smaller cand_id wins
    tie_index = WireDedupIndex()
    same_pub = base_time - timedelta(hours=3)
    tie_index.add_article(id_same_time_high, wire_sig, same_pub)
    tie_index.add_article(id_same_time_low, wire_sig, same_pub)
    assert tie_index.query(target_near) == id_same_time_low

    # Verify check_wire_duplicate with lsh_index does NOT hit session.execute
    never_called_session = MagicMock()
    never_called_session.execute = AsyncMock(side_effect=AssertionError("DB should not be queried"))
    assert (
        await check_wire_duplicate(never_called_session, target_near, lsh_index=tie_index)
        == id_same_time_low
    )


@pytest.mark.asyncio
async def test_wire_dedup_index_load_recent() -> None:
    """WireDedupIndex.load_recent populates the LSH index from an async session."""
    pub = datetime(2026, 11, 20, 8, 0, tzinfo=UTC)
    title = "Padma Bridge toll collection crosses record milestone"
    body = (
        "Toll collection on the Padma Multipurpose Bridge crossed a new daily record "
        "during the holiday rush as thousands of buses and private vehicles crossed "
        "between Mawa and Zajira toll plazas without major delays."
    )
    orig_id = uuid4()
    sig = compute_minhash_bytes(title.lower(), body.lower())

    session = MagicMock()
    session.execute = AsyncMock(
        return_value=MagicMock(all=MagicMock(return_value=[(orig_id, sig, pub)]))
    )

    index = WireDedupIndex()
    count = await index.load_recent(session, pub - timedelta(hours=1))
    assert count == 1
    assert len(index) == 1

    dup_article = _make_article_stub(
        title=title,
        body=body,
        published_time=pub + timedelta(hours=2),
    )
    assert index.query(dup_article) == orig_id


# ---------------------------------------------------------------------------
# 5. find_matching_cluster LIMIT 10, coalesce(last_article_time), conflict guard
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_find_matching_cluster_limit_and_conflict_guards() -> None:
    """find_matching_cluster applies LIMIT 10 and enforces upazila/district guards."""
    captured_sql: list[str] = []

    cluster_wrong_upazila = SimpleNamespace(
        id=uuid4(), district_id="BD3026", upazila_id="BD302614"
    )
    cluster_wrong_district = SimpleNamespace(
        id=uuid4(), district_id="BD2015", upazila_id=None
    )
    cluster_compatible = SimpleNamespace(
        id=uuid4(), district_id="BD3026", upazila_id="BD302620"
    )

    async def _fake_execute(stmt: Any) -> Any:
        sql_str = str(
            stmt.compile(
                dialect=postgresql.dialect(),
                compile_kwargs={"literal_binds": False},
            )
        )
        captured_sql.append(sql_str)
        return MagicMock(
            scalars=MagicMock(
                return_value=MagicMock(
                    all=MagicMock(
                        return_value=[
                            cluster_wrong_upazila,
                            cluster_wrong_district,
                            cluster_compatible,
                        ]
                    )
                )
            )
        )

    session = MagicMock()
    session.execute = AsyncMock(side_effect=_fake_execute)

    vec = [0.0] * 1024
    vec[0] = 1.0
    pub_time = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)

    # Single-district article skips wrong upazila & wrong district, picks compatible cluster
    matched = await find_matching_cluster(
        session,
        vec,
        pub_time,
        primary_district_id="BD3026",
        primary_upazila_id="BD302620",
        extracted_district_ids=["BD3026"],
    )
    assert matched is cluster_compatible
    assert len(captured_sql) == 1
    assert "LIMIT" in captured_sql[0]
    assert CLUSTER_CANDIDATE_LIMIT == 10

    # Multi-district (>=3 distinct districts) relaxes district guard (picks cluster_wrong_district
    # when upazila_id is None)
    matched_multi = await find_matching_cluster(
        session,
        vec,
        pub_time,
        primary_district_id="BD3026",
        primary_upazila_id=None,
        extracted_district_ids=["BD3026", "BD2015", "BD6091"],
    )
    assert matched_multi is cluster_wrong_upazila


@pytest.mark.asyncio
async def test_find_matching_cluster_coalesces_last_article_time_when_present(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When NewsCluster exposes last_article_time, clustering window uses coalesce()."""
    captured_sql: list[str] = []

    async def _fake_execute(stmt: Any) -> Any:
        captured_sql.append(str(stmt.compile(dialect=postgresql.dialect())))
        return MagicMock(
            scalars=MagicMock(return_value=MagicMock(all=MagicMock(return_value=[])))
        )

    session = MagicMock()
    session.execute = AsyncMock(side_effect=_fake_execute)
    vec = [0.0] * 1024
    vec[0] = 1.0
    pub_time = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)

    # Simulate presence of last_article_time column if schema-llm hasn't landed yet
    if not hasattr(NewsCluster, "last_article_time"):
        fake_col = Column("last_article_time", DateTime(timezone=True))
        monkeypatch.setattr(dedup_cluster.NewsCluster, "last_article_time", fake_col, raising=False)

    res = await find_matching_cluster(session, vec, pub_time, None, None, [])
    assert res is None
    assert "coalesce(" in captured_sql[0].lower()
    assert "last_article_time" in captured_sql[0].lower()
    assert "limit" in captured_sql[0].lower()


# ---------------------------------------------------------------------------
# 6. _DomainRateLimiter global concurrency & _collect_outlet_candidates retry
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_domain_rate_limiter_enforces_global_concurrency_and_releases() -> None:
    """_DomainRateLimiter caps global concurrency across distinct domains and releases both sems."""
    limiter = _DomainRateLimiter(max_concurrency=4, max_global_concurrency=3)
    in_flight = 0
    max_observed = 0
    permits_released: list[bool] = []

    async def _worker(idx: int) -> None:
        nonlocal in_flight, max_observed
        url = f"https://domain-{idx}.example.com/feed.xml"
        sem = await limiter.acquire(url, rate_limit_rpm=6000)
        try:
            in_flight += 1
            max_observed = max(max_observed, in_flight)
            await asyncio.sleep(0.02)
            in_flight -= 1
        finally:
            sem.release()
            permits_released.append(True)

    await asyncio.gather(*(_worker(i) for i in range(9)))

    assert max_observed == 3
    assert in_flight == 0
    assert len(permits_released) == 9
    assert limiter._global_semaphore._value == 3
    for i in range(9):
        assert limiter._semaphores[f"domain-{i}.example.com"]._value == 4


@pytest.mark.asyncio
async def test_collect_outlet_candidates_retries_once_on_transport_error_and_logs_type(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """_collect_outlet_candidates retries once on ConnectError('') and formats empty errors."""
    sleep_delays: list[float] = []

    async def _fake_sleep(delay: float) -> None:
        sleep_delays.append(delay)

    monkeypatch.setattr(ingest.asyncio, "sleep", _fake_sleep)

    rss_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0">
      <channel>
        <title>Retry News</title>
        <item>
          <title>Dhaka metro trains run on schedule</title>
          <link>https://example.com/dhaka-metro</link>
          <description>Normal operations resumed across all stations.</description>
        </item>
      </channel>
    </rss>
    """

    # Case 1: Attempt 1 raises ConnectError(""), attempt 2 succeeds.
    calls_retry_success = 0

    def _handler_retry_success(req: httpx.Request) -> httpx.Response:
        nonlocal calls_retry_success
        calls_retry_success += 1
        if calls_retry_success == 1:
            raise httpx.ConnectError("")
        return httpx.Response(200, content=rss_xml, request=req)

    outlet = _make_outlet(outlet_id="retry-outlet", feed_type="rss")
    limiter = _DomainRateLimiter(max_concurrency=4, max_global_concurrency=20)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_handler_retry_success)
    ) as client:
        ok, _etag, _lastmod, cands = await _collect_outlet_candidates(
            client, limiter, outlet, max_candidates=10
        )

    assert ok is True
    assert calls_retry_success == 2
    assert sleep_delays[0] == 0.5
    assert len(cands) == 1
    assert cands[0].title == "Dhaka metro trains run on schedule"

    # Case 2: Both attempts raise ConnectError("") -> fails and logs non-empty ConnectError msg.
    calls_both_fail = 0
    sleep_delays.clear()
    limiter_fail = _DomainRateLimiter(max_concurrency=4, max_global_concurrency=20)

    def _handler_both_fail(_req: httpx.Request) -> httpx.Response:
        nonlocal calls_both_fail
        calls_both_fail += 1
        raise httpx.ConnectError("")

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger=ingest.__name__):
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(_handler_both_fail)
        ) as client:
            ok2, _etag2, _lastmod2, cands2 = await _collect_outlet_candidates(
                client, limiter_fail, outlet, max_candidates=10
            )

    assert ok2 is False
    assert calls_both_fail == 2
    assert sleep_delays[0] == 0.5
    assert cands2 == []
    assert any(
        "Feed fetch error for outlet retry-outlet" in rec.message
        and "ConnectError" in rec.message
        and not rec.message.rstrip().endswith(":")
        for rec in caplog.records
    )


@pytest.mark.asyncio
async def test_domain_rate_limiter_serializes_and_paces_google_news(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_DomainRateLimiter serializes news.google.com concurrency=1 and paces at gnews_rpm."""
    sleep_delays: list[float] = []
    fake_now = 100.0

    async def _fake_sleep(delay: float) -> None:
        nonlocal fake_now
        sleep_delays.append(delay)
        fake_now += delay

    monkeypatch.setattr(ingest.asyncio, "sleep", _fake_sleep)
    monkeypatch.setattr(ingest.time, "monotonic", lambda: fake_now)

    limiter = _DomainRateLimiter(
        max_concurrency=4,
        max_global_concurrency=20,
        gnews_rpm=30,
        gnews_max_concurrency=1,
        gnews_jitter_max_s=0.0,
    )
    in_flight = 0
    max_observed = 0

    async def _worker(idx: int) -> None:
        nonlocal in_flight, max_observed
        url = f"https://news.google.com/rss/search?q=site:outlet-{idx}.com"
        permit = await limiter.acquire(url, rate_limit_rpm=6)
        try:
            in_flight += 1
            max_observed = max(max_observed, in_flight)
            await asyncio.sleep(0.0)
            in_flight -= 1
        finally:
            permit.release()

    await asyncio.gather(*(_worker(i) for i in range(3)))

    assert max_observed == 1
    assert limiter._semaphores["news.google.com"]._value == 1
    pacing_sleeps = [d for d in sleep_delays if d > 0.0]
    assert len(pacing_sleeps) == 2
    assert all(pytest.approx(2.0, abs=1e-6) == d for d in pacing_sleeps)


@pytest.mark.asyncio
async def test_collect_outlet_candidates_retries_429_with_retry_after_and_backoff(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """_collect_outlet_candidates honors Retry-After on 429 and escalates backoff on exhaustion."""
    sleep_delays: list[float] = []
    fake_now = 1000.0

    async def _fake_sleep(delay: float) -> None:
        nonlocal fake_now
        sleep_delays.append(delay)
        fake_now += delay

    monkeypatch.setattr(ingest.asyncio, "sleep", _fake_sleep)
    monkeypatch.setattr(ingest.time, "monotonic", lambda: fake_now)
    monkeypatch.setattr(ingest.random, "uniform", lambda _a, _b: 0.0)

    gnews_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0">
      <channel>
        <title>Google News</title>
        <item>
          <title>Dhaka traffic advisory issued - Outlet</title>
          <link>https://news.google.com/rss/articles/CBMiTest429Retry</link>
          <description>Advisory details for commuters.</description>
        </item>
      </channel>
    </rss>
    """
    outlet = _make_outlet(
        outlet_id="gnews-retry-outlet",
        feed_type="gnews_rss",
        feed_url="https://news.google.com/rss/search?q=site:example.com+when:3d",
    )

    # Case 1: 429 with Retry-After: 5 on attempt 1, 200 on attempt 2 -> succeeds cleanly.
    calls_recover = 0

    def _handler_recover(req: httpx.Request) -> httpx.Response:
        nonlocal calls_recover
        calls_recover += 1
        if calls_recover == 1:
            return httpx.Response(429, headers={"Retry-After": "5"}, request=req)
        return httpx.Response(200, content=gnews_xml, request=req)

    limiter = _DomainRateLimiter(max_concurrency=4, max_global_concurrency=20)
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger=ingest.__name__):
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(_handler_recover)
        ) as client:
            ok, _etag, _lastmod, cands = await _collect_outlet_candidates(
                client, limiter, outlet, max_candidates=10
            )

    assert ok is True
    assert calls_recover == 2
    assert len(cands) == 1
    assert any(pytest.approx(5.0, abs=1e-6) == d for d in sleep_delays)
    assert not any("Feed HTTP 429" in rec.message for rec in caplog.records)

    # Case 2: All 3 attempts return 429 without Retry-After -> escalates 4s then 8s and warns.
    calls_exhaust = 0
    sleep_delays.clear()
    limiter_exhaust = _DomainRateLimiter(max_concurrency=4, max_global_concurrency=20)

    def _handler_exhaust(req: httpx.Request) -> httpx.Response:
        nonlocal calls_exhaust
        calls_exhaust += 1
        return httpx.Response(429, request=req)

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger=ingest.__name__):
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(_handler_exhaust)
        ) as client:
            ok2, _etag2, _lastmod2, cands2 = await _collect_outlet_candidates(
                client, limiter_exhaust, outlet, max_candidates=10
            )

    assert ok2 is False
    assert calls_exhaust == 3
    assert cands2 == []
    assert [round(d, 2) for d in sleep_delays] == [4.0, 8.0]
    warnings_429 = [
        rec
        for rec in caplog.records
        if "Feed HTTP 429 for outlet gnews-retry-outlet" in rec.message
    ]
    assert len(warnings_429) == 1


# ---------------------------------------------------------------------------
# 7. Directional MinHashLSHEnsemble containment, promotion & pre_dedup guards
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_full_article_never_marked_wire_dup_of_earlier_snippet() -> None:
    from app.pipeline.dedup_cluster import _snippet_vs_full_containment_score

    # Incoming full-text (a) vs earlier snippet (b) must not collapse incoming into snippet
    score = _snippet_vs_full_containment_score(
        title_clean_a="Dhaka Metro Rail resumes service after technical fault",
        body_words_a=(
            "dhaka metro rail resumes service after technical fault at farmgate "
            "station authorities confirmed repairs finished at noon"
        ).split(),
        body_quality_a="full",
        title_clean_b="Dhaka Metro Rail resumes service after technical fault",
        body_words_b="dhaka metro rail resumes service after technical fault".split(),
        body_quality_b="snippet",
    )
    assert score == 0.0  # directional: full is never treated as a copy of snippet


def test_compute_minhash_bytes_uses_clean_title_and_smooth_shingles() -> None:
    from app.pipeline.ingest import compute_minhash_bytes, minhash_from_bytes

    sig_11 = compute_minhash_bytes(
        "metro rail resumes service", "one two three four five six seven"
    )
    sig_12 = compute_minhash_bytes(
        "metro rail resumes service", "one two three four five six seven eight"
    )
    assert len(sig_11) > 0 and len(sig_12) > 0
    # Smooth 3-word shingle transition (no 0.0 Jaccard cliff at 12 words)
    assert minhash_from_bytes(sig_11).jaccard(minhash_from_bytes(sig_12)) > 0.5

    # Punctuation stripping & ASCII lowercasing invariance
    sig_punct = compute_minhash_bytes(
        "Metro-Rail, Resumes Service!", "One, two; three four: five six seven."
    )
    assert sig_punct == sig_11

    # < 4 words falls back to char 5-grams cleanly
    sig_short = compute_minhash_bytes("গাজীপুরে", "আগুন")
    assert len(sig_short) > 0


@pytest.mark.asyncio
async def test_fetch_and_build_article_hashes_title_clean_norm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_fetch_and_build_article passes title_clean_norm (not raw title_norm) to MinHash."""
    captured_args: list[tuple[str, str]] = []
    orig_compute = ingest.compute_minhash_bytes

    def _spy_compute(title_clean: str, body_norm: str) -> bytes:
        captured_args.append((title_clean, body_norm))
        return orig_compute(title_clean, body_norm)

    monkeypatch.setattr(ingest, "compute_minhash_bytes", _spy_compute)
    long_body = "Dhaka Metro Rail operations resumed across all stations today morning. " * 3
    monkeypatch.setattr(
        ingest,
        "_extract_html_sync",
        lambda _html, _url: ("Metro Rail resumes | Test Outlet", long_body, None),
    )

    transport = httpx.MockTransport(
        lambda req: httpx.Response(200, text="<html><body>ok</body></html>", request=req)
    )
    outlet = _make_outlet(outlet_id="test-outlet", feed_type="rss")
    limiter = _DomainRateLimiter(max_concurrency=4)
    cand = _FeedCandidate(
        url="https://example.com/clean-title-hash",
        title="Metro Rail resumes | Test Outlet",
        published_time=datetime(2026, 11, 20, 10, 0, tzinfo=UTC),
        rss_snippet="",
        has_feed_date=True,
    )

    async with httpx.AsyncClient(transport=transport) as client:
        art = await _fetch_and_build_article(client, limiter, outlet, cand)

    assert art is not None
    assert len(captured_args) == 1
    assert captured_args[0][0] == art.title_clean_norm
    assert "test outlet" not in captured_args[0][0].lower()


@pytest.mark.asyncio
async def test_wire_dedup_index_lsh_ensemble_and_promote_incoming_over_snippet() -> None:
    """WireDedupIndex uses MinHashLSHEnsemble and signals promote_incoming_over_snippet."""
    from datasketch import MinHashLSHEnsemble

    from app.pipeline.dedup_cluster import WireDedupMatch

    base_time = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
    title = "Dhaka Metro Rail resumes service after technical fault"
    snippet_body = (
        "dhaka metro rail resumes service after technical fault at farmgate station today"
    )
    full_body = (
        "dhaka metro rail resumes service after technical fault at farmgate station today "
        "according to mass transit officials who inspected signaling cables and restored "
        "power across all sixteen elevated stations without any further commuter delay "
        "while engineers continue monitoring voltage stability along the northern corridor"
    )
    snip_cluster_id = uuid4()

    snip_art = _make_article_stub(
        title=title,
        body=snippet_body,
        published_time=base_time,
        outlet_id="outlet-snip",
    )
    snip_art.body_quality = "snippet"
    snip_art.title_clean_norm = title.lower()
    snip_art.cluster_id = snip_cluster_id

    full_art = _make_article_stub(
        title=title,
        body=full_body,
        published_time=base_time + timedelta(minutes=15),
        outlet_id="outlet-full",
    )
    full_art.body_quality = "full"
    full_art.title_clean_norm = title.lower()

    # 1. Earlier snippet indexed, incoming full -> promotes incoming over snippet (not dup)
    idx_snip_first = WireDedupIndex()
    idx_snip_first.add_article(
        snip_art.id,
        snip_art.minhash_sig,
        snip_art.published_time,
        outlet_id=snip_art.outlet_id,
        title_clean_norm=snip_art.title_clean_norm,
        body_quality=snip_art.body_quality,
        body_norm=snip_art.body_norm,
        cluster_id=snip_cluster_id,
    )
    assert idx_snip_first.query(full_art) is None
    match_promote = idx_snip_first.query_detailed(full_art)
    assert isinstance(idx_snip_first._lsh_ensemble, MinHashLSHEnsemble)
    assert match_promote == WireDedupMatch(
        original_article_id=snip_art.id,
        cluster_id=snip_cluster_id,
        promote_incoming_over_snippet=True,
    )

    never_called_session = MagicMock()
    never_called_session.execute = AsyncMock(side_effect=AssertionError("DB should not be queried"))
    assert (
        await check_wire_duplicate(
            never_called_session, full_art, lsh_index=idx_snip_first, detailed=True
        )
        == match_promote
    )

    # 2. Earlier full indexed, incoming snippet -> collapses snippet into full
    idx_full_first = WireDedupIndex()
    full_cluster_id = uuid4()
    idx_full_first.add_article(
        full_art.id,
        full_art.minhash_sig,
        full_art.published_time,
        outlet_id=full_art.outlet_id,
        title_clean_norm=full_art.title_clean_norm,
        body_quality=full_art.body_quality,
        body_norm=full_art.body_norm,
        cluster_id=full_cluster_id,
    )
    snip_later = _make_article_stub(
        title=title,
        body=snippet_body,
        published_time=base_time + timedelta(minutes=30),
        outlet_id="outlet-snip-2",
    )
    snip_later.body_quality = "snippet"
    snip_later.title_clean_norm = title.lower()
    match_dup = idx_full_first.query_detailed(snip_later)
    assert match_dup == WireDedupMatch(
        original_article_id=full_art.id,
        cluster_id=full_cluster_id,
        promote_incoming_over_snippet=False,
    )
    assert idx_full_first.query(snip_later) == full_art.id


@pytest.mark.asyncio
async def test_wire_dedup_enforces_plus_48h_upper_time_bound() -> None:
    """WireDedupIndex and check_wire_duplicate enforce symmetric +-48h window."""
    t0 = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
    title = "Massive warehouse fire contained in Mirpur Dhaka"
    body = (
        "Twelve firefighting units contained a major warehouse fire in Mirpur Dhaka "
        "after four hours of continuous operation without casualties reported."
    )
    sig = compute_minhash_bytes(title.lower(), body.lower())

    too_late_id = uuid4()
    in_window_id = uuid4()

    index = WireDedupIndex()
    index.add_article(too_late_id, sig, t0 + timedelta(hours=49), outlet_id="out-a")
    target = _make_article_stub(
        title=title, body=body, published_time=t0, outlet_id="out-b"
    )
    assert index.query_detailed(target) is None

    index.add_article(in_window_id, sig, t0 + timedelta(hours=47), outlet_id="out-c")
    match = index.query_detailed(target)
    assert match is not None and match.original_article_id == in_window_id

    # Brute-force DB fallback also enforces +-48h upper bound
    fake_session = MagicMock()
    fake_session.execute = AsyncMock(
        return_value=MagicMock(
            all=MagicMock(
                return_value=[
                    (
                        too_late_id,
                        sig,
                        t0 + timedelta(hours=49),
                        "out-a",
                        title.lower(),
                        title.lower(),
                        "full",
                        body.lower(),
                        None,
                    )
                ]
            )
        )
    )
    assert await check_wire_duplicate(fake_session, target, detailed=True) is None


@pytest.mark.asyncio
async def test_pre_dedup_orphan_fallback_when_original_has_no_cluster(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fall through when precomputed_dup_of_id resolves to missing/unclustered orig."""
    from app import worker
    from app.pipeline.classifier import ClassificationResult
    from app.pipeline.geocoder import GeocodeResult

    now = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
    outlet = _make_outlet(outlet_id="outlet-b")
    incoming = _make_article_stub(
        title="Bridge repair begins in Sylhet",
        body="Engineers started repairing the Surma bridge span in Sylhet this morning.",
        published_time=now,
        outlet_id=outlet.id,
    )
    incoming.title_clean_norm = incoming.title_norm

    orphan_orig = _make_article_stub(
        title="Bridge repair begins in Sylhet",
        body="Engineers started repairing the Surma bridge span in Sylhet this morning.",
        published_time=now - timedelta(minutes=10),
        outlet_id="outlet-a",
    )
    orphan_orig.cluster_id = None  # e.g., failed/filtered/rolled back

    async def _fake_get(model: Any, key: Any) -> Any:
        if model is NewsArticle and key == orphan_orig.id:
            return orphan_orig
        if model is Outlet and key == outlet.id:
            return outlet
        return None

    session = MagicMock()
    session.get = AsyncMock(side_effect=_fake_get)
    session.add = MagicMock()
    session.flush = AsyncMock()
    session.execute = AsyncMock()

    gazetteer = MagicMock()
    gazetteer.geocode = MagicMock(
        return_value=GeocodeResult(
            location_precision="District-wide",
            district_id="BD6091",
            upazila_id=None,
            landmark_id=None,
            resolved_landmark=None,
            coordinates=(24.8949, 91.8687),
        )
    )
    embedder = MagicMock()
    embedder.encode = MagicMock(return_value=[[0.1] * 1024, [0.2] * 1024])

    monkeypatch.setattr(
        worker,
        "find_matching_cluster_detailed",
        AsyncMock(
            return_value=SimpleNamespace(
                cluster=None,
                decision="different",
                verified_parent_id=None,
            )
        ),
    )
    monkeypatch.setattr(worker, "find_parent_cluster", AsyncMock(return_value=None))
    monkeypatch.setattr(
        worker, "apply_cluster_summary_and_emit", AsyncMock(return_value=True)
    )

    cls_news = ClassificationResult(
        category="transport",
        subcategory=None,
        content_type="news",
        is_travel_alert=False,
        confidence=0.9,
        source="rule",
    )
    await worker._process_single_article(
        session,
        incoming,
        gazetteer,
        embedder,
        precomputed_cls=cls_news,
        precomputed_dup_of_id=orphan_orig.id,
        skip_dup_check=True,
        outlet=outlet,
        allow_llm_summary=False,
    )

    assert incoming.is_wire_duplicate is False
    assert incoming.duplicate_of_article_id is None
    assert incoming.cluster_id is not None
    assert incoming.pipeline_status == "completed"
    embedder.encode.assert_called_once()


@pytest.mark.asyncio
async def test_process_single_article_promotes_incoming_full_and_demotes_snippet(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Incoming full article promotes over earlier snippet in same cluster and demotes snippet."""
    from app import worker
    from app.pipeline.classifier import ClassificationResult
    from app.pipeline.dedup_cluster import WireDedupMatch
    from app.pipeline.geocoder import GeocodeResult

    now = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
    outlet_snip = _make_outlet(outlet_id="outlet-snip")
    outlet_full = _make_outlet(outlet_id="outlet-full")
    cluster_id = uuid4()

    snip_art = _make_article_stub(
        title="Metro rail service resumes in Dhaka",
        body="Metro rail service resumed at Farmgate after brief fault.",
        published_time=now - timedelta(minutes=20),
        outlet_id=outlet_snip.id,
    )
    snip_art.body_quality = "snippet"
    snip_art.title_clean_norm = snip_art.title_norm
    snip_art.cluster_id = cluster_id
    snip_art.pipeline_status = "completed"
    snip_art.dense_embedding = [0.1] * 1024
    snip_art.title_embedding = [0.1] * 1024

    full_art = _make_article_stub(
        title="Metro rail service resumes in Dhaka",
        body=(
            "Metro rail service resumed at Farmgate after brief fault as engineers "
            "repaired overhead power lines and restored normal schedules across Dhaka."
        ),
        published_time=now,
        outlet_id=outlet_full.id,
    )
    full_art.body_quality = "full"
    full_art.title_clean_norm = full_art.title_norm

    cluster = NewsCluster(
        id=cluster_id,
        location_precision="National",
        category="transport",
        content_type="news",
        is_travel_alert=False,
        event_time=snip_art.published_time,
        event_time_confidence="fallback",
        published_time=snip_art.published_time,
        last_article_time=snip_art.published_time,
        headline_en=snip_art.title,
        headline_bn=snip_art.title,
        summary_en=snip_art.body,
        summary_bn=snip_art.body,
        corroboration_index=Decimal("30.0"),
        coverage_breakdown={"unique_original_count": 1},
        fact_attributions=[],
        centroid_embedding=[0.1] * 1024,
        title_centroid_embedding=[0.1] * 1024,
        cluster_languages=["en"],
        mentioned_district_ids=[],
        is_seeded_mock=False,
        current_revision_no=1,
    )

    async def _fake_get(model: Any, key: Any) -> Any:
        if model is NewsArticle and key == snip_art.id:
            return snip_art
        if model is NewsCluster and key == cluster_id:
            return cluster
        if model is Outlet and key == outlet_full.id:
            return outlet_full
        return None

    session = MagicMock()
    session.get = AsyncMock(side_effect=_fake_get)
    session.flush = AsyncMock()
    session.execute = AsyncMock()

    gazetteer = MagicMock()
    gazetteer.geocode = MagicMock(
        return_value=GeocodeResult(
            location_precision="Exact",
            district_id="BD3026",
            upazila_id="BD302620",
            landmark_id=None,
            resolved_landmark="Farmgate",
            coordinates=(23.7561, 90.3872),
            extracted_district_ids=["BD3026"],
        )
    )
    embedder = MagicMock()
    embedder.encode = MagicMock(return_value=[[0.3] * 1024, [0.4] * 1024])

    monkeypatch.setattr(
        worker,
        "check_wire_duplicate",
        AsyncMock(
            return_value=WireDedupMatch(
                original_article_id=snip_art.id,
                cluster_id=cluster_id,
                promote_incoming_over_snippet=True,
            )
        ),
    )
    monkeypatch.setattr(
        worker,
        "find_matching_cluster_detailed",
        AsyncMock(
            return_value=SimpleNamespace(
                cluster=cluster,
                decision="same_event",
                verified_parent_id=None,
            )
        ),
    )
    monkeypatch.setattr(
        worker,
        "list_cluster_articles",
        AsyncMock(return_value=[(full_art, outlet_full)]),
    )
    monkeypatch.setattr(
        worker, "apply_cluster_summary_and_emit", AsyncMock(return_value=True)
    )

    cls_news = ClassificationResult(
        category="transport",
        subcategory=None,
        content_type="news",
        is_travel_alert=False,
        confidence=0.9,
        source="rule",
    )
    await worker._process_single_article(
        session,
        full_art,
        gazetteer,
        embedder,
        precomputed_cls=cls_news,
        skip_dup_check=False,
        outlet=outlet_full,
        allow_llm_summary=False,
    )

    assert full_art.is_wire_duplicate is False
    assert full_art.duplicate_of_article_id is None
    assert full_art.cluster_id == cluster_id
    assert full_art.pipeline_status == "completed"
    assert snip_art.is_wire_duplicate is True
    assert snip_art.duplicate_of_article_id == full_art.id
    assert cluster.location_precision == "Exact"
    assert cluster.district_id == "BD3026"


@pytest.mark.asyncio
async def test_pre_dedup_filters_completed_stmt_and_indexes_only_news_and_edits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """pre_dedup filters completed_stmt by news+minhash, indexes news/edits, skips opinion."""
    from app import worker
    from app.pipeline.classifier import ClassificationResult

    now = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
    outlet_a = _make_outlet(outlet_id="outlet-a")
    outlet_b = _make_outlet(outlet_id="outlet-b")

    art_edit = _make_article_stub(
        title="Port operations resume in Chattogram",
        body="Chattogram port resumed container handling after morning fog cleared.",
        published_time=now - timedelta(minutes=20),
        outlet_id=outlet_a.id,
    )
    art_edit.cluster_id = uuid4()
    art_edit.update_count = 1
    art_edit.title_clean_norm = art_edit.title_norm

    art_opinion = _make_article_stub(
        title="Opinion: Why ports need better logistics",
        body="Analysts argue port automation needs long term investment across Bangladesh.",
        published_time=now - timedelta(minutes=10),
        outlet_id=outlet_b.id,
    )
    art_opinion.title_clean_norm = art_opinion.title_norm

    art_news = _make_article_stub(
        title="Port operations resume in Chattogram",
        body="Chattogram port resumed container handling after morning fog cleared.",
        published_time=now,
        outlet_id=outlet_b.id,
    )
    art_news.title_clean_norm = art_news.title_norm

    executed_sql: list[str] = []
    added_to_lsh: list[UUID] = []
    processed_dup_args: list[tuple[UUID, UUID | None]] = []

    orig_add = WireDedupIndex.add_article

    def _spy_add(self: WireDedupIndex, article_id: UUID, *args: Any, **kwargs: Any) -> None:
        added_to_lsh.append(article_id)
        orig_add(self, article_id, *args, **kwargs)

    monkeypatch.setattr(WireDedupIndex, "add_article", _spy_add)

    class _FakeNested:
        async def __aenter__(self) -> _FakeNested:
            return self

        async def __aexit__(self, *_args: Any) -> bool:
            return False

    articles_by_id = {
        art_edit.id: art_edit,
        art_opinion.id: art_opinion,
        art_news.id: art_news,
    }

    class _FakeSession:
        is_active = True

        async def __aenter__(self) -> _FakeSession:
            return self

        async def __aexit__(self, *_args: Any) -> bool:
            return False

        async def execute(self, stmt: Any) -> Any:
            sql_str = str(stmt.compile(dialect=postgresql.dialect()))
            executed_sql.append(sql_str)
            if "JOIN outlets" in sql_str:
                return SimpleNamespace(
                    all=lambda: [
                        (art_edit, outlet_a),
                        (art_opinion, outlet_b),
                        (art_news, outlet_b),
                    ]
                )
            return SimpleNamespace(
                all=lambda: [],
                scalars=lambda: SimpleNamespace(all=lambda: []),
                rowcount=0,
            )

        async def get(self, model: Any, key: Any) -> Any:
            if model is NewsArticle:
                return articles_by_id.get(key)
            return None

        def begin_nested(self) -> _FakeNested:
            return _FakeNested()

        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

    async def _fake_process(
        _sess: Any,
        article: NewsArticle,
        *_args: Any,
        precomputed_dup_of_id: UUID | None = None,
        **_kwargs: Any,
    ) -> None:
        processed_dup_args.append((article.id, precomputed_dup_of_id))
        article.pipeline_status = "completed"

    def _fake_classify(title: str, *_args: Any, **_kwargs: Any) -> ClassificationResult:
        ct = "opinion" if title.startswith("Opinion:") else "news"
        return ClassificationResult(
            category="economy",
            subcategory=None,
            content_type=ct,
            is_travel_alert=False,
            confidence=0.95,
            source="rule",
        )

    monkeypatch.setattr(worker, "AsyncSessionLocal", lambda: _FakeSession())
    monkeypatch.setattr(worker, "poll_due_outlets", AsyncMock(return_value=[]))
    monkeypatch.setattr(
        worker.GeoGazetteer, "from_db", classmethod(AsyncMock(return_value=SimpleNamespace()))
    )
    monkeypatch.setattr(worker, "reset_pair_verifier_tick_counters", lambda: None)
    monkeypatch.setattr(worker, "hydrate_model_quota_state", AsyncMock())
    monkeypatch.setattr(worker, "classify_article", _fake_classify)
    monkeypatch.setattr(worker, "_process_single_article", _fake_process)
    monkeypatch.setattr(worker, "consolidate_recent_clusters", AsyncMock(return_value=0))
    monkeypatch.setattr(worker, "prune_stale_storage", AsyncMock(return_value={}))
    monkeypatch.setattr(worker, "get_today_llm_spend_usd", AsyncMock(return_value=0.0))
    monkeypatch.setattr(
        worker.ClusterVectorIndex,
        "sync_recent",
        classmethod(AsyncMock(return_value=worker.ClusterVectorIndex())),
    )

    embedder = SimpleNamespace(encode=lambda texts: [[0.1] * 1024 for _ in texts])
    await worker.run_pipeline_once(
        embedder=embedder,  # type: ignore[arg-type]
        ner=SimpleNamespace(),  # type: ignore[arg-type]
        verifier=SimpleNamespace(),  # type: ignore[arg-type]
    )

    completed_queries = [s for s in executed_sql if "pipeline_status =" in s]
    assert completed_queries, "completed_stmt query not found"
    assert "content_type =" in completed_queries[0]
    assert "minhash_sig !=" in completed_queries[0]

    # In-place edited news article added to LSH; opinion article NOT added to LSH
    assert art_edit.id in added_to_lsh
    assert art_opinion.id not in added_to_lsh
    # art_news matches art_edit via LSH!
    assert (art_news.id, art_edit.id) in processed_dup_args


# ---------------------------------------------------------------------------
# 8. Plan 03 Task 1: feed_frontier, seen_urls tombstones, safe ETag & sitemaps
# ---------------------------------------------------------------------------


def test_inplace_edit_with_empty_minhash_sig_does_not_crash_poll() -> None:
    """Stored empty minhash_sig=b'' falls back to headline/number check without ValueError."""
    from app.pipeline.ingest import _EditableExistingCandidate, _is_material_inplace_edit

    now = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    cand = _FeedCandidate(
        url="https://example.com/edit-empty-sig",
        title="Dhaka metro rail resumes after power cut",
        published_time=now,
        rss_snippet="",
    )
    editable = _EditableExistingCandidate(
        article_id=uuid4(),
        outlet_id="test-outlet",
        candidate=cand,
        stored_title="Dhaka metro rail delayed by power cut",
        stored_title_clean_norm="dhaka metro rail delayed by power cut",
        stored_minhash_sig=b"",
        stored_body_quality="full",
        stored_published_time=now - timedelta(hours=1),
        stored_content_updated_at=None,
        stored_update_count=0,
        cluster_id=None,
        reason="headline_changed",
    )
    changed_refetch = ingest._FetchedArticle(
        outlet_id="test-outlet",
        url=cand.url,
        title="Dhaka metro rail resumes after power cut",
        title_norm="dhaka metro rail resumes after power cut",
        title_clean_norm="dhaka metro rail resumes after power cut",
        body="Full body text about metro rail resuming operations.",
        body_norm="full body text about metro rail resuming operations.",
        raw_html_zstd=None,
        language="en",
        published_time=now,
        minhash_sig=compute_minhash_bytes(
            "dhaka metro rail resumes after power cut",
            "full body text about metro rail resuming operations.",
        ),
    )
    same_refetch = ingest._FetchedArticle(
        outlet_id="test-outlet",
        url=cand.url,
        title="Dhaka metro rail delayed by power cut",
        title_norm="dhaka metro rail delayed by power cut",
        title_clean_norm="dhaka metro rail delayed by power cut",
        body="Full body text about metro rail delay.",
        body_norm="full body text about metro rail delay.",
        raw_html_zstd=None,
        language="en",
        published_time=now,
        minhash_sig=compute_minhash_bytes(
            "dhaka metro rail delayed by power cut",
            "full body text about metro rail delay.",
        ),
    )
    assert _is_material_inplace_edit(editable, changed_refetch) is True
    assert _is_material_inplace_edit(editable, same_refetch) is False


@pytest.mark.asyncio
async def test_domain_rate_limiter_releases_semaphore_before_sleep(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_DomainRateLimiter must NOT hold the per-domain semaphore while sleeping."""
    sem_value_during_sleep: list[int] = []
    fake_now = 10.0
    limiter = _DomainRateLimiter(max_concurrency=1, max_global_concurrency=4)

    async def _fake_sleep(delay: float) -> None:
        nonlocal fake_now
        sem = limiter._get_semaphore("slow.example.com")
        sem_value_during_sleep.append(sem._value)
        fake_now += delay

    monkeypatch.setattr(ingest.asyncio, "sleep", _fake_sleep)
    monkeypatch.setattr(ingest.time, "monotonic", lambda: fake_now)

    url = "https://slow.example.com/feed.xml"
    p1 = await limiter.acquire(url, rate_limit_rpm=30)
    p1.release()
    # Second request must sleep 2.0s; semaphore must stay free (value=1) during sleep.
    p2 = await limiter.acquire(url, rate_limit_rpm=30)
    p2.release()

    assert sem_value_during_sleep == [1]


@pytest.mark.asyncio
async def test_sitemap_priority_multipage_undated_and_15m_clamp() -> None:
    """Sitemap ranks lastmod above kind_score, reads past 1st sub-sitemap,
    reverses undated oldest-first urlsets, and clamps future timestamps to +15m."""
    now = datetime.now(UTC)
    fresh_lastmod = now - timedelta(minutes=30)
    old_lastmod = now - timedelta(days=5)

    # Fresher generic sitemap must outrank older news-sitemap.
    assert ingest._sitemap_priority(
        "https://example.com/sitemap-2026-12.xml", fresh_lastmod, 1
    ) > ingest._sitemap_priority(
        "https://example.com/news-sitemap.xml", old_lastmod, 0
    )

    # Multi-page sitemapindex + undated oldest-first sub-sitemaps
    index_xml = f"""<?xml version="1.0" encoding="UTF-8"?>
    <sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <sitemap>
        <loc>https://example.com/sub-1.xml</loc>
        <lastmod>{fresh_lastmod.isoformat()}</lastmod>
      </sitemap>
      <sitemap>
        <loc>https://example.com/sub-2.xml</loc>
        <lastmod>{(fresh_lastmod - timedelta(hours=1)).isoformat()}</lastmod>
      </sitemap>
    </sitemapindex>
    """.encode()
    sub1_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
    <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <url><loc>https://example.com/story-old-in-sub1</loc></url>
      <url><loc>https://example.com/story-new-in-sub1</loc></url>
    </urlset>
    """
    sub2_xml = f"""<?xml version="1.0" encoding="UTF-8"?>
    <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <url>
        <loc>https://example.com/story-future-2h</loc>
        <lastmod>{(now + timedelta(hours=2)).isoformat()}</lastmod>
      </url>
      <url>
        <loc>https://example.com/story-in-sub2</loc>
        <lastmod>{(now + timedelta(minutes=5)).isoformat()}</lastmod>
      </url>
    </urlset>
    """.encode()

    def _handler(req: httpx.Request) -> httpx.Response:
        url = str(req.url)
        if url.endswith("sitemap.xml"):
            return httpx.Response(200, content=index_xml, request=req)
        if url.endswith("sub-1.xml"):
            return httpx.Response(200, content=sub1_xml, request=req)
        if url.endswith("sub-2.xml"):
            return httpx.Response(200, content=sub2_xml, request=req)
        return httpx.Response(404, request=req)

    outlet = _make_outlet(
        outlet_id="sitemap-test",
        feed_type="sitemap",
        feed_url="https://example.com/sitemap.xml",
    )
    limiter = _DomainRateLimiter(max_concurrency=4)
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        ok, _etag, _lm, cands = await _collect_outlet_candidates(
            client, limiter, outlet, max_candidates=4
        )

    assert ok is True
    urls = [c.url for c in cands]
    assert "https://example.com/story-new-in-sub1" in urls
    assert "https://example.com/story-old-in-sub1" in urls
    assert "https://example.com/story-in-sub2" in urls
    assert "https://example.com/story-future-2h" in urls

    by_url = {c.url: c for c in cands}
    # +2h future timestamp must be clamped (has_feed_date=False, <= now + 15m)
    assert by_url["https://example.com/story-future-2h"].has_feed_date is False
    assert by_url["https://example.com/story-future-2h"].lastmod is None
    assert by_url["https://example.com/story-future-2h"].published_time <= now + timedelta(
        minutes=15
    )
    # +5m timestamp is within tolerance and preserved
    assert by_url["https://example.com/story-in-sub2"].has_feed_date is True

    # Undated single urlset must reverse oldest-first order
    undated_outlet = _make_outlet(
        outlet_id="sitemap-undated",
        feed_type="sitemap",
        feed_url="https://example.com/sub-1.xml",
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        ok2, _, _, cands2 = await _collect_outlet_candidates(
            client, limiter, undated_outlet, max_candidates=2
        )
    assert ok2 is True
    assert [c.url for c in cands2] == [
        "https://example.com/story-new-in-sub1",
        "https://example.com/story-old-in-sub1",
    ]


@pytest.mark.asyncio
async def test_feed_frontier_drains_burst_overflow_and_retries_failed_fetch_across_304(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Tick 1 enqueues all 15 unseen items, commits ETag, fetches 10 (1 timeout -> retry);
    Tick 2 returns 304 Not Modified and drains 11..15 + due retry from feed_frontier."""
    from sqlalchemy import delete, select

    from app.db.models import FeedFrontier, SeenUrl
    from app.db.repositories import hash_url
    from app.db.session import AsyncSessionLocal

    outlet_id = f"frontier-test-{uuid4().hex[:8]}"
    base_url = f"https://{outlet_id}.example.com"
    now = datetime.now(UTC)
    test_urls = [f"{base_url}/bangladesh/story-{i:02d}" for i in range(1, 16)]
    timeout_url = test_urls[2]

    tick_state = {"tick": 1, "seen_if_none_match": None, "fetched_urls": []}

    async def _fake_collect(
        _client: Any,
        _limiter: Any,
        outlet: Outlet,
        _max_candidates: int,
        **_kwargs: Any,
    ) -> tuple[bool, str | None, str | None, list[_FeedCandidate]]:
        if outlet.id != outlet_id:
            return (True, outlet.last_etag, outlet.last_modified, [])
        if tick_state["tick"] == 1:
            cands = [
                _FeedCandidate(
                    url=url,
                    title=f"Dhaka highway traffic update number {idx}",
                    published_time=now - timedelta(minutes=idx),
                    rss_snippet=f"Detailed Dhaka traffic report number {idx} today.",
                    has_feed_date=True,
                    rss_categories=["National"],
                )
                for idx, url in enumerate(test_urls, start=1)
            ]
            return (True, '"burst-etag-v1"', "Sun, 20 Dec 2026 10:00:00 GMT", cands)
        tick_state["seen_if_none_match"] = outlet.last_etag
        # Simulate 304 Not Modified: empty candidates
        return (True, outlet.last_etag, outlet.last_modified, [])

    async def _fake_fetch_article(
        _client: Any,
        _limiter: Any,
        out: Outlet,
        cand: _FeedCandidate,
        **_kwargs: Any,
    ) -> ingest._FetchedArticle | None:
        tick_state["fetched_urls"].append((tick_state["tick"], cand.url))
        if tick_state["tick"] == 1 and cand.url == timeout_url:
            return None  # Simulate HTML fetch timeout
        body = (
            f"Full news body about Dhaka highway traffic update for {cand.url}. " * 4
        )
        return ingest._FetchedArticle(
            outlet_id=out.id,
            url=cand.url,
            title=cand.title,
            title_norm=cand.title.lower(),
            title_clean_norm=cand.title.lower(),
            body=body,
            body_norm=body.lower(),
            raw_html_zstd=None,
            language="en",
            published_time=cand.published_time,
            minhash_sig=compute_minhash_bytes(cand.title.lower(), body.lower()),
            body_quality="full",
            rss_categories=list(cand.rss_categories),
        )

    monkeypatch.setattr(ingest, "_collect_outlet_candidates", _fake_collect)
    monkeypatch.setattr(ingest, "_fetch_and_build_article", _fake_fetch_article)

    try:
        async with AsyncSessionLocal() as session:
            session.add(
                Outlet(
                    id=outlet_id,
                    name_en="Frontier Test",
                    name_bn="ফ্রন্টিয়ার টেস্ট",
                    domain=f"{outlet_id}.example.com",
                    feed_url=f"{base_url}/rss.xml",
                    feed_type="rss",
                    language="en",
                    scope="national",
                    poll_interval_minutes=15,
                    rate_limit_rpm=600,
                    consecutive_failures=0,
                    is_active=True,
                )
            )
            await session.commit()

        # Tick 1: 15 unseen items, max_articles_per_outlet=10
        async with AsyncSessionLocal() as session:
            inserted_1 = await poll_due_outlets(
                session, force_all=True, max_articles_per_outlet=10
            )
            await session.commit()

        assert len(inserted_1) == 9
        async with AsyncSessionLocal() as session:
            refreshed = await session.get(Outlet, outlet_id)
            assert refreshed is not None
            assert refreshed.last_etag == '"burst-etag-v1"'

            frontier_rows = list(
                (
                    await session.execute(
                        select(FeedFrontier).where(FeedFrontier.outlet_id == outlet_id)
                    )
                )
                .scalars()
                .all()
            )
            assert len(frontier_rows) == 15
            by_status: dict[str, int] = {}
            for row in frontier_rows:
                by_status[row.status] = by_status.get(row.status, 0) + 1
            assert by_status["fetched"] == 9
            assert by_status["queued"] == 6  # 5 overflow + 1 retry

            timeout_row = await session.get(FeedFrontier, hash_url(timeout_url))
            assert timeout_row is not None
            assert timeout_row.status == "queued"
            assert timeout_row.attempts == 1
            assert timeout_row.next_retry_at > now + timedelta(minutes=5)
            # Fast-forward retry deadline as if 15m elapsed before Tick 2
            timeout_row.next_retry_at = now - timedelta(seconds=1)
            await session.commit()

        # Tick 2: 304 Not Modified drains 11..15 + due retry
        tick_state["tick"] = 2
        async with AsyncSessionLocal() as session:
            inserted_2 = await poll_due_outlets(
                session, force_all=True, max_articles_per_outlet=10
            )
            await session.commit()

        assert tick_state["seen_if_none_match"] == '"burst-etag-v1"'
        assert len(inserted_2) == 6

        async with AsyncSessionLocal() as session:
            queued_left = list(
                (
                    await session.execute(
                        select(FeedFrontier).where(
                            FeedFrontier.outlet_id == outlet_id,
                            FeedFrontier.status == "queued",
                        )
                    )
                )
                .scalars()
                .all()
            )
            assert queued_left == []
            seen_cnt = len(
                list(
                    (
                        await session.execute(
                            select(SeenUrl).where(SeenUrl.outlet_id == outlet_id)
                        )
                    )
                    .scalars()
                    .all()
                )
            )
            assert seen_cnt == 15
    finally:
        from app.db.session import engine

        async with AsyncSessionLocal() as session:
            await session.execute(
                delete(NewsArticle).where(NewsArticle.outlet_id == outlet_id)
            )
            await session.execute(delete(Outlet).where(Outlet.id == outlet_id))
            await session.commit()
        await engine.dispose()


@pytest.mark.asyncio
async def test_seen_urls_suppresses_filtered_refetch_after_article_pruned() -> None:
    """Filtered URL tombstone in seen_urls suppresses re-fetch even after article deletion."""
    from sqlalchemy import delete

    from app.db.repositories import upsert_seen_urls
    from app.db.session import AsyncSessionLocal, engine

    outlet_id = f"seen-test-{uuid4().hex[:8]}"
    filtered_url = f"https://{outlet_id}.example.com/lifestyle/horoscope"

    try:
        async with AsyncSessionLocal() as session:
            session.add(
                Outlet(
                    id=outlet_id,
                    name_en="Seen Test",
                    name_bn="সিন টেস্ট",
                    domain=f"{outlet_id}.example.com",
                    feed_url=f"https://{outlet_id}.example.com/rss.xml",
                    feed_type="rss",
                    language="en",
                    scope="national",
                    poll_interval_minutes=15,
                    rate_limit_rpm=600,
                    consecutive_failures=0,
                    is_active=True,
                )
            )
            await session.flush()
            await upsert_seen_urls(session, [(filtered_url, outlet_id, "filtered")])
            await session.commit()

        async with AsyncSessionLocal() as session:
            found = await _fetch_existing_urls(
                session,
                [filtered_url, f"https://{outlet_id}.example.com/news/fresh"],
            )
            assert found == {filtered_url}
    finally:
        async with AsyncSessionLocal() as session:
            await session.execute(delete(Outlet).where(Outlet.id == outlet_id))
            await session.commit()
        await engine.dispose()


@pytest.mark.asyncio
async def test_poll_phase1_failure_uses_short_10m_backoff_not_full_cycle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Phase 1 feed failure keeps old ETag and schedules ~10m retry instead of full 60m cycle."""
    from sqlalchemy import delete

    from app.db.session import AsyncSessionLocal, engine

    outlet_id = f"fail-backoff-{uuid4().hex[:8]}"

    async def _fail_collect(
        _client: Any,
        _limiter: Any,
        outlet: Outlet,
        _max_candidates: int,
        **_kwargs: Any,
    ) -> tuple[bool, str | None, str | None, list[_FeedCandidate]]:
        return (False, outlet.last_etag, outlet.last_modified, [])

    monkeypatch.setattr(ingest, "_collect_outlet_candidates", _fail_collect)
    before = datetime.now(UTC)
    try:
        async with AsyncSessionLocal() as session:
            session.add(
                Outlet(
                    id=outlet_id,
                    name_en="Fail Backoff",
                    name_bn="ফেইল ব্যাকঅফ",
                    domain=f"{outlet_id}.example.com",
                    feed_url=f"https://{outlet_id}.example.com/rss.xml",
                    feed_type="rss",
                    language="en",
                    scope="national",
                    poll_interval_minutes=60,
                    rate_limit_rpm=600,
                    last_etag='"keep-old-etag"',
                    consecutive_failures=0,
                    is_active=True,
                )
            )
            await session.commit()

        async with AsyncSessionLocal() as session:
            await poll_due_outlets(session, force_all=True, max_articles_per_outlet=5)
            await session.commit()

        async with AsyncSessionLocal() as session:
            out = await session.get(Outlet, outlet_id)
            assert out is not None
            assert out.last_etag == '"keep-old-etag"'
            assert out.consecutive_failures == 1
            assert out.last_polled_at is not None
            next_due = out.last_polled_at + timedelta(minutes=out.poll_interval_minutes)
            delta_s = (next_due - before).total_seconds()
            assert 540 <= delta_s <= 660
    finally:
        async with AsyncSessionLocal() as session:
            await session.execute(delete(Outlet).where(Outlet.id == outlet_id))
            await session.commit()
        await engine.dispose()


@pytest.mark.asyncio
async def test_poll_out_of_scope_inplace_edit_marks_filtered_never_ingested(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Out-of-scope in-place edit sets pipeline_status='filtered', never 'ingested'."""
    from sqlalchemy import delete

    from app.db.models import SeenUrl
    from app.db.repositories import hash_url
    from app.db.session import AsyncSessionLocal, engine

    outlet_id = f"edit-oos-{uuid4().hex[:8]}"
    art_url = f"https://{outlet_id}.example.com/news/story-1"
    now = datetime.now(UTC)
    orig_body = "Original Dhaka transport story with enough body text for minhash. " * 4

    async def _fake_collect(
        _client: Any,
        _limiter: Any,
        outlet: Outlet,
        _max_candidates: int,
        **_kwargs: Any,
    ) -> tuple[bool, str | None, str | None, list[_FeedCandidate]]:
        if outlet.id != outlet_id:
            return (True, outlet.last_etag, outlet.last_modified, [])
        return (
            True,
            '"etag-oos"',
            None,
            [
                _FeedCandidate(
                    url=art_url,
                    title="Updated cricket horoscope lifestyle piece",
                    published_time=now,
                    rss_snippet="",
                    has_feed_date=True,
                )
            ],
        )

    async def _fake_fetch(
        _client: Any,
        _limiter: Any,
        out: Outlet,
        cand: _FeedCandidate,
        **_kwargs: Any,
    ) -> ingest._FetchedArticle:
        return ingest._FetchedArticle(
            outlet_id=out.id,
            url=cand.url,
            title=cand.title,
            title_norm=cand.title.lower(),
            title_clean_norm=cand.title.lower(),
            body="",
            body_norm="",
            raw_html_zstd=None,
            language="en",
            published_time=now,
            minhash_sig=b"",
            is_filtered=True,
            filter_reason="out_of_scope",
        )

    monkeypatch.setattr(ingest, "_collect_outlet_candidates", _fake_collect)
    monkeypatch.setattr(ingest, "_fetch_and_build_article", _fake_fetch)

    art_id = uuid4()
    try:
        async with AsyncSessionLocal() as session:
            session.add(
                Outlet(
                    id=outlet_id,
                    name_en="OOS Edit Test",
                    name_bn="ওওএস এডিট টেস্ট",
                    domain=f"{outlet_id}.example.com",
                    feed_url=f"https://{outlet_id}.example.com/rss.xml",
                    feed_type="rss",
                    language="en",
                    scope="national",
                    poll_interval_minutes=15,
                    rate_limit_rpm=600,
                    consecutive_failures=0,
                    is_active=True,
                )
            )
            await session.flush()
            session.add(
                NewsArticle(
                    id=art_id,
                    outlet_id=outlet_id,
                    url=art_url,
                    title="Original Dhaka transport story",
                    title_norm="original dhaka transport story",
                    title_clean_norm="original dhaka transport story",
                    body=orig_body,
                    body_norm=orig_body.lower(),
                    language="en",
                    published_time=now - timedelta(hours=1),
                    minhash_sig=compute_minhash_bytes(
                        "original dhaka transport story", orig_body.lower()
                    ),
                    pipeline_status="completed",
                )
            )
            await session.commit()

        async with AsyncSessionLocal() as session:
            inserted_ids = await poll_due_outlets(
                session, force_all=True, max_articles_per_outlet=5
            )
            await session.commit()

        assert art_id not in inserted_ids
        async with AsyncSessionLocal() as session:
            art = await session.get(NewsArticle, art_id)
            assert art is not None
            assert art.pipeline_status == "filtered"
            assert art.body == ""
            assert art.minhash_sig == b""
            seen = await session.get(SeenUrl, hash_url(art_url))
            assert seen is not None
            assert seen.status == "filtered"
    finally:
        async with AsyncSessionLocal() as session:
            await session.execute(
                delete(NewsArticle).where(NewsArticle.outlet_id == outlet_id)
            )
            await session.execute(delete(Outlet).where(Outlet.id == outlet_id))
            await session.commit()
        await engine.dispose()


@pytest.mark.asyncio
async def test_mark_article_filtered_recomputes_cluster_and_promotes_wire_dup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When filtered article leaves wire duplicates behind, promote one and recompute cluster."""
    from app import worker
    from app.pipeline.classifier import ClassificationResult

    now = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    outlet_a = _make_outlet(outlet_id="outlet-a")
    outlet_b = _make_outlet(outlet_id="outlet-b")
    cluster_id = uuid4()

    filtered_art = _make_article_stub(
        title="Original lead story",
        body="Lead body text in Dhaka.",
        published_time=now - timedelta(minutes=20),
        outlet_id=outlet_a.id,
    )
    filtered_art.cluster_id = cluster_id
    filtered_art.is_wire_duplicate = False
    filtered_art.dense_embedding = [0.1] * 1024
    filtered_art.title_embedding = [0.1] * 1024

    wire_dup = _make_article_stub(
        title="Surviving wire copy",
        body="Surviving wire copy body text in Dhaka.",
        published_time=now,
        outlet_id=outlet_b.id,
    )
    wire_dup.cluster_id = cluster_id
    wire_dup.is_wire_duplicate = True
    wire_dup.duplicate_of_article_id = filtered_art.id
    wire_dup.dense_embedding = [0.2] * 1024
    wire_dup.title_embedding = [0.2] * 1024

    cluster = NewsCluster(
        id=cluster_id,
        location_precision="National",
        category="transport",
        content_type="news",
        is_travel_alert=False,
        event_time=filtered_art.published_time,
        event_time_confidence="fallback",
        published_time=filtered_art.published_time,
        last_article_time=wire_dup.published_time,
        headline_en="Original lead story",
        headline_bn="মূল সংবাদ",
        summary_en="Lead body text",
        summary_bn="মূল সারসংক্ষেপ",
        corroboration_index=Decimal("50.0"),
        coverage_breakdown={"unique_original_count": 2},
        fact_attributions=[],
        centroid_embedding=[0.1] * 1024,
        title_centroid_embedding=[0.1] * 1024,
        cluster_languages=["en"],
        mentioned_district_ids=[],
        is_seeded_mock=False,
        current_revision_no=1,
    )

    session = MagicMock()
    session.flush = AsyncMock()
    session.execute = AsyncMock(
        return_value=MagicMock(scalar_one=MagicMock(return_value=1))
    )
    session.get = AsyncMock(return_value=cluster)

    recompute_spy = AsyncMock(return_value=0.9)
    summary_spy = AsyncMock(return_value=True)
    seen_spy = AsyncMock()

    monkeypatch.setattr(
        worker,
        "list_cluster_articles",
        AsyncMock(return_value=[(wire_dup, outlet_b)]),
    )
    monkeypatch.setattr(worker, "_recompute_cluster_consensus", recompute_spy)
    monkeypatch.setattr(worker, "apply_cluster_summary_and_emit", summary_spy)
    monkeypatch.setattr(worker, "upsert_seen_urls", seen_spy)

    cls_oos = ClassificationResult(
        category="lifestyle",
        subcategory=None,
        content_type="feature",
        is_travel_alert=False,
        confidence=0.95,
        source="rule",
    )
    await worker._mark_article_filtered(session, filtered_art, cls_oos)

    assert filtered_art.pipeline_status == "filtered"
    assert filtered_art.cluster_id is None
    assert wire_dup.is_wire_duplicate is False
    assert wire_dup.duplicate_of_article_id is None
    recompute_spy.assert_awaited_once()
    summary_spy.assert_awaited_once()
    seen_spy.assert_awaited_once()


@pytest.mark.asyncio
async def test_out_of_scope_clustered_edit_handoff_deletes_empty_cluster(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Out-of-scope edit on clustered article preserves cluster_id for worker cleanup."""
    from sqlalchemy import delete, select

    from app import worker
    from app.db.models import RealtimeOutbox, SeenUrl
    from app.db.repositories import hash_url
    from app.db.session import AsyncSessionLocal, engine

    outlet_id = f"oos-cluster-{uuid4().hex[:8]}"
    art_url = f"https://{outlet_id}.example.com/news/sole-story"
    now = datetime.now(UTC)
    orig_body = "Original Dhaka metro story body for sole cluster member test. " * 4

    async def _fake_collect(
        _client: Any,
        _limiter: Any,
        outlet: Outlet,
        _max_candidates: int,
        **_kwargs: Any,
    ) -> tuple[bool, str | None, str | None, list[_FeedCandidate]]:
        if outlet.id != outlet_id:
            return (True, outlet.last_etag, outlet.last_modified, [])
        return (
            True,
            '"etag-oos-cluster"',
            None,
            [
                _FeedCandidate(
                    url=art_url,
                    title="Updated lifestyle horoscope piece",
                    published_time=now,
                    rss_snippet="",
                    has_feed_date=True,
                )
            ],
        )

    async def _fake_fetch(
        _client: Any,
        _limiter: Any,
        out: Outlet,
        cand: _FeedCandidate,
        **_kwargs: Any,
    ) -> ingest._FetchedArticle:
        return ingest._FetchedArticle(
            outlet_id=out.id,
            url=cand.url,
            title=cand.title,
            title_norm=cand.title.lower(),
            title_clean_norm=cand.title.lower(),
            body="",
            body_norm="",
            raw_html_zstd=None,
            language="en",
            published_time=now,
            minhash_sig=b"",
            is_filtered=True,
            filter_reason="out_of_scope",
        )

    monkeypatch.setattr(ingest, "_collect_outlet_candidates", _fake_collect)
    monkeypatch.setattr(ingest, "_fetch_and_build_article", _fake_fetch)

    cluster_id = uuid4()
    art_id = uuid4()
    outbox_ids_before: set[int] = set()
    try:
        async with AsyncSessionLocal() as session:
            session.add(
                Outlet(
                    id=outlet_id,
                    name_en="OOS Cluster Test",
                    name_bn="ওওএস ক্লাস্টার টেস্ট",
                    domain=f"{outlet_id}.example.com",
                    feed_url=f"https://{outlet_id}.example.com/rss.xml",
                    feed_type="rss",
                    language="en",
                    scope="national",
                    poll_interval_minutes=15,
                    rate_limit_rpm=600,
                    consecutive_failures=0,
                    is_active=True,
                )
            )
            session.add(
                NewsCluster(
                    id=cluster_id,
                    district_id="BD3026",
                    location_precision="District-wide",
                    geom="SRID=4326;POINT(90.4125 23.8103)",
                    category="transport",
                    content_type="news",
                    is_travel_alert=False,
                    event_time=now - timedelta(hours=1),
                    event_time_confidence="fallback",
                    published_time=now - timedelta(hours=1),
                    last_article_time=now - timedelta(hours=1),
                    headline_en="Original Dhaka metro story",
                    headline_bn="ঢাকা মেট্রো সংবাদ",
                    summary_en="Original summary",
                    summary_bn="মূল সারসংক্ষেপ",
                    corroboration_index=Decimal("30.0"),
                    coverage_breakdown={"unique_original_count": 1},
                    fact_attributions=[],
                    cluster_languages=["en"],
                    mentioned_district_ids=["BD3026"],
                    is_seeded_mock=False,
                    current_revision_no=1,
                )
            )
            await session.flush()
            session.add(
                NewsArticle(
                    id=art_id,
                    outlet_id=outlet_id,
                    url=art_url,
                    title="Original Dhaka metro story",
                    title_norm="original dhaka metro story",
                    title_clean_norm="original dhaka metro story",
                    body=orig_body,
                    body_norm=orig_body.lower(),
                    language="en",
                    published_time=now - timedelta(hours=1),
                    minhash_sig=compute_minhash_bytes(
                        "original dhaka metro story", orig_body.lower()
                    ),
                    dense_embedding=[0.1] * 1024,
                    title_embedding=[0.1] * 1024,
                    cluster_id=cluster_id,
                    pipeline_status="completed",
                )
            )
            outbox_ids_before = set(
                (await session.execute(select(RealtimeOutbox.seq))).scalars().all()
            )
            await session.commit()

        oos_ids: list[UUID] = []
        async with AsyncSessionLocal() as session:
            inserted_ids = await poll_due_outlets(
                session,
                force_all=True,
                max_articles_per_outlet=5,
                out_of_scope_edit_ids=oos_ids,
            )
            await session.commit()

        assert art_id not in inserted_ids
        assert oos_ids == [art_id]

        # Before worker handoff, cluster_id stays intact so _mark_article_filtered sees it.
        async with AsyncSessionLocal() as session:
            art = await session.get(NewsArticle, art_id)
            assert art is not None
            assert art.pipeline_status == "filtered"
            assert art.cluster_id == cluster_id
            seen = await session.get(SeenUrl, hash_url(art_url))
            assert seen is not None and seen.status == "filtered"

        # Worker handoff deletes the orphaned empty cluster and emits cluster_removed.
        async with AsyncSessionLocal() as session:
            cleaned = await worker._cleanup_filtered_clustered_articles(
                session,
                out_of_scope_edit_ids=oos_ids,
            )
            await session.commit()

        assert cleaned == 1
        async with AsyncSessionLocal() as session:
            art_after = await session.get(NewsArticle, art_id)
            assert art_after is not None
            assert art_after.cluster_id is None
            assert art_after.dense_embedding is None
            assert await session.get(NewsCluster, cluster_id) is None

            new_outbox = list(
                (
                    await session.execute(
                        select(RealtimeOutbox).where(
                            RealtimeOutbox.event_type == "cluster_removed"
                        )
                    )
                )
                .scalars()
                .all()
            )
            emitted = [
                ev
                for ev in new_outbox
                if ev.seq not in outbox_ids_before
                and ev.payload.get("id") == str(cluster_id)
            ]
            from zoneinfo import ZoneInfo

            event_bst_hour = (now - timedelta(hours=1)).astimezone(ZoneInfo("Asia/Dhaka")).hour
            expected_removed = 2 if event_bst_hour >= 22 else 1
            assert len(emitted) == expected_removed
            assert len({ev.payload.get("date") for ev in emitted}) == expected_removed
    finally:
        async with AsyncSessionLocal() as session:
            await session.execute(
                delete(RealtimeOutbox).where(
                    ~RealtimeOutbox.seq.in_(outbox_ids_before)
                )
                if outbox_ids_before
                else delete(RealtimeOutbox)
            )
            await session.execute(
                delete(NewsArticle).where(NewsArticle.outlet_id == outlet_id)
            )
            await session.execute(
                delete(NewsCluster).where(NewsCluster.id == cluster_id)
            )
            await session.execute(delete(Outlet).where(Outlet.id == outlet_id))
            await session.commit()
        await engine.dispose()


@pytest.mark.asyncio
async def test_mark_article_filtered_repoints_wire_dups_when_another_original_remains(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When another original remains, surviving wire dups repoint to lead_id (not NULL)."""
    from app import worker
    from app.pipeline.classifier import ClassificationResult

    now = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    outlet_a = _make_outlet(outlet_id="outlet-a")
    outlet_b = _make_outlet(outlet_id="outlet-b")
    outlet_c = _make_outlet(outlet_id="outlet-c")
    cluster_id = uuid4()

    filtered_art = _make_article_stub(
        title="Original lead story edited out of scope",
        body="Lead body text in Dhaka.",
        published_time=now - timedelta(minutes=30),
        outlet_id=outlet_a.id,
    )
    filtered_art.cluster_id = cluster_id
    filtered_art.is_wire_duplicate = False
    filtered_art.dense_embedding = [0.1] * 1024
    filtered_art.title_embedding = [0.1] * 1024

    surviving_orig = _make_article_stub(
        title="Surviving original report",
        body="Surviving original report body in Dhaka.",
        published_time=now - timedelta(minutes=15),
        outlet_id=outlet_b.id,
    )
    surviving_orig.cluster_id = cluster_id
    surviving_orig.is_wire_duplicate = False
    surviving_orig.dense_embedding = [0.2] * 1024
    surviving_orig.title_embedding = [0.2] * 1024

    wire_dup = _make_article_stub(
        title="Wire copy pointing to filtered lead",
        body="Wire copy body text in Dhaka.",
        published_time=now,
        outlet_id=outlet_c.id,
    )
    wire_dup.cluster_id = cluster_id
    wire_dup.is_wire_duplicate = True
    wire_dup.duplicate_of_article_id = filtered_art.id
    wire_dup.dense_embedding = [0.3] * 1024
    wire_dup.title_embedding = [0.3] * 1024

    cluster = NewsCluster(
        id=cluster_id,
        location_precision="National",
        category="transport",
        content_type="news",
        is_travel_alert=False,
        event_time=filtered_art.published_time,
        event_time_confidence="fallback",
        published_time=filtered_art.published_time,
        last_article_time=wire_dup.published_time,
        headline_en="Original lead story",
        headline_bn="মূল সংবাদ",
        summary_en="Lead body text",
        summary_bn="মূল সারসংক্ষেপ",
        corroboration_index=Decimal("60.0"),
        coverage_breakdown={"unique_original_count": 2},
        fact_attributions=[],
        centroid_embedding=[0.1] * 1024,
        title_centroid_embedding=[0.1] * 1024,
        cluster_languages=["en"],
        mentioned_district_ids=[],
        is_seeded_mock=False,
        current_revision_no=1,
    )

    events: list[str] = []

    async def _fake_execute(stmt: Any) -> Any:
        sql_str = str(stmt.compile(dialect=postgresql.dialect()))
        if "UPDATE news_articles SET duplicate_of_article_id" in sql_str:
            events.append("clear_cross_cluster_dups")
            # Must happen AFTER repointing in-cluster wire_dup to surviving_orig.id
            assert wire_dup.duplicate_of_article_id == surviving_orig.id
        return MagicMock(scalar_one=MagicMock(return_value=2))

    async def _fake_flush() -> None:
        events.append("flush")

    session = MagicMock()
    session.flush = AsyncMock(side_effect=_fake_flush)
    session.execute = AsyncMock(side_effect=_fake_execute)
    session.get = AsyncMock(return_value=cluster)

    monkeypatch.setattr(
        worker,
        "list_cluster_articles",
        AsyncMock(return_value=[(surviving_orig, outlet_b), (wire_dup, outlet_c)]),
    )
    monkeypatch.setattr(worker, "_recompute_cluster_consensus", AsyncMock(return_value=0.9))
    monkeypatch.setattr(worker, "apply_cluster_summary_and_emit", AsyncMock(return_value=True))
    monkeypatch.setattr(worker, "upsert_seen_urls", AsyncMock())

    cls_oos = ClassificationResult(
        category="lifestyle",
        subcategory=None,
        content_type="feature",
        is_travel_alert=False,
        confidence=0.95,
        source="rule",
    )
    await worker._mark_article_filtered(session, filtered_art, cls_oos)

    assert filtered_art.pipeline_status == "filtered"
    assert filtered_art.cluster_id is None
    assert surviving_orig.is_wire_duplicate is False
    assert wire_dup.is_wire_duplicate is True
    assert wire_dup.duplicate_of_article_id == surviving_orig.id
    assert "clear_cross_cluster_dups" in events


# ---------------------------------------------------------------------------
# Task 2: Bangla ZWJ preservation, Trafilatura favor_precision, nav/junk fixes
# ---------------------------------------------------------------------------


def test_normalize_bangla_preserves_zwj_in_rayaphala() -> None:
    from app.pipeline.normalize import normalize_bangla, strip_article_boilerplate

    assert normalize_bangla("র‍্যাব ও র‍্যালি ও র‍্যাংকিং") == "র‍্যাব ও র‍্যালি ও র‍্যাংকিং"
    assert "র‍্যাব" in strip_article_boilerplate("র‍্যাব অভিযানে আটক ২।")
    # Stray ZWJ outside র + ্ + \u200d + য context must be stripped.
    assert normalize_bangla("ক\u200dখ") == "কখ"
    assert normalize_bangla("র্\u200dক") == "র্ক"
    assert normalize_bangla("\u200dয") == "য"
    assert "\u200d" not in strip_article_boilerplate("ক\u200dখ এবং র্\u200dক।")
    # Both standard (র + ZWJ + ্ + য) and alternate (র + ্ + ZWJ + য) orders are preserved.
    assert normalize_bangla("\u09b0\u200d\u09cd\u09af\u09be\u09ac") == "র‍্যাব"
    alt_rab = "\u09b0\u09cd\u200d\u09af\u09be\u09ac"
    assert normalize_bangla(alt_rab) == alt_rab
    # Decomposed ব় (ব + ়) normalized to র before ZWJ check preserves র‍্যাব.
    assert normalize_bangla("\u09ac\u09bc\u200d\u09cd\u09af\u09be\u09ac") == "র‍্যাব"
    # ZWNJ and BOM continue to be stripped.
    assert normalize_bangla("\ufeffক\u200cখ\u200b") == "কখ"


def test_prothom_alo_navbar_boilerplate_rejected() -> None:
    from app.pipeline.normalize import (
        is_junk_section_page,
        normalize_bangla,
        strip_article_boilerplate,
    )

    nav = "Login\nসর্বশেষ\nবাংলাদেশ\nরাজনীতি\nবিশ্ব\nখেলা\nবাণিজ্য\nমতামত"
    cleaned = strip_article_boilerplate(nav)
    assert len(cleaned.strip()) < 40
    assert is_junk_section_page("স্বাগতম", nav) is True

    mixed = (
        "Login\nসর্বশেষ\nবাংলাদেশ\nরাজনীতি\nবিশ্ব\nখেলা\n"
        "ঢাকায় আজ সকালে ভারী বৃষ্টি হয়েছে। এতে বিভিন্ন সড়কে জলাবদ্ধতা সৃষ্টি হয়।"
    )
    cleaned_mixed = strip_article_boilerplate(mixed)
    assert "Login" not in cleaned_mixed
    assert "সর্বশেষ" not in cleaned_mixed
    assert normalize_bangla("ঢাকায় আজ সকালে ভারী বৃষ্টি হয়েছে।") in cleaned_mixed


def test_bullet_takeaways_preserved_unless_preceded_by_nav_or_ticker() -> None:
    from app.pipeline.normalize import normalize_bangla, strip_article_boilerplate

    # Legitimate opening prose followed by bulleted takeaways must remain intact.
    with_prose = (
        "রাজধানীতে নতুন মেট্রোরেল চালু হচ্ছে।\n"
        "● প্রথম ধাপে ৬টি স্টেশন\n"
        "● দৈনিক যাত্রী সংখ্যা ৫০ হাজার\n"
        "এর আগে পরীক্ষামূলক চলাচল শেষ হয়।"
    )
    cleaned_prose = strip_article_boilerplate(with_prose)
    assert normalize_bangla("রাজধানীতে নতুন মেট্রোরেল চালু হচ্ছে।") in cleaned_prose
    assert normalize_bangla("● প্রথম ধাপে ৬টি স্টেশন") in cleaned_prose
    assert normalize_bangla("এর আগে পরীক্ষামূলক চলাচল শেষ হয়।") in cleaned_prose

    # Leading bulleted takeaways box (no nav header before it) is preserved.
    leading_bullets = (
        "● বন্যায় ৫ জেলায় পানিবন্দি দুই লাখ মানুষ\n"
        "● উদ্ধারকাজে সেনাবাহিনী ও ফায়ার সার্ভিস\n"
        "সিলেট ও সুনামগঞ্জে টানা বৃষ্টিতে পানি বাড়ছে।"
    )
    cleaned_leading = strip_article_boilerplate(leading_bullets)
    assert normalize_bangla("● বন্যায় ৫ জেলায় পানিবন্দি দুই লাখ মানুষ") in cleaned_leading
    assert normalize_bangla("সিলেট ও সুনামগঞ্জে টানা বৃষ্টিতে পানি বাড়ছে।") in cleaned_leading

    # Takeaway intro line ending in ':' keeps intro and bullets.
    intro_bullets = (
        "এক নজরে:\n"
        "● প্রথম ধাপে ৬টি স্টেশন\n"
        "সিলেটে নতুন প্রকল্প চালু হয়েছে।"
    )
    cleaned_intro = strip_article_boilerplate(intro_bullets)
    assert "এক নজরে:" in cleaned_intro
    assert "● প্রথম ধাপে ৬টি স্টেশন" in cleaned_intro

    # Nav headers followed by bullet ticker block are stripped.
    nav_then_ticker = (
        "Login\nসর্বশেষ\nবাংলাদেশ\n"
        "● আরেকটি ব্রেকিং শিরোনাম\n"
        "মূল সংবাদ প্রতিবেদন এখানে শুরু হয়েছে।"
    )
    cleaned_nav_ticker = strip_article_boilerplate(nav_then_ticker)
    assert "Login" not in cleaned_nav_ticker
    assert "আরেকটি ব্রেকিং শিরোনাম" not in cleaned_nav_ticker
    assert cleaned_nav_ticker == normalize_bangla("মূল সংবাদ প্রতিবেদন এখানে শুরু হয়েছে।")


def test_is_junk_section_page_extended_patterns() -> None:
    from app.pipeline.normalize import is_junk_section_page

    junk_cases = [
        ("Caption 1", "Photo caption text"),
        ("Caption 12", ""),
        ("Caption ১২", "ছবির ক্যাপশন"),
        ("আজকের কার্টুন", "কার্টুন দেখুন"),
        ("আজকের কার্টুন | প্রথম আলো", "আজকের কার্টুন"),
        ("এই দিনে", "ইতিহাস"),
        ("এই দিনে | ১৪ ডিসেম্বর", "সংক্ষিপ্ত বিবরণ"),
        ("ইতিহাসের এই দিনে", "ঘটনাবলি"),
        ("12345", "short"),
        ("২০২৬", "ছোট লেখা"),
        ("বরিশাল - প্রথম আলো", "আর্কাইভ পাতা"),
        ("ঢাকা - সমকাল", "সংবাদ"),
        ("বরিশাল - সর্বশেষ খবর", "তালিকা"),
        ("বরিশাল - ...", "বরিশাল"),
        ("Barishal - The Daily Star", "archive"),
        ("বরিশাল", "সংক্ষিপ্ত"),
    ]
    for title, body in junk_cases:
        assert is_junk_section_page(title, body) is True, f"Expected junk: {title!r}"

    valid_cases = [
        ("বরিশাল - ঢাকায় নতুন লঞ্চ চালু", "বরিশাল থেকে ঢাকার উদ্দেশে নতুন লঞ্চ যাত্রা শুরু করেছে।"),
        ("ঢাকা - চট্টগ্রাম মহাসড়কে যানজট", "দাউদকান্দিতে দুর্ঘটনার পর দীর্ঘ যানজট সৃষ্টি হয়েছে।"),
        ("Caption of the protest photo reveals key evidence", "Protesters gathered in Dhaka."),
        (
            "এই দিনে ঢাকায় ভারী বৃষ্টিপাতের পূর্বাভাস দিয়েছে আবহাওয়া অফিস",
            "আবহাওয়া অধিদপ্তর জানিয়েছে ঢাকাসহ দেশের বিভিন্ন অঞ্চলে আজ ভারী বৃষ্টি হতে পারে। " * 8,
        ),
    ]
    for title, body in valid_cases:
        assert is_junk_section_page(title, body) is False, f"Expected valid: {title!r}"


def test_clean_headline_preserves_generic_single_word_after_colon() -> None:
    from app.pipeline.normalize import clean_headline_for_matching, normalize_bangla

    expected_bn = normalize_bangla("বৈঠক শেষে সতর্কতা: সময়")
    expected_bn_head = normalize_bangla("বৈঠক শেষে সতর্কতা")
    assert clean_headline_for_matching("বৈঠক শেষে সতর্কতা: সময়") == expected_bn
    assert (
        clean_headline_for_matching(
            "বৈঠক শেষে সতর্কতা: সময়",
            outlet_name_en="Somoy News",
            outlet_name_bn="সময় নিউজ",
        )
        == expected_bn
    )
    assert clean_headline_for_matching("Heatwave alert: Sun") == "Heatwave alert: Sun"
    assert (
        clean_headline_for_matching(
            "Heatwave alert: Sun",
            outlet_name_en="Daily Sun",
            domain="daily-sun.com",
        )
        == "Heatwave alert: Sun"
    )
    assert clean_headline_for_matching("Best actor award: Star") == "Best actor award: Star"
    assert (
        clean_headline_for_matching(
            "Best actor award: Star",
            outlet_name_en="The Daily Star",
            domain="thedailystar.net",
        )
        == "Best actor award: Star"
    )
    # Full known mastheads must still be stripped.
    assert clean_headline_for_matching("বৈঠক শেষে সতর্কতা | সময় নিউজ") == expected_bn_head
    assert clean_headline_for_matching("Heatwave alert | Daily Sun") == "Heatwave alert"
    assert clean_headline_for_matching("Best actor award | The Daily Star") == "Best actor award"
    # Exact match against an outlet's own single-word masthead still strips.
    assert (
        clean_headline_for_matching("Best actor award: Star", outlet_name_en="Star")
        == "Best actor award"
    )


def test_extract_html_sync_uses_favor_precision_and_rejects_short_nav_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: dict[str, list[dict[str, Any]]] = {"bare": [], "extract": []}

    def _fake_bare(*_args: Any, **kwargs: Any) -> None:
        calls["bare"].append(kwargs)
        return None

    def _fake_extract(*_args: Any, **kwargs: Any) -> None:
        calls["extract"].append(kwargs)
        return None

    monkeypatch.setattr(ingest.trafilatura, "bare_extraction", _fake_bare)
    monkeypatch.setattr(ingest.trafilatura, "extract", _fake_extract)

    class _NavNewspaperArticle:
        def __init__(self, url: str) -> None:
            self.url = url
            self.title = "স্বাগতম"
            self.text = "Login\nসর্বশেষ\nবাংলাদেশ\nরাজনীতি\nবিশ্ব\nখেলা\nবাণিজ্য\nমতামত"
            self.publish_date = None

        def download(self, *, input_html: str) -> None:
            assert input_html

        def parse(self) -> None:
            return None

    monkeypatch.setattr(ingest.newspaper, "Article", _NavNewspaperArticle)
    _title, body, _dt = _extract_html_sync("<html><body>nav</body></html>", "https://example.com/n")
    assert calls["bare"] and calls["bare"][0].get("favor_precision") is True
    assert calls["extract"] and calls["extract"][0].get("favor_precision") is True
    assert body is None

    class _DenseUnknownMenuArticle:
        def __init__(self, url: str) -> None:
            self.url = url
            self.title = "Desk"
            self.text = "Menu\nTop\nFeed\nDesk\nApps\nHelp\nMore\nLinks"
            self.publish_date = None

        def download(self, *, input_html: str) -> None:
            assert input_html

        def parse(self) -> None:
            return None

    monkeypatch.setattr(ingest.newspaper, "Article", _DenseUnknownMenuArticle)
    _t2, body2, _dt2 = _extract_html_sync("<html><body>m</body></html>", "https://example.com/m")
    assert body2 is None

    class _ValidShortProseArticle:
        def __init__(self, url: str) -> None:
            self.url = url
            self.title = "Dhaka Raid"
            self.text = "Police arrested two suspects in Dhaka early today during a Mirpur raid."
            self.publish_date = None

        def download(self, *, input_html: str) -> None:
            assert input_html

        def parse(self) -> None:
            return None

    monkeypatch.setattr(ingest.newspaper, "Article", _ValidShortProseArticle)
    _t3, body3, _dt3 = _extract_html_sync("<html><body>ok</body></html>", "https://example.com/ok")
    assert body3 == "Police arrested two suspects in Dhaka early today during a Mirpur raid."


def test_clean_rss_snippet_keeps_valid_short_lead_substrings() -> None:
    from app.pipeline.ingest import _clean_rss_snippet
    from app.pipeline.normalize import normalize_bangla

    outlet = _make_outlet(
        outlet_id="prothom-alo",
        feed_type="rss",
        feed_url="https://www.prothomalo.com/feed",
    )
    outlet.name_en = "Prothom Alo"
    outlet.name_bn = "প্রথম আলো"
    outlet.domain = "www.prothomalo.com"

    # Valid short lead substring must not be dropped by substring collision.
    assert (
        _clean_rss_snippet(
            "আজ সকালে ঢাকায়",
            "আজ সকালে ঢাকায় ভারী বৃষ্টিপাতে তীব্র যানজট",
            outlet,
        )
        == normalize_bangla("আজ সকালে ঢাকায়")
    )
    assert (
        _clean_rss_snippet(
            "Dhaka fire",
            "Dhaka fire leaves five dead at Mirpur warehouse",
            outlet,
        )
        == "Dhaka fire"
    )
    # Full / near-full echoes and outlet-only strings are still dropped.
    title = "Shahjalal airport gold seizure: 47 bars recovered by customs"
    assert _clean_rss_snippet(f"{title} Prothom Alo", title, outlet) == ""
    assert (
        _clean_rss_snippet(
            "Shahjalal airport gold seizure: 47 bars recovered by",
            title,
            outlet,
        )
        == ""
    )


# ---------------------------------------------------------------------------
# 9. Task 5: Immediate drain of due FeedFrontier rows on non-due outlets
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_poll_due_outlets_drains_due_frontier_for_non_due_active_outlet_without_refetching_rss(  # noqa: E501
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Non-due active outlet with due queued FeedFrontier drains Phase 2 without RSS poll."""
    from app.db.models import FeedFrontier
    from app.db.repositories import hash_url

    now_utc = datetime.now(UTC)
    outlet = _make_outlet(outlet_id="drain-only-outlet")
    outlet.poll_interval_minutes = 30
    outlet.last_polled_at = now_utc
    outlet.last_etag = "etag-keep"
    outlet.last_modified = "Sun, 20 Dec 2026 10:00:00 GMT"
    initial_polled_at = outlet.last_polled_at
    initial_etag = outlet.last_etag
    initial_last_mod = outlet.last_modified

    queued_url = "https://example.com/bangladesh/interrupted-story"
    frontier_row = FeedFrontier(
        url_hash=hash_url(queued_url),
        outlet_id=outlet.id,
        url=queued_url,
        title="Interrupted Story In Dhaka",
        published_hint=now_utc - timedelta(minutes=5),
        lastmod_hint=None,
        rss_categories=["National"],
        status="queued",
        attempts=0,
        discovered_at=now_utc - timedelta(minutes=2),
        next_retry_at=now_utc - timedelta(minutes=1),
    )

    rss_calls: list[str] = []
    html_calls: list[str] = []
    inserted_row_id = uuid4()
    executed_sql: list[str] = []

    async def _spy_collect(
        _client: Any,
        _limiter: Any,
        out: Outlet,
        _max_candidates: int,
        **_kwargs: Any,
    ) -> tuple[bool, str | None, str | None, list[_FeedCandidate]]:
        rss_calls.append(out.id)
        return (True, '"should-not-happen"', None, [])

    async def _fake_fetch_article(
        _client: Any,
        _limiter: Any,
        out: Outlet,
        cand: _FeedCandidate,
        **_kwargs: Any,
    ) -> ingest._FetchedArticle:
        html_calls.append(cand.url)
        body = "Full article body extracted after worker restart in Dhaka. " * 4
        return ingest._FetchedArticle(
            outlet_id=out.id,
            url=cand.url,
            title=cand.title,
            title_norm=cand.title.lower(),
            title_clean_norm=cand.title.lower(),
            body=body,
            body_norm=body.lower(),
            raw_html_zstd=None,
            language="en",
            published_time=cand.published_time,
            minhash_sig=compute_minhash_bytes(cand.title.lower(), body.lower()),
            body_quality="full",
            rss_categories=list(cand.rss_categories),
        )

    monkeypatch.setattr(ingest, "_collect_outlet_candidates", _spy_collect)
    monkeypatch.setattr(ingest, "_fetch_and_build_article", _fake_fetch_article)

    class _FakeResult:
        def __init__(self, rows: list[Any], *, rowcount: int = 0) -> None:
            self._rows = rows
            self.rowcount = rowcount

        def scalars(self) -> _FakeResult:
            return self

        def all(self) -> list[Any]:
            return self._rows

    async def _fake_execute(stmt: Any) -> _FakeResult:
        sql_str = str(stmt.compile(dialect=postgresql.dialect()))
        executed_sql.append(sql_str)
        if "FROM outlets" in sql_str:
            return _FakeResult([outlet] if outlet.is_active else [])
        if "SELECT DISTINCT feed_frontier.outlet_id" in sql_str:
            due_ids = (
                [frontier_row.outlet_id]
                if (
                    frontier_row.status == "queued"
                    and frontier_row.next_retry_at <= now_utc
                    and frontier_row.attempts < 3
                )
                else []
            )
            return _FakeResult(due_ids)
        if "FROM feed_frontier" in sql_str:
            return _FakeResult(
                [frontier_row] if frontier_row.status == "queued" else []
            )
        if "UPDATE feed_frontier" in sql_str:
            params = stmt.compile(dialect=postgresql.dialect()).params
            if params.get("status") == "fetched":
                frontier_row.status = "fetched"
                return _FakeResult([], rowcount=1)
            return _FakeResult([])
        if "INSERT INTO news_articles" in sql_str:
            return _FakeResult([(inserted_row_id, queued_url)])
        if "INSERT INTO seen_urls" in sql_str:
            return _FakeResult([])
        raise AssertionError(f"Unexpected SQL: {sql_str}")

    session = MagicMock()
    session.execute = AsyncMock(side_effect=_fake_execute)
    session.flush = AsyncMock()
    session.commit = AsyncMock()
    session.in_transaction = MagicMock(return_value=False)

    new_ids = await poll_due_outlets(session, force_all=False, max_articles_per_outlet=5)

    assert rss_calls == []
    assert outlet.last_polled_at == initial_polled_at
    assert outlet.last_etag == initial_etag
    assert outlet.last_modified == initial_last_mod
    assert html_calls == [queued_url]
    assert new_ids == [inserted_row_id]
    assert frontier_row.status == "fetched"
    assert any("SELECT DISTINCT feed_frontier.outlet_id" in s for s in executed_sql)


@pytest.mark.asyncio
async def test_poll_due_outlets_ignores_backoff_exhausted_and_inactive_frontier_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Backoff-delayed, exhausted, or inactive outlets must NOT trigger drain-only Phase 2."""
    from app.db.models import FeedFrontier
    from app.db.repositories import hash_url, list_outlet_ids_with_due_frontier

    now_utc = datetime.now(UTC)

    backoff_outlet = _make_outlet(outlet_id="backoff-outlet")
    backoff_outlet.poll_interval_minutes = 30
    backoff_outlet.last_polled_at = now_utc

    exhausted_outlet = _make_outlet(outlet_id="exhausted-outlet")
    exhausted_outlet.poll_interval_minutes = 30
    exhausted_outlet.last_polled_at = now_utc

    inactive_outlet = _make_outlet(outlet_id="inactive-outlet")
    inactive_outlet.poll_interval_minutes = 30
    inactive_outlet.last_polled_at = now_utc
    inactive_outlet.is_active = False

    rows_by_outlet = {
        backoff_outlet.id: FeedFrontier(
            url_hash=hash_url("https://example.com/backoff"),
            outlet_id=backoff_outlet.id,
            url="https://example.com/backoff",
            title="Backoff Story",
            status="queued",
            attempts=1,
            discovered_at=now_utc - timedelta(minutes=15),
            next_retry_at=now_utc + timedelta(minutes=10),
        ),
        exhausted_outlet.id: FeedFrontier(
            url_hash=hash_url("https://example.com/exhausted"),
            outlet_id=exhausted_outlet.id,
            url="https://example.com/exhausted",
            title="Exhausted Story",
            status="queued",
            attempts=3,
            discovered_at=now_utc - timedelta(hours=1),
            next_retry_at=now_utc - timedelta(minutes=1),
        ),
        inactive_outlet.id: FeedFrontier(
            url_hash=hash_url("https://example.com/inactive"),
            outlet_id=inactive_outlet.id,
            url="https://example.com/inactive",
            title="Inactive Story",
            status="queued",
            attempts=0,
            discovered_at=now_utc - timedelta(minutes=5),
            next_retry_at=now_utc - timedelta(minutes=1),
        ),
    }

    rss_calls: list[str] = []
    html_calls: list[str] = []

    async def _spy_collect(*_args: Any, **_kwargs: Any) -> Any:
        rss_calls.append("called")
        return (True, None, None, [])

    async def _spy_fetch(*_args: Any, **_kwargs: Any) -> Any:
        html_calls.append("called")
        return None

    monkeypatch.setattr(ingest, "_collect_outlet_candidates", _spy_collect)
    monkeypatch.setattr(ingest, "_fetch_and_build_article", _spy_fetch)

    class _FakeResult:
        def __init__(self, rows: list[Any]) -> None:
            self._rows = rows

        def scalars(self) -> _FakeResult:
            return self

        def all(self) -> list[Any]:
            return self._rows

    # Verify list_outlet_ids_with_due_frontier SQL predicates explicitly.
    captured_stmt: list[Any] = []

    async def _capture_execute(stmt: Any) -> _FakeResult:
        captured_stmt.append(stmt)
        return _FakeResult([inactive_outlet.id])

    repo_session = MagicMock()
    repo_session.execute = AsyncMock(side_effect=_capture_execute)
    due_result = await list_outlet_ids_with_due_frontier(repo_session, now_utc=now_utc)
    assert due_result == {inactive_outlet.id}
    compiled = captured_stmt[0].compile(
        dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
    )
    sql_literal = str(compiled)
    assert "SELECT DISTINCT feed_frontier.outlet_id" in sql_literal
    assert "feed_frontier.status = 'queued'" in sql_literal
    assert "feed_frontier.next_retry_at <=" in sql_literal
    assert "feed_frontier.attempts < 3" in sql_literal

    # Verify poll_due_outlets returns [] when only backoff / exhausted / inactive rows exist.
    async def _fake_poll_execute(stmt: Any) -> _FakeResult:
        sql_str = str(stmt.compile(dialect=postgresql.dialect()))
        if "FROM outlets" in sql_str:
            return _FakeResult(
                [o for o in (backoff_outlet, exhausted_outlet, inactive_outlet) if o.is_active]
            )
        if "SELECT DISTINCT feed_frontier.outlet_id" in sql_str:
            # Even if the inactive outlet has a due row, it must be skipped as inactive.
            due_ids = [
                oid
                for oid, r in rows_by_outlet.items()
                if r.status == "queued" and r.next_retry_at <= now_utc and r.attempts < 3
            ]
            return _FakeResult(due_ids)
        raise AssertionError(f"Unexpected SQL: {sql_str}")

    poll_session = MagicMock()
    poll_session.execute = AsyncMock(side_effect=_fake_poll_execute)
    poll_session.flush = AsyncMock()
    poll_session.commit = AsyncMock()
    poll_session.in_transaction = MagicMock(return_value=False)

    new_ids = await poll_due_outlets(poll_session, force_all=False, max_articles_per_outlet=5)

    assert new_ids == []
    assert rss_calls == []
    assert html_calls == []


def test_compute_html_fetch_timeout_scales_with_batch_and_rpm(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_compute_html_fetch_timeout_s scales base timeout by mandatory per-article pacing."""
    from app.pipeline.ingest import _compute_html_fetch_timeout_s

    monkeypatch.setattr(ingest, "_OUTLET_POLL_TIMEOUT_S", 45.0)
    assert _compute_html_fetch_timeout_s(1, 6) == pytest.approx(45.0)
    assert _compute_html_fetch_timeout_s(10, 6) == pytest.approx(135.0)
    assert _compute_html_fetch_timeout_s(10, 8) == pytest.approx(112.5)
    assert _compute_html_fetch_timeout_s(10, 10) == pytest.approx(99.0)

    monkeypatch.setattr(ingest, "_OUTLET_POLL_TIMEOUT_S", 10.0)
    assert _compute_html_fetch_timeout_s(1, 6) == pytest.approx(10.0)
    assert _compute_html_fetch_timeout_s(3, 60) == pytest.approx(12.0)


def test_compute_feed_poll_timeout_scales_for_gnews_queue_and_sitemap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_compute_feed_poll_timeout_s adds queue pacing for gnews_rss and sub-sitemap pacing."""
    from app.pipeline.ingest import _compute_feed_poll_timeout_s

    monkeypatch.setattr(ingest, "_OUTLET_POLL_TIMEOUT_S", 45.0)
    monkeypatch.setattr(ingest, "_GNEWS_RPM", 30)
    monkeypatch.setattr(ingest, "_GNEWS_JITTER_MAX_S", 0.35)

    rss_outlet = _make_outlet(outlet_id="rss-o", feed_type="rss")
    rss_outlet.rate_limit_rpm = 6
    assert _compute_feed_poll_timeout_s(rss_outlet, gnews_due_count=30) == pytest.approx(45.0)

    gnews_outlet = _make_outlet(
        outlet_id="gnews-o",
        feed_type="gnews_rss",
        feed_url="https://news.google.com/rss/search?q=site:example.com",
    )
    assert _compute_feed_poll_timeout_s(gnews_outlet, gnews_due_count=1) == pytest.approx(45.0)
    assert _compute_feed_poll_timeout_s(gnews_outlet, gnews_due_count=30) == pytest.approx(
        45.0 + 29 * (60.0 / 30.0 + 0.35)
    )

    sitemap_outlet = _make_outlet(outlet_id="sm-o", feed_type="sitemap")
    sitemap_outlet.rate_limit_rpm = 6
    assert _compute_feed_poll_timeout_s(sitemap_outlet, gnews_due_count=30) == pytest.approx(
        45.0 + 5 * 10.0
    )

    monkeypatch.setattr(ingest, "_OUTLET_POLL_TIMEOUT_S", 10.0)
    monkeypatch.setattr(ingest, "_GNEWS_RPM", 60)
    monkeypatch.setattr(ingest, "_GNEWS_JITTER_MAX_S", 0.5)
    assert _compute_feed_poll_timeout_s(gnews_outlet, gnews_due_count=5) == pytest.approx(
        10.0 + 4 * 1.5
    )


@pytest.mark.asyncio
async def test_poll_due_outlets_html_fetch_partial_timeout_salvages_completed_rows(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Timeout in Phase 2 HTML fetch salvages completed articles and retries only pending rows."""
    from app.db.models import FeedFrontier
    from app.db.repositories import hash_url

    now_utc = datetime.now(UTC)
    outlet = _make_outlet(outlet_id="partial-to-outlet", feed_type="rss")
    outlet.poll_interval_minutes = 30
    outlet.rate_limit_rpm = 60000
    outlet.last_polled_at = now_utc

    urls = [
        "https://example.com/bangladesh/fast-1",
        "https://example.com/bangladesh/slow-hang",
        "https://example.com/bangladesh/fast-2",
    ]
    rows = [
        FeedFrontier(
            url_hash=hash_url(url),
            outlet_id=outlet.id,
            url=url,
            title=f"Dhaka traffic story {idx}",
            published_hint=now_utc - timedelta(minutes=idx),
            status="queued",
            attempts=0,
            discovered_at=now_utc - timedelta(minutes=10),
            next_retry_at=now_utc - timedelta(seconds=1),
        )
        for idx, url in enumerate(urls, start=1)
    ]
    hash_by_url = {url: hash_url(url) for url in urls}
    inserted_ids_by_url = {url: uuid4() for url in urls}
    fetched_hashes_seen: list[bytes] = []
    retried_hashes_seen: list[bytes] = []

    monkeypatch.setattr(ingest, "_OUTLET_POLL_TIMEOUT_S", 0.08)

    async def _fake_fetch_article(
        _client: Any,
        _limiter: Any,
        out: Outlet,
        cand: _FeedCandidate,
        **_kwargs: Any,
    ) -> ingest._FetchedArticle:
        if "slow-hang" in cand.url:
            await asyncio.sleep(5.0)
        body = f"Full Dhaka news report body for {cand.url}. " * 4
        return ingest._FetchedArticle(
            outlet_id=out.id,
            url=cand.url,
            title=cand.title,
            title_norm=cand.title.lower(),
            title_clean_norm=cand.title.lower(),
            body=body,
            body_norm=body.lower(),
            raw_html_zstd=None,
            language="en",
            published_time=cand.published_time,
            minhash_sig=compute_minhash_bytes(cand.title.lower(), body.lower()),
            body_quality="full",
            rss_categories=[],
        )

    monkeypatch.setattr(ingest, "_fetch_and_build_article", _fake_fetch_article)

    class _FakeResult:
        def __init__(self, data: list[Any], *, rowcount: int = 0) -> None:
            self._data = data
            self.rowcount = rowcount

        def scalars(self) -> _FakeResult:
            return self

        def all(self) -> list[Any]:
            return self._data

    async def _fake_execute(stmt: Any) -> _FakeResult:
        compiled = stmt.compile(dialect=postgresql.dialect())
        sql_str = str(compiled)
        params = compiled.params
        if "FROM outlets" in sql_str:
            return _FakeResult([outlet])
        if "SELECT DISTINCT feed_frontier.outlet_id" in sql_str:
            return _FakeResult([outlet.id])
        if "FROM feed_frontier" in sql_str:
            return _FakeResult(rows)
        if "UPDATE feed_frontier" in sql_str:
            url_hashes: list[bytes] = []
            for key, val in params.items():
                if key.startswith("url_hash_") and isinstance(val, (list, tuple)):
                    url_hashes.extend(val)
            if "attempts=(feed_frontier.attempts + " in sql_str or "attempts =" in sql_str:
                retried_hashes_seen.extend(url_hashes)
            elif params.get("status") == "fetched":
                fetched_hashes_seen.extend(url_hashes)
            return _FakeResult([], rowcount=len(url_hashes))
        if "INSERT INTO news_articles" in sql_str:
            out_pairs: list[tuple[UUID, str]] = []
            for key, val in params.items():
                if key.startswith("url_") and isinstance(val, str) and val in inserted_ids_by_url:
                    out_pairs.append((inserted_ids_by_url[val], val))
                elif key == "url" and isinstance(val, str) and val in inserted_ids_by_url:
                    out_pairs.append((inserted_ids_by_url[val], val))
            return _FakeResult(out_pairs)
        if "INSERT INTO seen_urls" in sql_str:
            return _FakeResult([])
        raise AssertionError(f"Unexpected SQL: {sql_str}")

    session = MagicMock()
    session.execute = AsyncMock(side_effect=_fake_execute)
    session.flush = AsyncMock()
    session.commit = AsyncMock()
    session.in_transaction = MagicMock(return_value=False)

    with caplog.at_level(logging.WARNING, logger="app.pipeline.ingest"):
        new_ids = await poll_due_outlets(session, force_all=False, max_articles_per_outlet=10)

    assert len(new_ids) == 2
    assert set(fetched_hashes_seen) == {hash_by_url[urls[0]], hash_by_url[urls[2]]}
    assert set(retried_hashes_seen) == {hash_by_url[urls[1]]}
    assert any(
        "HTML fetch timed out" in rec.message and "2/3 completed, 1 timed out" in rec.message
        for rec in caplog.records
    )


@pytest.mark.asyncio
async def test_poll_due_outlets_slow_rpm_batch_does_not_timeout_at_base_deadline(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Rate-limited HTML batch exceeding base timeout succeeds under scaled timeout."""
    from app.db.models import FeedFrontier
    from app.db.repositories import hash_url

    now_utc = datetime.now(UTC)
    outlet = _make_outlet(outlet_id="slow-rpm-outlet", feed_type="rss")
    outlet.poll_interval_minutes = 30
    outlet.rate_limit_rpm = 1200  # 0.05s spacing -> 4 rows need ~0.15s > 0.08s base
    outlet.last_polled_at = now_utc

    urls = [f"https://example.com/bangladesh/paced-{i}" for i in range(1, 5)]
    rows = [
        FeedFrontier(
            url_hash=hash_url(url),
            outlet_id=outlet.id,
            url=url,
            title=f"Dhaka metro update {i}",
            published_hint=now_utc - timedelta(minutes=i),
            status="queued",
            attempts=0,
            discovered_at=now_utc - timedelta(minutes=10),
            next_retry_at=now_utc - timedelta(seconds=1),
        )
        for i, url in enumerate(urls, start=1)
    ]
    inserted_ids_by_url = {url: uuid4() for url in urls}
    fetched_hashes_seen: list[bytes] = []
    retried_hashes_seen: list[bytes] = []

    monkeypatch.setattr(ingest, "_OUTLET_POLL_TIMEOUT_S", 0.08)

    async def _fake_fetch_article(
        _client: Any,
        limiter: _DomainRateLimiter,
        out: Outlet,
        cand: _FeedCandidate,
        *,
        effective_rpm: int | None = None,
    ) -> ingest._FetchedArticle:
        permit = await limiter.acquire(cand.url, effective_rpm or out.rate_limit_rpm)
        permit.release()
        body = f"Full Dhaka metro news report body for {cand.url}. " * 4
        return ingest._FetchedArticle(
            outlet_id=out.id,
            url=cand.url,
            title=cand.title,
            title_norm=cand.title.lower(),
            title_clean_norm=cand.title.lower(),
            body=body,
            body_norm=body.lower(),
            raw_html_zstd=None,
            language="en",
            published_time=cand.published_time,
            minhash_sig=compute_minhash_bytes(cand.title.lower(), body.lower()),
            body_quality="full",
            rss_categories=[],
        )

    monkeypatch.setattr(ingest, "_fetch_and_build_article", _fake_fetch_article)

    class _FakeResult:
        def __init__(self, data: list[Any], *, rowcount: int = 0) -> None:
            self._data = data
            self.rowcount = rowcount

        def scalars(self) -> _FakeResult:
            return self

        def all(self) -> list[Any]:
            return self._data

    async def _fake_execute(stmt: Any) -> _FakeResult:
        compiled = stmt.compile(dialect=postgresql.dialect())
        sql_str = str(compiled)
        params = compiled.params
        if "FROM outlets" in sql_str:
            return _FakeResult([outlet])
        if "SELECT DISTINCT feed_frontier.outlet_id" in sql_str:
            return _FakeResult([outlet.id])
        if "FROM feed_frontier" in sql_str:
            return _FakeResult(rows)
        if "UPDATE feed_frontier" in sql_str:
            url_hashes: list[bytes] = []
            for key, val in params.items():
                if key.startswith("url_hash_") and isinstance(val, (list, tuple)):
                    url_hashes.extend(val)
            if "attempts=(feed_frontier.attempts + " in sql_str or "attempts =" in sql_str:
                retried_hashes_seen.extend(url_hashes)
            elif params.get("status") == "fetched":
                fetched_hashes_seen.extend(url_hashes)
            return _FakeResult([], rowcount=len(url_hashes))
        if "INSERT INTO news_articles" in sql_str:
            out_pairs: list[tuple[UUID, str]] = []
            for key, val in params.items():
                if key.startswith("url_") and isinstance(val, str) and val in inserted_ids_by_url:
                    out_pairs.append((inserted_ids_by_url[val], val))
                elif key == "url" and isinstance(val, str) and val in inserted_ids_by_url:
                    out_pairs.append((inserted_ids_by_url[val], val))
            return _FakeResult(out_pairs)
        if "INSERT INTO seen_urls" in sql_str:
            return _FakeResult([])
        raise AssertionError(f"Unexpected SQL: {sql_str}")

    session = MagicMock()
    session.execute = AsyncMock(side_effect=_fake_execute)
    session.flush = AsyncMock()
    session.commit = AsyncMock()
    session.in_transaction = MagicMock(return_value=False)

    with caplog.at_level(logging.WARNING, logger="app.pipeline.ingest"):
        new_ids = await poll_due_outlets(session, force_all=False, max_articles_per_outlet=10)

    assert len(new_ids) == 4
    assert len(fetched_hashes_seen) == 4
    assert retried_hashes_seen == []
    assert not any("HTML fetch timed out" in rec.message for rec in caplog.records)


@pytest.mark.asyncio
async def test_poll_due_outlets_gnews_queue_does_not_timeout_at_base_deadline(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Serialized Google News RSS queue exceeding base timeout succeeds under scaled timeout."""
    outlets = [
        _make_outlet(
            outlet_id=f"gnews-q-{i}",
            feed_type="gnews_rss",
            feed_url=f"https://news.google.com/rss/search?q=site:o{i}.example.com",
        )
        for i in range(1, 5)
    ]
    for out in outlets:
        out.last_polled_at = None
        out.consecutive_failures = 0

    monkeypatch.setattr(ingest, "_OUTLET_POLL_TIMEOUT_S", 0.08)
    monkeypatch.setattr(ingest, "_GNEWS_RPM", 1200)  # 0.05s spacing -> 4 outlets need ~0.15s
    monkeypatch.setattr(ingest, "_GNEWS_JITTER_MAX_S", 0.0)

    async def _fake_collect(
        _client: Any,
        limiter: _DomainRateLimiter,
        outlet: Outlet,
        _max_candidates: int,
        **_kwargs: Any,
    ) -> tuple[bool, str | None, str | None, list[_FeedCandidate]]:
        permit = await limiter.acquire(outlet.feed_url, outlet.rate_limit_rpm)
        permit.release()
        return (True, None, None, [])

    monkeypatch.setattr(ingest, "_collect_outlet_candidates", _fake_collect)

    class _FakeResult:
        def __init__(self, data: list[Any]) -> None:
            self._data = data

        def scalars(self) -> _FakeResult:
            return self

        def all(self) -> list[Any]:
            return self._data

    async def _fake_execute(stmt: Any) -> _FakeResult:
        sql_str = str(stmt.compile(dialect=postgresql.dialect()))
        if "FROM outlets" in sql_str:
            return _FakeResult(outlets)
        if "FROM feed_frontier" in sql_str:
            return _FakeResult([])
        raise AssertionError(f"Unexpected SQL: {sql_str}")

    session = MagicMock()
    session.execute = AsyncMock(side_effect=_fake_execute)
    session.flush = AsyncMock()
    session.commit = AsyncMock()
    session.in_transaction = MagicMock(return_value=False)

    with caplog.at_level(logging.WARNING, logger="app.pipeline.ingest"):
        await poll_due_outlets(session, force_all=True, max_articles_per_outlet=5)

    assert all(out.consecutive_failures == 0 for out in outlets)
    assert all(out.last_polled_at is not None for out in outlets)
    assert not any("Feed poll timed out" in rec.message for rec in caplog.records)


def test_extract_html_sync_empty_and_whitespace_skips_parsers_without_errors(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Empty, whitespace, or BOM/NUL HTML skips trafilatura and newspaper with zero errors."""
    import newspaper
    import trafilatura

    calls = {"bare": 0, "extract": 0, "newspaper": 0}
    orig_bare = trafilatura.bare_extraction
    orig_extract = trafilatura.extract
    orig_article = newspaper.Article

    def _spy_bare(*args: Any, **kwargs: Any) -> Any:
        calls["bare"] += 1
        return orig_bare(*args, **kwargs)

    def _spy_extract(*args: Any, **kwargs: Any) -> Any:
        calls["extract"] += 1
        return orig_extract(*args, **kwargs)

    def _spy_article(*args: Any, **kwargs: Any) -> Any:
        calls["newspaper"] += 1
        return orig_article(*args, **kwargs)

    monkeypatch.setattr(trafilatura, "bare_extraction", _spy_bare)
    monkeypatch.setattr(trafilatura, "extract", _spy_extract)
    monkeypatch.setattr(newspaper, "Article", _spy_article)

    with (
        caplog.at_level(logging.WARNING, logger="trafilatura"),
        caplog.at_level(logging.WARNING, logger="newspaper"),
    ):
        for payload in ("", "   \r\n\t ", "\ufeff \x00 "):
            assert _extract_html_sync(payload, "https://www.dainikcoxsbazar.com/public/blog") == (
                None,
                None,
                None,
            )

    assert calls == {"bare": 0, "extract": 0, "newspaper": 0}
    assert [
        rec
        for rec in caplog.records
        if rec.name.startswith(("trafilatura", "newspaper")) and rec.levelno >= logging.WARNING
    ] == []


@pytest.mark.asyncio
async def test_fetch_and_build_article_empty_200_skips_extraction_and_falls_back(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Empty HTTP 200 body skips _extract_html_sync; sitemap returns None, rss uses snippet."""
    extract_calls = 0

    def _spy_extract(*_args: Any, **_kwargs: Any) -> Any:
        nonlocal extract_calls
        extract_calls += 1
        raise AssertionError("should not call _extract_html_sync on empty HTML")

    monkeypatch.setattr(ingest, "_extract_html_sync", _spy_extract)

    limiter = _DomainRateLimiter(max_concurrency=4)
    now_utc = datetime.now(UTC)

    sitemap_outlet = _make_outlet(
        outlet_id="dainik-cox-s-bazar",
        feed_type="sitemap",
        feed_url="https://dainikcoxsbazar.com/sitemap.xml",
    )
    rss_outlet = _make_outlet(
        outlet_id="empty-rss-outlet",
        feed_type="rss",
        feed_url="https://example.com/rss.xml",
    )

    with (
        caplog.at_level(logging.WARNING, logger="trafilatura"),
        caplog.at_level(logging.WARNING, logger="newspaper"),
    ):
        for raw_bytes in (b"", b"  \r\n\xef\xbb\xbf "):
            blog_url = "https://www.dainikcoxsbazar.com/public/blog"
            client = MagicMock()
            client.get = AsyncMock(
                return_value=httpx.Response(
                    200,
                    content=raw_bytes,
                    request=httpx.Request("GET", blog_url),
                )
            )
            sitemap_cand = _FeedCandidate(
                url=blog_url,
                title="",
                published_time=now_utc,
                rss_snippet="",
                has_feed_date=False,
            )
            assert (
                await _fetch_and_build_article(client, limiter, sitemap_outlet, sitemap_cand)
                is None
            )

        rss_url = "https://example.com/bangladesh/dhaka-traffic-empty-200"
        rss_client = MagicMock()
        rss_client.get = AsyncMock(
            return_value=httpx.Response(
                200,
                content=b"",
                request=httpx.Request("GET", rss_url),
            )
        )
        rss_cand = _FeedCandidate(
            url=rss_url,
            title="Dhaka traffic update after morning rain",
            published_time=now_utc,
            rss_snippet=(
                "Heavy morning rain caused severe traffic congestion across several major "
                "intersections in Dhaka today according to police."
            ),
            has_feed_date=True,
        )
        art = await _fetch_and_build_article(rss_client, limiter, rss_outlet, rss_cand)

    assert art is not None
    assert art.body_quality == "snippet"
    assert art.raw_html_zstd is None
    assert extract_calls == 0
    assert [
        rec
        for rec in caplog.records
        if rec.name.startswith(("trafilatura", "newspaper")) and rec.levelno >= logging.WARNING
    ] == []







