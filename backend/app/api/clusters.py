"""News cluster listing, hybrid RRF search, and Event Traceback endpoints."""

import base64
import binascii
import json
from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, Response
from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api import (
    ApiException,
    cluster_detail_select,
    compute_etag,
    etag_response_from_bytes,
    hydrate_pin_details,
    parse_uuid,
    to_bst_iso,
    today_bst,
)
from app.api.filter_query import (
    build_sqlalchemy_conditions,
    coverage_count_expr,
    parse_cluster_filters,
    resolve_date_bounds,
    to_search_pre_filter,
)
from app.api.search_engine import SearchPreFilter, compute_rrf_scores
from app.db.models import (
    ClusterRevision,
    DevelopingEvent,
    District,
    NewsArticle,
    NewsCluster,
    Outlet,
)
from app.db.repositories import list_cluster_revisions, resolve_merged_cluster_id
from app.db.session import get_db
from app.schemas.map_contract import (
    CoverageBreakdown,
    NewsClusterListResponse,
)
from app.schemas.portal_api import (
    ClusterRevisionItem,
    ClusterTraceResponse,
    RelatedClusterSummary,
    RelatedDevelopingEventSummary,
    TraceArticleItem,
    TraceEvidenceQuote,
    TraceFactAttribution,
)

router = APIRouter(prefix="/api/v1/news/clusters", tags=["clusters"])
_CLUSTER_CACHE_HEADERS = {
    "Cache-Control": "public, max-age=30, stale-while-revalidate=60"
}


def _encode_cursor(payload: dict[str, Any]) -> str:
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _decode_cursor(cursor: str, expected_mode: str) -> dict[str, Any]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        decoded = base64.urlsafe_b64decode(padded.encode("ascii"))
        data = json.loads(decoded.decode("utf-8"))
        if not isinstance(data, dict) or data.get("mode") != expected_mode:
            raise ValueError("Cursor mode mismatch")
        return data
    except (binascii.Error, UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        raise ApiException(
            status_code=400,
            code="INVALID_CURSOR",
            message="Invalid pagination cursor.",
        ) from exc


async def _compute_rrf_scores(
    session: AsyncSession,
    query_text: str,
    *,
    filters: SearchPreFilter | None = None,
) -> dict[UUID, float]:
    """Fuse ParadeDB BM25, pg_trgm similarity, and gazetteer/outlet matches via RRF (k=60)."""
    return await compute_rrf_scores(
        session,
        [query_text],
        filters=filters,
        per_retriever_limit=200,
        score_precision=12,
    )


def _cluster_sources_count(cluster: NewsCluster) -> int:
    breakdown = cluster.coverage_breakdown or {}
    return int(breakdown.get("unique_original_count") or 0)


def _paginate_rrf_rows(
    matched_rows: list[Any],
    rrf_scores: dict[UUID, float],
    *,
    sort_mode: str,
    cursor: str | None,
    limit: int,
) -> tuple[list[Any], int, str | None]:
    """Sort RRF-matched cluster rows in the requested mode and apply keyset pagination."""
    if sort_mode == "relevance":
        scored_rows = [
            (round(rrf_scores[row[0].id], 12), row) for row in matched_rows
        ]
        scored_rows.sort(key=lambda item: (-item[0], str(item[1][0].id)))
        total_count = len(scored_rows)
        if cursor is not None:
            cur = _decode_cursor(cursor, "rrf")
            try:
                cur_score = float(cur["score"])
                cur_id = str(UUID(cur["id"]))
            except (KeyError, TypeError, ValueError) as exc:
                raise ApiException(
                    status_code=400,
                    code="INVALID_CURSOR",
                    message="Invalid RRF pagination cursor.",
                ) from exc
            scored_rows = [
                (sc, r)
                for sc, r in scored_rows
                if (sc < cur_score) or (sc == cur_score and str(r[0].id) > cur_id)
            ]
        has_more = len(scored_rows) > limit
        page_scored = scored_rows[:limit]
        next_cursor = (
            _encode_cursor(
                {
                    "mode": "rrf",
                    "score": page_scored[-1][0],
                    "id": str(page_scored[-1][1][0].id),
                }
            )
            if has_more and page_scored
            else None
        )
        return [r for _, r in page_scored], total_count, next_cursor

    cursor_mode = f"rrf_{sort_mode}"
    if sort_mode == "oldest":
        ordered = sorted(matched_rows, key=lambda r: (r[0].event_time, r[0].id))
    elif sort_mode == "newest":
        ordered = sorted(
            matched_rows, key=lambda r: (r[0].event_time, r[0].id), reverse=True
        )
    elif sort_mode == "corroboration":
        ordered = sorted(
            matched_rows,
            key=lambda r: (r[0].corroboration_index, r[0].event_time, r[0].id),
            reverse=True,
        )
    else:  # "sources"
        ordered = sorted(
            matched_rows,
            key=lambda r: (
                _cluster_sources_count(r[0]),
                r[0].corroboration_index,
                r[0].event_time,
                r[0].id,
            ),
            reverse=True,
        )

    total_count = len(ordered)
    if cursor is not None:
        cur = _decode_cursor(cursor, cursor_mode)
        try:
            cur_ts = datetime.fromisoformat(str(cur["ts"]))
            cur_uuid = UUID(str(cur["id"]))
            cur_corr = (
                Decimal(str(cur["corr"]))
                if sort_mode in ("corroboration", "sources")
                else None
            )
            cur_sources = int(cur["sources"]) if sort_mode == "sources" else None
        except (KeyError, TypeError, ValueError) as exc:
            raise ApiException(
                status_code=400,
                code="INVALID_CURSOR",
                message="Invalid pagination cursor.",
            ) from exc

        if sort_mode == "oldest":
            ordered = [
                r for r in ordered if (r[0].event_time, r[0].id) > (cur_ts, cur_uuid)
            ]
        elif sort_mode == "newest":
            ordered = [
                r for r in ordered if (r[0].event_time, r[0].id) < (cur_ts, cur_uuid)
            ]
        elif sort_mode == "corroboration":
            assert cur_corr is not None
            ordered = [
                r
                for r in ordered
                if (r[0].corroboration_index, r[0].event_time, r[0].id)
                < (cur_corr, cur_ts, cur_uuid)
            ]
        else:
            assert cur_sources is not None and cur_corr is not None
            ordered = [
                r
                for r in ordered
                if (
                    _cluster_sources_count(r[0]),
                    r[0].corroboration_index,
                    r[0].event_time,
                    r[0].id,
                )
                < (cur_sources, cur_corr, cur_ts, cur_uuid)
            ]

    has_more = len(ordered) > limit
    page_rows = ordered[:limit]
    if has_more and page_rows:
        last_cluster: NewsCluster = page_rows[-1][0]
        payload: dict[str, Any] = {
            "mode": cursor_mode,
            "ts": last_cluster.event_time.isoformat(),
            "id": str(last_cluster.id),
        }
        if sort_mode in ("corroboration", "sources"):
            payload["corr"] = str(last_cluster.corroboration_index)
        if sort_mode == "sources":
            payload["sources"] = _cluster_sources_count(last_cluster)
        next_cursor: str | None = _encode_cursor(payload)
    else:
        next_cursor = None
    return page_rows, total_count, next_cursor


def _apply_sql_sort_and_cursor(
    stmt: Any,
    *,
    cursor_mode: str,
    cursor: str | None,
) -> Any:
    """Apply keyset cursor WHERE filter and ORDER BY for non-search SQL queries."""
    sources_expr = coverage_count_expr("unique_original_count")

    if cursor is not None:
        cur = _decode_cursor(cursor, cursor_mode)
        try:
            cur_ts = datetime.fromisoformat(str(cur["ts"]))
            cur_uuid = UUID(str(cur["id"]))
            cur_corr = (
                Decimal(str(cur["corr"]))
                if cursor_mode in ("local_corr", "sources")
                else None
            )
            cur_sources = int(cur["sources"]) if cursor_mode == "sources" else None
        except (KeyError, TypeError, ValueError) as exc:
            raise ApiException(
                status_code=400,
                code="INVALID_CURSOR",
                message="Invalid pagination cursor.",
            ) from exc

        if cursor_mode == "sources":
            assert cur_sources is not None and cur_corr is not None
            stmt = stmt.where(
                or_(
                    sources_expr < cur_sources,
                    and_(
                        sources_expr == cur_sources,
                        or_(
                            NewsCluster.corroboration_index < cur_corr,
                            and_(
                                NewsCluster.corroboration_index == cur_corr,
                                or_(
                                    NewsCluster.event_time < cur_ts,
                                    and_(
                                        NewsCluster.event_time == cur_ts,
                                        NewsCluster.id < cur_uuid,
                                    ),
                                ),
                            ),
                        ),
                    ),
                )
            )
        elif cursor_mode == "local_corr":
            assert cur_corr is not None
            stmt = stmt.where(
                or_(
                    NewsCluster.corroboration_index < cur_corr,
                    and_(
                        NewsCluster.corroboration_index == cur_corr,
                        or_(
                            NewsCluster.event_time < cur_ts,
                            and_(
                                NewsCluster.event_time == cur_ts,
                                NewsCluster.id < cur_uuid,
                            ),
                        ),
                    ),
                )
            )
        elif cursor_mode == "asc":
            stmt = stmt.where(
                or_(
                    NewsCluster.event_time > cur_ts,
                    and_(NewsCluster.event_time == cur_ts, NewsCluster.id > cur_uuid),
                )
            )
        else:  # "desc"
            stmt = stmt.where(
                or_(
                    NewsCluster.event_time < cur_ts,
                    and_(NewsCluster.event_time == cur_ts, NewsCluster.id < cur_uuid),
                )
            )

    if cursor_mode == "sources":
        return stmt.order_by(
            sources_expr.desc(),
            NewsCluster.corroboration_index.desc(),
            NewsCluster.event_time.desc(),
            NewsCluster.id.desc(),
        )
    if cursor_mode == "local_corr":
        return stmt.order_by(
            NewsCluster.corroboration_index.desc(),
            NewsCluster.event_time.desc(),
            NewsCluster.id.desc(),
        )
    if cursor_mode == "asc":
        return stmt.order_by(NewsCluster.event_time.asc(), NewsCluster.id.asc())
    return stmt.order_by(NewsCluster.event_time.desc(), NewsCluster.id.desc())


@router.get("")
async def list_news_clusters(
    request: Request,
    precision: str | None = Query(default=None),
    date: str | None = Query(default=None),
    from_raw: str | None = Query(default=None, alias="from"),
    to_raw: str | None = Query(default=None, alias="to"),
    all_dates: bool = Query(default=False),
    division_id: str | None = Query(default=None),
    district_id: str | None = Query(default=None),
    upazila_id: str | None = Query(default=None),
    include_mentioned_districts: bool = Query(default=False),
    exclude_national: bool = Query(default=False),
    category: str | None = Query(default=None),
    content_type: str | None = Query(default=None),
    min_corroboration: float | None = Query(default=None, ge=0.0, le=100.0),
    min_sources: int | None = Query(default=None, ge=1, le=100),
    coverage_scope: str | None = Query(default=None),
    local_only: bool = Query(default=False),
    travel_alerts_only: bool = Query(default=False),
    developing_only: bool = Query(default=False),
    language: str | None = Query(default=None),
    outlet_id: str | None = Query(default=None),
    q: str | None = Query(default=None),
    sort: str | None = Query(default=None),
    limit: int = Query(default=20, ge=1, le=50),
    cursor: str | None = Query(default=None),
    session: AsyncSession = Depends(get_db),
) -> Response:
    """List National or filtered Portal clusters with keyset pagination and hybrid RRF search."""
    parsed = parse_cluster_filters(
        precision=precision,
        category=category,
        content_type=content_type,
        date_raw=date,
        from_raw=from_raw,
        to_raw=to_raw,
        all_dates=all_dates,
        division_id=division_id,
        district_id=district_id,
        upazila_id=upazila_id,
        include_mentioned_districts=include_mentioned_districts,
        exclude_national=exclude_national,
        min_corroboration=min_corroboration,
        min_sources=min_sources,
        coverage_scope=coverage_scope,
        local_only=local_only,
        travel_alerts_only=travel_alerts_only,
        developing_only=developing_only,
        language=language,
        outlet_id=outlet_id,
        q=q,
        sort=sort,
    )
    today = today_bst()
    start_dt, end_dt, response_date = resolve_date_bounds(parsed, today=today)

    clusters_cache = getattr(request.app.state, "clusters_cache", None)
    cache_key = (parsed, today.isoformat(), limit, cursor)
    if clusters_cache is not None:
        cached = clusters_cache.get(cache_key)
        if cached is not None:
            body_bytes, etag = cached
            return etag_response_from_bytes(
                body_bytes,
                request,
                etag=etag,
                extra_headers=_CLUSTER_CACHE_HEADERS,
            )

    conditions = build_sqlalchemy_conditions(parsed, start_dt=start_dt, end_dt=end_dt)

    if parsed.q is not None:
        pre_filter = to_search_pre_filter(parsed, start_dt=start_dt, end_dt=end_dt)
        rrf_scores = await _compute_rrf_scores(session, parsed.q, filters=pre_filter)
        if not rrf_scores:
            payload = NewsClusterListResponse(
                date=response_date,
                timezone="Asia/Dhaka",
                total_count=0,
                next_cursor=None,
                items=[],
            )
            body_bytes = payload.model_dump_json().encode("utf-8")
            etag = compute_etag(body_bytes)
            if clusters_cache is not None:
                clusters_cache[cache_key] = (body_bytes, etag)
            return etag_response_from_bytes(
                body_bytes,
                request,
                etag=etag,
                extra_headers=_CLUSTER_CACHE_HEADERS,
            )

        conditions.append(NewsCluster.id.in_(list(rrf_scores.keys())))
        stmt = cluster_detail_select().where(*conditions)
        matched_rows = list((await session.execute(stmt)).all())
        effective_sort = parsed.sort or "relevance"
        page_rows, total_count, next_cursor = _paginate_rrf_rows(
            matched_rows,
            rrf_scores,
            sort_mode=effective_sort,
            cursor=cursor,
            limit=limit,
        )
        items = await hydrate_pin_details(session, page_rows)
    else:
        count_stmt = select(func.count(NewsCluster.id)).where(*conditions)
        total_count = int((await session.execute(count_stmt)).scalar_one())

        effective_local_only = (
            parsed.local_only or parsed.coverage_scope == "local_only"
        )
        if parsed.sort is None:
            if effective_local_only:
                effective_sort = "corroboration"
            elif parsed.precisions == ("National",) and parsed.date is not None:
                effective_sort = "oldest"
            else:
                effective_sort = "newest"
        elif parsed.sort == "relevance":
            effective_sort = "newest"
        else:
            effective_sort = parsed.sort

        mode_map = {
            "newest": "desc",
            "oldest": "asc",
            "corroboration": "local_corr",
            "sources": "sources",
        }
        cursor_mode = mode_map[effective_sort]

        stmt = _apply_sql_sort_and_cursor(
            cluster_detail_select().where(*conditions),
            cursor_mode=cursor_mode,
            cursor=cursor,
        )
        rows = list((await session.execute(stmt.limit(limit + 1))).all())
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        if has_more and page_rows:
            last_cluster: NewsCluster = page_rows[-1][0]
            cursor_payload: dict[str, Any] = {
                "mode": cursor_mode,
                "ts": last_cluster.event_time.isoformat(),
                "id": str(last_cluster.id),
            }
            if cursor_mode in ("local_corr", "sources"):
                cursor_payload["corr"] = str(last_cluster.corroboration_index)
            if cursor_mode == "sources":
                cursor_payload["sources"] = _cluster_sources_count(last_cluster)
            next_cursor = _encode_cursor(cursor_payload)
        else:
            next_cursor = None
        items = await hydrate_pin_details(session, page_rows)

    payload = NewsClusterListResponse(
        date=response_date,
        timezone="Asia/Dhaka",
        total_count=total_count,
        next_cursor=next_cursor,
        items=items,
    )
    body_bytes = payload.model_dump_json().encode("utf-8")
    etag = compute_etag(body_bytes)
    if clusters_cache is not None:
        clusters_cache[cache_key] = (body_bytes, etag)
    return etag_response_from_bytes(
        body_bytes,
        request,
        etag=etag,
        extra_headers=_CLUSTER_CACHE_HEADERS,
    )


def _to_related_summary(
    cluster: NewsCluster, dist_en: str | None, dist_bn: str | None
) -> RelatedClusterSummary:
    return RelatedClusterSummary(
        id=str(cluster.id),
        headline_en=cluster.headline_en,
        headline_bn=cluster.headline_bn,
        event_time=to_bst_iso(cluster.event_time),
        corroboration_index=float(cluster.corroboration_index),
        location_precision=cluster.location_precision,  # type: ignore[arg-type]
        district_name_en=dist_en,
        district_name_bn=dist_bn,
    )


def _format_evidence_time(raw: str) -> str:
    try:
        return to_bst_iso(datetime.fromisoformat(raw))
    except ValueError:
        return raw


_THREAD_MAX_ANCESTOR_HOPS = 10
_THREAD_MAX_CLUSTERS = 25


async def _load_thread_clusters(
    session: AsyncSession,
    cluster: NewsCluster,
) -> list[RelatedClusterSummary]:
    """Return chronologically ordered connected story thread, or [] if standalone."""
    discovered_ids: set[UUID] = {cluster.id}
    curr_parent: UUID | None = cluster.parent_cluster_id
    seen_ancestors: set[UUID] = {cluster.id}

    for _ in range(_THREAD_MAX_ANCESTOR_HOPS):
        if curr_parent is None or curr_parent in seen_ancestors:
            break
        seen_ancestors.add(curr_parent)
        parent_row = (
            await session.execute(
                select(NewsCluster.id, NewsCluster.parent_cluster_id).where(
                    NewsCluster.id == curr_parent
                )
            )
        ).first()
        if parent_row is None:
            break
        discovered_ids.add(parent_row[0])
        curr_parent = parent_row[1]

    frontier: set[UUID] = set(discovered_ids)
    while frontier and len(discovered_ids) < _THREAD_MAX_CLUSTERS:
        remaining = _THREAD_MAX_CLUSTERS - len(discovered_ids)
        child_ids = list(
            (
                await session.execute(
                    select(NewsCluster.id)
                    .where(
                        NewsCluster.parent_cluster_id.in_(frontier),
                        ~NewsCluster.id.in_(discovered_ids),
                    )
                    .order_by(NewsCluster.event_time.asc(), NewsCluster.id.asc())
                    .limit(remaining)
                )
            )
            .scalars()
            .all()
        )
        if not child_ids:
            break
        discovered_ids.update(child_ids)
        frontier = set(child_ids)

    if cluster.developing_event_id is not None and len(discovered_ids) < _THREAD_MAX_CLUSTERS:
        remaining = _THREAD_MAX_CLUSTERS - len(discovered_ids)
        sibling_ids = list(
            (
                await session.execute(
                    select(NewsCluster.id)
                    .where(
                        NewsCluster.developing_event_id == cluster.developing_event_id,
                        ~NewsCluster.id.in_(discovered_ids),
                    )
                    .order_by(NewsCluster.event_time.asc(), NewsCluster.id.asc())
                    .limit(remaining)
                )
            )
            .scalars()
            .all()
        )
        discovered_ids.update(sibling_ids)

    if len(discovered_ids) <= 1:
        return []

    thread_res = await session.execute(
        select(NewsCluster, District.name_en, District.name_bn)
        .outerjoin(District, NewsCluster.district_id == District.id)
        .where(NewsCluster.id.in_(discovered_ids))
        .order_by(NewsCluster.event_time.asc(), NewsCluster.id.asc())
    )
    return [
        _to_related_summary(t_cl, t_dist_en, t_dist_bn)
        for t_cl, t_dist_en, t_dist_bn in thread_res.all()
    ]


@router.get("/{cluster_id}/trace")
async def get_cluster_trace(
    cluster_id: str,
    request: Request,
    session: AsyncSession = Depends(get_db),
) -> Response:
    """Return full Event Traceback payload (ClusterTraceResponse) for the Portal."""
    cid = parse_uuid(cluster_id)
    requested_key = str(cid)
    trace_cache = getattr(request.app.state, "cluster_trace_cache", None)
    if trace_cache is not None:
        cached = trace_cache.get(requested_key)
        if cached is not None:
            body_bytes, etag = cached
            return etag_response_from_bytes(
                body_bytes,
                request,
                etag=etag,
                extra_headers=_CLUSTER_CACHE_HEADERS,
            )

    row = (
        await session.execute(cluster_detail_select().where(NewsCluster.id == cid))
    ).first()
    if row is None:
        resolved_cid = await resolve_merged_cluster_id(session, cid)
        if resolved_cid != cid:
            cid = resolved_cid
            row = (
                await session.execute(cluster_detail_select().where(NewsCluster.id == cid))
            ).first()
    if row is None:
        raise ApiException(
            status_code=404,
            code="CLUSTER_NOT_FOUND",
            message="No news cluster found for the given ID.",
        )

    cluster: NewsCluster = row[0]
    cluster_detail = (await hydrate_pin_details(session, [row]))[0]

    fact_attributions_detailed: list[TraceFactAttribution] = []
    for raw_fa in cluster.fact_attributions:
        evidence_items = [
            TraceEvidenceQuote(
                article_id=str(ev["article_id"]),
                outlet_id=ev["outlet_id"],
                outlet_name_en=ev["outlet_name_en"],
                outlet_name_bn=ev["outlet_name_bn"],
                outlet_scope=ev.get("outlet_scope") or "local",
                verbatim_quote=ev["verbatim_quote"],
                article_url=ev["article_url"],
                published_time=_format_evidence_time(str(ev["published_time"])),
            )
            for ev in raw_fa.get("evidence", [])
        ]
        fact_attributions_detailed.append(
            TraceFactAttribution(
                claim_en=raw_fa["claim_en"],
                claim_bn=raw_fa["claim_bn"],
                outlet_ids=list(raw_fa.get("outlet_ids", [])),
                evidence=evidence_items,
            )
        )

    rev_rows: list[ClusterRevision] = await list_cluster_revisions(session, cid)
    revisions = [
        ClusterRevisionItem(
            revision_no=rev.revision_no,
            created_at=to_bst_iso(rev.created_at),
            trigger_article_ids=[str(aid) for aid in rev.trigger_article_ids],
            what_changed_en=rev.what_changed_en,
            what_changed_bn=rev.what_changed_bn,
            headline_en=rev.headline_en,
            headline_bn=rev.headline_bn,
            summary_en=rev.summary_en,
            summary_bn=rev.summary_bn,
            corroboration_index=float(rev.corroboration_index),
            coverage_breakdown=CoverageBreakdown(**rev.coverage_breakdown),
            fact_attributions=[
                {
                    "claim_en": fa["claim_en"],
                    "claim_bn": fa["claim_bn"],
                    "outlet_ids": list(fa.get("outlet_ids", [])),
                }
                for fa in rev.fact_attributions
            ],
        )
        for rev in rev_rows
    ]

    all_art_res = await session.execute(
        select(NewsArticle, Outlet)
        .join(Outlet, NewsArticle.outlet_id == Outlet.id)
        .where(NewsArticle.cluster_id == cid)
        .order_by(NewsArticle.published_time.asc(), NewsArticle.id.asc())
    )
    all_articles = [
        TraceArticleItem(
            id=str(art.id),
            outlet_id=outlet.id,
            outlet_name_en=outlet.name_en,
            outlet_name_bn=outlet.name_bn,
            outlet_scope=outlet.scope,  # type: ignore[arg-type]
            language=art.language,  # type: ignore[arg-type]
            title=art.title,
            url=art.url,
            published_time=to_bst_iso(art.published_time),
            is_wire_duplicate=art.is_wire_duplicate,
            duplicate_of_article_id=(
                str(art.duplicate_of_article_id)
                if art.duplicate_of_article_id is not None
                else None
            ),
        )
        for art, outlet in all_art_res.all()
    ]

    parent_cluster: RelatedClusterSummary | None = None
    if cluster.parent_cluster_id is not None:
        parent_row = (
            await session.execute(
                select(NewsCluster, District.name_en, District.name_bn)
                .outerjoin(District, NewsCluster.district_id == District.id)
                .where(NewsCluster.id == cluster.parent_cluster_id)
            )
        ).first()
        if parent_row is not None:
            parent_cluster = _to_related_summary(
                parent_row[0], parent_row[1], parent_row[2]
            )

    followup_res = await session.execute(
        select(NewsCluster, District.name_en, District.name_bn)
        .outerjoin(District, NewsCluster.district_id == District.id)
        .where(NewsCluster.parent_cluster_id == cid)
        .order_by(NewsCluster.event_time.asc(), NewsCluster.id.asc())
    )
    followup_clusters = [
        _to_related_summary(f_cl, f_dist_en, f_dist_bn)
        for f_cl, f_dist_en, f_dist_bn in followup_res.all()
    ]

    developing_event: RelatedDevelopingEventSummary | None = None
    if cluster.developing_event_id is not None:
        dev_ev = (
            await session.execute(
                select(DevelopingEvent).where(
                    DevelopingEvent.id == cluster.developing_event_id
                )
            )
        ).scalar_one_or_none()
        if dev_ev is not None:
            developing_event = RelatedDevelopingEventSummary(
                id=str(dev_ev.id),
                status=dev_ev.status,  # type: ignore[arg-type]
                sensitivity_tier=dev_ev.sensitivity_tier,  # type: ignore[arg-type]
                title_en=dev_ev.title_en,
                title_bn=dev_ev.title_bn,
                cluster_count=int(dev_ev.cluster_count),
                distinct_bst_days=int(dev_ev.distinct_bst_days),
            )

    thread_clusters = await _load_thread_clusters(session, cluster)

    trace_payload = ClusterTraceResponse(
        cluster=cluster_detail,
        fact_attributions_detailed=fact_attributions_detailed,
        revisions=revisions,
        all_articles=all_articles,
        parent_cluster=parent_cluster,
        followup_clusters=followup_clusters,
        thread_clusters=thread_clusters,
        developing_event=developing_event,
    )
    body_bytes = trace_payload.model_dump_json().encode("utf-8")
    etag = compute_etag(body_bytes)
    if trace_cache is not None:
        trace_cache[requested_key] = (body_bytes, etag)
        resolved_key = str(cid)
        if resolved_key != requested_key:
            trace_cache[resolved_key] = (body_bytes, etag)
    return etag_response_from_bytes(
        body_bytes,
        request,
        etag=etag,
        extra_headers=_CLUSTER_CACHE_HEADERS,
    )
