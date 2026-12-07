"""News cluster listing, hybrid RRF search, and Event Traceback endpoints."""

import base64
import binascii
import json
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, get_args
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, Response
from sqlalchemy import and_, func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.api import (
    BST,
    ApiException,
    build_etag_json_response,
    cluster_detail_select,
    hydrate_pin_details,
    parse_bst_date,
    parse_uuid,
    to_bst_iso,
    today_bst,
)
from app.db.models import ClusterRevision, District, NewsArticle, NewsCluster, Outlet
from app.db.repositories import list_cluster_revisions, resolve_merged_cluster_id
from app.db.session import get_db
from app.pipeline.normalize import normalize_bangla
from app.schemas.map_contract import (
    LocationPrecision,
    NewsCategory,
    NewsClusterListResponse,
    SourceTierBreakdown,
)
from app.schemas.portal_api import (
    ClusterRevisionItem,
    ClusterTraceResponse,
    RelatedClusterSummary,
    TraceArticleItem,
    TraceEvidenceQuote,
    TraceFactAttribution,
)

router = APIRouter(prefix="/api/v1/news/clusters", tags=["clusters"])

_VALID_PRECISIONS = set(get_args(LocationPrecision))
_VALID_CATEGORIES = set(get_args(NewsCategory))
_VALID_CONTENT_TYPES = {"news", "opinion", "editorial", "feature", "analysis"}
_RRF_K = 60


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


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


async def _compute_rrf_scores(session: AsyncSession, query_text: str) -> dict[UUID, float]:
    """Fuse ParadeDB BM25, pg_trgm similarity, and gazetteer/outlet matches via RRF (k=60)."""
    q_raw = query_text.strip()
    q_norm = normalize_bangla(q_raw)
    pat_raw = f"%{_escape_like(q_raw)}%"
    pat_norm = f"%{_escape_like(q_norm)}%"

    scores: dict[UUID, float] = {}

    def _add_ranked(rows: list[Any]) -> None:
        for rank, row in enumerate(rows, start=1):
            cid = row[0] if isinstance(row[0], UUID) else UUID(str(row[0]))
            scores[cid] = scores.get(cid, 0.0) + (1.0 / (_RRF_K + rank))

    # 1. ParadeDB BM25 (safe pdb.match across all 4 text columns)
    try:
        bm25_res = await session.execute(
            text(
                """
                SELECT id, pdb.score(id) AS score
                FROM news_clusters
                WHERE headline_en @@@ pdb.match(:q_raw, conjunction_mode => false)
                   OR headline_bn @@@ pdb.match(:q_raw, conjunction_mode => false)
                   OR summary_en @@@ pdb.match(:q_raw, conjunction_mode => false)
                   OR summary_bn @@@ pdb.match(:q_raw, conjunction_mode => false)
                   OR headline_bn @@@ pdb.match(:q_norm, conjunction_mode => false)
                   OR summary_bn @@@ pdb.match(:q_norm, conjunction_mode => false)
                ORDER BY score DESC, id ASC
                LIMIT 200
                """
            ),
            {"q_raw": q_raw, "q_norm": q_norm},
        )
        _add_ranked(list(bm25_res.all()))
    except Exception:
        await session.rollback()

    # 2. pg_trgm word_similarity on concatenated bilingual title + summary expression
    doc_expr = "headline_en || ' ' || headline_bn || ' ' || summary_en || ' ' || summary_bn"
    trgm_res = await session.execute(
        text(
            f"""
            SELECT id,
                   GREATEST(
                       word_similarity(:q_raw, {doc_expr}),
                       word_similarity(:q_norm, {doc_expr})
                   ) AS sim
            FROM news_clusters
            WHERE word_similarity(:q_raw, {doc_expr}) >= 0.30
               OR word_similarity(:q_norm, {doc_expr}) >= 0.30
            ORDER BY sim DESC, id ASC
            LIMIT 200
            """
        ),
        {"q_raw": q_raw, "q_norm": q_norm},
    )
    _add_ranked(list(trgm_res.all()))

    # 3. Gazetteer (division/district/upazila/landmark) + Outlet matches
    entity_res = await session.execute(
        text(
            """
            SELECT cid, best_match, event_time
            FROM (
                SELECT nc.id AS cid,
                       nc.event_time,
                       MIN(
                           CASE
                               WHEN lower(COALESCE(d.name_en, '')) = lower(:q_raw)
                                 OR COALESCE(d.name_bn_norm, '') = :q_norm
                                 OR lower(COALESCE(u.name_en, '')) = lower(:q_raw)
                                 OR COALESCE(u.name_bn_norm, '') = :q_norm
                                 OR lower(COALESCE(o.name_en, '')) = lower(:q_raw)
                                 OR COALESCE(o.name_bn, '') = :q_norm
                                 OR lower(COALESCE(o.id, '')) = lower(:q_raw)
                               THEN 1
                               ELSE 2
                           END
                       ) AS best_match
                FROM news_clusters nc
                LEFT JOIN districts d ON nc.district_id = d.id
                LEFT JOIN divisions dv ON d.division_id = dv.id
                LEFT JOIN upazilas u ON nc.upazila_id = u.id
                LEFT JOIN news_articles na ON na.cluster_id = nc.id
                LEFT JOIN outlets o ON na.outlet_id = o.id
                WHERE d.name_en ILIKE :pat_raw ESCAPE '\\'
                   OR d.name_bn_norm ILIKE :pat_norm ESCAPE '\\'
                   OR dv.name_en ILIKE :pat_raw ESCAPE '\\'
                   OR dv.name_bn_norm ILIKE :pat_norm ESCAPE '\\'
                   OR u.name_en ILIKE :pat_raw ESCAPE '\\'
                   OR u.name_bn_norm ILIKE :pat_norm ESCAPE '\\'
                   OR nc.resolved_landmark ILIKE :pat_raw ESCAPE '\\'
                   OR o.id ILIKE :pat_raw ESCAPE '\\'
                   OR o.name_en ILIKE :pat_raw ESCAPE '\\'
                   OR o.name_bn ILIKE :pat_norm ESCAPE '\\'
                GROUP BY nc.id, nc.event_time
            ) matched
            ORDER BY best_match ASC, event_time DESC, cid ASC
            LIMIT 200
            """
        ),
        {
            "q_raw": q_raw,
            "q_norm": q_norm,
            "pat_raw": pat_raw,
            "pat_norm": pat_norm,
        },
    )
    _add_ranked(list(entity_res.all()))

    return scores


@router.get("")
async def list_news_clusters(
    request: Request,
    precision: str | None = Query(default=None),
    date: str | None = Query(default=None),
    division_id: str | None = Query(default=None),
    district_id: str | None = Query(default=None),
    upazila_id: str | None = Query(default=None),
    category: str | None = Query(default=None),
    content_type: str | None = Query(default=None),
    min_trust_score: float | None = Query(default=None, ge=0.0, le=100.0),
    travel_alerts_only: bool = Query(default=False),
    q: str | None = Query(default=None),
    limit: int = Query(default=20, ge=1, le=50),
    cursor: str | None = Query(default=None),
    session: AsyncSession = Depends(get_db),
) -> Response:
    """List National or filtered Portal clusters with keyset pagination and hybrid RRF search."""
    if precision is not None and precision not in _VALID_PRECISIONS:
        raise ApiException(
            status_code=400,
            code="INVALID_PARAMETER",
            message=f"Invalid precision '{precision}'.",
        )
    if category is not None and category not in _VALID_CATEGORIES:
        raise ApiException(
            status_code=400,
            code="INVALID_PARAMETER",
            message=f"Invalid category '{category}'.",
        )
    if content_type is not None and content_type not in _VALID_CONTENT_TYPES:
        raise ApiException(
            status_code=400,
            code="INVALID_PARAMETER",
            message=f"Invalid content_type '{content_type}'.",
        )

    parsed_date = parse_bst_date(date, default_today=False)
    today = today_bst()
    if precision == "National" and parsed_date is None:
        filter_date = today
        response_date = today.isoformat()
    elif parsed_date is not None:
        filter_date = parsed_date
        response_date = parsed_date.isoformat()
    else:
        filter_date = None
        response_date = today.isoformat()

    conditions: list[Any] = []
    if precision is not None:
        conditions.append(NewsCluster.location_precision == precision)
    if filter_date is not None:
        day_start = datetime(
            filter_date.year, filter_date.month, filter_date.day, 0, 0, 0, tzinfo=BST
        )
        day_end = day_start + timedelta(days=1)
        conditions.append(NewsCluster.event_time >= day_start)
        conditions.append(NewsCluster.event_time < day_end)
    if division_id is not None and division_id.strip():
        conditions.append(District.division_id == division_id.strip())
    if district_id is not None and district_id.strip():
        conditions.append(NewsCluster.district_id == district_id.strip())
    if upazila_id is not None and upazila_id.strip():
        conditions.append(NewsCluster.upazila_id == upazila_id.strip())
    if category is not None:
        conditions.append(NewsCluster.category == category)
    if content_type is not None:
        conditions.append(NewsCluster.content_type == content_type)
    elif precision == "National":
        # Contract v2.1 §2: Map National News Banner emits factual news events only.
        conditions.append(NewsCluster.content_type == "news")
    if min_trust_score is not None:
        conditions.append(NewsCluster.trust_score >= Decimal(str(min_trust_score)))
    if travel_alerts_only:
        conditions.append(NewsCluster.is_travel_alert.is_(True))

    query_text = q.strip() if q and q.strip() else None

    if query_text is not None:
        rrf_scores = await _compute_rrf_scores(session, query_text)
        if not rrf_scores:
            payload = NewsClusterListResponse(
                date=response_date,
                timezone="Asia/Dhaka",
                total_count=0,
                next_cursor=None,
                items=[],
            )
            return build_etag_json_response(payload, request)

        conditions.append(NewsCluster.id.in_(list(rrf_scores.keys())))
        stmt = cluster_detail_select().where(*conditions)
        matched_rows = list((await session.execute(stmt)).all())

        scored_rows = [
            (round(rrf_scores[row[0].id], 12), row)
            for row in matched_rows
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
        items = await hydrate_pin_details(session, [r for _, r in page_scored])
    else:
        count_stmt = (
            select(func.count(NewsCluster.id))
            .select_from(NewsCluster)
            .outerjoin(District, NewsCluster.district_id == District.id)
            .where(*conditions)
        )
        total_count = int((await session.execute(count_stmt)).scalar_one())

        sort_asc = precision == "National" and parsed_date is not None
        cursor_mode = "asc" if sort_asc else "desc"

        stmt = cluster_detail_select().where(*conditions)
        if cursor is not None:
            cur = _decode_cursor(cursor, cursor_mode)
            try:
                cur_ts = datetime.fromisoformat(str(cur["ts"]))
                cur_uuid = UUID(str(cur["id"]))
            except (KeyError, TypeError, ValueError) as exc:
                raise ApiException(
                    status_code=400,
                    code="INVALID_CURSOR",
                    message="Invalid pagination cursor.",
                ) from exc
            if sort_asc:
                stmt = stmt.where(
                    or_(
                        NewsCluster.event_time > cur_ts,
                        and_(NewsCluster.event_time == cur_ts, NewsCluster.id > cur_uuid),
                    )
                )
            else:
                stmt = stmt.where(
                    or_(
                        NewsCluster.event_time < cur_ts,
                        and_(NewsCluster.event_time == cur_ts, NewsCluster.id < cur_uuid),
                    )
                )

        if sort_asc:
            stmt = stmt.order_by(NewsCluster.event_time.asc(), NewsCluster.id.asc())
        else:
            stmt = stmt.order_by(NewsCluster.event_time.desc(), NewsCluster.id.desc())

        rows = list((await session.execute(stmt.limit(limit + 1))).all())
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        next_cursor = (
            _encode_cursor(
                {
                    "mode": cursor_mode,
                    "ts": page_rows[-1][0].event_time.isoformat(),
                    "id": str(page_rows[-1][0].id),
                }
            )
            if has_more and page_rows
            else None
        )
        items = await hydrate_pin_details(session, page_rows)

    payload = NewsClusterListResponse(
        date=response_date,
        timezone="Asia/Dhaka",
        total_count=total_count,
        next_cursor=next_cursor,
        items=items,
    )
    return build_etag_json_response(payload, request)


def _to_related_summary(
    cluster: NewsCluster, dist_en: str | None, dist_bn: str | None
) -> RelatedClusterSummary:
    return RelatedClusterSummary(
        id=str(cluster.id),
        headline_en=cluster.headline_en,
        headline_bn=cluster.headline_bn,
        event_time=to_bst_iso(cluster.event_time),
        trust_score=float(cluster.trust_score),
        location_precision=cluster.location_precision,  # type: ignore[arg-type]
        district_name_en=dist_en,
        district_name_bn=dist_bn,
    )


def _format_evidence_time(raw: str) -> str:
    try:
        return to_bst_iso(datetime.fromisoformat(raw))
    except ValueError:
        return raw


@router.get("/{cluster_id}/trace")
async def get_cluster_trace(
    cluster_id: str,
    request: Request,
    session: AsyncSession = Depends(get_db),
) -> Response:
    """Return full Event Traceback payload (ClusterTraceResponse) for the Portal."""
    cid = parse_uuid(cluster_id)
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
                tier=ev["tier"],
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
            trust_score=float(rev.trust_score),
            source_tier_breakdown=SourceTierBreakdown(**rev.source_tier_breakdown),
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
            tier=outlet.tier,  # type: ignore[arg-type]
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

    trace_payload = ClusterTraceResponse(
        cluster=cluster_detail,
        fact_attributions_detailed=fact_attributions_detailed,
        revisions=revisions,
        all_articles=all_articles,
        parent_cluster=parent_cluster,
        followup_clusters=followup_clusters,
    )
    return build_etag_json_response(trace_payload, request)
