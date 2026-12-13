"""Cached disjunctive facet counts and filter-options endpoints for the News Portal."""

from typing import Any

from fastapi import APIRouter, Depends, Query, Request, Response
from sqlalchemy import and_, case, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api import (
    ApiException,
    compute_etag,
    etag_response_from_bytes,
    today_bst,
)
from app.api.filter_query import (
    build_sqlalchemy_conditions,
    coverage_count_expr,
    parse_cluster_filters,
    resolve_date_bounds,
    to_search_pre_filter,
)
from app.api.search_engine import compute_rrf_scores
from app.db.models import District, NewsCluster, Outlet, Upazila
from app.db.session import get_db
from app.schemas.portal_api import (
    FacetBucket,
    FilterOptionOutlet,
    FilterOptionUpazila,
    NewsFacetsResponse,
    NewsFilterOptionsResponse,
)

router = APIRouter(prefix="/api/v1/news", tags=["filters"])


def _sum_case(predicate: Any) -> Any:
    return func.coalesce(func.sum(case((predicate, 1), else_=0)), 0)


def _buckets_from_rows(rows: list[Any]) -> list[FacetBucket]:
    return [
        FacetBucket(value=str(val), count=int(cnt))
        for val, cnt in rows
        if val is not None and int(cnt) > 0
    ]


@router.get("/facets")
async def get_news_facets(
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
    session: AsyncSession = Depends(get_db),
) -> Response:
    """Return disjunctive facet counts and total matched clusters for active feed filters."""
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
        sort=None,
    )
    today = today_bst()
    start_dt, end_dt, _ = resolve_date_bounds(parsed, today=today)

    cache = getattr(request.app.state, "facets_cache", None)
    cache_key = (parsed, today.isoformat())
    if cache is not None:
        cached = cache.get(cache_key)
        if cached is not None:
            body_bytes, etag = cached
            return etag_response_from_bytes(
                body_bytes,
                request,
                etag=etag,
                extra_headers={"Cache-Control": "public, max-age=30"},
            )

    rrf_clause: Any | None = None
    if parsed.q is not None:
        pre_filter = to_search_pre_filter(parsed, start_dt=start_dt, end_dt=end_dt)
        rrf_scores = await compute_rrf_scores(
            session,
            [parsed.q],
            filters=pre_filter,
            per_retriever_limit=200,
            score_precision=12,
        )
        rrf_ids = list(rrf_scores.keys())
        if not rrf_ids:
            empty_payload = NewsFacetsResponse(
                total_count=0,
                categories=[],
                divisions=[],
                precisions=[],
                content_types=[],
                languages=[],
                coverage_scopes=[],
            )
            body_bytes = empty_payload.model_dump_json().encode("utf-8")
            etag = compute_etag(body_bytes)
            if cache is not None:
                cache[cache_key] = (body_bytes, etag)
            return etag_response_from_bytes(
                body_bytes,
                request,
                etag=etag,
                extra_headers={"Cache-Control": "public, max-age=30"},
            )
        rrf_clause = NewsCluster.id.in_(rrf_ids)

    def _conds(skip_dimension: str | None) -> list[Any]:
        conds = build_sqlalchemy_conditions(
            parsed,
            start_dt=start_dt,
            end_dt=end_dt,
            skip_dimension=skip_dimension,
        )
        if rrf_clause is not None:
            conds.append(rrf_clause)
        return conds

    total_count = int(
        (
            await session.execute(
                select(func.count(NewsCluster.id)).where(*_conds(None))
            )
        ).scalar_one()
    )

    cat_rows = list(
        (
            await session.execute(
                select(NewsCluster.category, func.count(NewsCluster.id))
                .where(*_conds("category"))
                .group_by(NewsCluster.category)
                .order_by(func.count(NewsCluster.id).desc(), NewsCluster.category.asc())
            )
        ).all()
    )

    div_rows = list(
        (
            await session.execute(
                select(District.division_id, func.count(NewsCluster.id))
                .select_from(NewsCluster)
                .join(District, NewsCluster.district_id == District.id)
                .where(*_conds("division"))
                .group_by(District.division_id)
                .order_by(func.count(NewsCluster.id).desc(), District.division_id.asc())
            )
        ).all()
    )

    prec_rows = list(
        (
            await session.execute(
                select(NewsCluster.location_precision, func.count(NewsCluster.id))
                .where(*_conds("precision"))
                .group_by(NewsCluster.location_precision)
                .order_by(
                    func.count(NewsCluster.id).desc(),
                    NewsCluster.location_precision.asc(),
                )
            )
        ).all()
    )

    ct_rows = list(
        (
            await session.execute(
                select(NewsCluster.content_type, func.count(NewsCluster.id))
                .where(*_conds("content_type"))
                .group_by(NewsCluster.content_type)
                .order_by(
                    func.count(NewsCluster.id).desc(),
                    NewsCluster.content_type.asc(),
                )
            )
        ).all()
    )

    lang_row = (
        await session.execute(
            select(
                _sum_case(NewsCluster.cluster_languages.contains(["bn"])),
                _sum_case(NewsCluster.cluster_languages.contains(["en"])),
                _sum_case(NewsCluster.cluster_languages.contains(["bn", "en"])),
            ).where(*_conds("language"))
        )
    ).one()
    languages = [
        FacetBucket(value=val, count=int(cnt))
        for val, cnt in zip(("bn", "en", "bilingual"), lang_row, strict=True)
        if int(cnt) > 0
    ]

    intl_expr = coverage_count_expr("international_count")
    nat_expr = coverage_count_expr("national_count")
    loc_expr = coverage_count_expr("local_count")
    scope_row = (
        await session.execute(
            select(
                _sum_case(intl_expr > 0),
                _sum_case(nat_expr > 0),
                _sum_case(loc_expr > 0),
                _sum_case(and_(loc_expr > 0, nat_expr == 0, intl_expr == 0)),
            ).where(*_conds("coverage_scope"))
        )
    ).one()
    coverage_scopes = [
        FacetBucket(value=val, count=int(cnt))
        for val, cnt in zip(
            ("international", "national", "local", "local_only"),
            scope_row,
            strict=True,
        )
        if int(cnt) > 0
    ]

    payload = NewsFacetsResponse(
        total_count=total_count,
        categories=_buckets_from_rows(cat_rows),
        divisions=_buckets_from_rows(div_rows),
        precisions=_buckets_from_rows(prec_rows),
        content_types=_buckets_from_rows(ct_rows),
        languages=languages,
        coverage_scopes=coverage_scopes,
    )
    body_bytes = payload.model_dump_json().encode("utf-8")
    etag = compute_etag(body_bytes)
    if cache is not None:
        cache[cache_key] = (body_bytes, etag)
    return etag_response_from_bytes(
        body_bytes,
        request,
        etag=etag,
        extra_headers={"Cache-Control": "public, max-age=30"},
    )


@router.get("/filter-options")
async def get_news_filter_options(
    request: Request,
    district_id: str | None = Query(default=None),
    include_outlets: bool = Query(default=True),
    include_upazilas: bool = Query(default=False),
    session: AsyncSession = Depends(get_db),
) -> Response:
    """Return active outlets and optional per-district upazilas for portal filter pickers."""
    clean_district = district_id.strip() if district_id and district_id.strip() else None
    if clean_district is not None:
        dist_exists = (
            await session.execute(
                select(District.id).where(District.id == clean_district)
            )
        ).scalar_one_or_none()
        if dist_exists is None:
            raise ApiException(
                status_code=400,
                code="INVALID_PARAMETER",
                message=f"Unknown district_id '{clean_district}'.",
            )

    outlets: list[FilterOptionOutlet] = []
    if include_outlets:
        scope_order = case(
            (Outlet.scope == "international", 1),
            (Outlet.scope == "national", 2),
            else_=3,
        )
        outlet_rows = (
            await session.execute(
                select(Outlet)
                .where(Outlet.is_active.is_(True))
                .order_by(scope_order.asc(), Outlet.name_en.asc())
            )
        ).scalars().all()
        outlets = [
            FilterOptionOutlet(
                id=o.id,
                name_en=o.name_en,
                name_bn=o.name_bn,
                scope=o.scope,  # type: ignore[arg-type]
                language=o.language,  # type: ignore[arg-type]
                district_id=o.district_id,
            )
            for o in outlet_rows
        ]

    upazilas: list[FilterOptionUpazila] = []
    if clean_district is not None or include_upazilas:
        upz_stmt = select(Upazila).order_by(Upazila.name_en.asc())
        if clean_district is not None:
            upz_stmt = upz_stmt.where(Upazila.district_id == clean_district)
        upz_rows = (await session.execute(upz_stmt)).scalars().all()
        upazilas = [
            FilterOptionUpazila(
                id=u.id,
                district_id=u.district_id,
                division_id=u.division_id,
                type=u.type,  # type: ignore[arg-type]
                name_en=u.name_en,
                name_bn=u.name_bn,
            )
            for u in upz_rows
        ]

    payload = NewsFilterOptionsResponse(outlets=outlets, upazilas=upazilas)
    body_bytes = payload.model_dump_json().encode("utf-8")
    return etag_response_from_bytes(
        body_bytes,
        request,
        extra_headers={"Cache-Control": "public, max-age=300"},
    )
