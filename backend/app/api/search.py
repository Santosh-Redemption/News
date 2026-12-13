"""Cluster search endpoint (v2.4): GET /api/v1/news/search."""

import math
import re
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any, get_args

from fastapi import APIRouter, Depends, Query, Request, Response
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api import (
    BST,
    ApiException,
    cluster_detail_select,
    compute_etag,
    etag_response_from_bytes,
    hydrate_pin_details,
    to_bst_iso,
    today_bst,
)
from app.api.search_engine import SearchPreFilter, compute_rrf_scores
from app.db.models import District, Division, NewsCluster, Upazila
from app.db.session import get_db
from app.pipeline.normalize import normalize_bangla
from app.schemas.map_contract import (
    LanguageCode,
    LocationPrecision,
    NewsCategory,
    NewsSearchEcho,
    NewsSearchItem,
    NewsSearchResponse,
    NewsSearchSort,
)

router = APIRouter(prefix="/api/v1/news", tags=["search"])

_VALID_CATEGORIES: tuple[NewsCategory, ...] = get_args(NewsCategory)
_VALID_CATEGORY_SET = frozenset(_VALID_CATEGORIES)
_VALID_PRECISIONS: tuple[LocationPrecision, ...] = get_args(LocationPrecision)
_VALID_PRECISION_SET = frozenset(_VALID_PRECISIONS)
_VALID_LANGS: frozenset[str] = frozenset(("bn", "en"))
_VALID_SORTS: frozenset[str] = frozenset(("relevance", "recent"))

_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_INT_RE = re.compile(r"^[0-9]+$")


def _invalid_param(field: str, reason: str, message: str) -> ApiException:
    return ApiException(
        status_code=400,
        code="INVALID_PARAMETER",
        message=message,
        details={"field": field, "reason": reason},
    )


def _invalid_date(field: str, reason: str, message: str) -> ApiException:
    return ApiException(
        status_code=400,
        code="INVALID_DATE",
        message=message,
        details={"field": field, "reason": reason},
    )


def _detect_lang(text_norm: str) -> LanguageCode:
    for ch in text_norm:
        if "\u0980" <= ch <= "\u09ff":
            return "bn"
    return "en"


def _parse_search_date(raw: str, *, field: str, today: date) -> date:
    cleaned = raw.strip()
    if not _DATE_RE.match(cleaned):
        raise _invalid_date(
            field,
            "invalid_format",
            f"Invalid date '{raw}' for '{field}'. Expected YYYY-MM-DD in Asia/Dhaka.",
        )
    try:
        parsed = date.fromisoformat(cleaned)
    except ValueError as exc:
        raise _invalid_date(
            field,
            "invalid_format",
            f"Invalid calendar date '{raw}' for '{field}'. Expected YYYY-MM-DD.",
        ) from exc
    if parsed > today:
        raise _invalid_date(
            field,
            "future_date",
            f"Parameter '{field}' cannot be later than today ({today.isoformat()} BST).",
        )
    return parsed


def _parse_bool_param(raw: str | None, *, field: str, default: bool) -> bool:
    if raw is None:
        return default
    cleaned = raw.strip().lower()
    if not cleaned:
        raise _invalid_param(field, "blank", f"Parameter '{field}' cannot be blank.")
    if cleaned in ("true", "1"):
        return True
    if cleaned in ("false", "0"):
        return False
    raise _invalid_param(
        field,
        "invalid_format",
        f"Invalid boolean '{raw}' for '{field}'. Expected true or false.",
    )


def _parse_csv_enum(
    raw: str | None,
    *,
    field: str,
    valid_values: frozenset[str],
    default: list[Any],
) -> list[Any]:
    if raw is None:
        return list(default)
    cleaned = raw.strip()
    if not cleaned:
        raise _invalid_param(field, "blank", f"Parameter '{field}' cannot be blank.")
    out: list[str] = []
    seen: set[str] = set()
    for part in cleaned.split(","):
        item = part.strip()
        if not item:
            raise _invalid_param(
                field,
                "invalid_enum",
                f"Empty segment in '{field}'.",
            )
        if item not in valid_values:
            raise _invalid_param(
                field,
                "invalid_enum",
                f"Invalid {field} value '{item}'.",
            )
        if item not in seen:
            seen.add(item)
            out.append(item)
    return out


@router.get("/search")
async def search_news_clusters(
    request: Request,
    q: str | None = Query(default=None),
    q_alt: str | None = Query(default=None),
    lang: str | None = Query(default=None),
    division_id: str | None = Query(default=None),
    district_id: str | None = Query(default=None),
    include_mentioned_districts: str | None = Query(default=None),
    upazila_id: str | None = Query(default=None),
    category: str | None = Query(default=None),
    from_raw: str | None = Query(default=None, alias="from"),
    to_raw: str | None = Query(default=None, alias="to"),
    precision: str | None = Query(default=None),
    min_corroboration: str | None = Query(default=None),
    travel_alerts_only: str | None = Query(default=None),
    include_claims: str | None = Query(default=None),
    sort: str | None = Query(default=None),
    limit: str | None = Query(default=None),
    session: AsyncSession = Depends(get_db),
) -> Response:
    """Bounded, pre-filtered 3-way SQL RRF search across factual Bangladesh news clusters."""
    # 1. Validate q and optional q_alt
    if q is None:
        raise _invalid_param("q", "missing", "Query parameter 'q' is required.")
    q_trimmed = q.strip()
    if not q_trimmed:
        raise _invalid_param("q", "blank", "Query parameter 'q' cannot be blank.")
    if len(q_trimmed) > 200:
        raise _invalid_param("q", "too_long", "Query parameter 'q' must be at most 200 characters.")
    q_norm = normalize_bangla(q_trimmed)
    if not q_norm:
        raise _invalid_param("q", "blank", "Query parameter 'q' cannot be blank.")

    q_alt_trimmed: str | None = None
    q_alt_norm: str | None = None
    if q_alt is not None:
        q_alt_trimmed = q_alt.strip()
        if not q_alt_trimmed:
            raise _invalid_param(
                "q_alt", "blank", "Parameter 'q_alt' cannot be blank when provided."
            )
        if len(q_alt_trimmed) > 200:
            raise _invalid_param(
                "q_alt", "too_long", "Parameter 'q_alt' must be at most 200 characters."
            )
        q_alt_norm = normalize_bangla(q_alt_trimmed)
        if not q_alt_norm:
            raise _invalid_param(
                "q_alt", "blank", "Parameter 'q_alt' cannot be blank when provided."
            )

    # 2. Validate lang
    effective_lang: LanguageCode
    if lang is not None:
        lang_clean = lang.strip()
        if not lang_clean:
            raise _invalid_param("lang", "blank", "Parameter 'lang' cannot be blank.")
        if lang_clean not in _VALID_LANGS:
            raise _invalid_param(
                "lang", "invalid_enum", f"Invalid lang '{lang_clean}'. Expected 'bn' or 'en'."
            )
        effective_lang = lang_clean  # type: ignore[assignment]
    else:
        effective_lang = _detect_lang(q_norm)

    # 3. Validate date window (Asia/Dhaka, max 30 days)
    today = today_bst()
    parsed_from = (
        _parse_search_date(from_raw, field="from", today=today)
        if from_raw is not None
        else None
    )
    parsed_to = (
        _parse_search_date(to_raw, field="to", today=today)
        if to_raw is not None
        else None
    )

    if parsed_from is None and parsed_to is None:
        to_date = today
        from_date = to_date - timedelta(days=6)
    elif parsed_from is None and parsed_to is not None:
        to_date = parsed_to
        from_date = to_date - timedelta(days=6)
    elif parsed_from is not None and parsed_to is None:
        from_date = parsed_from
        to_date = min(from_date + timedelta(days=29), today)
    else:
        assert parsed_from is not None and parsed_to is not None
        from_date = parsed_from
        to_date = parsed_to

    if from_date > to_date:
        raise _invalid_param(
            "date_range",
            "date_range_inverted",
            "Parameter 'from' must be on or before 'to'.",
        )
    if (to_date - from_date).days > 29:
        raise _invalid_param(
            "date_range",
            "date_range_exceeded",
            "Date window cannot span more than 30 days (to - from <= 29).",
        )

    # 4. Validate enum, numeric, boolean, and sort params
    categories: list[NewsCategory] = _parse_csv_enum(
        category,
        field="category",
        valid_values=_VALID_CATEGORY_SET,
        default=[],
    )
    precisions: list[LocationPrecision] = _parse_csv_enum(
        precision,
        field="precision",
        valid_values=_VALID_PRECISION_SET,
        default=list(_VALID_PRECISIONS),
    )

    limit_val = 5
    if limit is not None:
        limit_clean = limit.strip()
        if not limit_clean:
            raise _invalid_param("limit", "blank", "Parameter 'limit' cannot be blank.")
        if not _INT_RE.fullmatch(limit_clean):
            raise _invalid_param(
                "limit",
                "invalid_format",
                f"Invalid limit '{limit}'. Expected base-10 integer 1-10.",
            )
        limit_val = int(limit_clean)
        if limit_val < 1 or limit_val > 10:
            raise _invalid_param(
                "limit", "out_of_range", "Parameter 'limit' must be between 1 and 10."
            )

    min_corr_val: float | None = None
    if min_corroboration is not None:
        corr_clean = min_corroboration.strip()
        if not corr_clean:
            raise _invalid_param(
                "min_corroboration", "blank", "Parameter 'min_corroboration' cannot be blank."
            )
        try:
            parsed_corr = float(corr_clean)
        except ValueError as exc:
            raise _invalid_param(
                "min_corroboration",
                "invalid_format",
                f"Invalid min_corroboration '{min_corroboration}'.",
            ) from exc
        if not math.isfinite(parsed_corr):
            raise _invalid_param(
                "min_corroboration",
                "invalid_format",
                f"Invalid min_corroboration '{min_corroboration}'.",
            )
        if parsed_corr < 0.0 or parsed_corr > 100.0:
            raise _invalid_param(
                "min_corroboration",
                "out_of_range",
                "Parameter 'min_corroboration' must be between 0 and 100.",
            )
        min_corr_val = parsed_corr

    inc_mentioned = _parse_bool_param(
        include_mentioned_districts, field="include_mentioned_districts", default=True
    )
    travel_only = _parse_bool_param(travel_alerts_only, field="travel_alerts_only", default=False)
    inc_claims = _parse_bool_param(include_claims, field="include_claims", default=False)

    effective_sort: NewsSearchSort = "relevance"
    if sort is not None:
        sort_clean = sort.strip()
        if not sort_clean:
            raise _invalid_param("sort", "blank", "Parameter 'sort' cannot be blank.")
        if sort_clean not in _VALID_SORTS:
            raise _invalid_param(
                "sort",
                "invalid_enum",
                f"Invalid sort '{sort_clean}'. Expected 'relevance' or 'recent'.",
            )
        effective_sort = sort_clean  # type: ignore[assignment]

    # 5. Validate geographic P-codes and hierarchy against canonical tables
    div_id: str | None = None
    if division_id is not None:
        div_id = division_id.strip()
        if not div_id:
            raise _invalid_param("division_id", "blank", "Parameter 'division_id' cannot be blank.")
        div_row = (await session.execute(select(Division.id).where(Division.id == div_id))).first()
        if div_row is None:
            raise _invalid_param(
                "division_id", "unknown_division", f"Unknown division_id '{div_id}'."
            )

    dist_id: str | None = None
    if district_id is not None:
        dist_id = district_id.strip()
        if not dist_id:
            raise _invalid_param("district_id", "blank", "Parameter 'district_id' cannot be blank.")
        dist_row = (
            await session.execute(
                select(District.id, District.division_id).where(District.id == dist_id)
            )
        ).first()
        if dist_row is None:
            raise _invalid_param(
                "district_id", "unknown_district", f"Unknown district_id '{dist_id}'."
            )
        if div_id is not None and dist_row[1] != div_id:
            raise _invalid_param(
                "district_id",
                "geo_hierarchy_mismatch",
                f"district_id '{dist_id}' does not lie inside division_id '{div_id}'.",
            )

    upz_id: str | None = None
    if upazila_id is not None:
        upz_id = upazila_id.strip()
        if not upz_id:
            raise _invalid_param("upazila_id", "blank", "Parameter 'upazila_id' cannot be blank.")
        upz_row = (
            await session.execute(
                select(Upazila.id, Upazila.district_id, Upazila.division_id).where(
                    Upazila.id == upz_id
                )
            )
        ).first()
        if upz_row is None:
            raise _invalid_param(
                "upazila_id", "unknown_upazila", f"Unknown upazila_id '{upz_id}'."
            )
        if dist_id is not None and upz_row[1] != dist_id:
            raise _invalid_param(
                "upazila_id",
                "geo_hierarchy_mismatch",
                f"upazila_id '{upz_id}' does not lie inside district_id '{dist_id}'.",
            )
        if div_id is not None and upz_row[2] != div_id:
            raise _invalid_param(
                "upazila_id",
                "geo_hierarchy_mismatch",
                f"upazila_id '{upz_id}' does not lie inside division_id '{div_id}'.",
            )

    response_headers = {
        "Cache-Control": "public, max-age=60",
        "X-Query-Time": to_bst_iso(datetime.now(BST)),
    }

    # 6. Check in-process TTLCache before executing search SQL
    cache = getattr(request.app.state, "search_cache", None)
    cache_key = (
        q_norm,
        q_alt_norm,
        effective_lang,
        div_id,
        dist_id,
        inc_mentioned,
        upz_id,
        tuple(categories),
        from_date.isoformat(),
        to_date.isoformat(),
        tuple(precisions),
        min_corr_val,
        travel_only,
        inc_claims,
        effective_sort,
        limit_val,
    )
    if cache is not None and cache_key in cache:
        cached_bytes, cached_etag = cache[cache_key]
        return etag_response_from_bytes(
            cached_bytes,
            request,
            etag=cached_etag,
            extra_headers=response_headers,
        )

    # 7. Execute pre-filtered 3-way SQL RRF
    start_dt = datetime(from_date.year, from_date.month, from_date.day, 0, 0, 0, tzinfo=BST)
    end_dt = (
        datetime(to_date.year, to_date.month, to_date.day, 0, 0, 0, tzinfo=BST)
        + timedelta(days=1)
    )
    has_geo_filter = bool(div_id or dist_id or upz_id)

    pre_filter = SearchPreFilter(
        content_type="news",
        start_dt=start_dt,
        end_dt=end_dt,
        division_id=div_id,
        district_id=dist_id,
        include_mentioned_districts=inc_mentioned,
        upazila_id=upz_id,
        categories=tuple(categories),
        precisions=tuple(precisions),
        min_corroboration=Decimal(str(min_corr_val)) if min_corr_val is not None else None,
        travel_alerts_only=travel_only,
        exclude_national=has_geo_filter,
    )

    query_inputs = [q_trimmed, q_alt_trimmed] if q_alt_trimmed is not None else [q_trimmed]
    rrf_scores = await compute_rrf_scores(
        session,
        query_inputs,
        filters=pre_filter,
        per_retriever_limit=50,
        score_precision=6,
    )

    items: list[NewsSearchItem] = []
    if rrf_scores:
        matched_rows = list(
            (
                await session.execute(
                    cluster_detail_select().where(NewsCluster.id.in_(list(rrf_scores.keys())))
                )
            ).all()
        )
        if effective_sort == "recent":
            matched_rows.sort(
                key=lambda row: (
                    -row[0].event_time.timestamp(),
                    -rrf_scores[row[0].id],
                    str(row[0].id),
                )
            )
        else:
            matched_rows.sort(
                key=lambda row: (
                    -rrf_scores[row[0].id],
                    -row[0].event_time.timestamp(),
                    str(row[0].id),
                )
            )

        top_rows = matched_rows[:limit_val]
        details = await hydrate_pin_details(session, top_rows)

        for row, detail in zip(top_rows, details, strict=True):
            cluster = row[0]
            raw_langs = getattr(cluster, "cluster_languages", None) or []
            if raw_langs:
                cluster_langs: list[LanguageCode] = sorted(
                    {code for code in raw_langs if code in ("bn", "en")}  # type: ignore[misc]
                )
            else:
                cluster_langs = sorted({src.language for src in detail.sources})

            detail_dict = detail.model_dump()
            if not inc_claims:
                detail_dict.pop("fact_attributions", None)

            items.append(
                NewsSearchItem(
                    **detail_dict,
                    cluster_languages=cluster_langs,
                    score=rrf_scores[cluster.id],
                )
            )

    echo = NewsSearchEcho(
        q=q_norm,
        q_alt=q_alt_norm,
        lang=effective_lang,
        division_id=div_id,
        district_id=dist_id,
        include_mentioned_districts=inc_mentioned,
        upazila_id=upz_id,
        category=categories,
        from_date=from_date.isoformat(),
        to=to_date.isoformat(),
        precision=precisions,
        min_corroboration=min_corr_val,
        travel_alerts_only=travel_only,
        include_claims=inc_claims,
        sort=effective_sort,
        limit=limit_val,
    )
    payload = NewsSearchResponse(
        query=echo,
        timezone="Asia/Dhaka",
        retrieval_mode="lexical_hybrid",
        total_count=len(items),
        items=items,
    )

    if inc_claims:
        body_bytes = payload.model_dump_json(by_alias=True).encode("utf-8")
    else:
        body_bytes = payload.model_dump_json(
            by_alias=True,
            exclude={"items": {"__all__": {"fact_attributions"}}},
        ).encode("utf-8")

    etag = compute_etag(body_bytes)
    if cache is not None:
        cache[cache_key] = (body_bytes, etag)

    return etag_response_from_bytes(
        body_bytes,
        request,
        etag=etag,
        extra_headers=response_headers,
    )
