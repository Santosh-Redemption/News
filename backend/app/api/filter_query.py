"""Shared query parser, date-window resolver, and SQLAlchemy condition builder for feed filters."""

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any, get_args

from sqlalchemy import Integer, any_, cast, exists, func, or_, select

from app.api import BST, ApiException, parse_bst_date
from app.api.search_engine import SearchPreFilter
from app.db.models import DevelopingEvent, District, NewsArticle, NewsCluster
from app.schemas.map_contract import LocationPrecision, NewsCategory
from app.schemas.portal_api import (
    ClusterSortMode,
    ContentType,
    CoverageScopeFilter,
    FilterLanguage,
)

VALID_PRECISIONS: frozenset[str] = frozenset(get_args(LocationPrecision))
VALID_CATEGORIES: frozenset[str] = frozenset(get_args(NewsCategory))
VALID_CONTENT_TYPES: frozenset[str] = frozenset(get_args(ContentType))
VALID_LANGUAGES: frozenset[str] = frozenset(get_args(FilterLanguage))
VALID_COVERAGE_SCOPES: frozenset[str] = frozenset(get_args(CoverageScopeFilter))
VALID_SORT_MODES: frozenset[str] = frozenset(get_args(ClusterSortMode))
VALID_SKIP_DIMENSIONS: frozenset[str | None] = frozenset(
    {
        None,
        "category",
        "division",
        "precision",
        "content_type",
        "language",
        "coverage_scope",
    }
)
MAX_OUTLET_IDS = 20


@dataclass(frozen=True, slots=True)
class ParsedClusterFilters:
    """Normalized filter parameters shared across /clusters, /facets, and RRF pre-filtering."""

    precisions: tuple[str, ...]
    categories: tuple[str, ...]
    content_types: tuple[str, ...]
    date: date | None
    date_from: date | None
    date_to: date | None
    all_dates: bool
    division_id: str | None
    district_id: str | None
    upazila_id: str | None
    include_mentioned_districts: bool
    exclude_national: bool
    min_corroboration: Decimal | None
    min_sources: int | None
    coverage_scope: CoverageScopeFilter | None
    local_only: bool
    travel_alerts_only: bool
    developing_only: bool
    language: FilterLanguage | None
    outlet_ids: tuple[str, ...]
    q: str | None
    sort: ClusterSortMode | None


def _parse_csv_enum(
    raw: str | None,
    *,
    field: str,
    valid_values: frozenset[str],
) -> tuple[str, ...]:
    if raw is None:
        return ()
    cleaned = raw.strip()
    if not cleaned:
        raise ApiException(
            status_code=400,
            code="INVALID_PARAMETER",
            message=f"Parameter '{field}' cannot be blank.",
        )
    out: list[str] = []
    seen: set[str] = set()
    for part in cleaned.split(","):
        token = part.strip()
        if not token or token not in valid_values:
            raise ApiException(
                status_code=400,
                code="INVALID_PARAMETER",
                message=f"Invalid {field} value '{token}'.",
            )
        if token not in seen:
            seen.add(token)
            out.append(token)
    return tuple(out)


def _parse_csv_outlets(raw: str | None) -> tuple[str, ...]:
    if raw is None:
        return ()
    cleaned = raw.strip()
    if not cleaned:
        raise ApiException(
            status_code=400,
            code="INVALID_PARAMETER",
            message="Parameter 'outlet_id' cannot be blank.",
        )
    out: list[str] = []
    seen: set[str] = set()
    for part in cleaned.split(","):
        token = part.strip()
        if not token:
            raise ApiException(
                status_code=400,
                code="INVALID_PARAMETER",
                message="Empty segment in 'outlet_id'.",
            )
        if token not in seen:
            seen.add(token)
            out.append(token)
    if len(out) > MAX_OUTLET_IDS:
        raise ApiException(
            status_code=400,
            code="INVALID_PARAMETER",
            message=f"At most {MAX_OUTLET_IDS} outlet_id values may be supplied.",
        )
    return tuple(out)


def _parse_single_enum(
    raw: str | None,
    *,
    field: str,
    valid_values: frozenset[str],
) -> Any:
    if raw is None:
        return None
    cleaned = raw.strip()
    if not cleaned or cleaned not in valid_values:
        raise ApiException(
            status_code=400,
            code="INVALID_PARAMETER",
            message=f"Invalid {field} '{raw}'.",
        )
    return cleaned


def parse_cluster_filters(
    *,
    precision: str | None = None,
    category: str | None = None,
    content_type: str | None = None,
    date_raw: str | None = None,
    from_raw: str | None = None,
    to_raw: str | None = None,
    all_dates: bool = False,
    division_id: str | None = None,
    district_id: str | None = None,
    upazila_id: str | None = None,
    include_mentioned_districts: bool = False,
    exclude_national: bool = False,
    min_corroboration: float | None = None,
    min_sources: int | None = None,
    coverage_scope: str | None = None,
    local_only: bool = False,
    travel_alerts_only: bool = False,
    developing_only: bool = False,
    language: str | None = None,
    outlet_id: str | None = None,
    q: str | None = None,
    sort: str | None = None,
) -> ParsedClusterFilters:
    """Validate and normalize raw query parameters into ParsedClusterFilters."""
    precisions = _parse_csv_enum(
        precision, field="precision", valid_values=VALID_PRECISIONS
    )
    categories = _parse_csv_enum(
        category, field="category", valid_values=VALID_CATEGORIES
    )
    content_types = _parse_csv_enum(
        content_type, field="content_type", valid_values=VALID_CONTENT_TYPES
    )
    outlet_ids = _parse_csv_outlets(outlet_id)

    parsed_date = parse_bst_date(date_raw, default_today=False)
    parsed_from = parse_bst_date(from_raw, default_today=False)
    parsed_to = parse_bst_date(to_raw, default_today=False)

    if min_sources is not None and (min_sources < 1 or min_sources > 100):
        raise ApiException(
            status_code=400,
            code="INVALID_PARAMETER",
            message="Parameter 'min_sources' must be between 1 and 100.",
        )

    parsed_scope: CoverageScopeFilter | None = _parse_single_enum(
        coverage_scope, field="coverage_scope", valid_values=VALID_COVERAGE_SCOPES
    )
    parsed_lang: FilterLanguage | None = _parse_single_enum(
        language, field="language", valid_values=VALID_LANGUAGES
    )
    parsed_sort: ClusterSortMode | None = _parse_single_enum(
        sort, field="sort", valid_values=VALID_SORT_MODES
    )

    return ParsedClusterFilters(
        precisions=precisions,
        categories=categories,
        content_types=content_types,
        date=parsed_date,
        date_from=parsed_from,
        date_to=parsed_to,
        all_dates=bool(all_dates),
        division_id=division_id.strip() if division_id and division_id.strip() else None,
        district_id=district_id.strip() if district_id and district_id.strip() else None,
        upazila_id=upazila_id.strip() if upazila_id and upazila_id.strip() else None,
        include_mentioned_districts=bool(include_mentioned_districts),
        exclude_national=bool(exclude_national),
        min_corroboration=(
            Decimal(str(min_corroboration)) if min_corroboration is not None else None
        ),
        min_sources=min_sources,
        coverage_scope=parsed_scope,
        local_only=bool(local_only),
        travel_alerts_only=bool(travel_alerts_only),
        developing_only=bool(developing_only),
        language=parsed_lang,
        outlet_ids=outlet_ids,
        q=q.strip() if q and q.strip() else None,
        sort=parsed_sort,
    )


def resolve_date_bounds(
    parsed: ParsedClusterFilters, *, today: date
) -> tuple[datetime | None, datetime | None, str]:
    """Resolve inclusive BST start/end datetimes and response echo date string."""
    if parsed.date is not None and (
        parsed.date_from is not None or parsed.date_to is not None
    ):
        raise ApiException(
            status_code=400,
            code="INVALID_PARAMETER",
            message="Cannot combine 'date' with 'from'/'to'.",
        )
    if (
        parsed.date_from is not None
        and parsed.date_to is not None
        and parsed.date_from > parsed.date_to
    ):
        raise ApiException(
            status_code=400,
            code="INVALID_PARAMETER",
            message="Parameter 'from' must be on or before 'to'.",
        )

    if parsed.date is not None:
        start_dt = datetime(
            parsed.date.year, parsed.date.month, parsed.date.day, 0, 0, 0, tzinfo=BST
        )
        return start_dt, start_dt + timedelta(days=1), parsed.date.isoformat()

    if parsed.date_from is not None or parsed.date_to is not None:
        start_dt = (
            datetime(
                parsed.date_from.year,
                parsed.date_from.month,
                parsed.date_from.day,
                0,
                0,
                0,
                tzinfo=BST,
            )
            if parsed.date_from is not None
            else None
        )
        end_dt = (
            datetime(
                parsed.date_to.year,
                parsed.date_to.month,
                parsed.date_to.day,
                0,
                0,
                0,
                tzinfo=BST,
            )
            + timedelta(days=1)
            if parsed.date_to is not None
            else None
        )
        echo_date = (parsed.date_to or parsed.date_from or today).isoformat()
        return start_dt, end_dt, echo_date

    # Legacy Map National Banner compatibility: precision=National with no date/range/all_dates
    # defaults to today BST.
    if parsed.precisions == ("National",) and not parsed.all_dates:
        start_dt = datetime(today.year, today.month, today.day, 0, 0, 0, tzinfo=BST)
        return start_dt, start_dt + timedelta(days=1), today.isoformat()

    return None, None, today.isoformat()


def effective_content_types(parsed: ParsedClusterFilters) -> tuple[str, ...]:
    """Return effective content_type filter tuple preserving Map National Banner v2.1 §2."""
    if parsed.content_types:
        return parsed.content_types
    if (
        parsed.precisions == ("National",)
        and not parsed.all_dates
        and parsed.date_from is None
        and parsed.date_to is None
    ):
        return ("news",)
    return ()


def coverage_count_expr(field_name: str) -> Any:
    """Return SQLAlchemy integer expression for a coverage_breakdown JSONB counter."""
    return func.coalesce(
        cast(NewsCluster.coverage_breakdown[field_name].astext, Integer),
        0,
    )


def _local_only_conditions() -> list[Any]:
    return [
        coverage_count_expr("local_count") > 0,
        coverage_count_expr("national_count") == 0,
        coverage_count_expr("international_count") == 0,
    ]


def build_sqlalchemy_conditions(
    parsed: ParsedClusterFilters,
    *,
    start_dt: datetime | None,
    end_dt: datetime | None,
    skip_dimension: str | None = None,
) -> list[Any]:
    """Build SQLAlchemy WHERE predicates for NewsCluster queries and facet aggregations."""
    if skip_dimension not in VALID_SKIP_DIMENSIONS:
        raise ValueError(f"Unsupported skip_dimension: {skip_dimension!r}")

    conditions: list[Any] = []

    if start_dt is not None:
        conditions.append(NewsCluster.event_time >= start_dt)
    if end_dt is not None:
        conditions.append(NewsCluster.event_time < end_dt)

    if skip_dimension != "precision" and parsed.precisions:
        conditions.append(NewsCluster.location_precision.in_(parsed.precisions))
    if parsed.exclude_national:
        conditions.append(NewsCluster.location_precision != "National")

    if skip_dimension != "division" and parsed.division_id is not None:
        div_districts = select(District.id).where(
            District.division_id == parsed.division_id
        )
        if parsed.include_mentioned_districts:
            conditions.append(
                or_(
                    NewsCluster.district_id.in_(div_districts),
                    exists(
                        select(1)
                        .select_from(District)
                        .where(
                            District.division_id == parsed.division_id,
                            District.id == any_(NewsCluster.mentioned_district_ids),
                        )
                    ),
                )
            )
        else:
            conditions.append(NewsCluster.district_id.in_(div_districts))

    if parsed.district_id is not None:
        if parsed.include_mentioned_districts:
            conditions.append(
                or_(
                    NewsCluster.district_id == parsed.district_id,
                    NewsCluster.mentioned_district_ids.contains([parsed.district_id]),
                )
            )
        else:
            conditions.append(NewsCluster.district_id == parsed.district_id)

    if parsed.upazila_id is not None:
        conditions.append(NewsCluster.upazila_id == parsed.upazila_id)

    if skip_dimension != "category" and parsed.categories:
        conditions.append(NewsCluster.category.in_(parsed.categories))

    if skip_dimension != "content_type":
        eff_ct = effective_content_types(parsed)
        if eff_ct:
            conditions.append(NewsCluster.content_type.in_(eff_ct))

    if parsed.min_corroboration is not None:
        conditions.append(NewsCluster.corroboration_index >= parsed.min_corroboration)

    if parsed.min_sources is not None:
        conditions.append(coverage_count_expr("unique_original_count") >= parsed.min_sources)

    if parsed.local_only:
        conditions.extend(_local_only_conditions())

    if skip_dimension != "coverage_scope" and parsed.coverage_scope is not None:
        if parsed.coverage_scope == "international":
            conditions.append(coverage_count_expr("international_count") > 0)
        elif parsed.coverage_scope == "national":
            conditions.append(coverage_count_expr("national_count") > 0)
        elif parsed.coverage_scope == "local":
            conditions.append(coverage_count_expr("local_count") > 0)
        elif parsed.coverage_scope == "local_only" and not parsed.local_only:
            conditions.extend(_local_only_conditions())

    if parsed.travel_alerts_only:
        conditions.append(NewsCluster.is_travel_alert.is_(True))

    if parsed.developing_only:
        conditions.append(
            NewsCluster.developing_event_id.in_(
                select(DevelopingEvent.id).where(
                    DevelopingEvent.status.in_(("developing", "monitoring")),
                    DevelopingEvent.is_force_retired.is_(False),
                )
            )
        )

    if skip_dimension != "language" and parsed.language is not None:
        if parsed.language == "bilingual":
            conditions.append(NewsCluster.cluster_languages.contains(["bn", "en"]))
        else:
            conditions.append(NewsCluster.cluster_languages.contains([parsed.language]))

    if parsed.outlet_ids:
        conditions.append(
            exists(
                select(1)
                .select_from(NewsArticle)
                .where(
                    NewsArticle.cluster_id == NewsCluster.id,
                    NewsArticle.is_wire_duplicate.is_(False),
                    NewsArticle.outlet_id.in_(parsed.outlet_ids),
                )
            )
        )

    return conditions


def to_search_pre_filter(
    parsed: ParsedClusterFilters,
    *,
    start_dt: datetime | None,
    end_dt: datetime | None,
) -> SearchPreFilter:
    """Convert ParsedClusterFilters into a SearchPreFilter for 3-way RRF search."""
    return SearchPreFilter(
        content_type=None,
        content_types=effective_content_types(parsed),
        start_dt=start_dt,
        end_dt=end_dt,
        division_id=parsed.division_id,
        district_id=parsed.district_id,
        include_mentioned_districts=parsed.include_mentioned_districts,
        upazila_id=parsed.upazila_id,
        categories=parsed.categories,
        precisions=parsed.precisions,
        min_corroboration=parsed.min_corroboration,
        min_sources=parsed.min_sources,
        coverage_scope=parsed.coverage_scope,
        local_only=parsed.local_only,
        travel_alerts_only=parsed.travel_alerts_only,
        developing_only=parsed.developing_only,
        language=parsed.language,
        outlet_ids=parsed.outlet_ids,
        exclude_national=parsed.exclude_national,
    )
