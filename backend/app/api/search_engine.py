"""Shared pre-filtered 3-way SQL RRF search engine (ParadeDB BM25 + pg_trgm + Gazetteer/Outlet)."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.pipeline.normalize import normalize_bangla

RRF_K = 60


def escape_like(value: str) -> str:
    """Escape LIKE/ILIKE wildcard characters."""
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


@dataclass(frozen=True, slots=True)
class SearchPreFilter:
    """Pre-filters pushed inside every RRF retriever prior to LIMIT K."""

    content_type: str | None = "news"
    content_types: tuple[str, ...] = ()
    start_dt: datetime | None = None
    end_dt: datetime | None = None
    division_id: str | None = None
    district_id: str | None = None
    include_mentioned_districts: bool = False
    upazila_id: str | None = None
    categories: tuple[str, ...] = ()
    precisions: tuple[str, ...] = ()
    min_corroboration: Decimal | None = None
    min_sources: int | None = None
    coverage_scope: str | None = None
    local_only: bool = False
    travel_alerts_only: bool = False
    developing_only: bool = False
    language: str | None = None
    outlet_ids: tuple[str, ...] = ()
    exclude_national: bool = False


def _build_cluster_where(
    filters: SearchPreFilter | None,
    *,
    alias: str = "nc",
) -> tuple[str, dict[str, Any]]:
    """Build parameterized SQL WHERE clauses for NewsCluster pre-filtering."""
    if filters is None:
        return "", {}

    clauses: list[str] = []
    params: dict[str, Any] = {}

    if filters.content_types:
        clauses.append(f"{alias}.content_type = ANY(:f_content_types)")
        params["f_content_types"] = list(filters.content_types)
    elif filters.content_type is not None:
        clauses.append(f"{alias}.content_type = :f_content_type")
        params["f_content_type"] = filters.content_type
    if filters.start_dt is not None:
        clauses.append(f"{alias}.event_time >= :f_start_dt")
        params["f_start_dt"] = filters.start_dt
    if filters.end_dt is not None:
        clauses.append(f"{alias}.event_time < :f_end_dt")
        params["f_end_dt"] = filters.end_dt
    if filters.division_id is not None:
        div_subq = "SELECT id FROM districts WHERE division_id = :f_division_id"
        if filters.include_mentioned_districts:
            clauses.append(
                f"({alias}.district_id IN ({div_subq}) "
                f"OR EXISTS (SELECT 1 FROM districts d_m "
                f"WHERE d_m.division_id = :f_division_id "
                f"AND d_m.id = ANY({alias}.mentioned_district_ids)))"
            )
        else:
            clauses.append(f"{alias}.district_id IN ({div_subq})")
        params["f_division_id"] = filters.division_id
    if filters.district_id is not None:
        if filters.include_mentioned_districts:
            clauses.append(
                f"({alias}.district_id = :f_district_id "
                f"OR :f_district_id = ANY({alias}.mentioned_district_ids))"
            )
        else:
            clauses.append(f"{alias}.district_id = :f_district_id")
        params["f_district_id"] = filters.district_id
    if filters.upazila_id is not None:
        clauses.append(f"{alias}.upazila_id = :f_upazila_id")
        params["f_upazila_id"] = filters.upazila_id
    if filters.categories:
        clauses.append(f"{alias}.category = ANY(:f_categories)")
        params["f_categories"] = list(filters.categories)
    if filters.precisions:
        clauses.append(f"{alias}.location_precision = ANY(:f_precisions)")
        params["f_precisions"] = list(filters.precisions)
    if filters.exclude_national:
        clauses.append(f"{alias}.location_precision != 'National'")
    if filters.min_corroboration is not None:
        clauses.append(f"{alias}.corroboration_index >= :f_min_corr")
        params["f_min_corr"] = filters.min_corroboration
    if filters.min_sources is not None:
        src_json_expr = f"({alias}.coverage_breakdown->>'unique_original_count')::int"
        clauses.append(f"COALESCE({src_json_expr}, 0) >= :f_min_sources")
        params["f_min_sources"] = filters.min_sources

    local_only_sql = (
        f"COALESCE(({alias}.coverage_breakdown->>'local_count')::int, 0) > 0 "
        f"AND COALESCE(({alias}.coverage_breakdown->>'national_count')::int, 0) = 0 "
        f"AND COALESCE(({alias}.coverage_breakdown->>'international_count')::int, 0) = 0"
    )
    if filters.local_only:
        clauses.append(local_only_sql)
    if filters.coverage_scope is not None:
        if filters.coverage_scope == "international":
            clauses.append(
                f"COALESCE(({alias}.coverage_breakdown->>'international_count')::int, 0) > 0"
            )
        elif filters.coverage_scope == "national":
            clauses.append(
                f"COALESCE(({alias}.coverage_breakdown->>'national_count')::int, 0) > 0"
            )
        elif filters.coverage_scope == "local":
            clauses.append(
                f"COALESCE(({alias}.coverage_breakdown->>'local_count')::int, 0) > 0"
            )
        elif filters.coverage_scope == "local_only" and not filters.local_only:
            clauses.append(local_only_sql)

    if filters.travel_alerts_only:
        clauses.append(f"{alias}.is_travel_alert IS TRUE")
    if filters.developing_only:
        clauses.append(
            f"EXISTS (SELECT 1 FROM developing_events de_f "
            f"WHERE de_f.id = {alias}.developing_event_id "
            f"AND de_f.status IN ('developing', 'monitoring') "
            f"AND de_f.is_force_retired IS FALSE)"
        )
    if filters.language is not None:
        if filters.language == "bilingual":
            clauses.append(f"{alias}.cluster_languages @> ARRAY['bn','en']::text[]")
        else:
            clauses.append(f":f_language = ANY({alias}.cluster_languages)")
            params["f_language"] = filters.language
    if filters.outlet_ids:
        clauses.append(
            f"EXISTS (SELECT 1 FROM news_articles na_f "
            f"WHERE na_f.cluster_id = {alias}.id "
            f"AND na_f.is_wire_duplicate IS FALSE "
            f"AND na_f.outlet_id = ANY(:f_outlet_ids))"
        )
        params["f_outlet_ids"] = list(filters.outlet_ids)

    return " AND ".join(clauses), params


def _collect_distinct_terms(query_texts: Sequence[str]) -> list[str]:
    """Expand raw queries with normalize_bangla() and deduplicate preserving order."""
    ordered: list[str] = []
    seen: set[str] = set()
    for raw in query_texts:
        cleaned = raw.strip()
        if not cleaned:
            continue
        for candidate in (cleaned, normalize_bangla(cleaned)):
            if candidate and candidate not in seen:
                seen.add(candidate)
                ordered.append(candidate)
    return ordered


async def compute_rrf_scores(
    session: AsyncSession,
    query_texts: Sequence[str],
    *,
    filters: SearchPreFilter | None = None,
    per_retriever_limit: int = 50,
    score_precision: int = 6,
) -> dict[UUID, float]:
    """Fuse ParadeDB BM25, pg_trgm similarity, and Gazetteer/Outlet matches via RRF (k=60)."""
    terms = _collect_distinct_terms(query_texts)
    if not terms:
        return {}

    filter_sql, filter_params = _build_cluster_where(filters, alias="nc")
    and_filter_sql = f" AND ({filter_sql})" if filter_sql else ""

    scores: dict[UUID, float] = {}

    def _add_ranked(rows: list[Any]) -> None:
        for rank, row in enumerate(rows, start=1):
            cid = row[0] if isinstance(row[0], UUID) else UUID(str(row[0]))
            scores[cid] = scores.get(cid, 0.0) + (1.0 / (RRF_K + rank))

    # 1. ParadeDB BM25 (applied with pre-filters inside a SAVEPOINT)
    bm25_clauses: list[str] = []
    bm25_params: dict[str, Any] = {**filter_params, "k_limit": per_retriever_limit}
    for idx, term in enumerate(terms):
        pname = f"bm25_q_{idx}"
        bm25_params[pname] = term
        bm25_clauses.append(
            f"nc.headline_en @@@ pdb.match(:{pname}, conjunction_mode => false) "
            f"OR nc.headline_bn @@@ pdb.match(:{pname}, conjunction_mode => false) "
            f"OR nc.summary_en @@@ pdb.match(:{pname}, conjunction_mode => false) "
            f"OR nc.summary_bn @@@ pdb.match(:{pname}, conjunction_mode => false)"
        )
    bm25_or = " OR ".join(bm25_clauses)
    bm25_sql = f"""
        SELECT nc.id, pdb.score(nc.id) AS score
        FROM news_clusters nc
        WHERE ({bm25_or}){and_filter_sql}
        ORDER BY score DESC, nc.id ASC
        LIMIT :k_limit
    """
    try:
        async with session.begin_nested():
            bm25_res = await session.execute(text(bm25_sql), bm25_params)
            _add_ranked(list(bm25_res.all()))
    except Exception:
        # ParadeDB can reject punctuation-only or non-tokenizable queries; degrade to trgm + entity.
        pass

    # 2. pg_trgm word_similarity across bilingual headlines + summaries
    doc_expr = (
        "nc.headline_en || ' ' || nc.headline_bn || ' ' || nc.summary_en || ' ' || nc.summary_bn"
    )
    trgm_sim_exprs: list[str] = []
    trgm_where_exprs: list[str] = []
    trgm_params: dict[str, Any] = {**filter_params, "k_limit": per_retriever_limit}
    for idx, term in enumerate(terms):
        pname = f"trgm_q_{idx}"
        trgm_params[pname] = term
        sim_call = f"word_similarity(:{pname}, {doc_expr})"
        trgm_sim_exprs.append(sim_call)
        trgm_where_exprs.append(f"{sim_call} >= 0.30")

    sim_select = (
        f"GREATEST({', '.join(trgm_sim_exprs)})"
        if len(trgm_sim_exprs) > 1
        else trgm_sim_exprs[0]
    )
    trgm_sql = f"""
        SELECT nc.id, {sim_select} AS sim
        FROM news_clusters nc
        WHERE ({' OR '.join(trgm_where_exprs)}){and_filter_sql}
        ORDER BY sim DESC, nc.id ASC
        LIMIT :k_limit
    """
    trgm_res = await session.execute(text(trgm_sql), trgm_params)
    _add_ranked(list(trgm_res.all()))

    # 3. Gazetteer (division/district/upazila/landmark/locality) + Outlet matches
    eq_clauses: list[str] = []
    like_clauses: list[str] = []
    entity_params: dict[str, Any] = {**filter_params, "k_limit": per_retriever_limit}
    for idx, term in enumerate(terms):
        eq_name = f"ent_eq_{idx}"
        pat_name = f"ent_pat_{idx}"
        entity_params[eq_name] = term
        entity_params[pat_name] = f"%{escape_like(term)}%"
        eq_clauses.append(
            f"lower(COALESCE(d.name_en, '')) = lower(:{eq_name}) "
            f"OR COALESCE(d.name_bn_norm, '') = :{eq_name} "
            f"OR lower(COALESCE(dv.name_en, '')) = lower(:{eq_name}) "
            f"OR COALESCE(dv.name_bn_norm, '') = :{eq_name} "
            f"OR lower(COALESCE(u.name_en, '')) = lower(:{eq_name}) "
            f"OR COALESCE(u.name_bn_norm, '') = :{eq_name} "
            f"OR lower(COALESCE(o.name_en, '')) = lower(:{eq_name}) "
            f"OR COALESCE(o.name_bn, '') = :{eq_name} "
            f"OR lower(COALESCE(o.id, '')) = lower(:{eq_name})"
        )
        like_clauses.append(
            f"d.name_en ILIKE :{pat_name} ESCAPE '\\' "
            f"OR d.name_bn_norm ILIKE :{pat_name} ESCAPE '\\' "
            f"OR dv.name_en ILIKE :{pat_name} ESCAPE '\\' "
            f"OR dv.name_bn_norm ILIKE :{pat_name} ESCAPE '\\' "
            f"OR u.name_en ILIKE :{pat_name} ESCAPE '\\' "
            f"OR u.name_bn_norm ILIKE :{pat_name} ESCAPE '\\' "
            f"OR nc.resolved_landmark ILIKE :{pat_name} ESCAPE '\\' "
            f"OR COALESCE(nc.locality_name_en, '') ILIKE :{pat_name} ESCAPE '\\' "
            f"OR COALESCE(nc.locality_name_bn, '') ILIKE :{pat_name} ESCAPE '\\' "
            f"OR o.id ILIKE :{pat_name} ESCAPE '\\' "
            f"OR o.name_en ILIKE :{pat_name} ESCAPE '\\' "
            f"OR o.name_bn ILIKE :{pat_name} ESCAPE '\\'"
        )

    entity_sql = f"""
        SELECT cid, best_match, event_time
        FROM (
            SELECT nc.id AS cid,
                   nc.event_time,
                   MIN(
                       CASE
                           WHEN {' OR '.join(eq_clauses)}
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
            WHERE ({' OR '.join(like_clauses)}){and_filter_sql}
            GROUP BY nc.id, nc.event_time
        ) matched
        ORDER BY best_match ASC, event_time DESC, cid ASC
        LIMIT :k_limit
    """
    entity_res = await session.execute(text(entity_sql), entity_params)
    _add_ranked(list(entity_res.all()))

    if score_precision is not None:
        return {cid: round(val, score_precision) for cid, val in scores.items()}
    return scores
