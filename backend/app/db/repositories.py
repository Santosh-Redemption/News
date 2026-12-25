"""Core database repository helpers for geo lookups, outlets, clusters, and ledger."""

import hashlib
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from typing import Any, Literal
from uuid import UUID

from geoalchemy2.elements import WKBElement, WKTElement
from geoalchemy2.shape import to_shape
from sqlalchemy import and_, case, func, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer

from app.db.models import (
    Alert,
    AlertSource,
    ClusterMerge,
    ClusterRevision,
    DevelopingEvent,
    DevelopingEventPolicy,
    District,
    Division,
    FeedFrontier,
    GazetteerLandmark,
    LlmModelDailyUsage,
    LlmUsageLedger,
    NewsArticle,
    NewsCluster,
    NewsClusterVector,
    Outlet,
    RealtimeOutbox,
    SeenUrl,
    UnionArea,
    Upazila,
)

_UNSET = object()


async def list_divisions(session: AsyncSession) -> list[Division]:
    """Return all divisions ordered by id."""
    result = await session.execute(select(Division).order_by(Division.id))
    return list(result.scalars().all())


async def list_districts(session: AsyncSession) -> list[District]:
    """Return all districts ordered by id."""
    result = await session.execute(select(District).order_by(District.id))
    return list(result.scalars().all())


async def list_upazilas(session: AsyncSession) -> list[Upazila]:
    """Return all upazilas ordered by id."""
    result = await session.execute(select(Upazila).order_by(Upazila.id))
    return list(result.scalars().all())


async def list_unions(session: AsyncSession) -> list[UnionArea]:
    """Return all ADM4 unions ordered by id."""
    result = await session.execute(select(UnionArea).order_by(UnionArea.id))
    return list(result.scalars().all())


async def list_landmarks(session: AsyncSession) -> list[GazetteerLandmark]:
    """Return all gazetteer landmarks ordered deterministically by name_en and id."""
    result = await session.execute(
        select(GazetteerLandmark).order_by(
            GazetteerLandmark.name_en, GazetteerLandmark.id
        )
    )
    return list(result.scalars().all())


async def list_active_outlets(session: AsyncSession) -> list[Outlet]:
    """Return all active news outlets ordered by scope and id."""
    result = await session.execute(
        select(Outlet).where(Outlet.is_active.is_(True)).order_by(Outlet.scope, Outlet.id)
    )
    return list(result.scalars().all())


_ALERT_CHANGE_FIELDS = (
    "alert_category",
    "severity",
    "urgency",
    "certainty",
    "is_high_priority",
    "headline_en",
    "headline_bn",
    "summary_en",
    "summary_bn",
    "instruction_en",
    "instruction_bn",
    "source_url",
    "affected_district_ids",
    "primary_district_id",
    "location_precision",
    "geom",
    "issued_at",
    "expires_at",
    "is_active",
)


def _alert_join_select() -> Any:
    """Build base SELECT joining Alert with AlertSource and extracting lon/lat."""
    return select(
        Alert,
        AlertSource,
        func.ST_X(Alert.geom),
        func.ST_Y(Alert.geom),
    ).join(AlertSource, Alert.source_id == AlertSource.id)


def _format_alert_row(row: Any) -> tuple[Alert, AlertSource, float | None, float | None]:
    """Convert an alert query row to (Alert, AlertSource, lon, lat)."""
    alert, source, lon, lat = row
    return (
        alert,
        source,
        float(lon) if lon is not None else None,
        float(lat) if lat is not None else None,
    )


def _normalize_geom_for_compare(val: Any) -> tuple[float, float] | str | None:
    """Normalize WKBElement/WKTElement/EWKT point strings for idempotent field comparison."""
    if val is None:
        return None
    if isinstance(val, WKBElement):
        pt = to_shape(val)
        return (round(float(pt.x), 6), round(float(pt.y), 6))
    text_val = val.desc if isinstance(val, WKTElement) else str(val)
    idx = text_val.find("POINT(")
    if idx != -1:
        inner = text_val[idx + 6 :].rstrip(")")
        parts = inner.split()
        if len(parts) >= 2:
            try:
                return (round(float(parts[0]), 6), round(float(parts[1]), 6))
            except ValueError:
                pass
    return text_val


def _alert_field_changed(existing_val: Any, new_val: Any) -> bool:
    """Compare stored vs incoming alert fields normalizing tz-aware datetimes, lists, and geom."""
    if isinstance(existing_val, WKBElement | WKTElement) or (
        isinstance(new_val, str) and "POINT(" in new_val
    ):
        return _normalize_geom_for_compare(existing_val) != _normalize_geom_for_compare(new_val)
    if isinstance(existing_val, datetime) and isinstance(new_val, datetime):
        ex_utc = (
            existing_val if existing_val.tzinfo else existing_val.replace(tzinfo=UTC)
        ).astimezone(UTC)
        new_utc = (
            new_val if new_val.tzinfo else new_val.replace(tzinfo=UTC)
        ).astimezone(UTC)
        return ex_utc != new_utc
    if isinstance(existing_val, list) or isinstance(new_val, list):
        return list(existing_val or []) != list(new_val or [])
    return bool(existing_val != new_val)


async def list_active_alert_sources(session: AsyncSession) -> list[AlertSource]:
    """Return all active alert sources ordered by priority tier and id."""
    result = await session.execute(
        select(AlertSource)
        .where(AlertSource.is_active.is_(True))
        .order_by(AlertSource.priority_tier.asc(), AlertSource.id.asc())
    )
    return list(result.scalars().all())


async def list_active_alerts(
    session: AsyncSession,
    *,
    high_priority_only: bool = True,
    district_id: str | None = None,
    alert_category: str | None = None,
    severity: str | None = None,
    exclude_national: bool = False,
    limit: int = 100,
) -> list[tuple[Alert, AlertSource, float | None, float | None]]:
    """Return active alerts joined with source metadata and extracted coordinates."""
    stmt = _alert_join_select().where(
        Alert.is_active.is_(True),
        AlertSource.is_active.is_(True),
    )
    if exclude_national:
        stmt = stmt.where(
            Alert.location_precision != "National",
            Alert.geom.is_not(None),
        )
    if high_priority_only:
        stmt = stmt.where(Alert.is_high_priority.is_(True))
    if district_id:
        stmt = stmt.where(
            or_(
                Alert.primary_district_id == district_id,
                Alert.affected_district_ids.contains([district_id]),
            )
        )
    if alert_category:
        stmt = stmt.where(Alert.alert_category == alert_category)
    if severity:
        stmt = stmt.where(Alert.severity == severity)
    stmt = stmt.order_by(
        Alert.is_high_priority.desc(),
        Alert.issued_at.desc(),
        Alert.id.asc(),
    ).limit(limit)
    result = await session.execute(stmt)
    return [_format_alert_row(row) for row in result.all()]


async def get_alert_by_id(
    session: AsyncSession, alert_id: UUID
) -> tuple[Alert, AlertSource, float | None, float | None] | None:
    """Fetch a single alert by UUID joined with its AlertSource and coordinates."""
    result = await session.execute(_alert_join_select().where(Alert.id == alert_id))
    row = result.first()
    if row is None:
        return None
    return _format_alert_row(row)


async def upsert_alert(
    session: AsyncSession,
    payload: dict[str, Any],
    *,
    existing: Alert | None | object = _UNSET,
) -> tuple[Alert, bool]:
    """Insert or idempotently update an alert keyed on (source_id, external_id)."""
    if existing is _UNSET:
        source_id = payload["source_id"]
        external_id = payload["external_id"]
        result = await session.execute(
            select(Alert).where(
                Alert.source_id == source_id,
                Alert.external_id == external_id,
            )
        )
        resolved_existing = result.scalar_one_or_none()
    else:
        resolved_existing = existing  # type: ignore[assignment]

    if resolved_existing is None:
        alert = Alert(**payload)
        session.add(alert)
        await session.flush()
        return (alert, True)

    changed = any(
        field in payload and _alert_field_changed(getattr(resolved_existing, field), payload[field])
        for field in _ALERT_CHANGE_FIELDS
    )
    if not changed:
        return (resolved_existing, False)

    for key, value in payload.items():
        if key not in ("id", "source_id", "external_id", "created_at"):
            setattr(resolved_existing, key, value)
    resolved_existing.updated_at = datetime.now(UTC)
    await session.flush()
    return (resolved_existing, True)


async def expire_stale_alerts(
    session: AsyncSession, now_utc: datetime
) -> list[Alert]:
    """Deactivate active alerts past expires_at or legacy null-expiry rows older than 14d."""
    legacy_cutoff = now_utc - timedelta(days=14)
    stmt = (
        update(Alert)
        .where(
            Alert.is_active.is_(True),
            or_(
                and_(Alert.expires_at.is_not(None), Alert.expires_at <= now_utc),
                and_(Alert.expires_at.is_(None), Alert.issued_at <= legacy_cutoff),
            ),
        )
        .values(is_active=False, updated_at=now_utc)
        .returning(Alert)
        .execution_options(populate_existing=True)
    )
    result = await session.execute(stmt)
    expired = list(result.scalars().all())
    await session.flush()
    return expired


async def retire_cancelled_alerts(
    session: AsyncSession,
    *,
    source_id: str,
    identifiers: Sequence[str],
    now_utc: datetime,
) -> list[Alert]:
    """Deactivate active alerts matching CAP <references> identifiers for a source."""
    unique_ids = [ident.strip() for ident in dict.fromkeys(identifiers) if ident and ident.strip()]
    if not unique_ids:
        return []

    id_clauses = []
    for ident in unique_ids:
        escaped = ident.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        id_clauses.append(Alert.external_id == ident)
        id_clauses.append(Alert.external_id.like(f"{escaped}:%", escape="\\"))

    stmt = (
        update(Alert)
        .where(
            Alert.source_id == source_id,
            Alert.is_active.is_(True),
            or_(*id_clauses),
        )
        .values(is_active=False, updated_at=now_utc)
        .returning(Alert)
        .execution_options(populate_existing=True)
    )
    result = await session.execute(stmt)
    retired = list(result.scalars().all())
    await session.flush()
    return retired


async def get_cluster_by_id(
    session: AsyncSession, cluster_id: UUID
) -> NewsCluster | None:
    """Fetch a single news cluster by UUID."""
    result = await session.execute(
        select(NewsCluster).where(NewsCluster.id == cluster_id)
    )
    return result.scalar_one_or_none()


async def list_cluster_articles(
    session: AsyncSession,
    cluster_id: UUID,
    *,
    include_wire_duplicates: bool = True,
    include_embeddings: bool = True,
) -> list[tuple[NewsArticle, Outlet]]:
    """Fetch articles belonging to a cluster joined with outlet metadata."""
    stmt = (
        select(NewsArticle, Outlet)
        .join(Outlet, NewsArticle.outlet_id == Outlet.id)
        .where(NewsArticle.cluster_id == cluster_id)
    )
    if not include_embeddings:
        stmt = stmt.options(
            defer(NewsArticle.dense_embedding),
            defer(NewsArticle.title_embedding),
            defer(NewsArticle.raw_html_zstd),
        )
    if not include_wire_duplicates:
        stmt = stmt.where(NewsArticle.is_wire_duplicate.is_(False))
    stmt = stmt.order_by(NewsArticle.published_time.asc(), NewsArticle.id.asc())
    result = await session.execute(stmt)
    return list(result.all())


async def upsert_cluster_vectors(
    session: AsyncSession,
    cluster_id: UUID,
    *,
    centroid_embedding: Any | None = None,
    title_centroid_embedding: Any | None = None,
    update_body: bool = True,
    update_title: bool = True,
) -> None:
    """Upsert halfvec(1024) cluster embeddings into news_cluster_vectors."""
    values: dict[str, Any] = {"cluster_id": cluster_id}
    update_set: dict[str, Any] = {}
    if update_body:
        values["centroid_embedding"] = centroid_embedding
        update_set["centroid_embedding"] = centroid_embedding
    if update_title:
        values["title_centroid_embedding"] = title_centroid_embedding
        update_set["title_centroid_embedding"] = title_centroid_embedding
    if not update_set:
        return
    stmt = (
        pg_insert(NewsClusterVector)
        .values(**values)
        .on_conflict_do_update(
            index_elements=[NewsClusterVector.cluster_id],
            set_=update_set,
        )
    )
    await session.execute(stmt)


async def get_cluster_vector(
    session: AsyncSession,
    cluster_id: UUID,
) -> NewsClusterVector | None:
    """Fetch vertically partitioned vectors for a cluster."""
    result = await session.execute(
        select(NewsClusterVector).where(NewsClusterVector.cluster_id == cluster_id)
    )
    return result.scalar_one_or_none()


async def list_clusters_articles_bulk(
    session: AsyncSession,
    cluster_ids: Sequence[UUID],
    *,
    include_wire_duplicates: bool = True,
    include_embeddings: bool = False,
    include_body: bool = True,
    chunk_size: int = 500,
) -> dict[UUID, list[tuple[NewsArticle, Outlet]]]:
    """Fetch articles joined with outlets for many clusters in chunked IN queries."""
    unique_ids = list(dict.fromkeys(cluster_ids))
    grouped: dict[UUID, list[tuple[NewsArticle, Outlet]]] = {cid: [] for cid in unique_ids}
    if not unique_ids:
        return grouped

    step = max(1, int(chunk_size))
    for start in range(0, len(unique_ids), step):
        chunk = unique_ids[start : start + step]
        stmt = (
            select(NewsArticle, Outlet)
            .join(Outlet, NewsArticle.outlet_id == Outlet.id)
            .where(NewsArticle.cluster_id.in_(chunk))
        )
        if not include_embeddings:
            deferred_cols = [
                defer(NewsArticle.dense_embedding),
                defer(NewsArticle.title_embedding),
                defer(NewsArticle.raw_html_zstd),
                defer(NewsArticle.minhash_sig),
                defer(NewsArticle.body_norm),
            ]
            if not include_body:
                deferred_cols.append(defer(NewsArticle.body))
            stmt = stmt.options(*deferred_cols)
        elif not include_body:
            stmt = stmt.options(defer(NewsArticle.body))
        if not include_wire_duplicates:
            stmt = stmt.where(NewsArticle.is_wire_duplicate.is_(False))
        stmt = stmt.order_by(NewsArticle.published_time.asc(), NewsArticle.id.asc())
        rows = (await session.execute(stmt)).all()
        for art, outlet in rows:
            if art.cluster_id is not None and art.cluster_id in grouped:
                grouped[art.cluster_id].append((art, outlet))
    return grouped


async def list_cluster_revisions(
    session: AsyncSession, cluster_id: UUID
) -> list[ClusterRevision]:
    """Fetch append-only revisions for a cluster ordered chronologically."""
    result = await session.execute(
        select(ClusterRevision)
        .where(ClusterRevision.cluster_id == cluster_id)
        .order_by(ClusterRevision.revision_no.asc())
    )
    return list(result.scalars().all())


async def list_clusters_revisions_bulk(
    session: AsyncSession,
    cluster_ids: Sequence[UUID],
    *,
    chunk_size: int = 500,
) -> dict[UUID, list[ClusterRevision]]:
    """Fetch revisions for many clusters in chunked IN queries."""
    unique_ids = list(dict.fromkeys(cluster_ids))
    grouped: dict[UUID, list[ClusterRevision]] = {cid: [] for cid in unique_ids}
    if not unique_ids:
        return grouped

    step = max(1, int(chunk_size))
    for start in range(0, len(unique_ids), step):
        chunk = unique_ids[start : start + step]
        result = await session.execute(
            select(ClusterRevision)
            .where(ClusterRevision.cluster_id.in_(chunk))
            .order_by(
                ClusterRevision.cluster_id.asc(),
                ClusterRevision.revision_no.asc(),
            )
        )
        for rev in result.scalars().all():
            if rev.cluster_id in grouped:
                grouped[rev.cluster_id].append(rev)
    return grouped


async def insert_outbox_event(
    session: AsyncSession,
    *,
    event_type: str,
    district_id: str | None,
    affected_dates: list[str],
    payload: dict[str, Any],
) -> RealtimeOutbox:
    """Insert an event into realtime_outbox (trigger notifies pg_notify)."""
    row = RealtimeOutbox(
        event_type=event_type,
        district_id=district_id,
        affected_dates=affected_dates,
        payload=payload,
    )
    session.add(row)
    await session.flush()
    return row


async def get_today_llm_spend_usd(session: AsyncSession) -> float:
    """Return today's LLM spend in Asia/Dhaka date."""
    dhaka_date_expr = func.date(func.timezone("Asia/Dhaka", func.now()))
    result = await session.execute(
        select(LlmUsageLedger.cost_usd).where(
            LlmUsageLedger.usage_date == dhaka_date_expr
        )
    )
    val = result.scalar_one_or_none()
    return float(val) if val is not None else 0.0


async def record_llm_usage(
    session: AsyncSession,
    *,
    prompt_tokens: int,
    completion_tokens: int,
    cost_usd: float,
) -> None:
    """Upsert today's Asia/Dhaka LLM usage counters atomically."""
    await session.execute(
        text(
            """
            INSERT INTO llm_usage_ledger (
                usage_date, calls, prompt_tokens, completion_tokens, cost_usd
            )
            VALUES (
                (now() AT TIME ZONE 'Asia/Dhaka')::date,
                1,
                :prompt_tokens,
                :completion_tokens,
                :cost_usd
            )
            ON CONFLICT (usage_date) DO UPDATE SET
                calls = llm_usage_ledger.calls + 1,
                prompt_tokens = llm_usage_ledger.prompt_tokens + EXCLUDED.prompt_tokens,
                completion_tokens = llm_usage_ledger.completion_tokens + EXCLUDED.completion_tokens,
                cost_usd = llm_usage_ledger.cost_usd + EXCLUDED.cost_usd
            """
        ),
        {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "cost_usd": cost_usd,
        },
    )


async def load_model_daily_usage(
    session: AsyncSession,
    *,
    usage_date_pt: date,
    profile: str,
    key_fingerprint: str,
) -> dict[str, tuple[int, datetime | None]]:
    """Return {model: (calls, exhausted_until)} for a scoped Pacific-Time day."""
    result = await session.execute(
        select(
            LlmModelDailyUsage.model,
            LlmModelDailyUsage.calls,
            LlmModelDailyUsage.exhausted_until,
        ).where(
            LlmModelDailyUsage.usage_date_pt == usage_date_pt,
            LlmModelDailyUsage.profile == profile,
            LlmModelDailyUsage.key_fingerprint == key_fingerprint,
        )
    )
    return {
        str(model): (int(calls), exhausted_until)
        for model, calls, exhausted_until in result.all()
    }


async def record_model_daily_usage(
    session: AsyncSession,
    *,
    usage_date_pt: date,
    profile: str,
    key_fingerprint: str,
    model: str,
    prompt_tokens: int,
    completion_tokens: int,
) -> None:
    """Atomically increment Pacific-Time daily usage counters for one model."""
    await session.execute(
        text(
            """
            INSERT INTO llm_model_daily_usage (
                usage_date_pt,
                profile,
                key_fingerprint,
                model,
                calls,
                prompt_tokens,
                completion_tokens,
                updated_at
            )
            VALUES (
                :usage_date_pt,
                :profile,
                :key_fingerprint,
                :model,
                1,
                :prompt_tokens,
                :completion_tokens,
                now()
            )
            ON CONFLICT (usage_date_pt, profile, key_fingerprint, model) DO UPDATE SET
                calls = llm_model_daily_usage.calls + 1,
                prompt_tokens = (
                    llm_model_daily_usage.prompt_tokens + EXCLUDED.prompt_tokens
                ),
                completion_tokens = (
                    llm_model_daily_usage.completion_tokens + EXCLUDED.completion_tokens
                ),
                updated_at = now()
            """
        ),
        {
            "usage_date_pt": usage_date_pt,
            "profile": profile,
            "key_fingerprint": key_fingerprint,
            "model": model,
            "prompt_tokens": max(0, int(prompt_tokens)),
            "completion_tokens": max(0, int(completion_tokens)),
        },
    )


async def mark_model_daily_exhausted(
    session: AsyncSession,
    *,
    usage_date_pt: date,
    profile: str,
    key_fingerprint: str,
    model: str,
    exhausted_until: datetime,
) -> None:
    """Atomically record or extend a model's Pacific-Time daily exhaustion timestamp."""
    await session.execute(
        text(
            """
            INSERT INTO llm_model_daily_usage (
                usage_date_pt,
                profile,
                key_fingerprint,
                model,
                calls,
                prompt_tokens,
                completion_tokens,
                exhausted_until,
                updated_at
            )
            VALUES (
                :usage_date_pt,
                :profile,
                :key_fingerprint,
                :model,
                0,
                0,
                0,
                :exhausted_until,
                now()
            )
            ON CONFLICT (usage_date_pt, profile, key_fingerprint, model) DO UPDATE SET
                exhausted_until = GREATEST(
                    COALESCE(llm_model_daily_usage.exhausted_until, EXCLUDED.exhausted_until),
                    EXCLUDED.exhausted_until
                ),
                updated_at = now()
            """
        ),
        {
            "usage_date_pt": usage_date_pt,
            "profile": profile,
            "key_fingerprint": key_fingerprint,
            "model": model,
            "exhausted_until": exhausted_until,
        },
    )


async def get_table_counts(session: AsyncSession) -> dict[str, int]:
    """Return row counts for core seeded tables."""
    tables = (
        "divisions",
        "districts",
        "upazilas",
        "unions",
        "gazetteer_landmarks",
        "outlets",
        "alert_sources",
        "alerts",
        "news_articles",
        "news_clusters",
        "cluster_revisions",
        "developing_events",
    )
    counts: dict[str, int] = {}
    for table in tables:
        res = await session.execute(text(f"SELECT COUNT(*) FROM {table}"))
        counts[table] = int(res.scalar_one())
    return counts


async def get_cluster_coordinates(
    session: AsyncSession, cluster_id: UUID
) -> tuple[float, float] | None:
    """Return (longitude, latitude) for a localized cluster."""
    res = await session.execute(
        select(
            func.ST_X(NewsCluster.geom),
            func.ST_Y(NewsCluster.geom),
        ).where(NewsCluster.id == cluster_id, NewsCluster.geom.is_not(None))
    )
    row = res.first()
    if row is None or row[0] is None or row[1] is None:
        return None
    return (float(row[0]), float(row[1]))


async def touch_cluster_updated_at(
    session: AsyncSession, cluster_id: UUID, updated_at: datetime
) -> None:
    """Update cluster updated_at timestamp."""
    await session.execute(
        text("UPDATE news_clusters SET updated_at = :ts WHERE id = :cid"),
        {"ts": updated_at, "cid": cluster_id},
    )


async def claim_pending_summary_clusters(
    session: AsyncSession,
    *,
    limit: int,
    max_attempts: int = 3,
    stale_minutes: int = 10,
    now_utc: datetime | None = None,
) -> list[UUID]:
    """Claim pending or stale in-progress clusters for LLM summarization via SKIP LOCKED."""
    if limit <= 0:
        return []
    now = now_utc or datetime.now(UTC)
    if now.tzinfo is None:
        now = now.replace(tzinfo=UTC)
    stale_cutoff = now - timedelta(minutes=stale_minutes)

    await session.execute(
        update(NewsCluster)
        .where(
            NewsCluster.summary_status == "in_progress",
            NewsCluster.summary_last_error_at.is_not(None),
            NewsCluster.summary_last_error_at < stale_cutoff,
            NewsCluster.summary_attempts >= max_attempts,
        )
        .values(summary_status="failed")
    )
    await session.flush()

    stmt = (
        select(NewsCluster.id)
        .where(
            or_(
                NewsCluster.summary_status == "pending_llm",
                and_(
                    NewsCluster.summary_status == "in_progress",
                    NewsCluster.summary_last_error_at.is_not(None),
                    NewsCluster.summary_last_error_at < stale_cutoff,
                ),
            ),
            NewsCluster.summary_attempts < max_attempts,
        )
        .order_by(NewsCluster.updated_at.asc(), NewsCluster.id.asc())
        .limit(limit)
        .with_for_update(skip_locked=True)
    )
    claimed_ids = list((await session.execute(stmt)).scalars().all())
    if not claimed_ids:
        return []

    await session.execute(
        update(NewsCluster)
        .where(NewsCluster.id.in_(claimed_ids))
        .values(
            summary_status="in_progress",
            summary_attempts=NewsCluster.summary_attempts + 1,
            summary_last_error_at=now,
        )
    )
    await session.flush()
    return claimed_ids


async def mark_cluster_summary_pending(
    session: AsyncSession,
    cluster_id: UUID,
    *,
    reset_attempts: bool = False,
) -> None:
    """Enqueue a cluster for durable LLM summarization."""
    values: dict[str, Any] = {"summary_status": "pending_llm"}
    if reset_attempts:
        values["summary_attempts"] = 0
        values["summary_last_error_at"] = None
    await session.execute(
        update(NewsCluster).where(NewsCluster.id == cluster_id).values(**values)
    )
    await session.flush()


async def release_summary_claim(
    session: AsyncSession,
    cluster_id: UUID,
    *,
    status: Literal["pending_llm", "llm_ready", "extractive_only", "failed"],
    last_error_at: datetime | None = None,
    reset_attempts: bool = False,
) -> None:
    """Transition a claimed cluster out of 'in_progress' to its terminal or retry status."""
    values: dict[str, Any] = {
        "summary_status": status,
        "summary_last_error_at": last_error_at,
    }
    if reset_attempts:
        values["summary_attempts"] = 0
    await session.execute(
        update(NewsCluster).where(NewsCluster.id == cluster_id).values(**values)
    )
    await session.flush()


async def release_orphaned_in_progress_summaries(
    session: AsyncSession,
    *,
    max_attempts: int = 3,
) -> int:
    """Reset orphaned 'in_progress' summary rows back to 'pending_llm' without burning retries."""
    res = await session.execute(
        update(NewsCluster)
        .where(NewsCluster.summary_status == "in_progress")
        .values(
            summary_status="pending_llm",
            summary_attempts=func.greatest(
                0, func.least(NewsCluster.summary_attempts, max_attempts) - 1
            ),
            summary_last_error_at=None,
        )
    )
    await session.flush()
    return int(res.rowcount or 0)


async def resolve_merged_cluster_id(
    session: AsyncSession,
    cluster_id: UUID,
    *,
    max_hops: int = 5,
) -> UUID:
    """Follow cluster_merges redirects up to max_hops safely (cycle-protected)."""
    current = cluster_id
    visited: set[UUID] = {current}
    for _ in range(max(0, max_hops)):
        res = await session.execute(
            select(ClusterMerge.survivor_cluster_id).where(
                ClusterMerge.absorbed_cluster_id == current
            )
        )
        next_id = res.scalar_one_or_none()
        if next_id is None or next_id in visited:
            break
        visited.add(next_id)
        current = next_id
    return current


async def record_cluster_merge(
    session: AsyncSession,
    absorbed_id: UUID,
    survivor_id: UUID,
) -> ClusterMerge:
    """Record absorbed_id -> survivor_id merge and reparent prior redirects safely."""
    resolved_survivor = await resolve_merged_cluster_id(session, survivor_id)
    if absorbed_id == resolved_survivor:
        raise ValueError(f"Cannot merge cluster {absorbed_id} into itself.")

    # Reparent any earlier absorbed clusters pointing at absorbed_id so deleting
    # absorbed_id from news_clusters does not cascade-delete transitive redirects.
    await session.execute(
        update(ClusterMerge)
        .where(ClusterMerge.survivor_cluster_id == absorbed_id)
        .values(survivor_cluster_id=resolved_survivor)
    )

    stmt = (
        pg_insert(ClusterMerge)
        .values(
            absorbed_cluster_id=absorbed_id,
            survivor_cluster_id=resolved_survivor,
        )
        .on_conflict_do_update(
            index_elements=[ClusterMerge.absorbed_cluster_id],
            set_={
                "survivor_cluster_id": resolved_survivor,
                "merged_at": func.now(),
            },
        )
        .returning(ClusterMerge)
    )
    res = await session.execute(stmt)
    row = res.scalar_one()
    await session.flush()
    return row


async def get_developing_event_policy(
    session: AsyncSession,
) -> DevelopingEventPolicy:
    """Return singleton developing_event_policy row, defaulting to manual if absent."""
    row = await session.get(DevelopingEventPolicy, 1, populate_existing=True)
    if row is not None:
        return row
    from decimal import Decimal

    return DevelopingEventPolicy(
        id=1,
        mode="manual",
        allow_crisis=True,
        allow_trending=False,
        min_corroboration=Decimal("75.00"),
        min_sources=4,
        max_auto_live=5,
        updated_at=datetime.now(UTC),
    )


async def get_auto_live_event_ids(
    session: AsyncSession,
    policy: DevelopingEventPolicy,
) -> set[UUID]:
    """Return IDs of top-N unapproved active events auto-published under autopilot."""
    if policy.mode != "autopilot":
        return set()
    allowed_tiers: list[str] = []
    if policy.allow_crisis:
        allowed_tiers.append("crisis")
    if policy.allow_trending:
        allowed_tiers.append("trending")
    if not allowed_tiers:
        return set()
    stmt = (
        select(DevelopingEvent.id)
        .where(
            DevelopingEvent.is_approved.is_(False),
            DevelopingEvent.is_force_retired.is_(False),
            DevelopingEvent.status.in_(("developing", "monitoring")),
            DevelopingEvent.sensitivity_tier.in_(allowed_tiers),
            DevelopingEvent.max_corroboration_index >= policy.min_corroboration,
            DevelopingEvent.unique_original_sources_count >= policy.min_sources,
        )
        .order_by(
            DevelopingEvent.spotlight_score.desc(),
            DevelopingEvent.last_development_at.desc(),
            DevelopingEvent.id.asc(),
        )
        .limit(policy.max_auto_live)
    )
    return set((await session.execute(stmt)).scalars().all())


async def get_effective_public_active_event_ids(
    session: AsyncSession,
    policy: DevelopingEventPolicy | None = None,
) -> set[UUID]:
    """Return all active non-force-retired event IDs publicly visible under policy."""
    if policy is None:
        policy = await get_developing_event_policy(session)
    conditions = [
        DevelopingEvent.is_force_retired.is_(False),
        DevelopingEvent.status.in_(("developing", "monitoring")),
    ]
    if policy.mode == "manual":
        conditions.append(DevelopingEvent.is_approved.is_(True))
    elif policy.mode == "autopilot":
        auto_ids = await get_auto_live_event_ids(session, policy)
        if auto_ids:
            conditions.append(
                or_(
                    DevelopingEvent.is_approved.is_(True),
                    DevelopingEvent.id.in_(auto_ids),
                )
            )
        else:
            conditions.append(DevelopingEvent.is_approved.is_(True))
    stmt = select(DevelopingEvent.id).where(*conditions)
    return set((await session.execute(stmt)).scalars().all())


async def list_active_developing_events(
    session: AsyncSession,
    *,
    include_recent: bool = False,
    limit: int = 20,
    tier: Literal["crisis", "trending"] | None = None,
) -> tuple[list[DevelopingEvent], list[DevelopingEvent]]:
    """Return active (developing/monitoring) events and optional recent retired events."""
    policy = await get_developing_event_policy(session)
    active_conditions = [
        DevelopingEvent.status.in_(("developing", "monitoring")),
        DevelopingEvent.is_force_retired.is_(False),
    ]
    if policy.mode == "manual":
        active_conditions.append(DevelopingEvent.is_approved.is_(True))
    elif policy.mode == "autopilot":
        auto_ids = await get_auto_live_event_ids(session, policy)
        if auto_ids:
            active_conditions.append(
                or_(
                    DevelopingEvent.is_approved.is_(True),
                    DevelopingEvent.id.in_(auto_ids),
                )
            )
        else:
            active_conditions.append(DevelopingEvent.is_approved.is_(True))
    if tier is not None:
        active_conditions.append(DevelopingEvent.sensitivity_tier == tier)
    active_stmt = (
        select(DevelopingEvent)
        .where(*active_conditions)
        .order_by(
            DevelopingEvent.is_pinned_spotlight.desc(),
            DevelopingEvent.pinned_at.desc().nulls_last(),
            DevelopingEvent.spotlight_score.desc(),
            DevelopingEvent.last_development_at.desc(),
            DevelopingEvent.id.asc(),
        )
        .limit(limit)
    )
    active_events = list((await session.execute(active_stmt)).scalars().all())

    if not include_recent:
        return (active_events, [])

    cutoff = datetime.now(UTC) - timedelta(days=14)
    recent_conditions = [
        DevelopingEvent.status.in_(("resolved", "archived")),
        DevelopingEvent.is_force_retired.is_(False),
        DevelopingEvent.last_development_at >= cutoff,
    ]
    if policy.mode != "open":
        recent_conditions.append(DevelopingEvent.is_approved.is_(True))
    if tier is not None:
        recent_conditions.append(DevelopingEvent.sensitivity_tier == tier)
    recent_stmt = (
        select(DevelopingEvent)
        .where(*recent_conditions)
        .order_by(
            DevelopingEvent.last_development_at.desc(),
            DevelopingEvent.spotlight_score.desc(),
            DevelopingEvent.id.asc(),
        )
        .limit(limit)
    )
    recent_events = list((await session.execute(recent_stmt)).scalars().all())
    return (active_events, recent_events)


async def get_developing_event_with_clusters(
    session: AsyncSession,
    event_id: UUID,
    *,
    include_unapproved: bool = False,
) -> (
    tuple[
        DevelopingEvent,
        list[
            tuple[
                NewsCluster,
                str | None,
                str | None,
                str | None,
                str | None,
                float | None,
                float | None,
            ]
        ],
    ]
    | None
):
    """Fetch a DevelopingEvent and its chronologically ordered member cluster tuples."""
    conditions = [DevelopingEvent.id == event_id]
    if not include_unapproved:
        policy = await get_developing_event_policy(session)
        conditions.append(DevelopingEvent.is_force_retired.is_(False))
        if policy.mode == "manual":
            conditions.append(DevelopingEvent.is_approved.is_(True))
        elif policy.mode == "autopilot":
            auto_ids = await get_auto_live_event_ids(session, policy)
            if auto_ids:
                conditions.append(
                    or_(
                        DevelopingEvent.is_approved.is_(True),
                        and_(
                            DevelopingEvent.status.in_(("developing", "monitoring")),
                            DevelopingEvent.id.in_(auto_ids),
                        ),
                    )
                )
            else:
                conditions.append(DevelopingEvent.is_approved.is_(True))
    ev_res = await session.execute(select(DevelopingEvent).where(*conditions))
    event = ev_res.scalar_one_or_none()
    if event is None:
        return None

    clusters_stmt = (
        select(
            NewsCluster,
            District.name_en,
            District.name_bn,
            Upazila.name_en,
            Upazila.name_bn,
            func.ST_X(NewsCluster.geom),
            func.ST_Y(NewsCluster.geom),
        )
        .outerjoin(District, NewsCluster.district_id == District.id)
        .outerjoin(Upazila, NewsCluster.upazila_id == Upazila.id)
        .where(NewsCluster.developing_event_id == event_id)
        .order_by(
            NewsCluster.event_time.asc(),
            NewsCluster.created_at.asc(),
            NewsCluster.id.asc(),
        )
    )
    raw_rows = (await session.execute(clusters_stmt)).all()
    cluster_rows: list[
        tuple[
            NewsCluster,
            str | None,
            str | None,
            str | None,
            str | None,
            float | None,
            float | None,
        ]
    ] = [
        (
            cluster,
            dist_en,
            dist_bn,
            upz_en,
            upz_bn,
            float(lon) if lon is not None else None,
            float(lat) if lat is not None else None,
        )
        for cluster, dist_en, dist_bn, upz_en, upz_bn, lon, lat in raw_rows
    ]
    return (event, cluster_rows)


_FRONTIER_BATCH_SIZE = 500


def hash_url(url: str) -> bytes:
    """Return raw 32-byte SHA-256 digest of a canonicalized (stripped) URL."""
    return hashlib.sha256(url.strip().encode("utf-8")).digest()


async def upsert_seen_urls(
    session: AsyncSession,
    entries: Sequence[tuple[str, str, str]],
    *,
    seen_at: datetime | None = None,
    chunk_size: int = _FRONTIER_BATCH_SIZE,
) -> int:
    """Upsert (url, outlet_id, status) rows into seen_urls keyed by SHA-256 url_hash."""
    if not entries:
        return 0
    ref_ts = seen_at or datetime.now(UTC)
    deduped: dict[bytes, dict[str, Any]] = {}
    for url, outlet_id, status in entries:
        cleaned = url.strip()
        if not cleaned:
            continue
        url_digest = hash_url(cleaned)
        deduped[url_digest] = {
            "url_hash": url_digest,
            "outlet_id": outlet_id,
            "status": status,
            "seen_at": ref_ts,
        }
    rows = list(deduped.values())
    if not rows:
        return 0
    step = max(1, int(chunk_size))
    for start in range(0, len(rows), step):
        batch = rows[start : start + step]
        stmt = pg_insert(SeenUrl).values(batch)
        stmt = stmt.on_conflict_do_update(
            index_elements=[SeenUrl.url_hash],
            set_={
                "status": stmt.excluded.status,
                "seen_at": stmt.excluded.seen_at,
            },
        )
        await session.execute(stmt)
    return len(rows)


async def enqueue_feed_frontier_candidates(
    session: AsyncSession,
    outlet_id: str,
    candidates: Sequence[Mapping[str, Any]],
    *,
    discovered_at: datetime | None = None,
    chunk_size: int = _FRONTIER_BATCH_SIZE,
) -> int:
    """Bulk-enqueue unseen Gate-1-passing candidates into feed_frontier (ON CONFLICT DO NOTHING)."""
    if not candidates:
        return 0
    base_ts = discovered_at or datetime.now(UTC)
    deduped: dict[bytes, dict[str, Any]] = {}
    for idx, cand in enumerate(candidates):
        raw_url = str(cand.get("url") or "").strip()
        if not raw_url:
            continue
        digest = hash_url(raw_url)
        if digest in deduped:
            continue
        # Offset by microseconds to preserve feed order when draining batches.
        disc_ts = base_ts + timedelta(microseconds=idx)
        raw_cats = cand.get("rss_categories") or []
        deduped[digest] = {
            "url_hash": digest,
            "outlet_id": outlet_id,
            "url": raw_url,
            "title": cand.get("title"),
            "published_hint": cand.get("published_hint"),
            "lastmod_hint": cand.get("lastmod_hint"),
            "rss_categories": list(raw_cats),
            "status": "queued",
            "attempts": 0,
            "discovered_at": disc_ts,
            "next_retry_at": base_ts,
        }
    rows = list(deduped.values())
    if not rows:
        return 0
    inserted = 0
    step = max(1, int(chunk_size))
    for start in range(0, len(rows), step):
        batch = rows[start : start + step]
        stmt = (
            pg_insert(FeedFrontier)
            .values(batch)
            .on_conflict_do_nothing(index_elements=[FeedFrontier.url_hash])
            .returning(FeedFrontier.url_hash)
        )
        res = await session.execute(stmt)
        inserted += len(res.all())
    return inserted


async def list_outlet_ids_with_due_frontier(
    session: AsyncSession,
    *,
    now_utc: datetime | None = None,
    max_attempts: int = 3,
) -> set[str]:
    """Return outlet IDs that currently have at least one due queued feed_frontier row."""
    ref_now = now_utc or datetime.now(UTC)
    stmt = (
        select(FeedFrontier.outlet_id)
        .distinct()
        .where(
            FeedFrontier.status == "queued",
            FeedFrontier.next_retry_at <= ref_now,
            FeedFrontier.attempts < max_attempts,
        )
    )
    res = await session.execute(stmt)
    return {str(oid) for oid in res.scalars().all()}


async def dequeue_feed_frontier_batch(
    session: AsyncSession,
    outlet_id: str,
    limit: int,
    *,
    now_utc: datetime | None = None,
    max_attempts: int = 3,
) -> list[FeedFrontier]:
    """Select due queued feed_frontier rows for an outlet ordered for fair FIFO draining."""
    if limit <= 0:
        return []
    ref_now = now_utc or datetime.now(UTC)
    stmt = (
        select(FeedFrontier)
        .where(
            FeedFrontier.outlet_id == outlet_id,
            FeedFrontier.status == "queued",
            FeedFrontier.next_retry_at <= ref_now,
            FeedFrontier.attempts < max_attempts,
        )
        .order_by(
            FeedFrontier.next_retry_at.asc(),
            FeedFrontier.discovered_at.asc(),
            FeedFrontier.url_hash.asc(),
        )
        .limit(limit)
    )
    res = await session.execute(stmt)
    return list(res.scalars().all())


async def mark_feed_frontier_fetched(
    session: AsyncSession,
    url_hashes: Sequence[bytes],
    *,
    chunk_size: int = _FRONTIER_BATCH_SIZE,
) -> int:
    """Mark feed_frontier rows as fetched."""
    unique_hashes = list(dict.fromkeys(url_hashes))
    if not unique_hashes:
        return 0
    updated = 0
    step = max(1, int(chunk_size))
    for start in range(0, len(unique_hashes), step):
        chunk = unique_hashes[start : start + step]
        res = await session.execute(
            update(FeedFrontier)
            .where(FeedFrontier.url_hash.in_(chunk))
            .values(status="fetched")
        )
        updated += int(res.rowcount or 0)
    return updated


async def mark_feed_frontier_failed_or_retry(
    session: AsyncSession,
    url_hashes: Sequence[bytes],
    *,
    now_utc: datetime | None = None,
    max_attempts: int = 3,
    base_backoff_minutes: int = 10,
    chunk_size: int = _FRONTIER_BATCH_SIZE,
) -> int:
    """Increment attempts and schedule exponential backoff or mark failed at max_attempts."""
    unique_hashes = list(dict.fromkeys(url_hashes))
    if not unique_hashes:
        return 0
    ref_now = now_utc or datetime.now(UTC)
    next_retry_expr = case(
        (
            FeedFrontier.attempts <= 0,
            ref_now + timedelta(minutes=base_backoff_minutes),
        ),
        (
            FeedFrontier.attempts == 1,
            ref_now + timedelta(minutes=base_backoff_minutes * 2),
        ),
        else_=ref_now + timedelta(minutes=base_backoff_minutes * 4),
    )
    updated = 0
    step = max(1, int(chunk_size))
    for start in range(0, len(unique_hashes), step):
        chunk = unique_hashes[start : start + step]
        res = await session.execute(
            update(FeedFrontier)
            .where(FeedFrontier.url_hash.in_(chunk))
            .values(
                attempts=FeedFrontier.attempts + 1,
                status=case(
                    (FeedFrontier.attempts + 1 >= max_attempts, "failed"),
                    else_="queued",
                ),
                next_retry_at=case(
                    (
                        FeedFrontier.attempts + 1 >= max_attempts,
                        FeedFrontier.next_retry_at,
                    ),
                    else_=next_retry_expr,
                ),
            )
        )
        updated += int(res.rowcount or 0)
    return updated


async def bulk_insert_news_articles(
    session: AsyncSession,
    rows: Sequence[Mapping[str, Any]],
    *,
    chunk_size: int = 200,
) -> list[tuple[UUID, str]]:
    """Bulk-insert NewsArticle rows with ON CONFLICT (url) DO NOTHING RETURNING id, url."""
    if not rows:
        return []
    created: list[tuple[UUID, str]] = []
    step = max(1, int(chunk_size))
    for start in range(0, len(rows), step):
        batch = [dict(r) for r in rows[start : start + step]]
        stmt = (
            pg_insert(NewsArticle)
            .values(batch)
            .on_conflict_do_nothing(index_elements=[NewsArticle.url])
            .returning(NewsArticle.id, NewsArticle.url)
        )
        res = await session.execute(stmt)
        for created_id, created_url in res.all():
            created.append((created_id, created_url))
    return created


async def mark_articles_transient_or_failed(
    session: AsyncSession,
    article_ids: Sequence[UUID],
    *,
    max_attempts: int = 3,
) -> int:
    """Bulk-mark chunk articles as 'transient_error' (retrying) or 'failed' at max_attempts."""
    unique_ids = list(dict.fromkeys(article_ids))
    if not unique_ids:
        return 0
    stmt = text(
        """
        UPDATE news_articles
        SET pipeline_status = CASE
                WHEN retry_count + 1 >= :max_attempts THEN 'failed'
                ELSE 'transient_error'
            END,
            retry_count = retry_count + 1
        WHERE id = ANY(:ids)
          AND pipeline_status NOT IN ('completed', 'filtered')
        """
    )
    res = await session.execute(
        stmt,
        {"ids": unique_ids, "max_attempts": max_attempts},
    )
    return int(res.rowcount or 0)
