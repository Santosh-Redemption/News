"""Async alert source poller with conditional GET, error isolation, outbox, and expiry."""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
from collections.abc import Callable
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db.models import Alert, AlertSource
from app.db.repositories import (
    expire_stale_alerts,
    insert_outbox_event,
    list_active_alert_sources,
    retire_cancelled_alerts,
    upsert_alert,
)
from app.pipeline.alerts import (
    BST,
    DEFAULT_REQUEST_HEADERS,
    AdapterFetchResult,
    RawAlertItem,
    get_adapter,
)
from app.pipeline.alerts.news_extractor import extract_news_incident_alerts
from app.pipeline.alerts.normalizer import (
    _payload_needs_translation,
    maybe_translate_alert_batch,
    normalize_and_geocode_alert,
)
from app.pipeline.geocoder import GeoGazetteer
from app.pipeline.llm_profiles import get_llm_profile
from app.worker_telemetry import AlertSourceEvent, JobEvent, StageEvent, emit

logger = logging.getLogger(__name__)

_HTTP_TIMEOUT = httpx.Timeout(connect=10.0, read=25.0, write=10.0, pool=10.0)
_MAX_BACKFILL_TRANSLATIONS_PER_SOURCE = 20
_DEFAULT_UPSERT_ALERT = upsert_alert


def _compute_affected_dates(*timestamps: datetime | None) -> list[str]:
    """Compute Asia/Dhaka affected dates, adding D+1 whenever BST hour >= 22."""
    dates: list[str] = []
    seen: set[str] = set()
    for ts in timestamps:
        if ts is None:
            continue
        dt_bst = ts.astimezone(BST) if ts.tzinfo else ts.replace(tzinfo=BST)
        d_str = dt_bst.strftime("%Y-%m-%d")
        if d_str not in seen:
            seen.add(d_str)
            dates.append(d_str)
        if dt_bst.hour >= 22:
            next_str = (dt_bst.date() + timedelta(days=1)).strftime("%Y-%m-%d")
            if next_str not in seen:
                seen.add(next_str)
                dates.append(next_str)
    return dates


def _to_bst_iso(dt: datetime) -> str:
    """Format datetime as Asia/Dhaka ISO 8601 string."""
    dt_bst = dt.astimezone(BST) if dt.tzinfo else dt.replace(tzinfo=BST)
    return dt_bst.isoformat(timespec="seconds")


def _extract_coords_from_wkt(geom_val: Any) -> list[float] | None:
    """Extract [lon, lat] from EWKT POINT string when available."""
    if not isinstance(geom_val, str):
        return None
    prefix = "POINT("
    idx = geom_val.find(prefix)
    if idx == -1:
        return None
    inner = geom_val[idx + len(prefix) :].rstrip(")")
    parts = inner.split()
    if len(parts) < 2:
        return None
    try:
        return [float(parts[0]), float(parts[1])]
    except ValueError:
        return None


def _build_client(
    client_factory: Callable[..., httpx.AsyncClient] | None,
    *,
    verify_ssl: bool,
) -> httpx.AsyncClient:
    """Build an httpx.AsyncClient respecting per-source verify_ssl and optional custom factory."""
    if client_factory is None:
        return httpx.AsyncClient(
            headers=DEFAULT_REQUEST_HEADERS,
            timeout=_HTTP_TIMEOUT,
            follow_redirects=True,
            verify=verify_ssl,
        )

    sig = inspect.signature(client_factory)
    params = sig.parameters
    accepts_kwargs = any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
    )
    kwargs: dict[str, Any] = {}
    if accepts_kwargs or "verify" in params:
        kwargs["verify"] = verify_ssl
    if "headers" in params:
        kwargs["headers"] = DEFAULT_REQUEST_HEADERS
    if "timeout" in params:
        kwargs["timeout"] = _HTTP_TIMEOUT
    if "follow_redirects" in params:
        kwargs["follow_redirects"] = True
    return client_factory(**kwargs)


def _is_source_due(source: AlertSource, now_utc: datetime, *, force_all: bool) -> bool:
    """Return True if an active alert source should be polled in this tick."""
    if force_all or source.last_polled_at is None:
        return True
    last_polled = (
        source.last_polled_at.astimezone(UTC)
        if source.last_polled_at.tzinfo is not None
        else source.last_polled_at.replace(tzinfo=UTC)
    )
    interval_min = max(1, int(source.poll_interval_minutes or 15))
    return now_utc >= last_polled + timedelta(minutes=interval_min)


async def _fetch_source_items(
    client: httpx.AsyncClient,
    source: AlertSource,
) -> AdapterFetchResult:
    """Invoke adapter, preserving fetch() mockability while capturing cache headers."""
    adapter = get_adapter(source.adapter_type)
    if "fetch" in getattr(adapter, "__dict__", {}) or not hasattr(adapter, "fetch_result"):
        items = await adapter.fetch(client, source)
        return AdapterFetchResult(
            items=items,
            etag=source.last_etag,
            last_modified=source.last_modified,
            not_modified=False,
        )
    return await adapter.fetch_result(client, source)  # type: ignore[attr-defined]


def _build_upserted_outbox_payload(alert: Alert, coords: list[float] | None) -> dict[str, Any]:
    """Build alert_upserted SSE outbox payload with required filter attributes."""
    return {
        "id": str(alert.id),
        "source_id": alert.source_id,
        "external_id": alert.external_id,
        "alert_category": alert.alert_category,
        "severity": alert.severity,
        "urgency": alert.urgency,
        "certainty": alert.certainty,
        "is_high_priority": bool(alert.is_high_priority),
        "headline_en": alert.headline_en,
        "headline_bn": alert.headline_bn,
        "summary_en": alert.summary_en,
        "summary_bn": alert.summary_bn,
        "instruction_en": alert.instruction_en,
        "instruction_bn": alert.instruction_bn,
        "source_url": alert.source_url,
        "district_id": alert.primary_district_id,
        "affected_district_ids": list(alert.affected_district_ids or []),
        "location_precision": alert.location_precision,
        "coordinates": coords,
        "issued_at": _to_bst_iso(alert.issued_at),
        "expires_at": _to_bst_iso(alert.expires_at) if alert.expires_at else None,
        "is_active": bool(alert.is_active),
    }


def _build_expired_outbox_payload(alert: Alert) -> dict[str, Any]:
    """Build alert_expired SSE outbox payload with required filter attributes."""
    return {
        "id": str(alert.id),
        "source_id": alert.source_id,
        "alert_category": alert.alert_category,
        "severity": alert.severity,
        "is_high_priority": bool(alert.is_high_priority),
        "district_id": alert.primary_district_id,
    }


async def _record_source_failure(
    session: AsyncSession,
    source: AlertSource,
    *,
    source_id: str,
    now_utc: datetime,
    owns_tx: bool,
) -> bool:
    """Persist alert source failure metadata, rolling back a broken owned session first."""
    if owns_tx:
        try:
            if session.in_transaction() or not getattr(session, "is_active", True):
                await session.rollback()
        except Exception:
            pass
        try:
            fresh_source = await session.get(AlertSource, source_id)
            if fresh_source is not None:
                fresh_source.last_polled_at = now_utc
                fresh_source.consecutive_failures = (
                    int(fresh_source.consecutive_failures or 0) + 1
                )
                await session.commit()
        except Exception as rec_exc:
            logger.warning(
                "Failed to persist alert source failure state for %s: %s",
                source_id,
                rec_exc,
            )
            try:
                await session.rollback()
            except Exception:
                pass
        return True

    if getattr(session, "is_active", True):
        source.last_polled_at = now_utc
        source.consecutive_failures = int(source.consecutive_failures or 0) + 1
    return False


async def poll_due_alert_sources(
    session: AsyncSession,
    *,
    gazetteer: GeoGazetteer | None = None,
    force_all: bool = False,
    client_factory: Callable[..., httpx.AsyncClient] | None = None,
) -> dict[str, int]:
    """Poll active due alert sources, upsert alerts, emit outbox events, and expire stale rows."""
    now_utc = datetime.now(UTC)
    owns_tx = isinstance(session, AsyncSession) and not session.in_transaction()
    stats: dict[str, int] = {
        "polled_sources": 0,
        "succeeded_sources": 0,
        "failed_sources": 0,
        "not_modified_sources": 0,
        "upserted_alerts": 0,
        "changed_alerts": 0,
        "expired_alerts": 0,
    }

    active_sources = await list_active_alert_sources(session)
    due_sources = [
        src for src in active_sources if _is_source_due(src, now_utc, force_all=force_all)
    ]

    active_gazetteer = gazetteer
    if active_gazetteer is None and due_sources:
        loaded = await GeoGazetteer.from_db(session)
        active_gazetteer = loaded if loaded.districts else GeoGazetteer.from_json()

    if due_sources and active_gazetteer is not None:
        source_entries: list[tuple[AlertSource, str, str, str, dict[str, Any]]] = [
            (
                src,
                str(src.id),
                str(src.source_url),
                str(src.adapter_type),
                dict(src.adapter_config or {}),
            )
            for src in due_sources
        ]
        # Release read transaction before HTTP prefetch so slow sources never hit
        # idle_in_transaction_session_timeout.
        if owns_tx and session.in_transaction():
            await session.commit()

        total_due = len(source_entries)
        poll_t0 = time.monotonic()
        async with AsyncExitStack() as stack:
            clients_by_verify: dict[bool, httpx.AsyncClient] = {}
            http_entries: list[tuple[AlertSource, str, dict[str, Any]]] = []
            for source, source_id, _source_url, adapter_type, cfg in source_entries:
                if adapter_type == "news_derived":
                    continue
                verify_ssl = bool(cfg.get("verify_ssl", True))
                if verify_ssl not in clients_by_verify:
                    clients_by_verify[verify_ssl] = await stack.enter_async_context(
                        _build_client(client_factory, verify_ssl=verify_ssl)
                    )
                http_entries.append((source, source_id, cfg))

            async def _fetch_one_http(
                source: AlertSource,
                cfg: dict[str, Any],
            ) -> tuple[AdapterFetchResult | None, Exception | None, float]:
                src_fetch_t0 = time.monotonic()
                verify_ssl = bool(cfg.get("verify_ssl", True))
                client = clients_by_verify[verify_ssl]
                try:
                    res = await _fetch_source_items(client, source)
                    return (res, None, time.monotonic() - src_fetch_t0)
                except Exception as exc:
                    return (None, exc, time.monotonic() - src_fetch_t0)

            prefetched_http: dict[
                str, tuple[AdapterFetchResult | None, Exception | None, float]
            ] = {}
            if http_entries:
                fetch_results = await asyncio.gather(
                    *(_fetch_one_http(src, cfg) for src, _sid, cfg in http_entries)
                )
                for (_src, src_id, _cfg), res_tuple in zip(
                    http_entries, fetch_results, strict=True
                ):
                    prefetched_http[src_id] = res_tuple

            session_was_rolled_back = False
            for idx, (source, source_id, source_url, adapter_type, cfg) in enumerate(
                source_entries, start=1
            ):
                if owns_tx and session_was_rolled_back:
                    reloaded = await session.get(AlertSource, source_id)
                    if reloaded is not None:
                        source = reloaded
                src_t0 = time.monotonic()
                before_up = stats["upserted_alerts"]
                before_chg = stats["changed_alerts"]
                before_exp = stats["expired_alerts"]
                stats["polled_sources"] += 1
                if adapter_type == "news_derived":
                    try:
                        async with session.begin_nested():
                            ext_stats = await extract_news_incident_alerts(
                                session,
                                source_id=source_id,
                                lookback_hours=int(cfg.get("lookback_hours", 72)),
                                expiry_hours=int(cfg.get("expiry_hours", 48)),
                                min_corroboration=float(cfg.get("min_corroboration", 50.0)),
                            )
                        stats["upserted_alerts"] += ext_stats["upserted_alerts"]
                        stats["changed_alerts"] += ext_stats["changed_alerts"]
                        stats["expired_alerts"] += ext_stats["expired_alerts"]
                        source.last_polled_at = now_utc
                        source.consecutive_failures = 0
                        if owns_tx and session.in_transaction():
                            await session.commit()
                        stats["succeeded_sources"] += 1
                        emit(
                            AlertSourceEvent(
                                source_id=source_id,
                                adapter_type=adapter_type,
                                status="ok",
                                upserted=ext_stats["upserted_alerts"],
                                changed=ext_stats["changed_alerts"],
                                expired=ext_stats["expired_alerts"],
                                duration_s=time.monotonic() - src_t0,
                            )
                        )
                    except Exception as exc:
                        stats["upserted_alerts"] = before_up
                        stats["changed_alerts"] = before_chg
                        stats["expired_alerts"] = before_exp
                        err_detail = str(exc) or type(exc).__name__
                        logger.warning(
                            "News-derived alert extraction failed for %s: %s",
                            source_id,
                            err_detail,
                        )
                        if await _record_source_failure(
                            session,
                            source,
                            source_id=source_id,
                            now_utc=now_utc,
                            owns_tx=owns_tx,
                        ):
                            session_was_rolled_back = True
                        stats["failed_sources"] += 1
                        emit(
                            AlertSourceEvent(
                                source_id=source_id,
                                adapter_type=adapter_type,
                                status="error",
                                duration_s=time.monotonic() - src_t0,
                                error=err_detail,
                            )
                        )
                    emit(
                        StageEvent(
                            stage="alerts",
                            status="progress",
                            current=idx,
                            total=total_due,
                            detail=source_id,
                            elapsed_s=time.monotonic() - poll_t0,
                        )
                    )
                    continue

                fetch_res, fetch_exc, fetch_dur = prefetched_http[source_id]
                try:
                    if fetch_exc is not None:
                        raise fetch_exc
                    assert fetch_res is not None
                    translation_failed_flag: list[bool] = []
                    if fetch_res.not_modified:
                        stats["not_modified_sources"] += 1
                    else:
                        cancelled_ids = {
                            ref.identifier
                            for ref in fetch_res.cancelled_references
                            if ref.identifier
                        }
                        filtered_items = [
                            item
                            for item in fetch_res.items
                            if item.external_id not in cancelled_ids
                            and item.external_id.split(":", 1)[0] not in cancelled_ids
                        ]
                        prepared, existing_by_ext_id = (
                            await _prepare_source_items_with_existing(
                                session,
                                source,
                                filtered_items,
                                active_gazetteer,
                                translation_failed_out=translation_failed_flag,
                                release_tx_before_llm=owns_tx,
                            )
                        )
                        async with session.begin_nested():
                            await _upsert_prepared_source_items(
                                session,
                                prepared,
                                stats=stats,
                                existing_by_ext_id=existing_by_ext_id,
                            )
                            if cancelled_ids:
                                retired = await retire_cancelled_alerts(
                                    session,
                                    source_id=source_id,
                                    identifiers=sorted(cancelled_ids),
                                    now_utc=now_utc,
                                )
                                for ret_alert in retired:
                                    stats["expired_alerts"] += 1
                                    await insert_outbox_event(
                                        session,
                                        event_type="alert_expired",
                                        district_id=ret_alert.primary_district_id,
                                        affected_dates=_compute_affected_dates(
                                            ret_alert.issued_at, ret_alert.expires_at
                                        ),
                                        payload=_build_expired_outbox_payload(ret_alert),
                                    )
                    source.last_polled_at = now_utc
                    source.consecutive_failures = 0
                    if not any(translation_failed_flag):
                        if fetch_res.etag:
                            source.last_etag = fetch_res.etag
                        if fetch_res.last_modified:
                            source.last_modified = fetch_res.last_modified
                    if owns_tx and session.in_transaction():
                        await session.commit()
                    stats["succeeded_sources"] += 1
                    emit(
                        AlertSourceEvent(
                            source_id=source_id,
                            adapter_type=adapter_type,
                            status="not_modified" if fetch_res.not_modified else "ok",
                            upserted=stats["upserted_alerts"] - before_up,
                            changed=stats["changed_alerts"] - before_chg,
                            expired=stats["expired_alerts"] - before_exp,
                            duration_s=fetch_dur + (time.monotonic() - src_t0),
                        )
                    )
                except Exception as exc:
                    stats["upserted_alerts"] = before_up
                    stats["changed_alerts"] = before_chg
                    stats["expired_alerts"] = before_exp
                    err_detail = str(exc) or type(exc).__name__
                    logger.warning(
                        "Alert source poll failed for %s (%s): %s",
                        source_id,
                        source_url,
                        err_detail,
                    )
                    if await _record_source_failure(
                        session,
                        source,
                        source_id=source_id,
                        now_utc=now_utc,
                        owns_tx=owns_tx,
                    ):
                        session_was_rolled_back = True
                    stats["failed_sources"] += 1
                    emit(
                        AlertSourceEvent(
                            source_id=source_id,
                            adapter_type=adapter_type,
                            status="error",
                            duration_s=fetch_dur + (time.monotonic() - src_t0),
                            error=err_detail,
                        )
                    )
                emit(
                    StageEvent(
                        stage="alerts",
                        status="progress",
                        current=idx,
                        total=total_due,
                        detail=source_id,
                        elapsed_s=time.monotonic() - poll_t0,
                    )
                )
    elif not due_sources:
        emit(
            StageEvent(
                stage="alerts",
                status="done",
                current=0,
                total=0,
                detail="0 due sources",
            )
        )

    exp_t0 = time.monotonic()
    emit(
        JobEvent(
            job_id="alerts:expire_stale",
            kind="task",
            name="expire_stale_alerts",
            status="running",
            parent="alerts",
        )
    )
    try:
        expired = await expire_stale_alerts(session, now_utc)
        for exp_alert in expired:
            stats["expired_alerts"] += 1
            await insert_outbox_event(
                session,
                event_type="alert_expired",
                district_id=exp_alert.primary_district_id,
                affected_dates=_compute_affected_dates(
                    exp_alert.issued_at, exp_alert.expires_at
                ),
                payload=_build_expired_outbox_payload(exp_alert),
            )
        emit(
            JobEvent(
                job_id="alerts:expire_stale",
                kind="task",
                name="expire_stale_alerts",
                status="done",
                current=len(expired),
                total=len(expired),
                detail=f"expired={len(expired)}",
                elapsed_s=time.monotonic() - exp_t0,
                parent="alerts",
            )
        )
    except Exception as exc:
        emit(
            JobEvent(
                job_id="alerts:expire_stale",
                kind="task",
                name="expire_stale_alerts",
                status="error",
                detail=str(exc) or type(exc).__name__,
                elapsed_s=time.monotonic() - exp_t0,
                parent="alerts",
            )
        )
        raise

    if owns_tx and session.in_transaction():
        await session.commit()
    else:
        await session.flush()
    return stats


async def _prepare_source_items_with_existing(
    session: AsyncSession,
    source: AlertSource,
    items: list[RawAlertItem],
    gazetteer: GeoGazetteer,
    *,
    max_backfill_translations: int | None = None,
    translation_failed_out: list[bool] | None = None,
    release_tx_before_llm: bool = False,
) -> tuple[
    list[tuple[dict[str, Any], tuple[float, float] | None, bool | None]],
    dict[str, Alert] | None,
]:
    """Normalize, reuse valid existing translations, and batch-translate outside savepoints."""
    llm_enabled = bool(settings.LLM_API_KEY.strip())
    effective_backfill_cap = (
        get_llm_profile(
            settings.LLM_PROFILE,
            settings.CLOUD_LLM_MODEL,
            task_models=settings.llm_task_models,
        ).alert_backfill_cap_per_source
        if max_backfill_translations is None
        else max_backfill_translations
    )
    backfill_count = 0
    prepared: list[tuple[dict[str, Any], tuple[float, float] | None, bool | None]] = []
    to_translate: list[dict[str, Any]] = []

    src_hl = "headline_bn" if source.language == "bn" else "headline_en"
    src_sum = "summary_bn" if source.language == "bn" else "summary_en"
    src_instr = "instruction_bn" if source.language == "bn" else "instruction_en"
    tgt_hl = "headline_en" if source.language == "bn" else "headline_bn"
    tgt_sum = "summary_en" if source.language == "bn" else "summary_bn"
    tgt_instr = "instruction_en" if source.language == "bn" else "instruction_bn"

    can_bulk_alert_db = (
        isinstance(session, AsyncSession) and upsert_alert is _DEFAULT_UPSERT_ALERT
    )
    normalized_items = [
        (
            payload := normalize_and_geocode_alert(raw_item, source, gazetteer),
            _extract_coords_from_wkt(payload.get("geom")),
        )
        for raw_item in items
    ]
    existing_by_ext_id: dict[str, Alert] | None = None
    if can_bulk_alert_db:
        existing_by_ext_id = {}
        ext_ids = list(dict.fromkeys(p["external_id"] for p, _ in normalized_items))
        for start in range(0, len(ext_ids), 500):
            chunk = ext_ids[start : start + 500]
            rows = (
                await session.execute(
                    select(Alert).where(
                        Alert.source_id == source.id,
                        Alert.external_id.in_(chunk),
                    )
                )
            ).scalars().all()
            for alert_row in rows:
                existing_by_ext_id[alert_row.external_id] = alert_row

    for payload, coords in normalized_items:
        existing_was_active: bool | None = None
        if existing_by_ext_id is not None:
            ex_alert = existing_by_ext_id.get(payload["external_id"])
            existing_row = (
                (
                    ex_alert.is_active,
                    ex_alert.headline_en,
                    ex_alert.headline_bn,
                    ex_alert.summary_en,
                    ex_alert.summary_bn,
                    ex_alert.instruction_en,
                    ex_alert.instruction_bn,
                )
                if ex_alert is not None
                else None
            )
        else:
            existing_row = (
                await session.execute(
                    select(
                        Alert.is_active,
                        Alert.headline_en,
                        Alert.headline_bn,
                        Alert.summary_en,
                        Alert.summary_bn,
                        Alert.instruction_en,
                        Alert.instruction_bn,
                    ).where(
                        Alert.source_id == source.id,
                        Alert.external_id == payload["external_id"],
                    )
                )
            ).first()
        if existing_row is not None:
            existing_was_active = bool(existing_row[0])
            stored_hl = existing_row[2] if source.language == "bn" else existing_row[1]
            stored_sum = existing_row[4] if source.language == "bn" else existing_row[3]
            stored_tgt_hl = existing_row[1] if source.language == "bn" else existing_row[2]
            stored_tgt_sum = existing_row[3] if source.language == "bn" else existing_row[4]
            if (
                payload[src_hl] == stored_hl
                and payload[tgt_hl] == payload[src_hl]
                and stored_tgt_hl != stored_hl
            ):
                payload[tgt_hl] = stored_tgt_hl
            if (
                payload[src_sum] == stored_sum
                and payload[tgt_sum] == payload[src_sum]
                and stored_tgt_sum != stored_sum
            ):
                payload[tgt_sum] = stored_tgt_sum
            if len(existing_row) >= 7:
                stored_instr = existing_row[6] if source.language == "bn" else existing_row[5]
                stored_tgt_instr = existing_row[5] if source.language == "bn" else existing_row[6]
                if (
                    payload.get(src_instr)
                    and payload.get(src_instr) == stored_instr
                    and payload.get(tgt_instr) == payload.get(src_instr)
                    and stored_tgt_instr
                    and stored_tgt_instr != stored_instr
                ):
                    payload[tgt_instr] = stored_tgt_instr

        needs_translation = _payload_needs_translation(payload)
        if llm_enabled and payload["is_active"] and needs_translation:
            if existing_was_active is None:
                to_translate.append(payload)
            elif backfill_count < effective_backfill_cap:
                backfill_count += 1
                to_translate.append(payload)

        prepared.append((payload, coords, existing_was_active))

    if llm_enabled and to_translate:
        if (
            release_tx_before_llm
            and isinstance(session, AsyncSession)
            and session.in_transaction()
        ):
            await session.commit()
        await maybe_translate_alert_batch(
            session,
            to_translate,
            source_language=source.language,
        )
        if translation_failed_out is not None:
            translation_failed_out.append(
                any(_payload_needs_translation(p) for p in to_translate)
            )

    return prepared, existing_by_ext_id


async def _prepare_source_items_for_upsert(
    session: AsyncSession,
    source: AlertSource,
    items: list[RawAlertItem],
    gazetteer: GeoGazetteer,
    *,
    max_backfill_translations: int | None = None,
) -> list[tuple[dict[str, Any], tuple[float, float] | None, bool | None]]:
    """Normalize, reuse valid existing translations, and batch-translate outside savepoints."""
    prepared, _ = await _prepare_source_items_with_existing(
        session,
        source,
        items,
        gazetteer,
        max_backfill_translations=max_backfill_translations,
    )
    return prepared


async def _upsert_prepared_source_items(
    session: AsyncSession,
    prepared: list[tuple[dict[str, Any], tuple[float, float] | None, bool | None]],
    *,
    stats: dict[str, int],
    existing_by_ext_id: dict[str, Alert] | None = None,
) -> None:
    """Upsert prepared alert payloads and emit alert_upserted/alert_expired outbox rows."""
    use_preloaded = (
        existing_by_ext_id is not None and upsert_alert is _DEFAULT_UPSERT_ALERT
    )
    for payload, coords, existing_was_active in prepared:
        if use_preloaded:
            assert existing_by_ext_id is not None
            ext_id = payload["external_id"]
            alert, changed = await upsert_alert(
                session,
                payload,
                existing=existing_by_ext_id.get(ext_id),
            )
            existing_by_ext_id[ext_id] = alert
        else:
            alert, changed = await upsert_alert(session, payload)
        stats["upserted_alerts"] += 1
        if not changed:
            continue

        stats["changed_alerts"] += 1
        if alert.is_active:
            await insert_outbox_event(
                session,
                event_type="alert_upserted",
                district_id=alert.primary_district_id,
                affected_dates=_compute_affected_dates(alert.issued_at),
                payload=_build_upserted_outbox_payload(alert, coords),
            )
        elif existing_was_active is True:
            stats["expired_alerts"] += 1
            await insert_outbox_event(
                session,
                event_type="alert_expired",
                district_id=alert.primary_district_id,
                affected_dates=_compute_affected_dates(alert.issued_at, alert.expires_at),
                payload=_build_expired_outbox_payload(alert),
            )


async def _persist_source_items(
    session: AsyncSession,
    source: AlertSource,
    items: list[RawAlertItem],
    gazetteer: GeoGazetteer,
    *,
    stats: dict[str, int],
    max_backfill_translations: int | None = None,
) -> None:
    """Normalize, optionally translate, upsert alerts, and emit alert_upserted outbox rows."""
    prepared, existing_by_ext_id = await _prepare_source_items_with_existing(
        session,
        source,
        items,
        gazetteer,
        max_backfill_translations=max_backfill_translations,
    )
    await _upsert_prepared_source_items(
        session,
        prepared,
        stats=stats,
        existing_by_ext_id=existing_by_ext_id,
    )
