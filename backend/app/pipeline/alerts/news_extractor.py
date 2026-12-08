"""Extract verified travel, unrest, and law-enforcement alerts from news_clusters."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db.models import Alert, AlertSource, NewsCluster
from app.db.repositories import insert_outbox_event, upsert_alert
from app.pipeline.normalize import normalize_bangla

_BST = UTC  # Used via explicit timezone helpers below
from app.pipeline.alerts import BST  # noqa: E402

_FOREIGN_PLACE_RE = re.compile(
    r"\b(?:mumbai|delhi|kolkata|chennai|bengaluru|india|pakistan|karachi|lahore|islamabad|"
    r"rotterdam|amsterdam|netherlands|gaza|palestine|israel|tel\s+aviv|ukraine|russia|moscow|"
    r"kyiv|london|washington|new\s+york|los\s+angeles|paris|berlin|beijing|tokyo|seoul|"
    r"myanmar|yangon|bangkok|kuala\s+lumpur|singapore|dubai|riyadh|tehran|cairo|afghanistan)\b",
    re.IGNORECASE,
)

_BD_CONTEXT_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:বাংলাদেশ|ঢাকা|চট্টগ্রাম|সিলেট|রাজশাহী|খুলনা|বরিশাল|রংপুর|ময়মনসিংহ|"
        r"গাজীপুর|নারায়ণগঞ্জ|কুমিল্লা|টাঙ্গাইল|কক্সবাজার|বান্দরবান|রাঙ্গামাটি|খাগড়াছড়ি|পুলিশ|র‍্যাব|"
        r"বিজিবি|সেনাবাহিনী|মহাসড়ক|মেট্রোরেল|যমুনা\s*সেতু|পদ্মা\s*সেতু)"
        r"|\b(?:bangladesh|dhaka|chattogram|chittagong|sylhet|rajshahi|khulna|barishal|rangpur|"
        r"mymensingh|gazipur|narayanganj|cumilla|tangail|cox'?s\s+bazar|bandarban|rangamati|"
        r"khagrachhari|bgb|rab|dmp|padma\s+bridge|jamuna\s+bridge|metro\s+rail)\b"
    ),
    re.IGNORECASE,
)

_UNREST_DIRECT_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:সংঘর্ষ|অবরোধ|হরতাল|কারফিউ|১৪৪\s*ধারা|ভাঙচুর|অগ্নিসংযোগ|ঘেরাও|"
        r"লাঠিচার্জ|টিয়ারশেল|ককটেল\s*বিস্ফোরণ|ধর্মঘট|ছাত্র\s*আন্দোলন|সড়ক\s*অবরোধ|মহাসড়ক\s*অবরোধ)"
        r"|\b(?:clash|clashes|clashed|blockade|hartal|curfew|section\s+144|arson|vandalism|"
        r"vandalised|vandalized|tear\s*gas|baton\s*charge|mob\s+attack|unrest|siege|gherao)\b"
    ),
    re.IGNORECASE,
)

_PROTEST_ACTION_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:বিক্ষোভ|প্রতিবাদ\s*সমাবেশ|অবস্থান\s*কর্মসূচি|মিছিল)"
        r"|\b(?:protest|protesters|demonstration|demonstrators|rally|strike)\b"
    ),
    re.IGNORECASE,
)

_PROTEST_DISRUPTION_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:পুলিশ|হামলা|আহত|সংঘর্ষ|অবরোধ|বন্ধ|ভণ্ডুল|আটক|গ্রেপ্তার|সড়ক|মহাসড়ক)"
        r"|\b(?:police|attack|injured|clash|blocked|halt|disrupt|detained|arrested|highway|road|campus)\b"
    ),
    re.IGNORECASE,
)

_LAW_FORCE_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:পুলিশ|র‍্যাব|বিজিবি|সেনাবাহিনী|যৌথ\s*বাহিনী|কোস্টগার্ড|ডিবি|সিআইডি)"
        r"|\b(?:police|rab|bgb|army|joint\s+forces|coast\s+guard|law\s+enforcement|dmp|cmp)\b"
    ),
    re.IGNORECASE,
)

_LAW_ACTION_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:যৌথ\s*অভিযান|পুলিশের\s*অভিযান|র‍্যাবের\s*অভিযান|বিজিবির\s*অভিযান|"
        r"উচ্ছেদ\s*অভিযান|চিরুনি\s*অভিযান|অস্ত্র\s*উদ্ধার|গোলাগুলি|বন্দুকযুদ্ধ|জিম্মি|অপহরণ|সশস্ত্র\s*গোষ্ঠী|"
        r"জঙ্গি|গ্রেপ্তার|আটক|হামলা)"
        r"|\b(?:raid|raids|crackdown|combing\s+operation|joint\s+operation|arms\s+seized|"
        r"explosive|hostage|abducted|kidnapped|armed\s+group|knf|gunfight|arrested|detained|stabbed)\b"
    ),
    re.IGNORECASE,
)

_LAW_DIRECT_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:যৌথ\s*অভিযান|অস্ত্র\s*উদ্ধার|বন্দুকযুদ্ধ|পুলিশের\s*উপর\s*হামলা|জিম্মি\s*উদ্ধার)"
        r"|\b(?:joint\s+operation|arms\s+seized|armed\s+groups|police\s+officer\s+(?:stabbed|killed|attacked))\b"
    ),
    re.IGNORECASE,
)

_TRAVEL_INCIDENT_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:সড়ক\s*অবরোধ|মহাসড়ক\s*অবরোধ|মহাসড়কে\s*যানজট|যানজট|"
        r"ফেরি\s*(?:চলাচল\s*)?(?:বন্ধ|স্থগিত|ব্যাহত)|লঞ্চ\s*(?:চলাচল\s*)?(?:বন্ধ|স্থগিত|ব্যাহত)|"
        r"মেট্রোরেল\s*(?:চলাচল\s*)?(?:বন্ধ|স্থগিত|ব্যাহত)|ট্রেন\s*(?:চলাচল\s*)?(?:বন্ধ|স্থগিত|ব্যাহত)|"
        r"রেল\s*যোগাযোগ\s*(?:বন্ধ|বিচ্ছিন্ন)|সেতু\s*(?:বন্ধ|ক্ষতিগ্রস্ত)|নৌকাডুবি|সড়ক\s*দুর্ঘটনা)"
        r"|\b(?:roadblock|gridlock|tailback|highway\s*(?:blocked|blockade|closed|jam|gridlock|submerged)|"
        r"(?:ferry|launch|metro\s*rail|train)\s*(?:service|services|operations?)?\s*(?:suspended|halted|disrupted|stopped|closed)|"
        r"(?:bridge|road)\s*(?:closed|blocked|submerged|flooded)|rail\s+link\s+snapped)\b"
    ),
    re.IGNORECASE,
)

_SEVERE_INCIDENT_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:কারফিউ|১৪৪\s*ধারা|সংঘর্ষ|অগ্নিসংযোগ|ককটেল|গোলাগুলি|বন্দুকযুদ্ধ|"
        r"জিম্মি|নিহত|রেল\s*যোগাযোগ\s*(?:বন্ধ|বিচ্ছিন্ন)|মহাসড়ক\s*(?:অবরোধ|বন্ধ)|মেট্রোরেল\s*বন্ধ)"
        r"|\b(?:curfew|section\s+144|clash|clashes|arson|gunfight|hostage|killed|stabbed|"
        r"highway\s*(?:blocked|blockade|closed)|(?:metro\s*rail|train|ferry)\s*(?:suspended|halted|closed))\b"
    ),
    re.IGNORECASE,
)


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


def classify_news_incident_alert(
    headline_en: str,
    headline_bn: str,
    summary_en: str,
    summary_bn: str,
    *,
    category: str,
    is_travel_alert: bool,
    trust_score: float,
    district_id: str | None,
    location_precision: str,
) -> tuple[str, str, str, str] | None:
    """Classify a verified news cluster into (alert_category, severity, urgency, certainty).

    Returns None when the story is not an actionable travel, unrest, or law-enforcement alert,
    or when it is a non-Bangladesh international story without local district context.
    """
    headlines = normalize_bangla(f"{headline_en or ''}\n{headline_bn or ''}")
    lead_summary = normalize_bangla(f"{(summary_en or '')[:280]}\n{(summary_bn or '')[:280]}")
    combined = f"{headlines}\n{lead_summary}"

    if (
        location_precision == "National"
        and district_id is None
        and _FOREIGN_PLACE_RE.search(combined)
        and not _BD_CONTEXT_RE.search(combined)
    ):
        return None

    alert_category: str | None = None

    if _UNREST_DIRECT_RE.search(headlines) or (
        _PROTEST_ACTION_RE.search(headlines) and _PROTEST_DISRUPTION_RE.search(combined)
    ):
        alert_category = "unrest"
    elif _LAW_DIRECT_RE.search(combined) or (
        _LAW_FORCE_RE.search(headlines) and _LAW_ACTION_RE.search(combined)
    ):
        alert_category = "law_enforcement"
    elif (category == "transport" and is_travel_alert) or _TRAVEL_INCIDENT_RE.search(headlines):
        alert_category = "transport"
    elif is_travel_alert and _TRAVEL_INCIDENT_RE.search(lead_summary):
        alert_category = "transport"

    if alert_category is None:
        return None

    is_severe = bool(_SEVERE_INCIDENT_RE.search(combined)) or (
        trust_score >= 70.0 and alert_category in ("unrest", "law_enforcement")
    )
    severity = "severe" if is_severe else "moderate"
    urgency = "immediate" if severity == "severe" else "expected"
    certainty = "observed" if trust_score >= 55.0 else "likely"
    return (alert_category, severity, urgency, certainty)


def _map_alert_precision(cluster_precision: str, district_id: str | None) -> str:
    """Map NewsCluster.location_precision to AlertLocationPrecision."""
    if cluster_precision == "National" or district_id is None:
        return "National"
    if cluster_precision == "Exact":
        return "Exact"
    return "District-wide"


async def extract_news_incident_alerts(
    session: AsyncSession,
    *,
    source_id: str = "news-incident-alerts",
    lookback_hours: int = 72,
    expiry_hours: int = 48,
    min_trust_score: float = 40.0,
) -> dict[str, int]:
    """Promote recent verified travel/unrest/law-enforcement clusters into alerts."""
    stats = {"upserted_alerts": 0, "changed_alerts": 0, "expired_alerts": 0}
    source = (
        await session.execute(select(AlertSource).where(AlertSource.id == source_id))
    ).scalar_one_or_none()
    if source is None or not source.is_active:
        return stats

    now_utc = datetime.now(UTC)
    cutoff_utc = now_utc - timedelta(hours=lookback_hours)

    stmt = (
        select(
            NewsCluster,
            func.ST_X(NewsCluster.geom),
            func.ST_Y(NewsCluster.geom),
        )
        .where(
            NewsCluster.content_type == "news",
            NewsCluster.parent_cluster_id.is_(None),
            NewsCluster.is_seeded_mock.is_(False),
            NewsCluster.event_time >= cutoff_utc,
            NewsCluster.trust_score >= min_trust_score,
        )
        .order_by(NewsCluster.event_time.desc())
        .limit(300)
    )
    rows = (await session.execute(stmt)).all()
    portal_base = settings.NEWS_PORTAL_BASE_URL.rstrip("/")

    for cluster, lon, lat in rows:
        trust_val = float(cluster.trust_score)
        classified = classify_news_incident_alert(
            cluster.headline_en,
            cluster.headline_bn,
            cluster.summary_en,
            cluster.summary_bn,
            category=cluster.category,
            is_travel_alert=bool(cluster.is_travel_alert),
            trust_score=trust_val,
            district_id=cluster.district_id,
            location_precision=cluster.location_precision,
        )
        if classified is None:
            continue

        alert_category, severity, urgency, certainty = classified
        precision = _map_alert_precision(cluster.location_precision, cluster.district_id)

        if precision == "National":
            primary_district_id = None
            affected_ids = list(
                dict.fromkeys(d for d in (cluster.mentioned_district_ids or []) if d)
            )
            coords: list[float] | None = None
            geom_wkt: str | None = None
        else:
            primary_district_id = cluster.district_id
            affected_ids = list(
                dict.fromkeys(
                    d
                    for d in [cluster.district_id, *(cluster.mentioned_district_ids or [])]
                    if d
                )
            )
            if lon is not None and lat is not None:
                coords = [float(lon), float(lat)]
                geom_wkt = f"SRID=4326;POINT({coords[0]} {coords[1]})"
            else:
                coords = None
                geom_wkt = None

        issued_utc = (
            cluster.event_time.astimezone(UTC)
            if cluster.event_time.tzinfo
            else cluster.event_time.replace(tzinfo=UTC)
        )
        expires_utc = issued_utc + timedelta(hours=expiry_hours)
        is_active = expires_utc > now_utc
        is_high_priority = severity in ("extreme", "severe") or trust_val >= 55.0
        external_id = f"cluster:{cluster.id}"

        existing_was_active = (
            await session.execute(
                select(Alert.is_active).where(
                    Alert.source_id == source_id,
                    Alert.external_id == external_id,
                )
            )
        ).scalar_one_or_none()

        payload: dict[str, Any] = {
            "source_id": source_id,
            "external_id": external_id,
            "alert_category": alert_category,
            "severity": severity,
            "urgency": urgency,
            "certainty": certainty,
            "is_high_priority": is_high_priority,
            "headline_en": cluster.headline_en,
            "headline_bn": cluster.headline_bn,
            "summary_en": cluster.summary_en,
            "summary_bn": cluster.summary_bn,
            "instruction_en": None,
            "instruction_bn": None,
            "source_url": f"{portal_base}/cluster/{cluster.id}",
            "affected_district_ids": affected_ids,
            "primary_district_id": primary_district_id,
            "location_precision": precision,
            "geom": geom_wkt,
            "issued_at": issued_utc,
            "expires_at": expires_utc,
            "is_active": is_active,
            "raw_payload": {
                "cluster_id": str(cluster.id),
                "cluster_category": cluster.category,
                "is_travel_alert": bool(cluster.is_travel_alert),
                "trust_score": trust_val,
            },
        }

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
                payload={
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
                },
            )
        elif existing_was_active is True:
            stats["expired_alerts"] += 1
            await insert_outbox_event(
                session,
                event_type="alert_expired",
                district_id=alert.primary_district_id,
                affected_dates=_compute_affected_dates(alert.issued_at, alert.expires_at),
                payload={
                    "id": str(alert.id),
                    "source_id": alert.source_id,
                    "alert_category": alert.alert_category,
                    "severity": alert.severity,
                    "is_high_priority": bool(alert.is_high_priority),
                    "district_id": alert.primary_district_id,
                },
            )

    return stats
