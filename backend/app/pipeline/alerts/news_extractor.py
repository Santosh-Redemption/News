"""Extract verified travel, unrest, and law-enforcement alerts from news_clusters."""

from __future__ import annotations

import inspect
import re
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db.models import Alert, AlertSource, DevelopingEvent, NewsCluster
from app.db.repositories import insert_outbox_event, upsert_alert
from app.pipeline.normalize import normalize_bangla

_BST = UTC  # Used via explicit timezone helpers below
from app.pipeline.alerts import BST  # noqa: E402

_FOREIGN_PLACE_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:"
        r"ভারত|নয়াদিল্লি|নয়া\s*দিল্লি|দিল্লি|মুম্বাই|কলকাতা|চেন্নাই|বেঙ্গালুরু|হায়দরাবাদ|আগরতলা|"
        r"পশ্চিমবঙ্গ|আসাম|ত্রিপুরা|মেঘালয়|মণিপুর|কাশ্মীর|"
        r"পাকিস্তান|করাচি|লাহোর|ইসলামাবাদ|পেশোয়ার|রাওয়ালপিন্ডি|বেলুচিস্তান|"
        r"রটারড্যাম|আমস্টারডাম|নেদারল্যান্ডস|গাজা|ফিলিস্তিন|ইসরায়েল|ইসরাইল|তেল\s*আবিব|"
        r"ইউক্রেন|রাশিয়া|মস্কো|কিয়েভ|লন্ডন|যুক্তরাজ্য|ব্রিটেন|ইংল্যান্ড|"
        r"ওয়াশিংটন|নিউ\s*ইয়র্ক|নিউইয়র্ক|লস\s*অ্যাঞ্জেলেস|যুক্তরাষ্ট্র|আমেরিকা|"
        r"প্যারিস|ফ্রান্স|বার্লিন|জার্মানি|বেইজিং|চীন|টোকিও|জাপান|সিউল|দক্ষিণ\s*কোরিয়া|উত্তর\s*কোরিয়া|"
        r"মিয়ানমার|ইয়াঙ্গুন|ইয়ানগুন|ব্যাংকক|থাইল্যান্ড|কুয়ালালামপুর|মালয়েশিয়া|সিঙ্গাপুর|"
        r"দুবাই|রিয়াদ|সৌদি(?:\s*আরব)?|তেহরান|ইরান|কায়রো|মিশর|আফগানিস্তান|কাবুল|"
        r"সিরিয়া|লেবানন|বৈরুত|ইরাক|বাগদাদ|ইয়েমেন|শ্রীলঙ্কা|কলম্বো|নেপাল|কাঠমান্ডু"
        r")(?:য়ে|য়ের|তে|ের|ে|য়|র|কে|ও)?(?![\u0980-\u09FF])"
        r"|\b(?:"
        r"mumbai|delhi|new\s+delhi|kolkata|chennai|bengaluru|hyderabad|agartala|"
        r"west\s+bengal|assam|tripura|meghalaya|manipur|kashmir|india|"
        r"pakistan|karachi|lahore|islamabad|peshawar|rawalpindi|balochistan|"
        r"rotterdam|amsterdam|netherlands|gaza|palestine|israel|tel\s+aviv|"
        r"ukraine|russia|moscow|kyiv|london|united\s+kingdom|britain|england|"
        r"washington|new\s+york|los\s+angeles|united\s+states|paris|france|"
        r"berlin|germany|beijing|china|tokyo|japan|seoul|south\s+korea|north\s+korea|"
        r"myanmar|yangon|rakhine|bangkok|thailand|kuala\s+lumpur|malaysia|singapore|"
        r"dubai|riyadh|saudi\s+arabia|tehran|iran|cairo|egypt|afghanistan|kabul|"
        r"syria|lebanon|beirut|iraq|baghdad|yemen|sri\s+lanka|colombo|nepal|kathmandu"
        r")\b"
    ),
    re.IGNORECASE | re.UNICODE,
)

_NON_HAZARD_EXCLUSION_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:"
        r"গ্রেপ্তারি\s*পরোয়ানা|পরোয়ানা\s*জারি|পরকীয়া|বিবাহবহির্ভূত|সাময়িক\s*বরখাস্ত|"
        r"বিভাগীয়\s*মামলা|কারণ\s*দর্শানো|"
        r"কল্যাণ\s*(?:তহবিল|অনুদান)|আর্থিক\s*(?:অনুদান|সহায়তা|সাহায্য)|"
        r"চিকিৎসা\s*(?:অনুদান|সহায়তা|সাহায্য)|অনুদান\s*(?:প্রদান|বিতরণ|দেওয়া)|"
        r"চেক\s*(?:বিতরণ|হস্তান্তর)|বৃত্তি\s*প্রদান|উপবৃত্তি|সম্মানী\s*ভাতা|পেনশন|"
        r"হারানো\s*(?:\d+\s*(?:টি|টা)?\s*)?(?:মোবাইল|ফোন|হ্যান্ডসেট)|"
        r"(?:মোবাইল|ফোন|হ্যান্ডসেট)\s*উদ্ধার|চুরি\s*যাওয়া\s*(?:মোবাইল|ফোন)\s*উদ্ধার"
        r")"
        r"|\b(?:"
        r"arrest\s+warrant|warrant\s+issued|extramarital\s+affair|"
        r"departmental\s+(?:action|case|inquiry)|show[-\s]?cause|"
        r"welfare\s+grant|welfare\s+fund|financial\s+(?:aid|grant|assistance)|"
        r"medical\s+(?:aid|grant|assistance)|relief\s+cheque|"
        r"cheque\s+(?:handed|distributed)|stipend|scholarship|honorarium|"
        r"lost\s+(?:mobile|phone|handset)s?|stolen\s+(?:mobile|phone|handset)s?\s+recovered|"
        r"recover(?:s|ed)?\s+\d*\s*(?:lost|stolen)?\s*(?:mobile|phone|handset)s?|"
        r"(?:mobile|phone|handset)s?\s+(?:recovered|handed\s+over)"
        r")\b"
    ),
    re.IGNORECASE | re.UNICODE,
)

_CEREMONIAL_RALLY_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:"
        r"বিজয়\s*দিবস(?:ের)?|স্বাধীনতা\s*দিবস(?:ের)?|মাতৃভাষা\s*দিবস(?:ের)?|একুশে\s*ফেব্রুয়ারি|"
        r"পতাকা\s*মিছিল|পতাকা\s*র‍্যালি|আনন্দ\s*মিছিল|শান্তি\s*(?:মিছিল|সমাবেশ|র‍্যালি)|"
        r"বর্ণাঢ্য\s*(?:র‍্যালি|শোভাযাত্রা)|শোভাযাত্রা|মঙ্গল\s*শোভাযাত্রা|শোক\s*(?:মিছিল|র‍্যালি)|"
        r"সচেতনতামূলক\s*(?:র‍্যালি|মিছিল)|প্রতিষ্ঠাবার্ষিকী(?:র)?\s*(?:মিছিল|র‍্যালি|শোভাযাত্রা)|"
        r"প্রচার\s*মিছিল"
        r")"
        r"|\b(?:"
        r"victory\s+day|independence\s+day|language\s+day|ekushey|"
        r"flag\s+rally|peace\s+rally|joy\s+rally|anniversary\s+rally|"
        r"cultural\s+rally|awareness\s+rally|campaign\s+rally|"
        r"torch\s+procession|mourning\s+procession|floral\s+tribute"
        r")\b"
    ),
    re.IGNORECASE | re.UNICODE,
)

_UNREST_DIRECT_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:সংঘর্ষ|অবরোধ|হরতাল|কারফিউ|১৪৪\s*ধারা|ভাঙচুর|অগ্নিসংযোগ|ঘেরাও|"
        r"লাঠিচার্জ|টিয়ারশেল|ককটেল\s*বিস্ফোরণ|ধর্মঘট|সড়ক\s*অবরোধ|মহাসড়ক\s*অবরোধ|"
        r"গণ\s*উচ্ছেদ|গণ\s*অপসারণ)"
        r"|\b(?:clash|clashes|clashed|blockade|hartal|curfew|section\s+144|arson|vandalism|"
        r"vandalised|vandalized|tear\s*gas|baton\s*charge|mob\s+attack|unrest|siege|gherao|"
        r"mass\s+evacuation)\b"
    ),
    re.IGNORECASE,
)

_PROTEST_ACTION_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:বিক্ষোভ|প্রতিবাদ\s*সমাবেশ|অবস্থান\s*কর্মসূচি|মিছিল|ছাত্র\s*আন্দোলন)"
        r"|\b(?:protest|protesters|demonstration|demonstrators|rally|strike)\b"
    ),
    re.IGNORECASE,
)

_PROTEST_DISRUPTION_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:সংঘর্ষ|অবরোধ|হামলা|আহত|নিহত|ভাঙচুর|অগ্নিসংযোগ|ভণ্ডুল|"
        r"লাঠিচার্জ|টিয়ারশেল|ককটেল|কারফিউ|১৪৪\s*ধারা|বন্ধ|স্থগিত|অচল|যানজট)"
        r"|\b(?:clash|clashes|clashed|blockade|blocked|attack|attacked|injured|killed|"
        r"vandalism|arson|tear\s*gas|baton\s*charge|disrupt(?:ed)?|halt(?:ed)?|"
        r"suspend(?:ed)?|curfew|gridlock|tailback)\b"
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
        r"(?<![\u0980-\u09FF])(?:যৌথ\s*অভিযান|উচ্ছেদ\s*অভিযান|চিরুনি\s*অভিযান|সাঁড়াশি\s*অভিযান|"
        r"অস্ত্র\s*উদ্ধার|বিস্ফোরক\s*উদ্ধার|ককটেল\s*উদ্ধার|গোলাগুলি|বন্দুকযুদ্ধ|জিম্মি|সশস্ত্র\s*গোষ্ঠী|"
        r"জঙ্গি|কারফিউ|গণ\s*(?:গ্রেপ্তার|আটক|উচ্ছেদ)|পুলিশের\s*উপর\s*হামলা)"
        r"|\b(?:raid|raids|crackdown|combing\s+operation|joint\s+operation|arms\s+seized|"
        r"explosive|hostage|armed\s+group|knf|gunfight|shootout|curfew|mass\s+evacuation|evacuation)\b"
    ),
    re.IGNORECASE,
)

_LAW_DIRECT_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:যৌথ\s*অভিযান|চিরুনি\s*অভিযান|অস্ত্র\s*উদ্ধার|বিস্ফোরক\s*উদ্ধার|"
        r"বন্দুকযুদ্ধ|গোলাগুলি|পুলিশের\s*উপর\s*হামলা|জিম্মি\s*উদ্ধার|গণ\s*অপসারণ)"
        r"|\b(?:joint\s+operation|combing\s+operation|arms\s+seized|armed\s+groups?|"
        r"gunfight|shootout|hostage\s+crisis|mass\s+evacuation|"
        r"police\s+officer\s+(?:stabbed|killed|attacked))\b"
    ),
    re.IGNORECASE,
)

_TRAVEL_INCIDENT_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:সড়ক\s*অবরোধ|মহাসড়ক\s*অবরোধ|মহাসড়ক\s*বন্ধ|সড়ক\s*বন্ধ|"
        r"মহাসড়কে\s*যানজট|যানজট|"
        r"ফেরি\s*(?:চলাচল\s*)?(?:বন্ধ|স্থগিত|ব্যাহত)|লঞ্চ\s*(?:চলাচল\s*)?(?:বন্ধ|স্থগিত|ব্যাহত)|"
        r"মেট্রোরেল\s*(?:চলাচল\s*)?(?:বন্ধ|স্থগিত|ব্যাহত)|ট্রেন\s*(?:চলাচল\s*)?(?:বন্ধ|স্থগিত|ব্যাহত)|"
        r"রেল\s*যোগাযোগ\s*(?:বন্ধ|বিচ্ছিন্ন)|সেতু\s*(?:বন্ধ|ক্ষতিগ্রস্ত)|নৌকাডুবি)"
        r"|\b(?:roadblock|gridlock|tailback|highway\s*(?:blocked|blockade|closed|jam|gridlock|submerged)|"
        r"(?:ferry|launch|metro\s*rail|train)\s*(?:service|services|operations?)?\s*(?:suspended|halted|disrupted|stopped|closed)|"
        r"(?:bridge|road)\s*(?:closed|blocked|submerged|flooded)|rail\s+link\s+snapped|"
        r"transport\s+strike|mass\s+evacuation)\b"
    ),
    re.IGNORECASE,
)

_SEVERE_INCIDENT_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:কারফিউ|১৪৪\s*ধারা|সংঘর্ষ|অগ্নিসংযোগ|ককটেল|গোলাগুলি|বন্দুকযুদ্ধ|"
        r"জিম্মি|নিহত|রেল\s*যোগাযোগ\s*(?:বন্ধ|বিচ্ছিন্ন)|মহাসড়ক\s*(?:অবরোধ|বন্ধ)|মেট্রোরেল\s*বন্ধ)"
        r"|\b(?:curfew|section\s+144|clash|clashes|arson|gunfight|shootout|hostage|killed|stabbed|"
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
    corroboration_index: float,
    district_id: str | None,
    location_precision: str,
) -> tuple[str, str, str, str] | None:
    """Classify a verified news cluster into (alert_category, severity, urgency, certainty).

    Returns None when the story is not an actionable travel, unrest, or law-enforcement alert,
    or when it mentions a foreign location.
    """
    headlines = normalize_bangla(f"{headline_en or ''}\n{headline_bn or ''}")
    lead_summary = normalize_bangla(f"{(summary_en or '')[:280]}\n{(summary_bn or '')[:280]}")
    combined = f"{headlines}\n{lead_summary}"

    if _FOREIGN_PLACE_RE.search(combined):
        return None
    if _NON_HAZARD_EXCLUSION_RE.search(headlines):
        return None

    alert_category: str | None = None

    if _UNREST_DIRECT_RE.search(headlines) or (
        not _CEREMONIAL_RALLY_RE.search(headlines)
        and _PROTEST_ACTION_RE.search(headlines)
        and _PROTEST_DISRUPTION_RE.search(combined)
    ):
        alert_category = "unrest"
    elif _LAW_DIRECT_RE.search(combined) or (
        _LAW_FORCE_RE.search(headlines) and _LAW_ACTION_RE.search(combined)
    ):
        alert_category = "law_enforcement"
    elif _TRAVEL_INCIDENT_RE.search(headlines) or (
        is_travel_alert and _TRAVEL_INCIDENT_RE.search(lead_summary)
    ):
        alert_category = "transport"

    if alert_category is None:
        return None

    is_severe = bool(_SEVERE_INCIDENT_RE.search(combined)) or (
        corroboration_index >= 70.0 and alert_category in ("unrest", "law_enforcement")
    )
    severity = "severe" if is_severe else "moderate"
    urgency = "immediate" if severity == "severe" else "expected"
    certainty = "observed" if corroboration_index >= 65.0 else "likely"
    return (alert_category, severity, urgency, certainty)


def _map_alert_precision(cluster_precision: str, district_id: str | None) -> str:
    """Map NewsCluster.location_precision to AlertLocationPrecision."""
    if cluster_precision == "National" or district_id is None:
        return "National"
    if cluster_precision == "Exact":
        return "Exact"
    return "District-wide"


def _resolve_alert_geography(
    cluster: NewsCluster,
    lon: float | None,
    lat: float | None,
    *,
    extra_district_ids: list[str] | None = None,
) -> tuple[str, str | None, list[str], list[float] | None, str | None]:
    """Compute alert precision, primary/affected districts, and geometry."""
    precision = _map_alert_precision(cluster.location_precision, cluster.district_id)
    if precision == "National":
        affected_ids = list(
            dict.fromkeys(
                d
                for d in [*(extra_district_ids or []), *(cluster.mentioned_district_ids or [])]
                if d
            )
        )
        return (precision, None, affected_ids, None, None)

    affected_ids = list(
        dict.fromkeys(
            d
            for d in [
                cluster.district_id,
                *(extra_district_ids or []),
                *(cluster.mentioned_district_ids or []),
            ]
            if d
        )
    )
    if lon is not None and lat is not None:
        coords: list[float] | None = [float(lon), float(lat)]
        geom_wkt: str | None = f"SRID=4326;POINT({coords[0]} {coords[1]})"
    else:
        coords = None
        geom_wkt = None
    return (precision, cluster.district_id, affected_ids, coords, geom_wkt)


async def _upsert_and_emit_incident_alert(
    session: AsyncSession,
    *,
    source_id: str,
    external_id: str,
    payload: dict[str, Any],
    coords: list[float] | None,
    stats: dict[str, int],
) -> None:
    """Upsert an incident alert and emit alert_upserted / alert_expired on material change."""
    existing_was_active = (
        await session.execute(
            select(Alert.is_active).where(
                Alert.source_id == source_id,
                Alert.external_id == external_id,
            )
        )
    ).scalar_one_or_none()

    alert, changed = await upsert_alert(session, payload)
    stats["upserted_alerts"] += 1
    if not changed:
        return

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


async def retire_incident_alerts_for_refs(
    session: AsyncSession,
    external_ids: Sequence[str],
    *,
    now_utc: datetime | None = None,
    source_id: str = "news-incident-alerts",
) -> int:
    """Deactivate active incident alerts matching external_ids and emit alert_expired."""
    refs = [ref.strip() for ref in dict.fromkeys(external_ids) if ref and ref.strip()]
    if not refs:
        return 0
    effective_now = now_utc if now_utc is not None else datetime.now(UTC)
    if effective_now.tzinfo is None:
        effective_now = effective_now.replace(tzinfo=UTC)

    stmt = (
        update(Alert)
        .where(
            Alert.source_id == source_id,
            Alert.is_active.is_(True),
            Alert.external_id.in_(refs),
        )
        .values(
            is_active=False,
            expires_at=effective_now,
            updated_at=effective_now,
        )
        .returning(Alert)
        .execution_options(populate_existing=True)
    )
    exec_result = await session.execute(stmt)
    scalars_fn = getattr(exec_result, "scalars", None)
    if not callable(scalars_fn):
        return 0
    scalar_res = scalars_fn()
    if inspect.isawaitable(scalar_res):
        close_fn = getattr(scalar_res, "close", None)
        if callable(close_fn):
            close_fn()
        return 0
    retired_alerts = list(scalar_res.all())
    if not retired_alerts:
        return 0
    await session.flush()

    for alert in retired_alerts:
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
    return len(retired_alerts)


async def _retire_superseded_cluster_alerts(
    session: AsyncSession,
    *,
    source_id: str,
    event_id: Any,
    now_utc: datetime,
    stats: dict[str, int],
) -> None:
    """Expire any active cluster:<id> alerts belonging to clusters inside a DevelopingEvent."""
    member_ids = (
        await session.execute(
            select(NewsCluster.id).where(NewsCluster.developing_event_id == event_id)
        )
    ).scalars().all()
    if not member_ids:
        return
    retired_count = await retire_incident_alerts_for_refs(
        session,
        [f"cluster:{cid}" for cid in member_ids],
        now_utc=now_utc,
        source_id=source_id,
    )
    stats["expired_alerts"] += retired_count
    stats["changed_alerts"] += retired_count


async def extract_news_incident_alerts(
    session: AsyncSession,
    *,
    source_id: str = "news-incident-alerts",
    lookback_hours: int = 72,
    expiry_hours: int = 48,
    min_corroboration: float = 50.0,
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

    active_event_ext_ids = (
        await session.execute(
            select(Alert.external_id).where(
                Alert.source_id == source_id,
                Alert.is_active.is_(True),
                Alert.external_id.like("event:%"),
            )
        )
    ).scalars().all()
    if active_event_ext_ids:
        ext_to_uuid: dict[str, UUID] = {}
        for ext_id in active_event_ext_ids:
            raw_uid = ext_id.removeprefix("event:")
            try:
                ext_to_uuid[ext_id] = UUID(raw_uid)
            except ValueError:
                continue
        if ext_to_uuid:
            active_ev_ids = set(
                (
                    await session.execute(
                        select(DevelopingEvent.id).where(
                            DevelopingEvent.id.in_(list(ext_to_uuid.values())),
                            DevelopingEvent.status.in_(("developing", "monitoring")),
                            DevelopingEvent.is_force_retired.is_(False),
                            DevelopingEvent.is_approved.is_(True),
                        )
                    )
                )
                .scalars()
                .all()
            )
            stale_event_refs = [
                ext_id for ext_id, uid in ext_to_uuid.items() if uid not in active_ev_ids
            ]
            if stale_event_refs:
                retired_cnt = await retire_incident_alerts_for_refs(
                    session,
                    stale_event_refs,
                    now_utc=now_utc,
                    source_id=source_id,
                )
                stats["expired_alerts"] += retired_cnt
                stats["changed_alerts"] += retired_cnt

    stmt = (
        select(
            NewsCluster,
            func.ST_X(NewsCluster.geom),
            func.ST_Y(NewsCluster.geom),
            DevelopingEvent,
        )
        .outerjoin(
            DevelopingEvent,
            NewsCluster.developing_event_id == DevelopingEvent.id,
        )
        .where(
            NewsCluster.content_type == "news",
            or_(
                NewsCluster.parent_cluster_id.is_(None),
                NewsCluster.developing_event_id.is_not(None),
            ),
            NewsCluster.is_seeded_mock.is_(False),
            NewsCluster.event_time >= cutoff_utc,
            NewsCluster.corroboration_index >= min_corroboration,
        )
        .order_by(NewsCluster.event_time.desc())
        .limit(300)
    )
    rows = (await session.execute(stmt)).all()
    portal_base = settings.NEWS_PORTAL_BASE_URL.rstrip("/")
    seen_event_ids: set[Any] = set()

    for cluster, lon, lat, event in rows:
        if event is not None:
            if event.status not in ("developing", "monitoring") or event.is_force_retired:
                retired_cnt = await retire_incident_alerts_for_refs(
                    session,
                    [f"event:{event.id}", f"cluster:{cluster.id}"],
                    now_utc=now_utc,
                    source_id=source_id,
                )
                stats["expired_alerts"] += retired_cnt
                stats["changed_alerts"] += retired_cnt
                continue
            if not bool(event.is_approved):
                retired_cnt = await retire_incident_alerts_for_refs(
                    session,
                    [f"event:{event.id}"],
                    now_utc=now_utc,
                    source_id=source_id,
                )
                stats["expired_alerts"] += retired_cnt
                stats["changed_alerts"] += retired_cnt
                if cluster.parent_cluster_id is not None:
                    continue
                event = None
            elif event.id in seen_event_ids:
                continue

        corr_val = float(cluster.corroboration_index)
        classified = classify_news_incident_alert(
            cluster.headline_en,
            cluster.headline_bn,
            cluster.summary_en,
            cluster.summary_bn,
            category=cluster.category,
            is_travel_alert=bool(cluster.is_travel_alert),
            corroboration_index=corr_val,
            district_id=cluster.district_id,
            location_precision=cluster.location_precision,
        )
        if classified is None:
            continue

        alert_category, severity, urgency, certainty = classified
        issued_utc = (
            cluster.event_time.astimezone(UTC)
            if cluster.event_time.tzinfo
            else cluster.event_time.replace(tzinfo=UTC)
        )
        expires_utc = issued_utc + timedelta(hours=expiry_hours)
        is_active = expires_utc > now_utc
        is_high_priority = severity in ("extreme", "severe") or corr_val >= 65.0

        if event is not None:
            seen_event_ids.add(event.id)
            precision, primary_district_id, affected_ids, coords, geom_wkt = (
                _resolve_alert_geography(
                    cluster,
                    lon,
                    lat,
                    extra_district_ids=list(event.affected_district_ids or []),
                )
            )
            external_id = f"event:{event.id}"
            payload: dict[str, Any] = {
                "source_id": source_id,
                "external_id": external_id,
                "alert_category": alert_category,
                "severity": severity,
                "urgency": urgency,
                "certainty": certainty,
                "is_high_priority": is_high_priority,
                "headline_en": (event.title_en or "").strip() or cluster.headline_en,
                "headline_bn": (event.title_bn or "").strip() or cluster.headline_bn,
                "summary_en": f"{cluster.headline_en}. {cluster.summary_en}".strip(),
                "summary_bn": f"{cluster.headline_bn}। {cluster.summary_bn}".strip(),
                "instruction_en": None,
                "instruction_bn": None,
                "source_url": f"{portal_base}/events/{event.id}",
                "affected_district_ids": affected_ids,
                "primary_district_id": primary_district_id,
                "location_precision": precision,
                "geom": geom_wkt,
                "issued_at": issued_utc,
                "expires_at": expires_utc,
                "is_active": is_active,
                "raw_payload": {
                    "developing_event_id": str(event.id),
                    "cluster_id": str(cluster.id),
                    "cluster_category": cluster.category,
                    "is_travel_alert": bool(cluster.is_travel_alert),
                    "corroboration_index": corr_val,
                },
            }
            await _upsert_and_emit_incident_alert(
                session,
                source_id=source_id,
                external_id=external_id,
                payload=payload,
                coords=coords,
                stats=stats,
            )
            await _retire_superseded_cluster_alerts(
                session,
                source_id=source_id,
                event_id=event.id,
                now_utc=now_utc,
                stats=stats,
            )
            continue

        precision, primary_district_id, affected_ids, coords, geom_wkt = (
            _resolve_alert_geography(cluster, lon, lat)
        )
        external_id = f"cluster:{cluster.id}"
        payload = {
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
                "corroboration_index": corr_val,
            },
        }
        await _upsert_and_emit_incident_alert(
            session,
            source_id=source_id,
            external_id=external_id,
            payload=payload,
            coords=coords,
            stats=stats,
        )

    return stats
