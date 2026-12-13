"""Idempotent seeder for geo codes, outlets, alert sources, landmarks, and mock clusters."""

import asyncio
import json
import re
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

import numpy as np
from datasketch import MinHash
from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db.models import (
    Alert,
    AlertSource,
    ClusterRevision,
    District,
    Division,
    GazetteerLandmark,
    NewsArticle,
    NewsCluster,
    Outlet,
    UnionArea,
    Upazila,
)
from app.db.repositories import get_table_counts
from app.db.session import AsyncSessionLocal, engine
from app.pipeline.normalize import normalize_bangla

_SEED_DIR = Path(__file__).resolve().parents[2] / "seed"


def _point_expr(lon: float, lat: float) -> Any:
    """Return a PostGIS SRID 4326 Point expression."""
    return func.ST_SetSRID(func.ST_MakePoint(lon, lat), 4326)


def _compute_minhash_bytes(text_val: str) -> bytes:
    """Compute serialized 128-perm MinHash signature bytes (<u8) matching §6.1."""
    words = text_val.split()
    if len(words) < 12:
        shingles = [text_val[i : i + 5] for i in range(max(1, len(text_val) - 4))]
    else:
        shingles = [" ".join(words[i : i + 4]) for i in range(len(words) - 3)]
    mh = MinHash(num_perm=128, seed=1)
    for shingle in shingles:
        mh.update(shingle.encode("utf-8"))
    return np.asarray(mh.hashvalues, dtype="<u8").tobytes()


def _parse_iso(ts: str) -> datetime:
    """Parse ISO 8601 timestamp string."""
    return datetime.fromisoformat(ts)


async def seed_geo_codes(session: AsyncSession, contract_dir: Path) -> None:
    """Upsert 8 divisions, 64 districts, and 507 upazilas from geo_codes.json."""
    geo_path = contract_dir / "geo_codes.json"
    with geo_path.open("r", encoding="utf-8") as fh:
        geo = json.load(fh)

    for div in geo["divisions"]:
        lon, lat = div["centroid"]
        stmt = pg_insert(Division).values(
            id=div["id"],
            name_en=div["name_en"],
            name_bn=div["name_bn"],
            name_bn_norm=normalize_bangla(div["name_bn"]),
            centroid=_point_expr(lon, lat),
        )
        stmt = stmt.on_conflict_do_update(
            index_elements=[Division.id],
            set_={
                "name_en": stmt.excluded.name_en,
                "name_bn": stmt.excluded.name_bn,
                "name_bn_norm": stmt.excluded.name_bn_norm,
                "centroid": stmt.excluded.centroid,
            },
        )
        await session.execute(stmt)

    for dist in geo["districts"]:
        lon, lat = dist["centroid"]
        dc_lon, dc_lat = dist["dc_office_coordinates"]
        stmt = pg_insert(District).values(
            id=dist["id"],
            division_id=dist["division_id"],
            name_en=dist["name_en"],
            name_bn=dist["name_bn"],
            name_bn_norm=normalize_bangla(dist["name_bn"]),
            centroid=_point_expr(lon, lat),
            dc_office_geom=_point_expr(dc_lon, dc_lat),
            area_sqkm=(
                Decimal(str(dist["area_sqkm"]))
                if dist.get("area_sqkm") is not None
                else None
            ),
        )
        stmt = stmt.on_conflict_do_update(
            index_elements=[District.id],
            set_={
                "division_id": stmt.excluded.division_id,
                "name_en": stmt.excluded.name_en,
                "name_bn": stmt.excluded.name_bn,
                "name_bn_norm": stmt.excluded.name_bn_norm,
                "centroid": stmt.excluded.centroid,
                "dc_office_geom": stmt.excluded.dc_office_geom,
                "area_sqkm": stmt.excluded.area_sqkm,
            },
        )
        await session.execute(stmt)

    for upz in geo["upazilas"]:
        lon, lat = upz["centroid"]
        stmt = pg_insert(Upazila).values(
            id=upz["id"],
            district_id=upz["district_id"],
            division_id=upz["division_id"],
            type=upz["type"],
            name_en=upz["name_en"],
            name_bn=upz["name_bn"],
            name_bn_norm=normalize_bangla(upz["name_bn"]),
            centroid=_point_expr(lon, lat),
            area_sqkm=Decimal(str(upz["area_sqkm"])) if upz.get("area_sqkm") is not None else None,
        )
        stmt = stmt.on_conflict_do_update(
            index_elements=[Upazila.id],
            set_={
                "district_id": stmt.excluded.district_id,
                "division_id": stmt.excluded.division_id,
                "type": stmt.excluded.type,
                "name_en": stmt.excluded.name_en,
                "name_bn": stmt.excluded.name_bn,
                "name_bn_norm": stmt.excluded.name_bn_norm,
                "centroid": stmt.excluded.centroid,
                "area_sqkm": stmt.excluded.area_sqkm,
            },
        )
        await session.execute(stmt)


async def seed_unions(session: AsyncSession) -> None:
    """Upsert ADM4 unions from seed/unions_seed.json in batches."""
    unions_path = _SEED_DIR / "unions_seed.json"
    if not unions_path.exists():
        return
    with unions_path.open("r", encoding="utf-8") as fh:
        unions = json.load(fh)

    batch_size = 500
    for idx in range(0, len(unions), batch_size):
        chunk = unions[idx : idx + batch_size]
        rows = []
        for un in chunk:
            lon, lat = un["coordinates"]
            rows.append(
                {
                    "id": un["id"],
                    "upazila_id": un["upazila_id"],
                    "district_id": un["district_id"],
                    "division_id": un["division_id"],
                    "name_en": un["name_en"],
                    "name_bn": un["name_bn"],
                    "name_bn_norm": normalize_bangla(un["name_bn"]),
                    "centroid": _point_expr(float(lon), float(lat)),
                }
            )
        stmt = pg_insert(UnionArea).values(rows)
        stmt = stmt.on_conflict_do_update(
            index_elements=[UnionArea.id],
            set_={
                "upazila_id": stmt.excluded.upazila_id,
                "district_id": stmt.excluded.district_id,
                "division_id": stmt.excluded.division_id,
                "name_en": stmt.excluded.name_en,
                "name_bn": stmt.excluded.name_bn,
                "name_bn_norm": stmt.excluded.name_bn_norm,
                "centroid": stmt.excluded.centroid,
            },
        )
        await session.execute(stmt)


_CONTRACT_MOCK_LEGACY_OUTLETS: tuple[dict[str, Any], ...] = (
    {
        "id": "somoy-news",
        "name_en": "Somoy News",
        "name_bn": "সময় নিউজ",
        "domain": "www.somoynews.tv",
        "feed_url": "https://news.google.com/rss/search?q=site:somoynews.tv+when:2d&hl=bn&gl=BD&ceid=BD:bn",
        "feed_type": "gnews_rss",
        "language": "bn",
        "scope": "national",
        "district_id": None,
        "division_id": None,
        "poll_interval_minutes": 15,
        "rate_limit_rpm": 10,
        "is_active": False,
    },
    {
        "id": "risingbd",
        "name_en": "RisingBD",
        "name_bn": "রাইজিংবিডি",
        "domain": "www.risingbd.com",
        "feed_url": "https://www.risingbd.com/sitemap/news-sitemap.xml",
        "feed_type": "sitemap",
        "language": "bn",
        "scope": "national",
        "district_id": None,
        "division_id": None,
        "poll_interval_minutes": 30,
        "rate_limit_rpm": 8,
        "is_active": False,
    },
    {
        "id": "sylhetview24",
        "name_en": "SylhetView24",
        "name_bn": "সিলেটভিউ২৪",
        "domain": "www.sylhetview24.news",
        "feed_url": "https://news.google.com/rss/search?q=site:sylhetview24.news+when:3d&hl=bn&gl=BD&ceid=BD:bn",
        "feed_type": "gnews_rss",
        "language": "bn",
        "scope": "local",
        "district_id": "BD6091",
        "division_id": "BD60",
        "poll_interval_minutes": 60,
        "rate_limit_rpm": 6,
        "is_active": False,
    },
)


async def _upsert_outlet(session: AsyncSession, item: dict[str, Any]) -> None:
    """Upsert a single Outlet row including scope, district_id, and division_id."""
    stmt = pg_insert(Outlet).values(
        id=item["id"],
        name_en=item["name_en"],
        name_bn=item["name_bn"],
        domain=item["domain"],
        feed_url=item["feed_url"],
        feed_type=item["feed_type"],
        language=item["language"],
        scope=item.get("scope", "national"),
        district_id=item.get("district_id"),
        division_id=item.get("division_id"),
        poll_interval_minutes=item["poll_interval_minutes"],
        rate_limit_rpm=item["rate_limit_rpm"],
        is_active=item["is_active"],
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=[Outlet.id],
        set_={
            "name_en": stmt.excluded.name_en,
            "name_bn": stmt.excluded.name_bn,
            "domain": stmt.excluded.domain,
            "feed_url": stmt.excluded.feed_url,
            "feed_type": stmt.excluded.feed_type,
            "language": stmt.excluded.language,
            "scope": stmt.excluded.scope,
            "district_id": stmt.excluded.district_id,
            "division_id": stmt.excluded.division_id,
            "poll_interval_minutes": stmt.excluded.poll_interval_minutes,
            "rate_limit_rpm": stmt.excluded.rate_limit_rpm,
            "is_active": stmt.excluded.is_active,
        },
    )
    await session.execute(stmt)


async def seed_outlets(session: AsyncSession) -> dict[str, dict[str, Any]]:
    """Upsert outlets from outlets.json, keep legacy mock outlets, and deactivate omitted rows."""
    outlets_path = _SEED_DIR / "outlets.json"
    with outlets_path.open("r", encoding="utf-8") as fh:
        outlets = json.load(fh)

    outlet_map: dict[str, dict[str, Any]] = {}
    for item in outlets:
        outlet_map[item["id"]] = item
        await _upsert_outlet(session, item)

    for legacy_item in _CONTRACT_MOCK_LEGACY_OUTLETS:
        if legacy_item["id"] not in outlet_map:
            outlet_map[legacy_item["id"]] = legacy_item
            await _upsert_outlet(session, legacy_item)

    known_ids = list(outlet_map.keys())
    deactivate_stmt = (
        update(Outlet)
        .values(is_active=False)
        .execution_options(synchronize_session="fetch")
    )
    if known_ids:
        deactivate_stmt = deactivate_stmt.where(Outlet.id.not_in(known_ids))
    await session.execute(deactivate_stmt)
    return outlet_map


async def seed_alert_sources(session: AsyncSession) -> dict[str, dict[str, Any]]:
    """Upsert alert sources from seed/alert_sources.json and deactivate omitted rows."""
    sources_path = _SEED_DIR / "alert_sources.json"
    with sources_path.open("r", encoding="utf-8") as fh:
        sources = json.load(fh)

    source_map: dict[str, dict[str, Any]] = {}
    for item in sources:
        source_map[item["id"]] = item
        stmt = pg_insert(AlertSource).values(
            id=item["id"],
            name_en=item["name_en"],
            name_bn=item["name_bn"],
            agency_en=item["agency_en"],
            agency_bn=item["agency_bn"],
            domain=item["domain"],
            source_url=item["source_url"],
            adapter_type=item["adapter_type"],
            alert_category=item["alert_category"],
            priority_tier=item["priority_tier"],
            default_severity=item["default_severity"],
            language=item["language"],
            poll_interval_minutes=item.get("poll_interval_minutes", 15),
            rate_limit_rpm=item.get("rate_limit_rpm", 10),
            adapter_config=item.get("adapter_config", {}),
            is_active=item.get("is_active", True),
        )
        stmt = stmt.on_conflict_do_update(
            index_elements=[AlertSource.id],
            set_={
                "name_en": stmt.excluded.name_en,
                "name_bn": stmt.excluded.name_bn,
                "agency_en": stmt.excluded.agency_en,
                "agency_bn": stmt.excluded.agency_bn,
                "domain": stmt.excluded.domain,
                "source_url": stmt.excluded.source_url,
                "adapter_type": stmt.excluded.adapter_type,
                "alert_category": stmt.excluded.alert_category,
                "priority_tier": stmt.excluded.priority_tier,
                "default_severity": stmt.excluded.default_severity,
                "language": stmt.excluded.language,
                "poll_interval_minutes": stmt.excluded.poll_interval_minutes,
                "rate_limit_rpm": stmt.excluded.rate_limit_rpm,
                "adapter_config": stmt.excluded.adapter_config,
                "is_active": stmt.excluded.is_active,
            },
        )
        await session.execute(stmt)

    known_ids = list(source_map.keys())
    deactivate_stmt = (
        update(AlertSource)
        .values(is_active=False)
        .execution_options(synchronize_session="fetch")
    )
    if known_ids:
        deactivate_stmt = deactivate_stmt.where(AlertSource.id.not_in(known_ids))
    await session.execute(deactivate_stmt)

    # Also deactivate previously ingested alerts belonging to disabled/removed sources.
    inactive_source_ids = select(AlertSource.id).where(AlertSource.is_active.is_(False))
    await session.execute(
        update(Alert)
        .where(Alert.is_active.is_(True), Alert.source_id.in_(inactive_source_ids))
        .values(is_active=False)
        .execution_options(synchronize_session="fetch")
    )
    return source_map


async def seed_landmarks(session: AsyncSession) -> None:
    """Upsert BD landmarks from seed/landmarks_seed.json with normalized aliases."""
    landmarks_path = _SEED_DIR / "landmarks_seed.json"
    with landmarks_path.open("r", encoding="utf-8") as fh:
        landmarks = json.load(fh)

    for lm in landmarks:
        lon, lat = lm["coordinates"]
        aliases_norm = list(
            dict.fromkeys(normalize_bangla(alias).lower() for alias in lm["aliases_norm"])
        )
        stmt = pg_insert(GazetteerLandmark).values(
            id=UUID(lm["id"]),
            osm_id=lm.get("osm_id"),
            district_id=lm["district_id"],
            upazila_id=lm.get("upazila_id"),
            landmark_type=lm["landmark_type"],
            name_en=lm["name_en"],
            name_bn=lm["name_bn"],
            aliases_norm=aliases_norm,
            geom=_point_expr(lon, lat),
            license=lm.get("license", "ODbL-1.0"),
        )
        stmt = stmt.on_conflict_do_update(
            index_elements=[GazetteerLandmark.id],
            set_={
                "osm_id": stmt.excluded.osm_id,
                "district_id": stmt.excluded.district_id,
                "upazila_id": stmt.excluded.upazila_id,
                "landmark_type": stmt.excluded.landmark_type,
                "name_en": stmt.excluded.name_en,
                "name_bn": stmt.excluded.name_bn,
                "aliases_norm": stmt.excluded.aliases_norm,
                "geom": stmt.excluded.geom,
                "license": stmt.excluded.license,
            },
        )
        await session.execute(stmt)


def _article_uuid(cluster_suffix: str, article_idx: int) -> UUID:
    """Generate deterministic UUID for seeded mock articles."""
    return UUID(f"a1a7e8f0-4b2d-4c9a-9f1e-{cluster_suffix}{article_idx:08d}")


def _revision_uuid(cluster_suffix: str, revision_no: int) -> UUID:
    """Generate deterministic UUID for seeded mock cluster revisions."""
    return UUID(f"d1a7e8f0-4b2d-4c9a-9f1e-{cluster_suffix}{revision_no:08d}")


def _build_evidence(
    outlet_id: str,
    article_id: UUID,
    outlet_map: dict[str, dict[str, Any]],
    verbatim_quote: str,
    article_url: str,
    published_time: str,
) -> dict[str, Any]:
    """Build TraceEvidenceQuote payload stored inside fact_attributions[].evidence."""
    outlet = outlet_map[outlet_id]
    return {
        "article_id": str(article_id),
        "outlet_id": outlet_id,
        "outlet_name_en": outlet["name_en"],
        "outlet_name_bn": outlet["name_bn"],
        "outlet_scope": outlet.get("scope", "national"),
        "verbatim_quote": verbatim_quote,
        "article_url": article_url,
        "published_time": published_time,
    }


def _build_mock_cluster_bundles(
    contract_dir: Path, outlet_map: dict[str, dict[str, Any]]
) -> list[dict[str, Any]]:
    """Construct all 7 mock cluster bundles from contract mocks + synthesized details."""
    mocks_dir = contract_dir / "mocks"
    with (mocks_dir / "news_day_slice.geojson.json").open("r", encoding="utf-8") as fh:
        day_slice = json.load(fh)
    with (mocks_dir / "news_pin_detail.json").open("r", encoding="utf-8") as fh:
        pin_0001 = json.load(fh)
    with (mocks_dir / "news_national_clusters.json").open("r", encoding="utf-8") as fh:
        national = json.load(fh)

    day_features = {feat["id"]: feat for feat in day_slice["features"]}
    bundles: list[dict[str, Any]] = []

    # ------------------------------------------------------------------
    # 1. Cluster ...0001 (Jamuna Bridge, exact match to news_pin_detail.json + Rev 2 + 6 wire dups)
    # ------------------------------------------------------------------
    c1_id = pin_0001["id"]
    c1_sources = pin_0001["sources"]
    c1_articles: list[dict[str, Any]] = []
    c1_art_by_outlet: dict[str, dict[str, Any]] = {}
    c1_bodies = {
        "prothom-alo": (
            "সকাল সাড়ে ৮টার দিকে যমুনা সেতুর পূর্ব টোল প্লাজার কাছে একটি পণ্যবাহী ট্রাক বিকল হয়ে পড়ে। "
            "এতে ঢাকা-টাঙ্গাইল মহাসড়কের এলেঙ্গা পর্যন্ত প্রায় ১৪ কিলোমিটার যানজটের সৃষ্টি হয়।"
        ),
        "the-daily-star": (
            "A freight truck broke down near the Jamuna Bridge east toll plaza around 8:30 AM, "
            "creating a 14 km tailback stretching to Elenga. Highway police deployed wreckers "
            "and diverted light vehicles onto the service road."
        ),
        "tbs": (
            "Traffic movement on the Dhaka-Tangail highway began normalizing after 10:15 AM "
            "once highway police removed the stalled truck near Jamuna Bridge east approach."
        ),
        "somoy-news": (
            "এলেঙ্গা-যমুনা সেতু মহাসড়কে যানজট নিরসনে হাইওয়ে পুলিশ রেকার ব্যবহার করে এবং "
            "হালকা যানবাহন সার্ভিস লেনে সরিয়ে দেয়।"
        ),
    }
    for idx, src in enumerate(c1_sources, start=1):
        aid = _article_uuid("0001", idx)
        art = {
            "id": aid,
            "outlet_id": src["outlet_id"],
            "url": src["url"],
            "title": src["title"],
            "body": c1_bodies[src["outlet_id"]],
            "language": src["language"],
            "published_time": src["published_time"],
            "primary_district_id": pin_0001["district_id"],
            "primary_upazila_id": pin_0001["upazila_id"],
            "extracted_event_time": pin_0001["event_time"],
            "extracted_time_conf": pin_0001["event_time_confidence"],
            "is_wire_duplicate": False,
            "duplicate_of_article_id": None,
        }
        c1_articles.append(art)
        c1_art_by_outlet[src["outlet_id"]] = art

    # 6 wire-duplicate articles matching syndicated_duplicate_count = 6
    wire_dups_0001 = [
        (
            "jugantor",
            "bn",
            "যমুনা সেতুর পূর্ব প্রান্তে ট্রাক বিকল, ১৪ কিলোমিটার যানজট",
            "2026-11-26T09:12:00+06:00",
            "prothom-alo",
        ),
        (
            "bdnews24-bn",
            "bn",
            "যমুনা সেতুর পূর্ব প্রান্তে ট্রাক বিকল হয়ে ১৪ কিলোমিটার যানজট",
            "2026-11-26T09:18:00+06:00",
            "prothom-alo",
        ),
        (
            "jagonews24",
            "bn",
            "যমুনা সেতু পূর্ব প্রান্তে ট্রাক বিকল, এলেঙ্গা পর্যন্ত যানজট",
            "2026-11-26T09:25:00+06:00",
            "prothom-alo",
        ),
        (
            "risingbd",
            "bn",
            "যমুনা সেতুর পূর্ব প্রান্তে ট্রাক বিকল হয়ে মহাসড়কে যানজট",
            "2026-11-26T09:32:00+06:00",
            "prothom-alo",
        ),
        (
            "dhaka-tribune",
            "en",
            "14km tailback on Dhaka-Tangail highway after truck breaks down near Jamuna Bridge",
            "2026-11-26T09:35:00+06:00",
            "the-daily-star",
        ),
        (
            "new-age",
            "en",
            "14 km tailback near Jamuna Bridge after truck breakdown",
            "2026-11-26T09:48:00+06:00",
            "the-daily-star",
        ),
    ]
    for idx, (oid, lang, title, pub, orig_oid) in enumerate(wire_dups_0001, start=5):
        orig_art = c1_art_by_outlet[orig_oid]
        c1_articles.append(
            {
                "id": _article_uuid("0001", idx),
                "outlet_id": oid,
                "url": f"https://{outlet_map[oid]['domain']}/bangladesh/wire-example-001-{idx}",
                "title": title,
                "body": orig_art["body"],
                "language": lang,
                "published_time": pub,
                "primary_district_id": pin_0001["district_id"],
                "primary_upazila_id": pin_0001["upazila_id"],
                "extracted_event_time": pin_0001["event_time"],
                "extracted_time_conf": pin_0001["event_time_confidence"],
                "is_wire_duplicate": True,
                "duplicate_of_article_id": orig_art["id"],
            }
        )

    c1_fact_attrs = [
        {
            "claim_en": pin_0001["fact_attributions"][0]["claim_en"],
            "claim_bn": pin_0001["fact_attributions"][0]["claim_bn"],
            "outlet_ids": pin_0001["fact_attributions"][0]["outlet_ids"],
            "evidence": [
                _build_evidence(
                    "prothom-alo",
                    c1_art_by_outlet["prothom-alo"]["id"],
                    outlet_map,
                    "সকাল সাড়ে ৮টার দিকে যমুনা সেতুর পূর্ব টোল প্লাজার কাছে একটি পণ্যবাহী "
                    "ট্রাক বিকল হয়ে পড়ে। এতে ঢাকা-টাঙ্গাইল মহাসড়কের এলেঙ্গা পর্যন্ত প্রায় "
                    "১৪ কিলোমিটার যানজটের সৃষ্টি হয়।",
                    c1_art_by_outlet["prothom-alo"]["url"],
                    c1_art_by_outlet["prothom-alo"]["published_time"],
                ),
                _build_evidence(
                    "the-daily-star",
                    c1_art_by_outlet["the-daily-star"]["id"],
                    outlet_map,
                    "A freight truck broke down near the Jamuna Bridge east toll plaza "
                    "around 8:30 AM, creating a 14 km tailback stretching to Elenga.",
                    c1_art_by_outlet["the-daily-star"]["url"],
                    c1_art_by_outlet["the-daily-star"]["published_time"],
                ),
            ],
        },
        {
            "claim_en": pin_0001["fact_attributions"][1]["claim_en"],
            "claim_bn": pin_0001["fact_attributions"][1]["claim_bn"],
            "outlet_ids": pin_0001["fact_attributions"][1]["outlet_ids"],
            "evidence": [
                _build_evidence(
                    "the-daily-star",
                    c1_art_by_outlet["the-daily-star"]["id"],
                    outlet_map,
                    "Highway police deployed wreckers and diverted light vehicles "
                    "onto the service road.",
                    c1_art_by_outlet["the-daily-star"]["url"],
                    c1_art_by_outlet["the-daily-star"]["published_time"],
                ),
                _build_evidence(
                    "somoy-news",
                    c1_art_by_outlet["somoy-news"]["id"],
                    outlet_map,
                    "এলেঙ্গা-যমুনা সেতু মহাসড়কে যানজট নিরসনে হাইওয়ে পুলিশ রেকার ব্যবহার করে "
                    "এবং হালকা যানবাহন সার্ভিস লেনে সরিয়ে দেয়।",
                    c1_art_by_outlet["somoy-news"]["url"],
                    c1_art_by_outlet["somoy-news"]["published_time"],
                ),
            ],
        },
        {
            "claim_en": pin_0001["fact_attributions"][2]["claim_en"],
            "claim_bn": pin_0001["fact_attributions"][2]["claim_bn"],
            "outlet_ids": pin_0001["fact_attributions"][2]["outlet_ids"],
            "evidence": [
                _build_evidence(
                    "tbs",
                    c1_art_by_outlet["tbs"]["id"],
                    outlet_map,
                    "Traffic movement on the Dhaka-Tangail highway began normalizing after "
                    "10:15 AM once highway police removed the stalled truck near Jamuna "
                    "Bridge east approach.",
                    c1_art_by_outlet["tbs"]["url"],
                    c1_art_by_outlet["tbs"]["published_time"],
                ),
            ],
        },
    ]

    c1_rev1_attrs = [c1_fact_attrs[0]]
    c1_revisions = [
        {
            "id": _revision_uuid("0001", 1),
            "revision_no": 1,
            "trigger_article_ids": [c1_art_by_outlet["prothom-alo"]["id"]],
            "what_changed_en": (
                "Initial breaking report from Prothom Alo documenting the 14 km tailback "
                "near Jamuna Bridge east approach."
            ),
            "what_changed_bn": (
                "প্রথম আলোর প্রাথমিক প্রতিবেদনে যমুনা সেতুর পূর্ব প্রান্তে ১৪ কিলোমিটার "
                "যানজটের তথ্য প্রকাশিত হয়।"
            ),
            "headline_en": pin_0001["headline_en"],
            "headline_bn": pin_0001["headline_bn"],
            "summary_en": (
                "A freight truck broke down on the Dhaka–Tangail highway near the Jamuna Bridge "
                "east toll plaza around 8:30 AM BST, causing a 14 km northbound tailback "
                "stretching to Elenga [Prothom Alo]."
            ),
            "summary_bn": (
                "সকাল সাড়ে ৮টার দিকে যমুনা সেতুর পূর্ব টোল প্লাজার কাছে একটি পণ্যবাহী ট্রাক "
                "বিকল হয়ে পড়ায় ঢাকা-টাঙ্গাইল মহাসড়কের এলেঙ্গা পর্যন্ত প্রায় ১৪ কিলোমিটার "
                "যানজটের সৃষ্টি হয় [প্রথম আলো]।"
            ),
            "corroboration_index": 30.2,
            "coverage_breakdown": {
                "international_count": 0,
                "national_count": 1,
                "local_count": 0,
                "unique_original_count": 1,
                "syndicated_duplicate_count": 0,
            },
            "fact_attributions": c1_rev1_attrs,
            "created_at": "2026-11-26T09:05:00+06:00",
        },
        {
            "id": _revision_uuid("0001", 2),
            "revision_no": 2,
            "trigger_article_ids": [
                c1_art_by_outlet["the-daily-star"]["id"],
                c1_art_by_outlet["somoy-news"]["id"],
                c1_art_by_outlet["tbs"]["id"],
            ],
            "what_changed_en": (
                "Confirmed highway police wrecker clearance, service-road diversion, and "
                "traffic normalization after 10:15 AM across 4 original outlets."
            ),
            "what_changed_bn": (
                "৪টি মূল সংবাদমাধ্যমের সূত্রে হাইওয়ে পুলিশের রেকার কার্যক্রম, সার্ভিস লেনে "
                "যানবাহন চলাচল এবং সকাল ১০টা ১৫ মিনিটের পর যান চলাচল স্বাভাবিক হওয়ার তথ্য "
                "যুক্ত হয়েছে।"
            ),
            "headline_en": pin_0001["headline_en"],
            "headline_bn": pin_0001["headline_bn"],
            "summary_en": pin_0001["summary_en"],
            "summary_bn": pin_0001["summary_bn"],
            "corroboration_index": pin_0001["corroboration_index"],
            "coverage_breakdown": pin_0001["coverage_breakdown"],
            "fact_attributions": c1_fact_attrs,
            "created_at": "2026-11-26T10:30:00+06:00",
        },
    ]

    bundles.append(
        {
            "cluster": {
                "id": UUID(c1_id),
                "district_id": pin_0001["district_id"],
                "upazila_id": pin_0001["upazila_id"],
                "location_precision": pin_0001["location_precision"],
                "resolved_landmark": pin_0001["resolved_landmark"],
                "coordinates": pin_0001["coordinates"],
                "category": pin_0001["category"],
                "is_travel_alert": pin_0001["is_travel_alert"],
                "event_time": pin_0001["event_time"],
                "event_time_confidence": pin_0001["event_time_confidence"],
                "published_time": pin_0001["published_time"],
                "headline_en": pin_0001["headline_en"],
                "headline_bn": pin_0001["headline_bn"],
                "summary_en": pin_0001["summary_en"],
                "summary_bn": pin_0001["summary_bn"],
                "corroboration_index": pin_0001["corroboration_index"],
                "coverage_breakdown": pin_0001["coverage_breakdown"],
                "fact_attributions": c1_fact_attrs,
                "current_revision_no": 2,
            },
            "articles": c1_articles,
            "revisions": c1_revisions,
        }
    )

    # ------------------------------------------------------------------
    # 2..5: Clusters ...0002 .. ...0005 from news_day_slice.geojson.json
    # ------------------------------------------------------------------
    localized_specs = [
        {
            "id": "c1a7e8f0-4b2d-4c9a-9f1e-000000000002",
            "suffix": "0002",
            "resolved_landmark": "Farmgate Metro Station",
            "event_time_confidence": "high",
            "published_time": "2026-11-26T11:30:00+06:00",
            "summary_en": (
                "Dhaka Metro Rail operations were suspended for 40 minutes near Farmgate station "
                "following a signaling and power supply glitch at 10:35 AM BST [Prothom Alo]. "
                "DMTCL engineering crews restored full train movement by 11:15 AM BST [TBS]."
            ),
            "summary_bn": (
                "সকাল ১০টা ৩৫ মিনিটে ফার্মগেট স্টেশনের কাছে সিগন্যালিং ও বিদ্যুৎ সরবরাহে কারিগরি ত্রুটির কারণে "
                "৪০ মিনিট মেট্রোরেল চলাচল বন্ধ ছিল [প্রথম আলো]। ডিএমটিসিএলের প্রকৌশলী দল মেরামত শেষে "
                "বেলা ১১টা ১৫ মিনিটে ট্রেন চলাচল স্বাভাবিক করে [টিবিএস]।"
            ),
            "coverage_breakdown": {
                "international_count": 0,
                "national_count": 3,
                "local_count": 0,
                "unique_original_count": 3,
                "syndicated_duplicate_count": 2,
            },
            "articles": [
                {
                    "outlet_id": "prothom-alo",
                    "url": "https://www.prothomalo.com/bangladesh/capital/example-002",
                    "title": "ফার্মগেটে কারিগরি ত্রুটি, ৪০ মিনিট পর মেট্রোরেল চালু",
                    "body": (
                        "সকাল ১০টা ৩৫ মিনিটে ফার্মগেট স্টেশনের কাছে কারিগরি ত্রুটির কারণে "
                        "৪০ মিনিট মেট্রোরেল চলাচল বন্ধ ছিল।"
                    ),
                    "language": "bn",
                    "published_time": "2026-11-26T11:30:00+06:00",
                },
                {
                    "outlet_id": "tbs",
                    "url": "https://www.tbsnews.net/bangladesh/example-002",
                    "title": "Metro rail services resume after 40-minute halt near Farmgate",
                    "body": (
                        "DMTCL engineering crews restored full train movement at Farmgate "
                        "Metro Station by 11:15 AM BST after a 40-minute technical halt."
                    ),
                    "language": "en",
                    "published_time": "2026-11-26T11:38:00+06:00",
                },
                {
                    "outlet_id": "jagonews24",
                    "url": "https://www.jagonews24.com/national/example-002",
                    "title": "ফার্মগেটে মেট্রোরেলের কারিগরি ত্রুটি, ৪০ মিনিট পর স্বাভাবিক",
                    "body": (
                        "ফার্মগেট এলাকায় মেট্রোরেলের সিগন্যালিং ত্রুটি কাটিয়ে "
                        "বেলা ১১টা ১৫ মিনিটে চলাচল শুরু হয়।"
                    ),
                    "language": "bn",
                    "published_time": "2026-11-26T11:45:00+06:00",
                },
            ],
            "claims": [
                {
                    "claim_en": (
                        "Metro Rail services halted for 40 minutes near Farmgate station "
                        "due to a technical fault."
                    ),
                    "claim_bn": (
                        "ফার্মগেট স্টেশনের কাছে কারিগরি ত্রুটির কারণে ৪০ মিনিট "
                        "মেট্রোরেল চলাচল বন্ধ ছিল।"
                    ),
                    "quotes": [
                        (
                            "prothom-alo",
                            "সকাল ১০টা ৩৫ মিনিটে ফার্মগেট স্টেশনের কাছে কারিগরি ত্রুটির কারণে "
                            "৪০ মিনিট মেট্রোরেল চলাচল বন্ধ ছিল।",
                        ),
                    ],
                },
                {
                    "claim_en": (
                        "DMTCL engineers restored Metro Rail operations by 11:15 AM BST."
                    ),
                    "claim_bn": (
                        "ডিএমটিসিএলের প্রকৌশলী দল বেলা ১১টা ১৫ মিনিটে মেট্রোরেল "
                        "চলাচল স্বাভাবিক করে।"
                    ),
                    "quotes": [
                        (
                            "tbs",
                            "DMTCL engineering crews restored full train movement at Farmgate "
                            "Metro Station by 11:15 AM BST after a 40-minute technical halt.",
                        ),
                        (
                            "jagonews24",
                            "ফার্মগেট এলাকায় মেট্রোরেলের সিগন্যালিং ত্রুটি কাটিয়ে "
                            "বেলা ১১টা ১৫ মিনিটে চলাচল শুরু হয়।",
                        ),
                    ],
                },
            ],
            "what_changed_en": (
                "Initial corroborated Metro Rail service disruption and restoration "
                "report near Farmgate."
            ),
            "what_changed_bn": (
                "ফার্মগেটে মেট্রোরেল চলাচল বন্ধ ও ৪০ মিনিট পর স্বাভাবিক হওয়ার "
                "সমন্বিত প্রতিবেদন প্রকাশিত হয়েছে।"
            ),
        },
        {
            "id": "c1a7e8f0-4b2d-4c9a-9f1e-000000000003",
            "suffix": "0003",
            "resolved_landmark": None,
            "event_time_confidence": "high",
            "published_time": "2026-11-26T07:20:00+06:00",
            "summary_en": (
                "Dense early-morning fog reduced river visibility below 50 meters across "
                "Companiganj upazila in Sylhet from 6:45 AM BST, slowing ferry and boat "
                "crossings [SylhetView24]. Local river police advised vessels to wait at "
                "ghats until visibility improved [Prothom Alo]."
            ),
            "summary_bn": (
                "সিলেটের কোম্পানীগঞ্জ উপজেলায় ভোর ৬টা ৪৫ মিনিট থেকে ঘন কুয়াশায় নদীর দৃশ্যমানতা ৫০ মিটারের "
                "নিচে নেমে আসায় ফেরি ও নৌযান চলাচল ধীর হয়ে যায় [সিলেটভিউ২৪]। দৃষ্টিসীমা স্বাভাবিক না হওয়া "
                "পর্যন্ত ঘাটে অবস্থান করার পরামর্শ দেয় নৌ পুলিশ [প্রথম আলো]।"
            ),
            "coverage_breakdown": {
                "international_count": 0,
                "national_count": 1,
                "local_count": 1,
                "unique_original_count": 2,
                "syndicated_duplicate_count": 1,
            },
            "articles": [
                {
                    "outlet_id": "sylhetview24",
                    "url": "https://www.sylhetview24.news/sylhet/example-003",
                    "title": "ভোরের ঘন কুয়াশায় কোম্পানীগঞ্জে নৌযান চলাচল ব্যাহত",
                    "body": (
                        "সিলেটের কোম্পানীগঞ্জে ভোর ৬টা ৪৫ মিনিট থেকে ঘন কুয়াশায় দৃশ্যমানতা "
                        "৫০ মিটারের নিচে নেমে আসে এবং ফেরি চলাচল ব্যাহত হয়।"
                    ),
                    "language": "bn",
                    "published_time": "2026-11-26T07:20:00+06:00",
                },
                {
                    "outlet_id": "prothom-alo",
                    "url": "https://www.prothomalo.com/bangladesh/district/example-003",
                    "title": "কুয়াশায় কোম্পানীগঞ্জে নৌযান চলাচলে সতর্কতা",
                    "body": (
                        "ভোরের ঘন কুয়াশায় কোম্পানীগঞ্জের নৌরুটে দৃষ্টিসীমা কমে যাওয়ায় "
                        "নৌ পুলিশ ঘাটে অবস্থান করার পরামর্শ দেয়।"
                    ),
                    "language": "bn",
                    "published_time": "2026-11-26T07:45:00+06:00",
                },
            ],
            "claims": [
                {
                    "claim_en": (
                        "Dense fog reduced visibility below 50 meters from 6:45 AM BST, "
                        "slowing Companiganj river crossings."
                    ),
                    "claim_bn": (
                        "ভোর ৬টা ৪৫ মিনিট থেকে ঘন কুয়াশায় দৃশ্যমানতা ৫০ মিটারের নিচে "
                        "নেমে যাওয়ায় কোম্পানীগঞ্জে নৌযান চলাচল ব্যাহত হয়।"
                    ),
                    "quotes": [
                        (
                            "sylhetview24",
                            "সিলেটের কোম্পানীগঞ্জে ভোর ৬টা ৪৫ মিনিট থেকে ঘন কুয়াশায় "
                            "দৃশ্যমানতা ৫০ মিটারের নিচে নেমে আসে এবং ফেরি চলাচল ব্যাহত হয়।",
                        ),
                    ],
                },
                {
                    "claim_en": (
                        "River police advised vessels to hold at ghats until fog cleared."
                    ),
                    "claim_bn": (
                        "দৃষ্টিসীমা স্বাভাবিক না হওয়া পর্যন্ত নৌ পুলিশ নৌযানগুলোকে "
                        "ঘাটে অবস্থান করার পরামর্শ দেয়।"
                    ),
                    "quotes": [
                        (
                            "prothom-alo",
                            "ভোরের ঘন কুয়াশায় কোম্পানীগঞ্জের নৌরুটে দৃষ্টিসীমা কমে "
                            "যাওয়ায় নৌ পুলিশ ঘাটে অবস্থান করার পরামর্শ দেয়।",
                        ),
                    ],
                },
            ],
            "what_changed_en": (
                "Initial weather disruption report on dense fog affecting Companiganj "
                "river routes."
            ),
            "what_changed_bn": (
                "কোম্পানীগঞ্জে ঘন কুয়াশায় নৌযান চলাচল ব্যাহত হওয়ার প্রাথমিক প্রতিবেদন "
                "প্রকাশিত হয়েছে।"
            ),
        },
        {
            "id": "c1a7e8f0-4b2d-4c9a-9f1e-000000000004",
            "suffix": "0004",
            "resolved_landmark": None,
            "event_time_confidence": "fallback",
            "published_time": "2026-11-26T16:20:00+06:00",
            "summary_en": (
                "An unconfirmed report cited wholesale traders in Chattogram claiming a Tk 8 "
                "per kg spike in onion prices during afternoon trading [RisingBD]."
            ),
            "summary_bn": (
                "চট্টগ্রামের পাইকারি বাজারে বিকেলের লেনদেনে পেঁয়াজের দাম কেজিতে ৮ টাকা বাড়ার অসমর্থিত "
                "খবর জানিয়েছে একটি সূত্র [রাইজিংবিডি]।"
            ),
            "coverage_breakdown": {
                "international_count": 0,
                "national_count": 1,
                "local_count": 0,
                "unique_original_count": 1,
                "syndicated_duplicate_count": 0,
            },
            "articles": [
                {
                    "outlet_id": "risingbd",
                    "url": "https://www.risingbd.com/bangladesh/example-004",
                    "title": "চট্টগ্রামের বাজারে পেঁয়াজের পাইকারি দাম বৃদ্ধির অসমর্থিত খবর",
                    "body": (
                        "চট্টগ্রামের পাইকারি বাজারে বিকেলে পেঁয়াজের দাম কেজিতে ৮ টাকা "
                        "বাড়ার কথা শোনা গেলেও বাণিজ্য দপ্তর তা নিশ্চিত করেনি।"
                    ),
                    "language": "bn",
                    "published_time": "2026-11-26T16:20:00+06:00",
                },
            ],
            "claims": [
                {
                    "claim_en": (
                        "Unverified trader claim of an Tk 8 per kg wholesale onion price "
                        "increase in Chattogram."
                    ),
                    "claim_bn": (
                        "চট্টগ্রামের পাইকারি বাজারে পেঁয়াজের দাম কেজিতে ৮ টাকা বাড়ার "
                        "অসমর্থিত দাবি উঠেছে।"
                    ),
                    "quotes": [
                        (
                            "risingbd",
                            "চট্টগ্রামের পাইকারি বাজারে বিকেলে পেঁয়াজের দাম কেজিতে ৮ টাকা "
                            "বাড়ার কথা শোনা গেলেও বাণিজ্য দপ্তর তা নিশ্চিত করেনি।",
                        ),
                    ],
                },
            ],
            "what_changed_en": (
                "Single-source report logged under uncorroborated status."
            ),
            "what_changed_bn": (
                "একটি সংবাদমাধ্যম থেকে অসমর্থিত বাজার তথ্য নথিভুক্ত হয়েছে।"
            ),
        },
        {
            "id": "c1a7e8f0-4b2d-4c9a-9f1e-000000000005",
            "suffix": "0005",
            "resolved_landmark": "Cumilla Paduar Bazar",
            "event_time_confidence": "high",
            "published_time": "2026-11-25T23:55:00+06:00",
            "summary_en": (
                "Thick fog along the Dhaka–Chattogram highway near Cumilla Paduar Bazar forced "
                "long-route night coaches to slow down around 11:30 PM BST [Prothom Alo]. "
                "Highway police stationed patrol units at the Paduar Bazar junction to prevent "
                "rear-end collisions [The Daily Star]."
            ),
            "summary_bn": (
                "রাত সাড়ে ১১টার দিকে ঢাকা-চট্টগ্রাম মহাসড়কের কুমিল্লার পদুয়ার বাজার এলাকায় ঘন কুয়াশার কারণে "
                "দূরপাল্লার বাসগুলো ধীরগতিতে চলাচল করে [প্রথম আলো]। দুর্ঘটনা এড়াতে পদুয়ার বাজার মোড়ে হাইওয়ে "
                "পুলিশের টহল দল সতর্ক অবস্থান নেয় [দ্য ডেইলি স্টার]।"
            ),
            "coverage_breakdown": {
                "international_count": 0,
                "national_count": 2,
                "local_count": 0,
                "unique_original_count": 2,
                "syndicated_duplicate_count": 2,
            },
            "articles": [
                {
                    "outlet_id": "prothom-alo",
                    "url": "https://www.prothomalo.com/bangladesh/district/example-005",
                    "title": "রাতের ঘন কুয়াশায় কুমিল্লার পদুয়ার বাজারে বাস চলাচলে ধীরগতি",
                    "body": (
                        "রাত সাড়ে ১১টার দিকে ঢাকা-চট্টগ্রাম মহাসড়কের কুমিল্লার পদুয়ার বাজার "
                        "এলাকায় ঘন কুয়াশার কারণে দূরপাল্লার বাস ধীরগতিতে চলে।"
                    ),
                    "language": "bn",
                    "published_time": "2026-11-25T23:55:00+06:00",
                },
                {
                    "outlet_id": "the-daily-star",
                    "url": "https://www.thedailystar.net/news/bangladesh/example-005",
                    "title": "Dense fog slows night buses at Cumilla Paduar Bazar",
                    "body": (
                        "Highway police stationed patrol teams near Cumilla Paduar Bazar after "
                        "11:30 PM BST as dense fog reduced visibility for night coaches."
                    ),
                    "language": "en",
                    "published_time": "2026-11-26T00:10:00+06:00",
                },
            ],
            "claims": [
                {
                    "claim_en": (
                        "Dense fog slowed long-route buses near Cumilla Paduar Bazar "
                        "around 11:30 PM BST."
                    ),
                    "claim_bn": (
                        "রাত সাড়ে ১১টার দিকে কুমিল্লার পদুয়ার বাজার এলাকায় ঘন কুয়াশায় "
                        "দূরপাল্লার বাসের গতি কমে যায়।"
                    ),
                    "quotes": [
                        (
                            "prothom-alo",
                            "রাত সাড়ে ১১টার দিকে ঢাকা-চট্টগ্রাম মহাসড়কের কুমিল্লার পদুয়ার "
                            "বাজার এলাকায় ঘন কুয়াশার কারণে দূরপাল্লার বাস ধীরগতিতে চলে।",
                        ),
                    ],
                },
                {
                    "claim_en": "Highway police deployed patrol teams at Paduar Bazar junction.",
                    "claim_bn": "পদুয়ার বাজার মোড়ে হাইওয়ে পুলিশের টহল দল সতর্ক অবস্থান নেয়।",
                    "quotes": [
                        (
                            "the-daily-star",
                            "Highway police stationed patrol teams near Cumilla Paduar Bazar "
                            "after 11:30 PM BST as dense fog reduced visibility for night coaches.",
                        ),
                    ],
                },
            ],
            "what_changed_en": (
                "Initial corroborated late-night fog advisory near Cumilla Paduar Bazar."
            ),
            "what_changed_bn": (
                "কুমিল্লার পদুয়ার বাজারে রাতের ঘন কুয়াশা সংক্রান্ত যান চলাচল "
                "সতর্কতা প্রকাশিত হয়েছে।"
            ),
        },
    ]

    for spec in localized_specs:
        feat = day_features[spec["id"]]
        props = feat["properties"]
        art_rows: list[dict[str, Any]] = []
        art_by_outlet: dict[str, dict[str, Any]] = {}
        for idx, art_spec in enumerate(spec["articles"], start=1):
            aid = _article_uuid(spec["suffix"], idx)
            art = {
                "id": aid,
                "outlet_id": art_spec["outlet_id"],
                "url": art_spec["url"],
                "title": art_spec["title"],
                "body": art_spec["body"],
                "language": art_spec["language"],
                "published_time": art_spec["published_time"],
                "primary_district_id": props["district_id"],
                "primary_upazila_id": props["upazila_id"],
                "extracted_event_time": props["event_time"],
                "extracted_time_conf": spec["event_time_confidence"],
                "is_wire_duplicate": False,
                "duplicate_of_article_id": None,
            }
            art_rows.append(art)
            art_by_outlet[art_spec["outlet_id"]] = art

        fact_attrs: list[dict[str, Any]] = []
        for claim in spec["claims"]:
            outlet_ids = [oid for oid, _ in claim["quotes"]]
            evidence = [
                _build_evidence(
                    oid,
                    art_by_outlet[oid]["id"],
                    outlet_map,
                    quote,
                    art_by_outlet[oid]["url"],
                    art_by_outlet[oid]["published_time"],
                )
                for oid, quote in claim["quotes"]
            ]
            fact_attrs.append(
                {
                    "claim_en": claim["claim_en"],
                    "claim_bn": claim["claim_bn"],
                    "outlet_ids": outlet_ids,
                    "evidence": evidence,
                }
            )

        revs = [
            {
                "id": _revision_uuid(spec["suffix"], 1),
                "revision_no": 1,
                "trigger_article_ids": [a["id"] for a in art_rows],
                "what_changed_en": spec["what_changed_en"],
                "what_changed_bn": spec["what_changed_bn"],
                "headline_en": props["headline_en"],
                "headline_bn": props["headline_bn"],
                "summary_en": spec["summary_en"],
                "summary_bn": spec["summary_bn"],
                "corroboration_index": props["corroboration_index"],
                "coverage_breakdown": spec["coverage_breakdown"],
                "fact_attributions": fact_attrs,
                "created_at": spec["published_time"],
            }
        ]

        bundles.append(
            {
                "cluster": {
                    "id": UUID(spec["id"]),
                    "district_id": props["district_id"],
                    "upazila_id": props["upazila_id"],
                    "location_precision": props["location_precision"],
                    "resolved_landmark": spec["resolved_landmark"],
                    "coordinates": feat["geometry"]["coordinates"],
                    "category": props["category"],
                    "is_travel_alert": props["is_travel_alert"],
                    "event_time": props["event_time"],
                    "event_time_confidence": spec["event_time_confidence"],
                    "published_time": spec["published_time"],
                    "headline_en": props["headline_en"],
                    "headline_bn": props["headline_bn"],
                    "summary_en": spec["summary_en"],
                    "summary_bn": spec["summary_bn"],
                    "corroboration_index": props["corroboration_index"],
                    "coverage_breakdown": spec["coverage_breakdown"],
                    "fact_attributions": fact_attrs,
                    "current_revision_no": 1,
                },
                "articles": art_rows,
                "revisions": revs,
            }
        )

    # ------------------------------------------------------------------
    # 6 & 7: National clusters ...0101 and ...0102 from news_national_clusters.json
    # ------------------------------------------------------------------
    nat_bodies = {
        ("c1a7e8f0-4b2d-4c9a-9f1e-000000000101", "prothom-alo"): (
            "মূল্যস্ফীতি নিয়ন্ত্রণ ও বেসরকারি খাতে ঋণ প্রবাহের ভারসাম্য রাখতে আগামী প্রান্তিকে "
            "নীতি সুদহার অপরিবর্তিত রাখার ঘোষণা দিয়েছে বাংলাদেশ ব্যাংক।"
        ),
        ("c1a7e8f0-4b2d-4c9a-9f1e-000000000101", "tbs"): (
            "Bangladesh Bank kept the benchmark policy rate unchanged for the upcoming quarter, "
            "and economists noted commercial lending rates are expected to stay stable "
            "through December."
        ),
        ("c1a7e8f0-4b2d-4c9a-9f1e-000000000102", "the-daily-star"): (
            "The inter-education board coordination committee published the updated nationwide "
            "winter vacation schedule for government and MPO-listed secondary schools."
        ),
    }
    nat_quotes = {
        ("c1a7e8f0-4b2d-4c9a-9f1e-000000000101", 0): [
            (
                "prothom-alo",
                "মূল্যস্ফীতি নিয়ন্ত্রণ ও বেসরকারি খাতে ঋণ প্রবাহের ভারসাম্য রাখতে আগামী প্রান্তিকে "
                "নীতি সুদহার অপরিবর্তিত রাখার ঘোষণা দিয়েছে বাংলাদেশ ব্যাংক।",
            ),
            (
                "tbs",
                "Bangladesh Bank kept the benchmark policy rate unchanged for the "
                "upcoming quarter.",
            ),
        ],
        ("c1a7e8f0-4b2d-4c9a-9f1e-000000000101", 1): [
            (
                "tbs",
                "economists noted commercial lending rates are expected to stay stable "
                "through December.",
            ),
        ],
        ("c1a7e8f0-4b2d-4c9a-9f1e-000000000102", 0): [
            (
                "the-daily-star",
                "The inter-education board coordination committee published the updated "
                "nationwide winter vacation schedule for government and MPO-listed "
                "secondary schools.",
            ),
        ],
    }

    for item in national["items"]:
        cid = item["id"]
        suffix = cid.split("-")[-1][-4:]
        art_rows = []
        art_by_outlet = {}
        for idx, src in enumerate(item["sources"], start=1):
            aid = _article_uuid(suffix, idx)
            art = {
                "id": aid,
                "outlet_id": src["outlet_id"],
                "url": src["url"],
                "title": src["title"],
                "body": nat_bodies[(cid, src["outlet_id"])],
                "language": src["language"],
                "published_time": src["published_time"],
                "primary_district_id": None,
                "primary_upazila_id": None,
                "extracted_event_time": item["event_time"],
                "extracted_time_conf": item["event_time_confidence"],
                "is_wire_duplicate": False,
                "duplicate_of_article_id": None,
            }
            art_rows.append(art)
            art_by_outlet[src["outlet_id"]] = art

        fact_attrs = []
        for c_idx, claim in enumerate(item["fact_attributions"]):
            evidence = [
                _build_evidence(
                    oid,
                    art_by_outlet[oid]["id"],
                    outlet_map,
                    quote,
                    art_by_outlet[oid]["url"],
                    art_by_outlet[oid]["published_time"],
                )
                for oid, quote in nat_quotes[(cid, c_idx)]
            ]
            fact_attrs.append(
                {
                    "claim_en": claim["claim_en"],
                    "claim_bn": claim["claim_bn"],
                    "outlet_ids": claim["outlet_ids"],
                    "evidence": evidence,
                }
            )

        revs = [
            {
                "id": _revision_uuid(suffix, 1),
                "revision_no": 1,
                "trigger_article_ids": [a["id"] for a in art_rows],
                "what_changed_en": (
                    f"Initial national cluster seeded from {len(art_rows)} original source(s)."
                ),
                "what_changed_bn": (
                    f"{len(art_rows)}টি মূল সংবাদমাধ্যমের সূত্রে জাতীয় পর্যায়ের "
                    "প্রাথমিক প্রতিবেদন তৈরি হয়েছে।"
                ),
                "headline_en": item["headline_en"],
                "headline_bn": item["headline_bn"],
                "summary_en": item["summary_en"],
                "summary_bn": item["summary_bn"],
                "corroboration_index": item["corroboration_index"],
                "coverage_breakdown": item["coverage_breakdown"],
                "fact_attributions": fact_attrs,
                "created_at": item["published_time"],
            }
        ]

        bundles.append(
            {
                "cluster": {
                    "id": UUID(cid),
                    "district_id": None,
                    "upazila_id": None,
                    "location_precision": item["location_precision"],
                    "resolved_landmark": None,
                    "coordinates": None,
                    "category": item["category"],
                    "is_travel_alert": item["is_travel_alert"],
                    "event_time": item["event_time"],
                    "event_time_confidence": item["event_time_confidence"],
                    "published_time": item["published_time"],
                    "headline_en": item["headline_en"],
                    "headline_bn": item["headline_bn"],
                    "summary_en": item["summary_en"],
                    "summary_bn": item["summary_bn"],
                    "corroboration_index": item["corroboration_index"],
                    "coverage_breakdown": item["coverage_breakdown"],
                    "fact_attributions": fact_attrs,
                    "current_revision_no": 1,
                },
                "articles": art_rows,
                "revisions": revs,
            }
        )

    return bundles


async def seed_mock_clusters(
    session: AsyncSession, contract_dir: Path, outlet_map: dict[str, dict[str, Any]]
) -> None:
    """Upsert all 7 mock clusters, their articles, and cluster_revisions idempotently."""
    bundles = _build_mock_cluster_bundles(contract_dir, outlet_map)

    for bundle in bundles:
        cl = bundle["cluster"]
        coords = cl["coordinates"]
        geom_expr = _point_expr(coords[0], coords[1]) if coords is not None else None

        cl_stmt = pg_insert(NewsCluster).values(
            id=cl["id"],
            parent_cluster_id=None,
            district_id=cl["district_id"],
            upazila_id=cl["upazila_id"],
            location_precision=cl["location_precision"],
            resolved_landmark=cl["resolved_landmark"],
            geom=geom_expr,
            category=cl["category"],
            is_travel_alert=cl["is_travel_alert"],
            event_time=_parse_iso(cl["event_time"]),
            event_time_confidence=cl["event_time_confidence"],
            published_time=_parse_iso(cl["published_time"]),
            headline_en=cl["headline_en"],
            headline_bn=cl["headline_bn"],
            summary_en=cl["summary_en"],
            summary_bn=cl["summary_bn"],
            corroboration_index=Decimal(str(cl["corroboration_index"])),
            coverage_breakdown=cl["coverage_breakdown"],
            fact_attributions=cl["fact_attributions"],
            is_seeded_mock=True,
            current_revision_no=cl["current_revision_no"],
        )
        cl_stmt = cl_stmt.on_conflict_do_update(
            index_elements=[NewsCluster.id],
            set_={
                "district_id": cl_stmt.excluded.district_id,
                "upazila_id": cl_stmt.excluded.upazila_id,
                "location_precision": cl_stmt.excluded.location_precision,
                "resolved_landmark": cl_stmt.excluded.resolved_landmark,
                "geom": cl_stmt.excluded.geom,
                "category": cl_stmt.excluded.category,
                "is_travel_alert": cl_stmt.excluded.is_travel_alert,
                "event_time": cl_stmt.excluded.event_time,
                "event_time_confidence": cl_stmt.excluded.event_time_confidence,
                "published_time": cl_stmt.excluded.published_time,
                "headline_en": cl_stmt.excluded.headline_en,
                "headline_bn": cl_stmt.excluded.headline_bn,
                "summary_en": cl_stmt.excluded.summary_en,
                "summary_bn": cl_stmt.excluded.summary_bn,
                "corroboration_index": cl_stmt.excluded.corroboration_index,
                "coverage_breakdown": cl_stmt.excluded.coverage_breakdown,
                "fact_attributions": cl_stmt.excluded.fact_attributions,
                "is_seeded_mock": cl_stmt.excluded.is_seeded_mock,
                "current_revision_no": cl_stmt.excluded.current_revision_no,
            },
        )
        await session.execute(cl_stmt)

        # Clear existing mock articles for this cluster so reordering mock sources never
        # collides on news_articles_url_key during idempotent re-seeding.
        await session.execute(
            update(NewsArticle)
            .where(NewsArticle.cluster_id == cl["id"])
            .values(duplicate_of_article_id=None)
        )
        await session.execute(
            delete(NewsArticle).where(NewsArticle.cluster_id == cl["id"])
        )

        # Insert original articles first so FK duplicate_of_article_id resolves cleanly
        ordered_articles = sorted(bundle["articles"], key=lambda a: a["is_wire_duplicate"])
        for art in ordered_articles:
            title_norm = normalize_bangla(art["title"])
            body_norm = normalize_bangla(art["body"])
            minhash_sig = _compute_minhash_bytes(f"{title_norm}\n{body_norm}")
            art_stmt = pg_insert(NewsArticle).values(
                id=art["id"],
                outlet_id=art["outlet_id"],
                url=art["url"],
                title=art["title"],
                title_norm=title_norm,
                body=art["body"],
                body_norm=body_norm,
                raw_html_zstd=None,
                language=art["language"],
                published_time=_parse_iso(art["published_time"]),
                minhash_sig=minhash_sig,
                extracted_district_ids=(
                    [art["primary_district_id"]] if art["primary_district_id"] else []
                ),
                primary_district_id=art["primary_district_id"],
                primary_upazila_id=art["primary_upazila_id"],
                primary_landmark_id=None,
                extracted_event_time=_parse_iso(art["extracted_event_time"]),
                extracted_time_conf=art["extracted_time_conf"],
                cluster_id=cl["id"],
                is_wire_duplicate=art["is_wire_duplicate"],
                duplicate_of_article_id=art["duplicate_of_article_id"],
                pipeline_status="completed",
            )
            art_stmt = art_stmt.on_conflict_do_update(
                index_elements=[NewsArticle.id],
                set_={
                    "outlet_id": art_stmt.excluded.outlet_id,
                    "url": art_stmt.excluded.url,
                    "title": art_stmt.excluded.title,
                    "title_norm": art_stmt.excluded.title_norm,
                    "body": art_stmt.excluded.body,
                    "body_norm": art_stmt.excluded.body_norm,
                    "language": art_stmt.excluded.language,
                    "published_time": art_stmt.excluded.published_time,
                    "minhash_sig": art_stmt.excluded.minhash_sig,
                    "extracted_district_ids": art_stmt.excluded.extracted_district_ids,
                    "primary_district_id": art_stmt.excluded.primary_district_id,
                    "primary_upazila_id": art_stmt.excluded.primary_upazila_id,
                    "extracted_event_time": art_stmt.excluded.extracted_event_time,
                    "extracted_time_conf": art_stmt.excluded.extracted_time_conf,
                    "cluster_id": art_stmt.excluded.cluster_id,
                    "is_wire_duplicate": art_stmt.excluded.is_wire_duplicate,
                    "duplicate_of_article_id": art_stmt.excluded.duplicate_of_article_id,
                    "pipeline_status": art_stmt.excluded.pipeline_status,
                },
            )
            await session.execute(art_stmt)

        for rev in bundle["revisions"]:
            rev_stmt = pg_insert(ClusterRevision).values(
                id=rev["id"],
                cluster_id=cl["id"],
                revision_no=rev["revision_no"],
                trigger_article_ids=rev["trigger_article_ids"],
                what_changed_en=rev["what_changed_en"],
                what_changed_bn=rev["what_changed_bn"],
                headline_en=rev["headline_en"],
                headline_bn=rev["headline_bn"],
                summary_en=rev["summary_en"],
                summary_bn=rev["summary_bn"],
                corroboration_index=Decimal(str(rev["corroboration_index"])),
                coverage_breakdown=rev["coverage_breakdown"],
                fact_attributions=rev["fact_attributions"],
                created_at=_parse_iso(rev["created_at"]),
            )
            rev_stmt = rev_stmt.on_conflict_do_update(
                constraint="uq_cluster_revisions_cluster_rev",
                set_={
                    "trigger_article_ids": rev_stmt.excluded.trigger_article_ids,
                    "what_changed_en": rev_stmt.excluded.what_changed_en,
                    "what_changed_bn": rev_stmt.excluded.what_changed_bn,
                    "headline_en": rev_stmt.excluded.headline_en,
                    "headline_bn": rev_stmt.excluded.headline_bn,
                    "summary_en": rev_stmt.excluded.summary_en,
                    "summary_bn": rev_stmt.excluded.summary_bn,
                    "corroboration_index": rev_stmt.excluded.corroboration_index,
                    "coverage_breakdown": rev_stmt.excluded.coverage_breakdown,
                    "fact_attributions": rev_stmt.excluded.fact_attributions,
                    "created_at": rev_stmt.excluded.created_at,
                },
            )
            await session.execute(rev_stmt)


_CITATION_RE = re.compile(r"\[([^\[\]]+)\]")


def _validate_citations(
    bundles: list[dict[str, Any]], outlet_map: dict[str, dict[str, Any]]
) -> None:
    """Assert every [Outlet] citation in mock summaries matches seeded outlet names."""
    valid_en = {o["name_en"] for o in outlet_map.values()}
    valid_bn = {o["name_bn"] for o in outlet_map.values()}
    for b in bundles:
        cl = b["cluster"]
        for tag in _CITATION_RE.findall(cl["summary_en"]):
            if tag not in valid_en:
                raise ValueError(f"Invalid EN citation [{tag}] in cluster {cl['id']}")
        for tag in _CITATION_RE.findall(cl["summary_bn"]):
            if tag not in valid_bn:
                raise ValueError(f"Invalid BN citation [{tag}] in cluster {cl['id']}")


async def seed_all() -> dict[str, int]:
    """Run all idempotent seeders inside a single transaction and return table counts."""
    contract_dir = settings.CONTRACT_DIR
    async with AsyncSessionLocal() as session:
        async with session.begin():
            await seed_geo_codes(session, contract_dir)
            await seed_unions(session)
            outlet_map = await seed_outlets(session)
            await seed_alert_sources(session)
            _validate_citations(_build_mock_cluster_bundles(contract_dir, outlet_map), outlet_map)
            await seed_landmarks(session)
            await seed_mock_clusters(session, contract_dir, outlet_map)
        counts = await get_table_counts(session)
    return counts


async def main() -> None:
    """CLI entrypoint for seeding the database."""
    try:
        counts = await seed_all()
        print("Seed completed successfully:", json.dumps(counts, indent=2))
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
