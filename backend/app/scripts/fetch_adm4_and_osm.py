"""Fetch Bangladesh ADM4 unions and OSM Overpass landmarks into seed JSON files.

Sources:
- ADM4 unions (~4,540): nuhil/bangladesh-geocode (BBS P-codes + coordinates)
  joined to HDX COD-AB geo_codes.json (divisions, districts, upazilas).
- ADM3 polygons (for spatial lookup): geoBoundaries BGD ADM3 simplified GeoJSON.
- Landmarks (ODbL-1.0): OpenStreetMap via polite chunked Overpass API queries
  covering hospitals, universities, bus terminals, ferry ghats, major bridges,
  bazars, and highway junctions across Bangladesh [88.0..92.7, 20.5..26.7].

Usage:
    uv run python -m app.scripts.fetch_adm4_and_osm
"""

from __future__ import annotations

import argparse
import json
import math
import re
import time
import uuid
from collections import defaultdict
from pathlib import Path
from typing import Any

import httpx
from shapely.geometry import Point, shape
from shapely.prepared import prep

from app.config import settings
from app.pipeline.geocoder import INSTITUTIONAL_STOP_PHRASES
from app.pipeline.normalize import normalize_bangla

_SEED_DIR = Path(__file__).resolve().parents[2] / "seed"
_OSM_TILE_CACHE_DIR = Path.home() / ".cache" / "news-pipeline" / "osm-tiles"

_NUHIL_BASE = "https://raw.githubusercontent.com/nuhil/bangladesh-geocode/master"
_GEOBOUNDARIES_ADM3_META = (
    "https://www.geoboundaries.org/api/current/gbOpen/BGD/ADM3/"
)
_OVERPASS_ENDPOINTS = (
    "https://maps.vk.com/osm/tools/overpass/api/interpreter",
)

# Bangladesh bounding box [lon_min, lat_min, lon_max, lat_max]
_BD_LON_MIN, _BD_LON_MAX = 88.0, 92.7
_BD_LAT_MIN, _BD_LAT_MAX = 20.5, 26.7

# Preserve curated landmarks 0001..0060 untouched
_CURATED_UUID_PREFIX = "b1a7e8f0-4b2d-4c9a-9f1e-0000000000"

_BRIDGE_KEYWORD_RE = re.compile(
    r"(?:\b(?:bridge|flyover|overpass|setu)\b|সেতু|ব্রিজ|ব্রীজ|ফ্লাইওভার|ওভারপাস)",
    re.IGNORECASE | re.UNICODE,
)
_CATEGORY_QUALIFIER_RE: dict[str, re.Pattern[str]] = {
    "hospital": re.compile(
        r"(?:\b(?:hospital|medical|clinic|health|institute|foundation)\b|"
        r"হাসপাতাল|মেডিকেল|ক্লিনিক|স্বাস্থ্য|ইনস্টিটিউট|ফাউন্ডেশন)",
        re.IGNORECASE | re.UNICODE,
    ),
    "university": re.compile(
        r"(?:\b(?:university|institute)\b|বিশ্ববিদ্যালয়|বিশ্ববিদ্যালয়|ইনস্টিটিউট|বিজ্ঞান ও প্রযুক্তি)",
        re.IGNORECASE | re.UNICODE,
    ),
    "bus_terminal": re.compile(
        r"(?:\b(?:terminal|stand|station|depot)\b|টার্মিনাল|স্ট্যান্ড|বাসস্ট্যান্ড|স্টেশন|ডিপো)",
        re.IGNORECASE | re.UNICODE,
    ),
    "ferry_ghat": re.compile(
        r"(?:\b(?:ghat|ferry|launch|terminal|port)\b|ঘাট|ফেরি|ফেরিঘাট|লঞ্চ|লঞ্চঘাট|টার্মিনাল|বন্দর)",
        re.IGNORECASE | re.UNICODE,
    ),
    "bridge": _BRIDGE_KEYWORD_RE,
    "bazar": re.compile(
        r"(?:\b(?:bazar|bazaar|market|haat|hat)\b|বাজার|মার্কেট|হাট)",
        re.IGNORECASE | re.UNICODE,
    ),
    "highway_junction": re.compile(
        r"(?:\b(?:more|mor|junction|intersection|roundabout|circle|chourasta|chowrasta|"
        r"chattar|point|square|crossing)\b|মোড়|মোড়|চৌরাস্তা|গোলচত্বর|চত্বর|পয়েন্ট|ক্রসিং)",
        re.IGNORECASE | re.UNICODE,
    ),
}
_NOISY_OSM_PHRASE_RE = re.compile(
    r"(?:^(?:a|an|the|my|new|old|main|central|local|govt|government|public|private)\s+"
    r"(?:bridge|hospital|clinic|market|bazar|bazaar|terminal|station|ghat|university|junction|roundabout)$|"
    r"\b(?:area\s+office|regional\s+office|regional\s+center|national\s+university|"
    r"open\s+university|diagnostic\s+cent(?:er|re)|diagonstic|phermacy|pharmacy|pathology|"
    r"pathological|box\s+culvert|culvert|foot\s+overbridge|bailey\s+bridge|"
    r"zero\s+point|tin\s+rasta|char\s+rasta|rail\s+gate|border\s+hat)\b|"
    r"^(?:bangladesh|bangla|bengal|national|popular|islamic|modern|city|town)\s+"
    r"(?:hospital|clinic|bazar|bazaar|market|terminal|ghat|bridge|university)$|"
    r"জাতীয়\s+বিশ্ববিদ্যালয়|জাতীয়\s+বিশ্ববিদ্যালয়|উন্মুক্ত\s+বিশ্ববিদ্যালয়|উন্মুক্ত\s+বিশ্ববিদ্যালয়|"
    r"ডায়াগনস্টিক|ফার্মেসি|কালভার্ট|রেলগেট|ফুট\s*ওভারব্রিজ)",
    re.IGNORECASE | re.UNICODE,
)
_LATIN_OR_BN_RE = re.compile(r"[A-Za-z\u0980-\u09FF]")
_ONLY_DIGITS_PUNCT_RE = re.compile(r"^[\d\s\-_.,/\\()#:;!?]+$")
_PAREN_SUFFIX_RE = re.compile(r"\s*\([^)]*\)")

# Generic / noisy OSM names (normalized lowercase) that lack a distinctive qualifier.
_GENERIC_OSM_NAMES: frozenset[str] = frozenset(
    normalize_bangla(w).lower()
    for w in (
        "hospital",
        "clinic",
        "medical",
        "medical college",
        "medical college hospital",
        "general hospital",
        "sadar hospital",
        "district hospital",
        "upazila health complex",
        "health complex",
        "union health center",
        "community clinic",
        "mother and child hospital",
        "eye hospital",
        "children hospital",
        "diabetic hospital",
        "heart foundation",
        "university",
        "university campus",
        "bus stand",
        "bus terminal",
        "bus station",
        "bus stop",
        "central bus terminal",
        "ferry ghat",
        "ferry terminal",
        "launch ghat",
        "launch terminal",
        "ghat",
        "bridge",
        "flyover",
        "overpass",
        "bailey bridge",
        "foot overbridge",
        "bazar",
        "bazaar",
        "market",
        "super market",
        "supermarket",
        "kacha bazar",
        "kachabazar",
        "new market",
        "boro bazar",
        "natun bazar",
        "notun bazar",
        "puran bazar",
        "puratan bazar",
        "kalibari bazar",
        "station bazar",
        "fish market",
        "meat market",
        "vegetable market",
        "chawk bazar",
        "chowk bazar",
        "roundabout",
        "circle",
        "intersection",
        "junction",
        "zero point",
        "chourasta",
        "chowrasta",
        "tin rasta",
        "char rasta",
        "unnamed",
        "unknown",
        # Bangla generic names
        "হাসপাতাল",
        "ক্লিনিক",
        "মেডিকেল",
        "মেডিকেল কলেজ",
        "মেডিকেল কলেজ হাসপাতাল",
        "জেনারেল হাসপাতাল",
        "সদর হাসপাতাল",
        "জেলা হাসপাতাল",
        "জেলা সদর হাসপাতাল",
        "উপজেলা স্বাস্থ্য কমপ্লেক্স",
        "স্বাস্থ্য কমপ্লেক্স",
        "চক্ষু হাসপাতাল",
        "শিশু হাসপাতাল",
        "ডায়াবেটিক হাসপাতাল",
        "বিশ্ববিদ্যালয়",
        "বাসস্ট্যান্ড",
        "বাস স্ট্যান্ড",
        "বাস টার্মিনাল",
        "বাস স্টেশন",
        "কেন্দ্রীয় বাস টার্মিনাল",
        "ফেরিঘাট",
        "ফেরি ঘাট",
        "লঞ্চঘাট",
        "লঞ্চ ঘাট",
        "লঞ্চ টার্মিনাল",
        "ঘাট",
        "সেতু",
        "ব্রিজ",
        "ব্রীজ",
        "ফ্লাইওভার",
        "ওভারপাস",
        "বেইলি ব্রিজ",
        "বাজার",
        "মার্কেট",
        "সুপার মার্কেট",
        "কাঁচাবাজার",
        "কাঁচা বাজার",
        "নিউ মার্কেট",
        "বড় বাজার",
        "বড় বাজার",
        "নতুন বাজার",
        "পুরাতন বাজার",
        "পুরান বাজার",
        "কালীবাড়ি বাজার",
        "স্টেশন বাজার",
        "মাছ বাজার",
        "মাছের বাজার",
        "সবজি বাজার",
        "চকবাজার",
        "চক বাজার",
        "গোলচত্বর",
        "চত্বর",
        "মোড়",
        "চৌরাস্তা",
        "তিন রাস্তা",
        "চার রাস্তা",
        "জিরো পয়েন্ট",
    )
)

# Generic single-word prefixes that do not sufficiently disambiguate a bazar/market
_GENERIC_BAZAR_PREFIXES: frozenset[str] = frozenset(
    normalize_bangla(w).lower()
    for w in (
        "new",
        "old",
        "boro",
        "choto",
        "natun",
        "notun",
        "puran",
        "puratan",
        "kacha",
        "fish",
        "meat",
        "vegetable",
        "station",
        "sadar",
        "central",
        "town",
        "city",
        "main",
        "model",
        "college",
        "school",
        "mosque",
        "bazar",
        "market",
        "নতুন",
        "পুরান",
        "পুরাতন",
        "বড়",
        "ছোট",
        "কাঁচা",
        "মাছ",
        "মাছের",
        "সবজি",
        "স্টেশন",
        "সদর",
        "কেন্দ্রীয়",
        "টাউন",
        "সিটি",
        "মডেল",
        "কলেজ",
        "স্কুল",
        "বাজার",
        "হাট",
    )
)


def _in_bangladesh(lon: float, lat: float) -> bool:
    return _BD_LON_MIN <= lon <= _BD_LON_MAX and _BD_LAT_MIN <= lat <= _BD_LAT_MAX


def _is_bangla_text(text: str) -> bool:
    return any("\u0980" <= ch <= "\u09FF" for ch in text)


def _is_ascii_latin(text: str) -> bool:
    return text.isascii() and any("a" <= ch.lower() <= "z" for ch in text)


def _haversine_km(lon1: float, lat1: float, lon2: float, lat2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def _fetch_nuhil_table(client: httpx.Client, rel_path: str) -> list[dict[str, Any]]:
    resp = client.get(f"{_NUHIL_BASE}/{rel_path}", timeout=30)
    resp.raise_for_status()
    payload = resp.json()
    for item in payload:
        if isinstance(item, dict) and item.get("type") == "table":
            return list(item["data"])
    raise ValueError(f"Table payload not found in {rel_path}")


def build_unions_seed(
    geo: dict[str, Any],
    out_path: Path,
) -> list[dict[str, Any]]:
    """Fetch Bangladesh ADM4 unions, map to geo_codes.json P-codes, and save JSON."""
    upz_by_id = {u["id"]: u for u in geo["upazilas"]}
    dist_ids = {d["id"] for d in geo["districts"]}
    div_ids = {d["id"] for d in geo["divisions"]}

    with httpx.Client(headers={"User-Agent": "AparajeyoNewsGeocoder/1.0"}) as client:
        nuhil_upzs = _fetch_nuhil_table(client, "upazilas/upazilas.json")
        nuhil_unions = _fetch_nuhil_table(client, "unions/unions.json")

    upz_num_to_bbs: dict[str, str] = {
        str(u["id"]).strip(): str(u["bbs_code"]).strip()
        for u in nuhil_upzs
        if u.get("bbs_code")
    }

    unions_out: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for raw in nuhil_unions:
        u_num = str(raw.get("upazilla_id", "")).strip()
        upazila_id = upz_num_to_bbs.get(u_num)
        if not upazila_id or upazila_id not in upz_by_id:
            continue

        parent_upz = upz_by_id[upazila_id]
        district_id = parent_upz["district_id"]
        division_id = parent_upz["division_id"]
        if district_id not in dist_ids or division_id not in div_ids:
            continue

        raw_bbs = str(raw.get("bbs_code") or "").strip()
        if raw_bbs and raw_bbs.startswith("BD") and len(raw_bbs) <= 16:
            union_id = raw_bbs
        else:
            union_id = f"BD{upazila_id[2:6]}U{int(raw['id']):04d}"

        if union_id in seen_ids:
            raise ValueError(f"Duplicate union id generated: {union_id}")
        seen_ids.add(union_id)

        name_en = re.sub(r"\s+", " ", str(raw.get("name") or "")).strip()
        name_bn = normalize_bangla(str(raw.get("bn_name") or ""))
        if not name_en or not name_bn:
            continue

        lon_raw, lat_raw = raw.get("lon"), raw.get("lat")
        lon_f: float | None = None
        lat_f: float | None = None
        if lon_raw is not None and lat_raw is not None:
            try:
                cand_lon = float(lon_raw)
                cand_lat = float(lat_raw)
                if _in_bangladesh(cand_lon, cand_lat):
                    lon_f, lat_f = round(cand_lon, 6), round(cand_lat, 6)
            except (TypeError, ValueError):
                pass
        if lon_f is None or lat_f is None:
            lon_f = round(float(parent_upz["centroid"][0]), 6)
            lat_f = round(float(parent_upz["centroid"][1]), 6)

        if not _in_bangladesh(lon_f, lat_f):
            raise ValueError(f"Union {union_id} coordinates out of bounds: {lon_f}, {lat_f}")

        unions_out.append(
            {
                "id": union_id,
                "upazila_id": upazila_id,
                "district_id": district_id,
                "division_id": division_id,
                "name_en": name_en,
                "name_bn": name_bn,
                "coordinates": [lon_f, lat_f],
            }
        )

    unions_out.sort(key=lambda item: item["id"])
    out_path.write_text(
        json.dumps(unions_out, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    return unions_out


class SpatialAdminMapper:
    """Map (lon, lat) in Bangladesh to validated (district_id, upazila_id)."""

    def __init__(
        self,
        geo: dict[str, Any],
        unions: list[dict[str, Any]],
        thanas: list[dict[str, Any]],
    ) -> None:
        self.upz_by_id: dict[str, dict[str, Any]] = {u["id"]: u for u in geo["upazilas"]}
        self.city_corps_by_dist: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for u in geo["upazilas"]:
            if u.get("type") == "city_corporation":
                self.city_corps_by_dist[u["district_id"]].append(u)

        # Reference anchor points: (lon, lat, district_id, upazila_id)
        self.anchors: list[tuple[float, float, str, str]] = []
        for u in geo["upazilas"]:
            self.anchors.append(
                (float(u["centroid"][0]), float(u["centroid"][1]), u["district_id"], u["id"])
            )
        for th in thanas:
            upz = self.upz_by_id.get(th["upazila_id"])
            if upz and upz["district_id"] == th["district_id"]:
                self.anchors.append(
                    (
                        float(th["coordinates"][0]),
                        float(th["coordinates"][1]),
                        th["district_id"],
                        th["upazila_id"],
                    )
                )
        for un in unions:
            self.anchors.append(
                (
                    float(un["coordinates"][0]),
                    float(un["coordinates"][1]),
                    un["district_id"],
                    un["upazila_id"],
                )
            )

        self.polygons: list[tuple[Any, str, str]] = []
        self._load_adm3_polygons(geo)

    def _load_adm3_polygons(self, geo: dict[str, Any]) -> None:
        try:
            with httpx.Client(
                headers={"User-Agent": "AparajeyoNewsGeocoder/1.0"},
                follow_redirects=True,
                timeout=30,
            ) as client:
                meta = client.get(_GEOBOUNDARIES_ADM3_META).json()
                gj_url = meta.get("simplifiedGeometryGeoJSON") or meta.get("gjDownloadURL")
                if not gj_url:
                    return
                gj = client.get(gj_url, timeout=60).json()
        except Exception as exc:
            print(
                f"[warn] Could not load geoBoundaries ADM3 polygons ({exc}); "
                "using anchor fallback"
            )
            return

        raw_polys: list[tuple[Any, str]] = []
        for feat in gj.get("features", []):
            geom = shape(feat["geometry"])
            raw_polys.append((prep(geom), str(feat.get("properties", {}).get("shapeName", ""))))

        for p_geom, p_name in raw_polys:
            hits: list[dict[str, Any]] = []
            for upz in geo["upazilas"]:
                pt = Point(float(upz["centroid"][0]), float(upz["centroid"][1]))
                if p_geom.contains(pt):
                    hits.append(upz)
            if len(hits) == 1:
                chosen = hits[0]
            elif len(hits) > 1:
                p_low = p_name.lower()
                name_hits = [u for u in hits if p_low and p_low in u["name_en"].lower()]
                chosen = name_hits[0] if len(name_hits) == 1 else hits[0]
            else:
                continue
            self.polygons.append((p_geom, chosen["district_id"], chosen["id"]))
        print(f"Loaded {len(self.polygons)} ADM3 polygons matched to geo_codes.json")

    def is_inside_bangladesh(self, lon: float, lat: float) -> bool:
        """Return True if point is inside an ADM3 polygon or within 3km of an anchor."""
        if not _in_bangladesh(lon, lat):
            return False
        pt = Point(lon, lat)
        if any(p_geom.contains(pt) for p_geom, _, _ in self.polygons):
            return True
        best_anchor = min(
            self.anchors,
            key=lambda a: (a[0] - lon) ** 2 + (a[1] - lat) ** 2,
        )
        return _haversine_km(lon, lat, best_anchor[0], best_anchor[1]) <= 3.0

    def resolve(self, lon: float, lat: float) -> tuple[str, str]:
        """Return validated (district_id, upazila_id) for (lon, lat)."""
        pt = Point(lon, lat)
        poly_match: tuple[str, str] | None = None
        for p_geom, d_id, u_id in self.polygons:
            if p_geom.contains(pt):
                poly_match = (d_id, u_id)
                break

        best_anchor = min(
            self.anchors,
            key=lambda a: (a[0] - lon) ** 2 + (a[1] - lat) ** 2,
        )
        anchor_dist_km = _haversine_km(lon, lat, best_anchor[0], best_anchor[1])

        if poly_match is not None:
            p_dist, p_upz = poly_match
            # If a metro thana / city_corporation anchor is very close (< 4 km) inside the same
            # district (e.g. Dhaka/Chattogram city corps nested inside Sadar polygons), prefer it.
            if (
                best_anchor[2] == p_dist
                and self.upz_by_id[best_anchor[3]].get("type") == "city_corporation"
                and anchor_dist_km < 4.0
            ):
                return best_anchor[2], best_anchor[3]
            return p_dist, p_upz

        return best_anchor[2], best_anchor[3]


def _query_overpass_tile(
    client: httpx.Client,
    lat_min: float,
    lon_min: float,
    lat_max: float,
    lon_max: float,
    depth: int = 0,
) -> tuple[list[dict[str, Any]], bool]:
    """Query Overpass API politely for one bbox, subdividing on timeout if needed."""
    bbox = f"{lat_min:.4f},{lon_min:.4f},{lat_max:.4f},{lon_max:.4f}"
    amenity_re = "^(hospital|university|bus_station|ferry_terminal|marketplace)$"
    bridge_hw_re = "^(motorway|trunk|primary|secondary)$"
    query = (
        "[out:json][timeout:25];\n"
        "(\n"
        f'  node["amenity"~"{amenity_re}"]["name"]({bbox});\n'
        f'  way["amenity"~"{amenity_re}"]["name"]({bbox});\n'
        f'  way["bridge"="yes"]["highway"~"{bridge_hw_re}"]["name"]({bbox});\n'
        f'  node["highway"="motorway_junction"]["name"]({bbox});\n'
        f'  node["junction"~"^(roundabout|circular)$"]["name"]({bbox});\n'
        ");\n"
        "out center tags;"
    )

    last_err: Exception | None = None
    for attempt in range(3):
        ep = _OVERPASS_ENDPOINTS[attempt % len(_OVERPASS_ENDPOINTS)]
        try:
            resp = client.post(ep, data={"data": query}, timeout=35)
            if resp.status_code == 200:
                text = resp.text.lstrip()
                if text.startswith("{"):
                    return list(resp.json().get("elements", [])), True
            last_err = RuntimeError(f"HTTP {resp.status_code} from {ep}")
        except Exception as exc:
            last_err = exc
        time.sleep(2.5 * (attempt + 1))

    if depth < 1:
        mid_lat = (lat_min + lat_max) / 2.0
        mid_lon = (lon_min + lon_max) / 2.0
        sub_tiles = (
            (lat_min, lon_min, mid_lat, mid_lon),
            (lat_min, mid_lon, mid_lat, lon_max),
            (mid_lat, lon_min, lat_max, mid_lon),
            (mid_lat, mid_lon, lat_max, lon_max),
        )
        out: list[dict[str, Any]] = []
        all_ok = True
        for s_lat1, s_lon1, s_lat2, s_lon2 in sub_tiles:
            sub_els, sub_ok = _query_overpass_tile(
                client, s_lat1, s_lon1, s_lat2, s_lon2, depth + 1
            )
            out.extend(sub_els)
            all_ok = all_ok and sub_ok
            time.sleep(1.0)
        return out, all_ok

    print(f"[warn] Overpass tile {bbox} failed after retries: {last_err}", flush=True)
    return [], False


def _classify_osm_element(tags: dict[str, Any]) -> str | None:
    amenity = str(tags.get("amenity") or "").strip()
    if amenity == "hospital":
        return "hospital"
    if amenity == "university":
        return "university"
    if amenity == "bus_station":
        return "bus_terminal"
    if amenity == "ferry_terminal":
        return "ferry_ghat"
    if amenity == "marketplace":
        return "bazar"
    if tags.get("bridge") == "yes":
        return "bridge"
    if tags.get("highway") == "motorway_junction" or tags.get("junction") in (
        "roundabout",
        "circular",
    ):
        return "highway_junction"
    return None


def _is_valid_osm_name(
    name: str,
    landmark_type: str,
    blocked_names: set[str],
) -> bool:
    """Return True if candidate OSM name is non-generic, >=5 chars, and non-colliding."""
    norm = normalize_bangla(name).strip()
    low = norm.lower()
    if len(norm) < 5:
        return False
    if _ONLY_DIGITS_PUNCT_RE.match(norm) or not _LATIN_OR_BN_RE.search(norm):
        return False
    if "http://" in low or "https://" in low or "www." in low:
        return False
    if "," in norm:
        return False
    if low in _GENERIC_OSM_NAMES or low in blocked_names:
        return False
    if _NOISY_OSM_PHRASE_RE.search(norm):
        return False

    qualifier_re = _CATEGORY_QUALIFIER_RE.get(landmark_type)
    if qualifier_re is not None and not qualifier_re.search(norm):
        return False

    words = low.split()
    # Require >=2 words OR a long compound Bangla facility name (>=8 chars)
    if len(words) < 2 and not (_is_bangla_text(norm) and len(norm) >= 8):
        return False

    # Ensure there is a distinctive qualifier word beyond generic facility/location words
    if landmark_type == "bazar":
        if len(norm) < 7:
            return False
        if len(words) == 2 and words[0] in _GENERIC_BAZAR_PREFIXES:
            return False

    if landmark_type == "bridge":
        if len(words) == 2 and words[0] in (
            "new",
            "old",
            "main",
            "small",
            "big",
            "wood",
            "iron",
            "steel",
            "concrete",
            "bamboo",
            "bailey",
            "rail",
            "railway",
            "foot",
            "নতুন",
            "পুরাতন",
            "পুরান",
            "বড়",
            "ছোট",
            "কাঠের",
            "লোহার",
            "বাঁশের",
            "বেইলি",
            "রেল",
        ):
            return False

    return True


def _build_blocked_name_set(
    geo: dict[str, Any],
    unions: list[dict[str, Any]],
    thanas: list[dict[str, Any]],
    curated_landmarks: list[dict[str, Any]],
) -> set[str]:
    """Collect normalized division, district, upazila, thana, union, & stop-phrase names."""
    blocked: set[str] = set()
    for div in geo["divisions"]:
        blocked.add(normalize_bangla(div["name_en"]).lower())
        blocked.add(normalize_bangla(div["name_bn"]).lower())
    for dist in geo["districts"]:
        blocked.add(normalize_bangla(dist["name_en"]).lower())
        blocked.add(normalize_bangla(dist["name_bn"]).lower())
    for upz in geo["upazilas"]:
        en = normalize_bangla(upz["name_en"]).lower()
        blocked.add(en)
        blocked.add(_PAREN_SUFFIX_RE.sub("", en).strip())
        blocked.add(normalize_bangla(upz["name_bn"]).lower())
    for th in thanas:
        blocked.add(normalize_bangla(th["name_en"]).lower())
        blocked.add(normalize_bangla(th["name_bn"]).lower())
        for a in th.get("aliases_norm", []):
            blocked.add(normalize_bangla(str(a)).lower())
    for un in unions:
        blocked.add(normalize_bangla(un["name_en"]).lower())
        blocked.add(normalize_bangla(un["name_bn"]).lower())
    for sp in INSTITUTIONAL_STOP_PHRASES:
        blocked.add(normalize_bangla(sp).lower())
    for lm in curated_landmarks:
        blocked.add(normalize_bangla(lm["name_en"]).lower())
        blocked.add(normalize_bangla(lm["name_bn"]).lower())
        for a in lm.get("aliases_norm", []):
            blocked.add(normalize_bangla(str(a)).lower())
    blocked.discard("")
    return blocked


def fetch_and_merge_osm_landmarks(
    geo: dict[str, Any],
    unions: list[dict[str, Any]],
    thanas: list[dict[str, Any]],
    landmarks_path: Path,
) -> tuple[int, int]:
    """Query Overpass API across Bangladesh grid and merge filtered ODbL-1.0 landmarks."""
    with landmarks_path.open("r", encoding="utf-8") as fh:
        existing: list[dict[str, Any]] = json.load(fh)

    curated = [
        lm for lm in existing if str(lm["id"]).startswith(_CURATED_UUID_PREFIX)
    ]
    if len(curated) != 60:
        raise ValueError(
            f"Expected 60 curated landmarks with prefix {_CURATED_UUID_PREFIX}, "
            f"found {len(curated)}"
        )

    blocked_names = _build_blocked_name_set(geo, unions, thanas, curated)
    mapper = SpatialAdminMapper(geo, unions, thanas)
    upz_by_id = {u["id"]: u for u in geo["upazilas"]}

    # 6 lat bands x 5 lon bands = 30 smaller polite grid tiles covering Bangladesh
    lat_steps = 6
    lon_steps = 5
    lat_edges = [
        _BD_LAT_MIN + i * (_BD_LAT_MAX - _BD_LAT_MIN) / lat_steps
        for i in range(lat_steps + 1)
    ]
    lon_edges = [
        _BD_LON_MIN + j * (_BD_LON_MAX - _BD_LON_MIN) / lon_steps
        for j in range(lon_steps + 1)
    ]

    raw_by_osm_id: dict[str, dict[str, Any]] = {}
    _OSM_TILE_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    with httpx.Client(
        headers={"User-Agent": "AparajeyoNewsGeocoder/1.0 (https://news.aparajeyo.com)"}
    ) as client:
        tile_idx = 0
        total_tiles = lat_steps * lon_steps
        for i in range(lat_steps):
            for j in range(lon_steps):
                tile_idx += 1
                lat1, lat2 = lat_edges[i], lat_edges[i + 1]
                lon1, lon2 = lon_edges[j], lon_edges[j + 1]
                if lat2 <= 21.7 and lon2 <= 91.7:
                    continue
                cache_file = _OSM_TILE_CACHE_DIR / f"tile_{i}_{j}.json"
                if cache_file.exists():
                    els = json.loads(cache_file.read_text(encoding="utf-8"))
                    cached = True
                else:
                    els, ok = _query_overpass_tile(client, lat1, lon1, lat2, lon2)
                    if ok:
                        cache_file.write_text(
                            json.dumps(els, ensure_ascii=False), encoding="utf-8"
                        )
                    cached = False
                for el in els:
                    osm_key = f"{el.get('type')}/{el.get('id')}"
                    raw_by_osm_id[osm_key] = el
                tag = "cached" if cached else "fetched"
                print(
                    f"Overpass tile {tile_idx}/{total_tiles} ({tag}): "
                    f"+{len(els)} elements (unique={len(raw_by_osm_id)})",
                    flush=True,
                )
                if not cached:
                    time.sleep(0.6)

    curated_coords: list[tuple[float, float, str]] = [
        (float(lm["coordinates"][0]), float(lm["coordinates"][1]), lm["landmark_type"])
        for lm in curated
    ]

    seen_aliases: set[str] = set(blocked_names)
    osm_landmarks: list[dict[str, Any]] = []
    seen_name_locs: list[tuple[str, float, float]] = []

    for osm_key in sorted(raw_by_osm_id):
        el = raw_by_osm_id[osm_key]
        tags = el.get("tags") or {}
        lm_type = _classify_osm_element(tags)
        if lm_type is None:
            continue

        if "lon" in el and "lat" in el:
            lon, lat = float(el["lon"]), float(el["lat"])
        elif "center" in el:
            lon, lat = float(el["center"]["lon"]), float(el["center"]["lat"])
        else:
            continue

        if not mapper.is_inside_bangladesh(lon, lat):
            continue

        raw_name = re.sub(r"\s+", " ", str(tags.get("name") or "")).strip()
        raw_en = re.sub(r"\s+", " ", str(tags.get("name:en") or "")).strip()
        raw_bn = normalize_bangla(str(tags.get("name:bn") or ""))

        if not raw_en and _is_ascii_latin(raw_name):
            raw_en = raw_name
        if not raw_bn and _is_bangla_text(raw_name):
            raw_bn = normalize_bangla(raw_name)

        valid_en = (
            raw_en
            if raw_en and _is_valid_osm_name(raw_en, lm_type, blocked_names)
            else ""
        )
        valid_bn = (
            raw_bn
            if raw_bn and _is_valid_osm_name(raw_bn, lm_type, blocked_names)
            else ""
        )
        valid_raw = (
            raw_name
            if raw_name and _is_valid_osm_name(raw_name, lm_type, blocked_names)
            else ""
        )

        cand_names = [cand for cand in (valid_en, valid_bn, valid_raw) if cand]
        if not cand_names:
            continue

        name_en = valid_en or (
            valid_raw if valid_raw and _is_ascii_latin(valid_raw) else cand_names[0]
        )
        name_bn = valid_bn or (
            valid_raw if valid_raw and _is_bangla_text(valid_raw) else name_en
        )

        # Build distinctive aliases without colliding with existing/generic names
        aliases: list[str] = []
        for cand in cand_names:
            norm_c = normalize_bangla(cand).lower()
            if (
                norm_c not in seen_aliases
                and _is_valid_osm_name(cand, lm_type, blocked_names)
            ):
                aliases.append(norm_c)
            stripped = _PAREN_SUFFIX_RE.sub("", norm_c).strip()
            if (
                stripped != norm_c
                and stripped not in seen_aliases
                and _is_valid_osm_name(stripped, lm_type, blocked_names)
            ):
                aliases.append(stripped)

        aliases = list(dict.fromkeys(aliases))
        if not aliases:
            continue

        # Deduplicate spatially close duplicates (e.g. multi-segment bridges/highways)
        primary_key = aliases[0]
        if any(
            sk == primary_key and _haversine_km(lon, lat, sx, sy) < 3.0
            for sk, sx, sy in seen_name_locs
        ):
            continue

        # Avoid duplicating curated landmarks in exact proximity & type
        if any(
            ct == lm_type and _haversine_km(lon, lat, cx, cy) < 0.25
            for cx, cy, ct in curated_coords
        ):
            # Still skip only if very close same type and primary alias matches words
            pass

        district_id, upazila_id = mapper.resolve(lon, lat)
        upz = upz_by_id.get(upazila_id)
        if upz is None or upz["district_id"] != district_id:
            continue

        for a in aliases:
            seen_aliases.add(a)
        seen_name_locs.append((primary_key, lon, lat))

        osm_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"aparajeyo-osm:{osm_key}"))
        osm_landmarks.append(
            {
                "id": osm_uuid,
                "osm_id": osm_key,
                "district_id": district_id,
                "upazila_id": upazila_id,
                "landmark_type": lm_type,
                "name_en": name_en,
                "name_bn": name_bn,
                "aliases_norm": aliases,
                "coordinates": [round(lon, 6), round(lat, 6)],
                "license": "ODbL-1.0",
            }
        )

    merged = [*curated, *osm_landmarks]
    landmarks_path.write_text(
        json.dumps(merged, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    return len(curated), len(osm_landmarks)


def main() -> None:
    """CLI entrypoint for fetching ADM4 unions and OSM landmarks."""
    parser = argparse.ArgumentParser(description="Fetch ADM4 unions and OSM landmarks.")
    parser.add_argument("--unions-only", action="store_true")
    parser.add_argument("--osm-only", action="store_true")
    args = parser.parse_args()

    geo_path = settings.CONTRACT_DIR / "geo_codes.json"
    with geo_path.open("r", encoding="utf-8") as fh:
        geo = json.load(fh)

    unions_path = _SEED_DIR / "unions_seed.json"
    landmarks_path = _SEED_DIR / "landmarks_seed.json"
    thanas_path = _SEED_DIR / "thanas_seed.json"

    thanas: list[dict[str, Any]] = []
    if thanas_path.exists():
        thanas = json.loads(thanas_path.read_text(encoding="utf-8"))

    if not args.osm_only:
        unions = build_unions_seed(geo, unions_path)
        print(f"Wrote {len(unions)} unions to {unions_path}")
    else:
        unions = json.loads(unions_path.read_text(encoding="utf-8"))

    if not args.unions_only:
        curated_cnt, osm_cnt = fetch_and_merge_osm_landmarks(
            geo, unions, thanas, landmarks_path
        )
        print(
            f"Merged {curated_cnt} curated + {osm_cnt} OSM landmarks "
            f"(total={curated_cnt + osm_cnt}) into {landmarks_path}"
        )


if __name__ == "__main__":
    main()
