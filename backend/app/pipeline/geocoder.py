"""Hierarchical Bangla/English geocoder against HDX COD-AB geo_codes.json."""

from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol
from uuid import UUID

from geoalchemy2.shape import to_shape
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db.repositories import (
    list_districts,
    list_divisions,
    list_landmarks,
    list_upazilas,
)
from app.pipeline.normalize import normalize_bangla

# Legacy English exonyms mapped to canonical geo_codes.json spellings.
ENGLISH_EXONYM_MAP: dict[str, str] = {
    "chittagong": "chattogram",
    "comilla": "cumilla",
    "barisal": "barishal",
    "jessore": "jashore",
    "bogra": "bogura",
    "maulvibazar": "moulvibazar",
    "moulovi bazar": "moulvibazar",
    "chapainawabganj": "chapainababganj",
    "chapai nawabganj": "chapainababganj",
    "jhalokathi": "jhalokati",
    "netrokona": "netrakona",
    "khagrachari": "khagrachhari",
    "coxs bazar": "cox's bazar",
    "cox’s bazar": "cox's bazar",
    "dacca": "dhaka",
}

# Longest suffixes first so "-গুলোতে" strips before "-তে" and "-ের" before "-র".
_BN_SUFFIXES: tuple[str, ...] = (
    "গুলোতে",
    "গুলোর",
    "য়ে",
    "য়",
    "তে",
    "ের",
    "র",
    "ে",
)

# Leading dateline patterns (Dhaka bureau / correspondent bylines).
_DATELINE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(
        r"^\s*(?:নিজস্ব\s+প্রতিবেদক|জ্যেষ্ঠ\s+প্রতিবেদক|স্টাফ\s+রিপোর্টার|"
        r"বিশেষ\s+প্রতিনিধি|অনলাইন\s+ডেস্ক|দৈনিক[^,:\n]{0,40}|"
        r"[^,:\n]{1,35}),\s*ঢাকা\s*[:—–-]?\s*",
        re.UNICODE,
    ),
    re.compile(
        r"^\s*(?:Staff\s+Correspondent|Senior\s+Correspondent|"
        r"Our\s+Correspondent|Special\s+Correspondent|Correspondent|"
        r"Reporter|UNB|BSS|BDNews24|Desk\s+Report|[^,:\n]{1,35}),\s*Dhaka"
        r"(?:\s*,\s*[A-Za-z0-9\s.]{1,25})?\s*(?:[:—–-]|(?=\n|$))\s*",
        re.IGNORECASE,
    ),
    re.compile(
        r"^\s*(?:ঢাকা|Dhaka)\s*(?:,\s*[A-Za-z0-9\s.]{1,25})?\s*[:—–-]\s*",
        re.IGNORECASE | re.UNICODE,
    ),
    re.compile(
        r"^\s*(?:ঢাকা|Dhaka)\s*(?:\([^)]{1,20}\))?\s*[—–-]\s*",
        re.IGNORECASE | re.UNICODE,
    ),
)

_TOKEN_TRIM_CHARS = ".,;:!?()[]{}\"'‘’“”।—–-/\\|"


def _bn_relaxed_key(bn_norm: str) -> str:
    """Secondary Bangla phonetic key collapsing common vowel/nasal variants."""
    return bn_norm.replace("ী", "ি").replace("ূ", "ু").replace("ণ", "ন")


def _strip_bn_suffixes(token: str) -> list[str]:
    """Generate unstripped token plus suffix-stripped stems (longest suffix first)."""
    candidates = [token]
    for suffix in _BN_SUFFIXES:
        if token.endswith(suffix) and len(token) - len(suffix) >= 2:
            stem = token[: -len(suffix)]
            if stem not in candidates:
                candidates.append(stem)
    return candidates


def strip_leading_dateline(text: str) -> str:
    """Strip leading Dhaka correspondent/bureau dateline prefixes."""
    cleaned = text
    for _ in range(3):
        updated = cleaned
        for pattern in _DATELINE_PATTERNS:
            updated = pattern.sub("", updated, count=1)
        if updated == cleaned:
            break
        cleaned = updated
    return cleaned.strip()


def apply_english_exonyms(text_lower: str) -> str:
    """Replace legacy English Bangladesh place spellings with canonical names."""
    out = text_lower
    for legacy, canonical in ENGLISH_EXONYM_MAP.items():
        if legacy in out:
            out = re.sub(rf"\b{re.escape(legacy)}\b", canonical, out)
    return out


class LocationNerProtocol(Protocol):
    """Injectable NER backend interface for optional ML fallback."""

    def extract_locations(self, text: str, language: str) -> list[str]:
        """Extract candidate location surface strings from text."""
        ...


class NullLocationNer:
    """No-op NER implementation used in deterministic mode and fast unit tests."""

    def extract_locations(self, text: str, language: str) -> list[str]:
        """Return empty list without loading any ML weights."""
        return []


class LazyTransformerLocationNer:
    """Lazy-loading GLiNER / mBERT NER wrapper (imported only when explicitly called)."""

    def __init__(self) -> None:
        self._gliner_model: object | None = None
        self._bn_pipeline: object | None = None

    def extract_locations(self, text: str, language: str) -> list[str]:
        """Extract GPE/LOC spans using GLiNER (en) or mbert-bengali-ner (bn)."""
        snippet = text[:1200]
        if not snippet.strip():
            return []
        try:
            if language == "bn":
                if self._bn_pipeline is None:
                    from transformers import pipeline

                    self._bn_pipeline = pipeline(
                        "ner",
                        model="sagorsarker/mbert-bengali-ner",
                        aggregation_strategy="simple",
                    )
                preds = self._bn_pipeline(snippet)  # type: ignore[operator]
                return [
                    str(p["word"]).strip()
                    for p in preds
                    if "LOC" in str(p.get("entity_group", ""))
                ]
            if self._gliner_model is None:
                from gliner import GLiNER

                self._gliner_model = GLiNER.from_pretrained("urchade/gliner_small-v2.1")
            entities = self._gliner_model.predict_entities(  # type: ignore[attr-defined]
                snippet, ["location", "city", "district", "bridge"]
            )
            return [str(e["text"]).strip() for e in entities if e.get("text")]
        except Exception:
            return []


@dataclass(frozen=True, slots=True)
class DivisionEntry:
    id: str
    name_en: str
    name_bn: str
    name_bn_norm: str


@dataclass(frozen=True, slots=True)
class DistrictEntry:
    id: str
    division_id: str
    name_en: str
    name_bn: str
    name_bn_norm: str
    dc_coordinates: tuple[float, float]


@dataclass(frozen=True, slots=True)
class UpazilaEntry:
    id: str
    district_id: str
    division_id: str
    type: str
    name_en: str
    name_bn: str
    name_bn_norm: str
    centroid: tuple[float, float]


@dataclass(frozen=True, slots=True)
class LandmarkEntry:
    id: UUID
    district_id: str
    upazila_id: str | None
    name_en: str
    name_bn: str
    aliases_norm: tuple[str, ...]
    coordinates: tuple[float, float]


@dataclass(frozen=True, slots=True)
class GeocodeResult:
    """Resolved hierarchical Bangladesh location matching news_clusters columns."""

    location_precision: str
    district_id: str | None
    upazila_id: str | None
    landmark_id: UUID | None
    resolved_landmark: str | None
    coordinates: tuple[float, float] | None
    extracted_district_ids: list[str] = field(default_factory=list)


class GeoGazetteer:
    """In-memory hierarchical Bangladesh gazetteer supporting DB or JSON loading."""

    def __init__(
        self,
        divisions: list[DivisionEntry],
        districts: list[DistrictEntry],
        upazilas: list[UpazilaEntry],
        landmarks: list[LandmarkEntry],
    ) -> None:
        self.divisions = {d.id: d for d in divisions}
        self.districts = {d.id: d for d in districts}
        self.upazilas = {u.id: u for u in upazilas}
        self.landmarks = landmarks

        self._div_en: dict[str, str] = {}
        self._div_bn: dict[str, str] = {}
        for div in divisions:
            self._div_en[div.name_en.lower()] = div.id
            self._div_bn[div.name_bn_norm] = div.id
            self._div_bn[_bn_relaxed_key(div.name_bn_norm)] = div.id

        self._dist_en: dict[str, str] = {}
        self._dist_bn: dict[str, str] = {}
        for dist in districts:
            self._dist_en[dist.name_en.lower()] = dist.id
            self._dist_bn[dist.name_bn_norm] = dist.id
            self._dist_bn[_bn_relaxed_key(dist.name_bn_norm)] = dist.id

        self._upz_en: dict[str, list[UpazilaEntry]] = defaultdict(list)
        self._upz_bn: dict[str, list[UpazilaEntry]] = defaultdict(list)
        for upz in upazilas:
            en_clean = self._clean_upazila_en(upz.name_en)
            self._upz_en[upz.name_en.lower()].append(upz)
            if en_clean and en_clean != upz.name_en.lower():
                self._upz_en[en_clean].append(upz)
            # Strip trailing Sadar only as exact key, never strip "sadar" alone.
            self._upz_bn[upz.name_bn_norm].append(upz)
            relaxed = _bn_relaxed_key(upz.name_bn_norm)
            if upz not in self._upz_bn[relaxed]:
                self._upz_bn[relaxed].append(upz)

        # Sort landmark aliases longest-first for specific matches before generic ones.
        self._landmark_aliases: list[tuple[str, LandmarkEntry]] = []
        for lm in landmarks:
            seen_aliases: set[str] = set()
            raw_aliases = [
                normalize_bangla(lm.name_en).lower(),
                normalize_bangla(lm.name_bn).lower(),
                *lm.aliases_norm,
            ]
            for alias in raw_aliases:
                norm_alias = normalize_bangla(alias).lower()
                if norm_alias and norm_alias not in seen_aliases:
                    seen_aliases.add(norm_alias)
                    self._landmark_aliases.append((norm_alias, lm))
        self._landmark_aliases.sort(key=lambda item: len(item[0]), reverse=True)

    @staticmethod
    def _clean_upazila_en(name_en: str) -> str:
        """Remove parenthetical suffix like 'Barishal Sadar (Kotwali)' -> 'barishal sadar'."""
        return re.sub(r"\s*\([^)]*\)", "", name_en).strip().lower()

    @classmethod
    def from_json(
        cls,
        contract_dir: Path | None = None,
        landmarks_path: Path | None = None,
    ) -> GeoGazetteer:
        """Load gazetteer directly from geo_codes.json and landmarks_seed.json."""
        c_dir = contract_dir or settings.CONTRACT_DIR
        geo_path = c_dir / "geo_codes.json"
        lm_path = (
            landmarks_path
            or Path(__file__).resolve().parents[2] / "seed" / "landmarks_seed.json"
        )
        with geo_path.open("r", encoding="utf-8") as fh:
            geo = json.load(fh)
        landmarks_raw: list[dict[str, object]] = []
        if lm_path.exists():
            with lm_path.open("r", encoding="utf-8") as fh:
                landmarks_raw = json.load(fh)

        divisions = [
            DivisionEntry(
                id=d["id"],
                name_en=d["name_en"],
                name_bn=d["name_bn"],
                name_bn_norm=normalize_bangla(d["name_bn"]),
            )
            for d in geo["divisions"]
        ]
        districts = [
            DistrictEntry(
                id=d["id"],
                division_id=d["division_id"],
                name_en=d["name_en"],
                name_bn=d["name_bn"],
                name_bn_norm=normalize_bangla(d["name_bn"]),
                dc_coordinates=(
                    float(d["dc_office_coordinates"][0]),
                    float(d["dc_office_coordinates"][1]),
                ),
            )
            for d in geo["districts"]
        ]
        upazilas = [
            UpazilaEntry(
                id=u["id"],
                district_id=u["district_id"],
                division_id=u["division_id"],
                type=u["type"],
                name_en=u["name_en"],
                name_bn=u["name_bn"],
                name_bn_norm=normalize_bangla(u["name_bn"]),
                centroid=(float(u["centroid"][0]), float(u["centroid"][1])),
            )
            for u in geo["upazilas"]
        ]
        landmarks = [
            LandmarkEntry(
                id=UUID(str(lm["id"])),
                district_id=str(lm["district_id"]),
                upazila_id=str(lm["upazila_id"]) if lm.get("upazila_id") else None,
                name_en=str(lm["name_en"]),
                name_bn=str(lm["name_bn"]),
                aliases_norm=tuple(
                    normalize_bangla(str(a)).lower()
                    for a in lm.get("aliases_norm", [])  # type: ignore[attr-defined]
                ),
                coordinates=(
                    float(lm["coordinates"][0]),  # type: ignore[index]
                    float(lm["coordinates"][1]),  # type: ignore[index]
                ),
            )
            for lm in landmarks_raw
        ]
        return cls(divisions, districts, upazilas, landmarks)

    @classmethod
    async def from_db(cls, session: AsyncSession) -> GeoGazetteer:
        """Load gazetteer from PostgreSQL divisions, districts, upazilas, landmarks."""
        div_rows = await list_divisions(session)
        dist_rows = await list_districts(session)
        upz_rows = await list_upazilas(session)
        lm_rows = await list_landmarks(session)

        divisions = [
            DivisionEntry(
                id=d.id,
                name_en=d.name_en,
                name_bn=d.name_bn,
                name_bn_norm=d.name_bn_norm,
            )
            for d in div_rows
        ]
        districts = []
        for d in dist_rows:
            pt = to_shape(d.dc_office_geom)
            districts.append(
                DistrictEntry(
                    id=d.id,
                    division_id=d.division_id,
                    name_en=d.name_en,
                    name_bn=d.name_bn,
                    name_bn_norm=d.name_bn_norm,
                    dc_coordinates=(float(pt.x), float(pt.y)),
                )
            )
        upazilas = []
        for u in upz_rows:
            pt = to_shape(u.centroid)
            upazilas.append(
                UpazilaEntry(
                    id=u.id,
                    district_id=u.district_id,
                    division_id=u.division_id,
                    type=u.type,
                    name_en=u.name_en,
                    name_bn=u.name_bn,
                    name_bn_norm=u.name_bn_norm,
                    centroid=(float(pt.x), float(pt.y)),
                )
            )
        landmarks = []
        for lm in lm_rows:
            pt = to_shape(lm.geom)
            landmarks.append(
                LandmarkEntry(
                    id=lm.id,
                    district_id=lm.district_id,
                    upazila_id=lm.upazila_id,
                    name_en=lm.name_en,
                    name_bn=lm.name_bn,
                    aliases_norm=tuple(lm.aliases_norm or []),
                    coordinates=(float(pt.x), float(pt.y)),
                )
            )
        return cls(divisions, districts, upazilas, landmarks)

    def _match_landmark(self, text_norm_lower: str) -> LandmarkEntry | None:
        """Match the highest-specificity landmark alias present in text."""
        for alias, lm in self._landmark_aliases:
            if alias.isascii():
                if re.search(rf"\b{re.escape(alias)}\b", text_norm_lower):
                    return lm
            else:
                # Allow trailing Bangla inflection suffixes on the landmark alias.
                if re.search(
                    rf"(?<!\w){re.escape(alias)}(?:গুলোর|গুলোতে|ের|র|য়ে|য়ে|য়|তে|ে)?(?!\w)",
                    text_norm_lower,
                ):
                    return lm
        return None

    def _scan_tokens_and_phrases(
        self, text_norm_lower: str
    ) -> tuple[Counter[str], Counter[str], list[tuple[list[UpazilaEntry], int]]]:
        """Extract division, district, and upazila candidates with Bangla suffix stripping."""
        division_counts: Counter[str] = Counter()
        district_counts: Counter[str] = Counter()
        upazila_hits: list[tuple[list[UpazilaEntry], int]] = []

        # 1. Multi-word English division/district/upazila matches
        for name_en, div_id in self._div_en.items():
            hits = len(re.findall(rf"\b{re.escape(name_en)}\b", text_norm_lower))
            if hits:
                division_counts[div_id] += hits

        for name_en, dist_id in self._dist_en.items():
            hits = len(re.findall(rf"\b{re.escape(name_en)}\b", text_norm_lower))
            if hits:
                district_counts[dist_id] += hits

        for name_en, entries in self._upz_en.items():
            # Skip single-word duplicate of district name unless qualified
            if name_en in self._dist_en:
                continue
            hits = len(re.findall(rf"\b{re.escape(name_en)}\b", text_norm_lower))
            if hits:
                upazila_hits.append((entries, hits))

        # 2. Multi-word Bangla names (e.g., "ঢাকা উত্তর সিটি কর্পোরেশন", "ব্রাহ্মণবাড়িয়া সদর")
        for name_bn, entries in self._upz_bn.items():
            if " " not in name_bn:
                continue
            pat = rf"(?<!\w){re.escape(name_bn)}(?:গুলোর|গুলোতে|ের|র|য়ে|য়ে|য়|তে|ে)?"
            hits = len(re.findall(pat, text_norm_lower))
            if hits:
                upazila_hits.append((entries, hits))

        # 3. Single-token Bangla matching with suffix stripping
        raw_tokens = text_norm_lower.split()
        for raw_tok in raw_tokens:
            tok = raw_tok.strip(_TOKEN_TRIM_CHARS)
            if not tok or tok.isascii():
                continue
            for stem in _strip_bn_suffixes(tok):
                relaxed = _bn_relaxed_key(stem)
                matched_any = False

                div_id = self._div_bn.get(stem) or self._div_bn.get(relaxed)
                if div_id:
                    division_counts[div_id] += 1
                    matched_any = True

                dist_id = self._dist_bn.get(stem) or self._dist_bn.get(relaxed)
                if dist_id:
                    district_counts[dist_id] += 1
                    matched_any = True

                upz_list = self._upz_bn.get(stem) or self._upz_bn.get(relaxed)
                if upz_list and stem not in self._dist_bn:
                    upazila_hits.append((upz_list, 1))
                    matched_any = True

                if matched_any:
                    break

        return division_counts, district_counts, upazila_hits

    def geocode(
        self,
        title: str,
        body: str,
        *,
        language: str = "bn",
        ner: LocationNerProtocol | None = None,
    ) -> GeocodeResult:
        """Resolve article text to Exact, Upazila, District-wide, or National."""
        title_clean = strip_leading_dateline(normalize_bangla(title))
        body_clean = strip_leading_dateline(normalize_bangla(body))
        combined = f"{title_clean}\n{body_clean}".strip()
        combined_lower = apply_english_exonyms(combined.lower())

        division_counts, district_counts, upazila_hits = (
            self._scan_tokens_and_phrases(combined_lower)
        )

        # Optional lazy NER fallback only if rules matched nothing
        if (
            not district_counts
            and not upazila_hits
            and ner is not None
        ):
            if hasattr(ner, "extract_locations"):
                ner_spans = ner.extract_locations(combined, language)
            elif hasattr(ner, "predict_entities"):
                ner_spans = [
                    str(ent["text"]).strip()
                    for ent in ner.predict_entities(combined)
                    if ent.get("text")
                ]
            else:
                ner_spans = []
            if ner_spans:
                ner_text = apply_english_exonyms(
                    normalize_bangla(" ".join(ner_spans)).lower()
                )
                d2, dist2, upz2 = self._scan_tokens_and_phrases(ner_text)
                division_counts.update(d2)
                district_counts.update(dist2)
                upazila_hits.extend(upz2)

        # 1. Exact landmark check
        landmark = self._match_landmark(combined_lower)
        if landmark is not None:
            district_counts[landmark.district_id] += 1
            extracted_ids = [d_id for d_id, _ in district_counts.most_common()]
            return GeocodeResult(
                location_precision="Exact",
                district_id=landmark.district_id,
                upazila_id=landmark.upazila_id,
                landmark_id=landmark.id,
                resolved_landmark=landmark.name_en,
                coordinates=landmark.coordinates,
                extracted_district_ids=extracted_ids,
            )

        # Collect all extracted district IDs before picking resolution tier
        all_district_ids = [d_id for d_id, _ in district_counts.most_common()]

        # 2. Upazila / City Corporation resolution with duplicate disambiguation
        if upazila_hits:
            # Aggregate candidate upazila IDs
            resolved_upazilas: Counter[str] = Counter()
            for entries, count in upazila_hits:
                if len(entries) == 1:
                    u = entries[0]
                    resolved_upazilas[u.id] += count
                    district_counts[u.district_id] += count
                else:
                    # Disambiguate duplicate upazila names via co-occurring district or division
                    dist_matches = [
                        u for u in entries if district_counts.get(u.district_id, 0) > 0
                    ]
                    if len(dist_matches) == 1:
                        resolved_upazilas[dist_matches[0].id] += count
                    elif len(dist_matches) > 1:
                        best_dist = max(
                            dist_matches,
                            key=lambda u: district_counts[u.district_id],
                        )
                        resolved_upazilas[best_dist.id] += count
                    else:
                        div_matches = [
                            u
                            for u in entries
                            if division_counts.get(u.division_id, 0) > 0
                        ]
                        if len(div_matches) == 1:
                            resolved_upazilas[div_matches[0].id] += count
                            district_counts[div_matches[0].district_id] += count

            all_district_ids = [d_id for d_id, _ in district_counts.most_common()]
            if resolved_upazilas:
                top_upz_id, _ = resolved_upazilas.most_common(1)[0]
                upz = self.upazilas[top_upz_id]
                return GeocodeResult(
                    location_precision="Upazila",
                    district_id=upz.district_id,
                    upazila_id=upz.id,
                    landmark_id=None,
                    resolved_landmark=None,
                    coordinates=upz.centroid,
                    extracted_district_ids=all_district_ids,
                )

        # 3. Nationwide multi-district guard (3+ districts without a dominant locus -> National)
        if len(all_district_ids) >= 3:
            top_count = district_counts[all_district_ids[0]]
            second_count = district_counts[all_district_ids[1]]
            if top_count < second_count * 2:
                return GeocodeResult(
                    location_precision="National",
                    district_id=None,
                    upazila_id=None,
                    landmark_id=None,
                    resolved_landmark=None,
                    coordinates=None,
                    extracted_district_ids=all_district_ids,
                )

        # 4. District-wide resolution
        if all_district_ids:
            top_dist = self.districts[all_district_ids[0]]
            return GeocodeResult(
                location_precision="District-wide",
                district_id=top_dist.id,
                upazila_id=None,
                landmark_id=None,
                resolved_landmark=None,
                coordinates=top_dist.dc_coordinates,
                extracted_district_ids=all_district_ids,
            )

        # 5. National fallback (no localized place outside dateline)
        return GeocodeResult(
            location_precision="National",
            district_id=None,
            upazila_id=None,
            landmark_id=None,
            resolved_landmark=None,
            coordinates=None,
            extracted_district_ids=[],
        )
