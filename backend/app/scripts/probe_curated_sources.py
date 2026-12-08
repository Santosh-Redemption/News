"""CLI script to parse curatedList.md, probe live RSS/sitemap feeds, and write seed/outlets.json."""

from __future__ import annotations

import argparse
import asyncio
import gzip
import json
import logging
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlparse

import feedparser
import httpx
from lxml import etree

from app.config import settings

logger = logging.getLogger(__name__)

_BACKEND_DIR = Path(__file__).resolve().parents[2]
_DEFAULT_CURATED_PATH = _BACKEND_DIR.parent / "curatedList.md"
_DEFAULT_OUTLETS_PATH = _BACKEND_DIR / "seed" / "outlets.json"

_RSS_CANDIDATE_PATHS = (
    "/feed",
    "/feed/",
    "/rss",
    "/rss.xml",
    "/feed.xml",
    "/rss/rss.xml",
)
_SITEMAP_CANDIDATE_PATHS = (
    "/news-sitemap.xml",
    "/news_sitemap.xml",
    "/googlenews.xml",
    "/sitemap.xml",
    "/sitemap_index.xml",
)
_JS_GATE_MARKERS = (
    "just a moment",
    "attention required",
    "enable javascript",
    "checking your browser",
    "cf-browser-verification",
    "access denied",
)

# Exonym / spelling variants across all 64 districts mapped to ADM2_PCODE.
_DISTRICT_ALIAS_TO_ID: dict[str, str] = {
    "barisal": "BD1006",
    "barishal": "BD1006",
    "bogra": "BD5010",
    "bogura": "BD5010",
    "brahmanbaria": "BD2012",
    "brahmanberia": "BD2012",
    "chapainawabganj": "BD5070",
    "chapainababganj": "BD5070",
    "nawabganj": "BD5070",
    "chattogram": "BD2015",
    "chittagong": "BD2015",
    "chuadanga": "BD4018",
    "chuadhanga": "BD4018",
    "comilla": "BD2019",
    "cumilla": "BD2019",
    "coxsbazar": "BD2022",
    "gaibandha": "BD5532",
    "gaibanda": "BD5532",
    "habiganj": "BD6036",
    "hobiganj": "BD6036",
    "jessore": "BD4041",
    "jashore": "BD4041",
    "jhalakathi": "BD1042",
    "jhalokati": "BD1042",
    "jhenaidah": "BD4044",
    "jhenidah": "BD4044",
    "joypurhat": "BD5038",
    "jaipurhat": "BD5038",
    "khagrachari": "BD2046",
    "khagrachhari": "BD2046",
    "kishoreganj": "BD3048",
    "kishorganj": "BD3048",
    "lakshmipur": "BD2051",
    "laxmipur": "BD2051",
    "maulvibazar": "BD6058",
    "moulvibazar": "BD6058",
    "munshiganj": "BD3059",
    "munshigonj": "BD3059",
    "narsingdi": "BD3068",
    "narshingdi": "BD3068",
    "netrakona": "BD4572",
    "netrokona": "BD4572",
    "panchagarh": "BD5577",
    "panchagorh": "BD5577",
    "satkhira": "BD4087",
    "shatkhira": "BD4087",
    "shariatpur": "BD3086",
    "shoriotpur": "BD3086",
    "sirajganj": "BD5088",
    "serajganj": "BD5088",
}

# Canonical metadata overrides for overlapping national & special curated outlets so IDs,
# citation mastheads, tiers, and bilingual editions remain consistent with contracts.
_NATIONAL_OVERRIDES: dict[str, dict[str, Any]] = {
    "prothomalo.com": {
        "id": "prothom-alo",
        "name_en": "Prothom Alo",
        "name_bn": "প্রথম আলো",
        "domain": "www.prothomalo.com",
        "tier": 1,
        "poll_interval_minutes": 10,
        "rate_limit_rpm": 10,
    },
    "thedailystar.net": {
        "id": "the-daily-star",
        "name_en": "The Daily Star",
        "name_bn": "দ্য ডেইলি স্টার",
        "domain": "www.thedailystar.net",
        "tier": 1,
        "poll_interval_minutes": 10,
        "rate_limit_rpm": 10,
    },
    "tbsnews.net": {
        "id": "tbs",
        "name_en": "TBS",
        "name_bn": "টিবিএস",
        "domain": "www.tbsnews.net",
        "tier": 1,
        "poll_interval_minutes": 10,
        "rate_limit_rpm": 10,
    },
    "bdnews24.com": {
        "id": "bdnews24-en",
        "name_en": "bdnews24.com",
        "name_bn": "বিডিনিউজ২৪",
        "domain": "bdnews24.com",
        "language": "en",
        "tier": 1,
        "poll_interval_minutes": 10,
        "rate_limit_rpm": 10,
    },
    "bangla.bdnews24.com": {
        "id": "bdnews24-bn",
        "name_en": "bdnews24 Bangla",
        "name_bn": "বিডিনিউজ২৪ বাংলা",
        "domain": "bangla.bdnews24.com",
        "language": "bn",
        "tier": 1,
        "poll_interval_minutes": 10,
        "rate_limit_rpm": 10,
    },
    "dhakatribune.com": {
        "id": "dhaka-tribune",
        "name_en": "Dhaka Tribune",
        "name_bn": "ঢাকা ট্রিবিউন",
        "domain": "www.dhakatribune.com",
        "tier": 1,
        "poll_interval_minutes": 15,
        "rate_limit_rpm": 10,
    },
    "jugantor.com": {
        "id": "jugantor",
        "name_en": "Jugantor",
        "name_bn": "যুগান্তর",
        "domain": "www.jugantor.com",
        "tier": 1,
        "poll_interval_minutes": 15,
        "rate_limit_rpm": 10,
    },
    "ittefaq.com.bd": {
        "id": "daily-ittefaq",
        "name_en": "Daily Ittefaq",
        "name_bn": "দৈনিক ইত্তেফাক",
        "domain": "www.ittefaq.com.bd",
        "tier": 1,
        "poll_interval_minutes": 15,
        "rate_limit_rpm": 10,
    },
    "samakal.com": {
        "id": "samakal",
        "name_en": "Samakal",
        "name_bn": "সমকাল",
        "domain": "samakal.com",
        "tier": 1,
        "poll_interval_minutes": 15,
        "rate_limit_rpm": 10,
    },
    "kalerkantho.com": {
        "id": "kaler-kantho",
        "name_en": "Kaler Kantho",
        "name_bn": "কালের কণ্ঠ",
        "domain": "www.kalerkantho.com",
        "tier": 1,
        "poll_interval_minutes": 15,
        "rate_limit_rpm": 10,
    },
    "thefinancialexpress.com.bd": {
        "id": "the-financial-express",
        "name_en": "The Financial Express",
        "name_bn": "দ্য ফিন্যান্সিয়াল এক্সপ্রেস",
        "domain": "thefinancialexpress.com.bd",
        "tier": 1,
        "poll_interval_minutes": 15,
        "rate_limit_rpm": 10,
    },
    "bbc.com": {
        "id": "bbc-bangla",
        "name_en": "BBC Bangla",
        "name_bn": "বিবিসি বাংলা",
        "domain": "www.bbc.com",
        "tier": 1,
        "poll_interval_minutes": 15,
        "rate_limit_rpm": 10,
        "preferred_feed_url": "https://feeds.bbci.co.uk/bengali/rss.xml",
    },
    "dw.com": {
        "id": "dw-bengali",
        "name_en": "DW Bengali",
        "name_bn": "ডয়চে ভেলে বাংলা",
        "domain": "www.dw.com",
        "tier": 1,
        "poll_interval_minutes": 20,
        "rate_limit_rpm": 8,
        "preferred_feed_url": "https://rss.dw.com/xml/rss-ben-all",
    },
    "bssnews.net": {
        "id": "bss-news",
        "name_en": "BSS News",
        "name_bn": "বাসস",
        "domain": "www.bssnews.net",
        "tier": 1,
        "poll_interval_minutes": 15,
        "rate_limit_rpm": 10,
    },
    "unb.com.bd": {
        "id": "unb",
        "name_en": "UNB",
        "name_bn": "ইউএনবি",
        "domain": "unb.com.bd",
        "tier": 1,
        "poll_interval_minutes": 15,
        "rate_limit_rpm": 10,
    },
    "bonikbarta.com": {
        "id": "bonik-barta",
        "name_en": "Bonik Barta",
        "name_bn": "বণিক বার্তা",
        "domain": "bonikbarta.com",
        "tier": 1,
        "poll_interval_minutes": 20,
        "rate_limit_rpm": 8,
    },
    "newagebd.net": {
        "id": "new-age",
        "name_en": "New Age",
        "name_bn": "নিউ এজ",
        "domain": "www.newagebd.net",
        "tier": 2,
        "poll_interval_minutes": 20,
        "rate_limit_rpm": 8,
    },
    "jagonews24.com": {
        "id": "jagonews24",
        "name_en": "Jago News 24",
        "name_bn": "জাগো নিউজ ২৪",
        "domain": "www.jagonews24.com",
        "tier": 2,
        "poll_interval_minutes": 20,
        "rate_limit_rpm": 10,
    },
    "banglatribune.com": {
        "id": "bangla-tribune",
        "name_en": "Bangla Tribune",
        "name_bn": "বাংলা ট্রিবিউন",
        "domain": "www.banglatribune.com",
        "tier": 2,
        "poll_interval_minutes": 15,
        "rate_limit_rpm": 10,
    },
    "bd-pratidin.com": {
        "id": "bd-pratidin",
        "name_en": "Bangladesh Pratidin",
        "name_bn": "বাংলাদেশ প্রতিদিন",
        "domain": "www.bd-pratidin.com",
        "tier": 2,
        "poll_interval_minutes": 20,
        "rate_limit_rpm": 10,
    },
    "daily-sun.com": {
        "id": "daily-sun",
        "name_en": "Daily Sun",
        "name_bn": "ডেইলি সান",
        "domain": "www.daily-sun.com",
        "tier": 2,
        "poll_interval_minutes": 20,
        "rate_limit_rpm": 10,
    },
    "dhakapost.com": {
        "id": "dhaka-post",
        "name_en": "Dhaka Post",
        "name_bn": "ঢাকা পোস্ট",
        "domain": "www.dhakapost.com",
        "tier": 2,
        "poll_interval_minutes": 15,
        "rate_limit_rpm": 10,
    },
    "deshrupantor.com": {
        "id": "desh-rupantor",
        "name_en": "Desh Rupantor",
        "name_bn": "দেশ রূপান্তর",
        "domain": "www.deshrupantor.com",
        "tier": 2,
        "poll_interval_minutes": 20,
        "rate_limit_rpm": 10,
    },
    "dailynayadiganta.com": {
        "id": "naya-diganta",
        "name_en": "Naya Diganta",
        "name_bn": "নয়া দিগন্ত",
        "domain": "www.dailynayadiganta.com",
        "tier": 2,
        "poll_interval_minutes": 20,
        "rate_limit_rpm": 10,
    },
    "kalbela.com": {
        "id": "kalbela",
        "name_en": "Kalbela",
        "name_bn": "কালবেলা",
        "domain": "www.kalbela.com",
        "tier": 3,
        "poll_interval_minutes": 20,
        "rate_limit_rpm": 8,
    },
    "mzamin.com": {
        "id": "manabzamin",
        "name_en": "ManabZamin",
        "name_bn": "মানবজমিন",
        "domain": "mzamin.com",
        "tier": 3,
        "poll_interval_minutes": 20,
        "rate_limit_rpm": 8,
    },
}

# Curated online portals/services explicitly listed in curatedList.md without inline backticks.
_NAMED_ONLINE_DOMAINS: dict[str, tuple[str, str, str, int, Literal["bn", "en"]]] = {
    "barta 24": ("barta24", "Barta 24", "বার্তা২৪", 2, "bn"),
    "dhaka mail": ("dhaka-mail", "Dhaka Mail", "ঢাকা মেইল", 2, "bn"),
    "united news of bangladesh — unb": ("unb", "UNB", "ইউএনবি", 1, "en"),
    "bbc bangla": ("bbc-bangla", "BBC Bangla", "বিবিসি বাংলা", 1, "bn"),
    "dw bengali": ("dw-bengali", "DW Bengali", "ডয়চে ভেলে বাংলা", 1, "bn"),
}
_NAMED_DOMAIN_HOSTS: dict[str, str] = {
    "barta24": "barta24.com",
    "dhaka-mail": "dhakamail.com",
    "unb": "unb.com.bd",
    "bbc-bangla": "www.bbc.com",
    "dw-bengali": "www.dw.com",
}

_LOCAL_OVERRIDES_BY_NAME: dict[str, dict[str, str]] = {
    "sylhetview24": {
        "id": "sylhetview24",
        "name_en": "SylhetView24",
        "name_bn": "সিলেটভিউ২৪",
        "domain": "www.sylhetview24.news",
    },
}

_BACKTICK_TOKEN_RE = re.compile(r"`([^`]+)`")
_PAREN_BN_RE = re.compile(r"\(([^)]+)\)")
_BANGLA_SCRIPT_RE = re.compile(r"[\u0980-\u09ff]")
_LOCAL_ITEM_RE = re.compile(r"(?<!\*)\*([^*\n]+)\*(?!\*)(?:\s*\(([^)]+)\))?")
_BOLD_NAME_RE = re.compile(r"\*\*([^*]+)\*\*")

_TIER2_NATIONAL_HOSTS = {
    "dailyamardesh.com",
    "dailyinqilab.com",
    "dainikamadershomoy.com",
    "dailyjanakantha.com",
    "ajkerpatrika.com",
    "protidinerbangladesh.com",
    "observerbd.com",
    "sharebiz.net",
    "banglanews24.com",
    "sarabangla.net",
    "barta24.com",
    "dhakamail.com",
}


@dataclass(frozen=True, slots=True)
class CuratedOutletCandidate:
    """Parsed curated news outlet awaiting or having completed feed probing."""

    id: str
    name_en: str
    name_bn: str
    domain: str
    alternate_domains: tuple[str, ...]
    scope: Literal["national", "local"]
    district_id: str | None
    division_id: str | None
    language: Literal["bn", "en"]
    tier: int
    poll_interval_minutes: int
    rate_limit_rpm: int
    section_map: dict[str, list[str | None]] | None = None
    preferred_feed_url: str | None = None


def _normalize_district_key(name: str) -> str:
    return re.sub(r"[^a-z]", "", name.lower())


def resolve_district_record(
    raw_name: str, geo_codes: dict[str, Any]
) -> dict[str, Any] | None:
    """Resolve a district name or exonym spelling to its geo_codes.json district entry."""
    districts = geo_codes.get("districts", [])
    by_id = {d["id"]: d for d in districts}
    by_norm = {_normalize_district_key(d["name_en"]): d for d in districts}
    by_bn = {d.get("name_bn", "").strip(): d for d in districts if d.get("name_bn")}

    cleaned = raw_name.strip()
    if cleaned in by_bn:
        return by_bn[cleaned]

    key = _normalize_district_key(cleaned)
    if key in _DISTRICT_ALIAS_TO_ID:
        return by_id.get(_DISTRICT_ALIAS_TO_ID[key])
    return by_norm.get(key)


def _bare_domain(domain_or_url: str) -> str:
    text = domain_or_url.strip().lower()
    if "://" in text:
        text = urlparse(text).hostname or text
    text = text.split("/", 1)[0].split(":", 1)[0].strip()
    return text.removeprefix("www.")


def _slugify(name: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")
    return slug or "outlet"


def _split_en_bn_title(raw_title: str) -> tuple[str, str]:
    clean = raw_title.strip().strip("*")
    bn_match = _PAREN_BN_RE.search(clean)
    if bn_match and _BANGLA_SCRIPT_RE.search(bn_match.group(1)):
        name_bn = bn_match.group(1).strip()
        name_en = _PAREN_BN_RE.sub("", clean).strip()
        return name_en, name_bn
    return clean, clean


def _extract_non_epaper_domains(cell_text: str) -> list[str]:
    """Extract website domains from markdown text, skipping explicit e-paper: domains."""
    domains: list[str] = []
    for match in _BACKTICK_TOKEN_RE.finditer(cell_text):
        token = match.group(1).strip()
        if "/" in token:
            token = token.split("/", 1)[0]
        if "." not in token:
            continue
        prefix = cell_text[max(0, match.start() - 16) : match.start()].lower()
        if "e-paper" in prefix:
            continue
        domains.append(token.lower())
    return domains


def _extract_section_slices(markdown_text: str) -> tuple[str, str]:
    sec1_match = re.search(r"^##\s+1\.", markdown_text, re.MULTILINE)
    sec2_match = re.search(r"^##\s+2\.", markdown_text, re.MULTILINE)
    sec3_match = re.search(r"^##\s+3\.", markdown_text, re.MULTILINE)
    if not sec1_match or not sec2_match:
        raise ValueError("curatedList.md missing Section 1 or Section 2 headings.")
    sec1_end = sec2_match.start()
    sec2_end = sec3_match.start() if sec3_match else len(markdown_text)
    return (
        markdown_text[sec1_match.start() : sec1_end],
        markdown_text[sec2_match.start() : sec2_end],
    )


def _build_existing_lookup(
    existing_outlets: list[dict[str, Any]] | None,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    by_id: dict[str, dict[str, Any]] = {}
    by_domain: dict[str, dict[str, Any]] = {}
    for item in existing_outlets or []:
        oid = str(item.get("id") or "").strip()
        dom = _bare_domain(str(item.get("domain") or ""))
        if oid:
            by_id[oid] = item
        if dom and dom not in by_domain:
            by_domain[dom] = item
    return by_id, by_domain


def _merge_existing_hint(
    candidate_id: str,
    domain: str,
    existing_by_id: dict[str, dict[str, Any]],
    existing_by_domain: dict[str, dict[str, Any]],
) -> tuple[dict[str, list[str | None]] | None, str | None]:
    bare = _bare_domain(domain)
    existing = existing_by_id.get(candidate_id) or existing_by_domain.get(bare)
    if not existing:
        return None, None
    smap = existing.get("section_map")
    section_map = smap if isinstance(smap, dict) and smap else None
    feed_url = existing.get("feed_url")
    feed_type = existing.get("feed_type")
    preferred = (
        str(feed_url)
        if isinstance(feed_url, str)
        and feed_url.startswith("https://")
        and feed_type in ("rss", "sitemap")
        else None
    )
    return section_map, preferred


def parse_curated_outlets_markdown(
    markdown_text: str,
    geo_codes: dict[str, Any],
    existing_outlets: list[dict[str, Any]] | None = None,
) -> list[CuratedOutletCandidate]:
    """Parse Section 1 (National) & Section 2 (Local websites) from curatedList.md."""
    sec1_text, sec2_text = _extract_section_slices(markdown_text)
    existing_by_id, existing_by_domain = _build_existing_lookup(existing_outlets)

    candidates: list[CuratedOutletCandidate] = []
    seen_ids: set[str] = set()
    seen_domains: set[str] = set()

    def _add_candidate(cand: CuratedOutletCandidate) -> None:
        bare = _bare_domain(cand.domain)
        if not bare or bare in seen_domains:
            return
        oid = cand.id
        if oid in seen_ids:
            suffix = _slugify(cand.district_id or bare.split(".", 1)[0])
            oid = f"{oid}-{suffix}"
        if oid in seen_ids:
            return
        seen_ids.add(oid)
        seen_domains.add(bare)
        if oid != cand.id:
            cand = CuratedOutletCandidate(
                id=oid,
                name_en=cand.name_en,
                name_bn=cand.name_bn,
                domain=cand.domain,
                alternate_domains=cand.alternate_domains,
                scope=cand.scope,
                district_id=cand.district_id,
                division_id=cand.division_id,
                language=cand.language,
                tier=cand.tier,
                poll_interval_minutes=cand.poll_interval_minutes,
                rate_limit_rpm=cand.rate_limit_rpm,
                section_map=cand.section_map,
                preferred_feed_url=cand.preferred_feed_url,
            )
        candidates.append(cand)

    def _make_national(
        *,
        raw_name_en: str,
        raw_name_bn: str,
        domain: str,
        alt_domains: tuple[str, ...],
        language: Literal["bn", "en"],
        default_tier: int,
    ) -> CuratedOutletCandidate:
        bare = _bare_domain(domain)
        ovr = _NATIONAL_OVERRIDES.get(domain.lower()) or _NATIONAL_OVERRIDES.get(bare) or {}
        cid = str(ovr.get("id") or _slugify(raw_name_en))
        eff_domain = str(ovr.get("domain") or domain)
        tier = int(ovr.get("tier") or (2 if bare in _TIER2_NATIONAL_HOSTS else default_tier))
        poll = int(ovr.get("poll_interval_minutes") or (15 if tier <= 2 else 20))
        rpm = int(ovr.get("rate_limit_rpm") or (10 if tier <= 2 else 8))
        eff_lang: Literal["bn", "en"] = ovr.get("language", language)
        smap, preferred = _merge_existing_hint(
            cid, eff_domain, existing_by_id, existing_by_domain
        )
        pref_url = str(ovr["preferred_feed_url"]) if ovr.get("preferred_feed_url") else preferred
        return CuratedOutletCandidate(
            id=cid,
            name_en=str(ovr.get("name_en") or raw_name_en),
            name_bn=str(ovr.get("name_bn") or raw_name_bn),
            domain=eff_domain,
            alternate_domains=alt_domains,
            scope="national",
            district_id=None,
            division_id=None,
            language=eff_lang,
            tier=tier,
            poll_interval_minutes=poll,
            rate_limit_rpm=rpm,
            section_map=smap,
            preferred_feed_url=pref_url,
        )

    # 1. Section 1A, 1B, 1C tables & 1D bullets
    sub_mode: Literal["1a", "1b", "1c", "1d"] = "1a"
    for line in sec1_text.splitlines():
        stripped = line.strip()
        if stripped.startswith("### A."):
            sub_mode = "1a"
            continue
        if stripped.startswith("### B."):
            sub_mode = "1b"
            continue
        if stripped.startswith("### C."):
            sub_mode = "1c"
            continue
        if stripped.startswith("### D."):
            sub_mode = "1d"
            continue

        if sub_mode in ("1a", "1b", "1c") and stripped.startswith("| **"):
            cols = [c.strip() for c in stripped.strip("|").split("|")]
            if len(cols) < 3:
                continue
            name_en, name_bn = _split_en_bn_title(cols[0])
            if "other " in name_en.lower():
                continue

            if sub_mode == "1c":
                lang_val: Literal["bn", "en"] = (
                    "en" if cols[1].strip().lower().startswith("en") else "bn"
                )
                site_cell = cols[2]
                epaper_cell = cols[3] if len(cols) > 3 else ""
            else:
                lang_val = "en" if sub_mode == "1b" else "bn"
                site_cell = cols[1]
                epaper_cell = cols[2]

            domains = _extract_non_epaper_domains(site_cell)
            if not domains and "active web edition" in site_cell.lower():
                epaper_domains = _BACKTICK_TOKEN_RE.findall(epaper_cell)
                for ep in epaper_domains:
                    clean_ep = _bare_domain(ep)
                    if clean_ep.startswith("epaper."):
                        domains.append(clean_ep.removeprefix("epaper."))
            if not domains:
                continue

            # For Bangla/Business dailies, first domain is primary Bangla edition;
            # alternate domains like dinkaldigital.com / dailydinkal.net are fallbacks.
            primary_dom = domains[0]
            alt_doms = tuple(
                d
                for d in domains[1:]
                if not d.startswith("en.") and not d.startswith("bangla.")
            )
            default_tier = 1 if sub_mode == "1c" else 3
            _add_candidate(
                _make_national(
                    raw_name_en=name_en,
                    raw_name_bn=name_bn,
                    domain=primary_dom,
                    alt_domains=alt_doms,
                    language=lang_val,
                    default_tier=default_tier,
                )
            )
            continue

        if sub_mode == "1d" and stripped.startswith("* "):
            # Split comma/and-separated bold items in Section 1D bullets.
            for match in _BOLD_NAME_RE.finditer(stripped):
                label = match.group(1).strip()
                lower_label = label.lower()
                if lower_label.endswith(":"):
                    continue
                tail = stripped[match.end() : match.end() + 80]
                paren_match = re.match(r"^\s*\(([^)]+)\)", tail)
                paren_text = paren_match.group(1) if paren_match else ""
                paren_domains = _extract_non_epaper_domains(paren_text)

                if "bdnews24" in lower_label:
                    _add_candidate(
                        _make_national(
                            raw_name_en="bdnews24.com",
                            raw_name_bn="বিডিনিউজ২৪",
                            domain="bdnews24.com",
                            alt_domains=(),
                            language="en",
                            default_tier=1,
                        )
                    )
                    _add_candidate(
                        _make_national(
                            raw_name_en="bdnews24 Bangla",
                            raw_name_bn="বিডিনিউজ২৪ বাংলা",
                            domain="bangla.bdnews24.com",
                            alt_domains=(),
                            language="bn",
                            default_tier=1,
                        )
                    )
                    continue

                if paren_domains:
                    dom = paren_domains[0]
                    is_wire = "wire" in paren_text.lower() or dom == "bssnews.net"
                    lang_1d: Literal["bn", "en"] = "en" if dom == "bssnews.net" else "bn"
                    tier_1d = (
                        1
                        if is_wire
                        else (3 if _bare_domain(dom) in {"newsg24.com", "dhakatimes24.com"} else 2)
                    )
                    _add_candidate(
                        _make_national(
                            raw_name_en=label,
                            raw_name_bn=label,
                            domain=dom,
                            alt_domains=tuple(paren_domains[1:]),
                            language=lang_1d,
                            default_tier=tier_1d,
                        )
                    )
                    continue

                if lower_label in _NAMED_ONLINE_DOMAINS:
                    oid, n_en, n_bn, tier_val, lang_val = _NAMED_ONLINE_DOMAINS[lower_label]
                    dom = _NAMED_DOMAIN_HOSTS[oid]
                    _add_candidate(
                        _make_national(
                            raw_name_en=n_en,
                            raw_name_bn=n_bn,
                            domain=dom,
                            alt_domains=(),
                            language=lang_val,
                            default_tier=tier_val,
                        )
                    )

    # 2. Section 2: 64 District tables (only outlets with websites)
    for line in sec2_text.splitlines():
        stripped = line.strip()
        if not stripped.startswith("| **"):
            continue
        cols = [c.strip() for c in stripped.strip("|").split("|")]
        if len(cols) < 2:
            continue
        district_name = cols[0].strip("* ").strip()
        district_rec = resolve_district_record(district_name, geo_codes)
        if district_rec is None:
            raise ValueError(f"Could not resolve district '{district_name}' against geo_codes.json")

        district_id = str(district_rec["id"])
        division_id = str(district_rec["division_id"])
        items_cell = cols[1]

        for item_match in _LOCAL_ITEM_RE.finditer(items_cell):
            outlet_name = item_match.group(1).strip()
            paren_text = item_match.group(2) or ""
            domains = _extract_non_epaper_domains(paren_text)

            if not domains and "`" in paren_text:
                # Handle e-paper-only annotation such as Kushtia's epaper.dailydeshtottoh.com
                for raw_tok in _BACKTICK_TOKEN_RE.findall(paren_text):
                    bare_tok = _bare_domain(raw_tok)
                    if "." in bare_tok:
                        domains.append(
                            bare_tok.removeprefix("epaper.")
                            if bare_tok.startswith("epaper.")
                            else bare_tok
                        )

            ovr = _LOCAL_OVERRIDES_BY_NAME.get(outlet_name.lower())
            if not domains and ovr is None:
                continue

            if ovr is not None:
                oid = ovr["id"]
                name_en = ovr["name_en"]
                name_bn = ovr["name_bn"]
                primary_dom = ovr["domain"]
                alt_doms: tuple[str, ...] = ()
            else:
                oid = _slugify(outlet_name)
                name_en = outlet_name
                name_bn = outlet_name
                primary_dom = domains[0]
                alt_doms = tuple(domains[1:])

            smap, preferred = _merge_existing_hint(
                oid, primary_dom, existing_by_id, existing_by_domain
            )
            _add_candidate(
                CuratedOutletCandidate(
                    id=oid,
                    name_en=name_en,
                    name_bn=name_bn,
                    domain=primary_dom,
                    alternate_domains=alt_doms,
                    scope="local",
                    district_id=district_id,
                    division_id=division_id,
                    language="bn",
                    tier=3,
                    poll_interval_minutes=45,
                    rate_limit_rpm=6,
                    section_map=smap,
                    preferred_feed_url=preferred,
                )
            )

    return candidates


def _looks_like_html_or_gate(content: bytes) -> bool:
    head = content[:1024].lstrip().lower()
    if head.startswith(b"<!doctype html") or head.startswith(b"<html"):
        return True
    decoded = head.decode("utf-8", errors="ignore")
    return any(marker in decoded for marker in _JS_GATE_MARKERS)


def _is_valid_rss_payload(content: bytes) -> bool:
    if not content or _looks_like_html_or_gate(content):
        return False
    parsed = feedparser.parse(content)
    if not parsed.entries:
        return False
    for entry in parsed.entries[:5]:
        if entry.get("link") and entry.get("title"):
            return True
    return False


def _is_valid_sitemap_payload(content: bytes) -> bool:
    if not content or _looks_like_html_or_gate(content):
        return False
    raw = content
    if raw[:2] == b"\x1f\x8b":
        try:
            raw = gzip.decompress(raw)
        except Exception:
            return False
    try:
        root = etree.fromstring(raw)
    except Exception:
        return False
    tag = etree.QName(root.tag).localname.lower() if isinstance(root.tag, str) else ""
    if tag not in ("urlset", "sitemapindex"):
        return False
    return len(root) > 0


def _build_gnews_fallback_url(domain: str, language: Literal["bn", "en"]) -> str:
    bare = _bare_domain(domain)
    if language == "en":
        return f"https://news.google.com/rss/search?q=site:{bare}+when:3d&hl=en-US&gl=BD&ceid=BD:en"
    return f"https://news.google.com/rss/search?q=site:{bare}+when:3d&hl=bn&gl=BD&ceid=BD:bn"


def _candidate_hosts(domain: str, alternate_domains: tuple[str, ...]) -> list[str]:
    hosts: list[str] = []
    for raw in (domain, *alternate_domains):
        clean = raw.strip().lower()
        if not clean:
            continue
        bare = clean.removeprefix("www.")
        variants = [clean, f"www.{bare}", bare] if not clean.startswith("www.") else [clean, bare]
        for host in variants:
            if host not in hosts:
                hosts.append(host)
    return hosts


async def _try_fetch(client: httpx.AsyncClient, url: str) -> httpx.Response | None:
    try:
        resp = await client.get(url)
    except httpx.HTTPError:
        return None
    if resp.status_code != 200:
        return None
    final_url = str(resp.url)
    if not final_url.startswith("https://"):
        return None
    return resp


async def _probe_host_feed(
    client: httpx.AsyncClient, host: str
) -> tuple[Literal["rss", "sitemap"], str, str] | None:
    """Probe RSS then Sitemap candidate paths on a host, failing fast on unreachable hosts."""
    probe_groups: tuple[tuple[Literal["rss", "sitemap"], tuple[str, ...], Any], ...] = (
        ("rss", _RSS_CANDIDATE_PATHS, _is_valid_rss_payload),
        ("sitemap", _SITEMAP_CANDIDATE_PATHS, _is_valid_sitemap_payload),
    )
    for ftype, paths, validator in probe_groups:
        for path in paths:
            url = f"https://{host}{path}"
            try:
                resp = await client.get(url)
            except (httpx.ConnectError, httpx.TimeoutException, httpx.RemoteProtocolError):
                return None
            except httpx.HTTPError:
                continue
            final_url = str(resp.url)
            if resp.status_code == 200 and final_url.startswith("https://") and validator(
                resp.content
            ):
                final_host = (urlparse(final_url).hostname or host).lower()
                resolved_dom = final_host if final_host.endswith(_bare_domain(host)) else host
                return (ftype, final_url, resolved_dom)
    return None


async def probe_outlet_feed(
    client: httpx.AsyncClient, candidate: CuratedOutletCandidate
) -> dict[str, Any]:
    """Probe direct RSS/sitemap endpoints for a candidate, falling back to gnews_rss."""
    feed_type: Literal["rss", "sitemap", "gnews_rss"] = "gnews_rss"
    feed_url = _build_gnews_fallback_url(candidate.domain, candidate.language)
    resolved_domain = candidate.domain

    if candidate.preferred_feed_url and candidate.preferred_feed_url.startswith("https://"):
        resp = await _try_fetch(client, candidate.preferred_feed_url)
        if resp is not None:
            if _is_valid_rss_payload(resp.content):
                feed_type = "rss"
                feed_url = str(resp.url)
            elif _is_valid_sitemap_payload(resp.content):
                feed_type = "sitemap"
                feed_url = str(resp.url)

    if feed_type == "gnews_rss":
        for host in _candidate_hosts(candidate.domain, candidate.alternate_domains):
            hit = await _probe_host_feed(client, host)
            if hit is not None:
                feed_type, feed_url, resolved_domain = hit
                break

    if feed_type == "gnews_rss":
        feed_url = _build_gnews_fallback_url(resolved_domain, candidate.language)

    poll_interval = candidate.poll_interval_minutes
    if candidate.scope == "local" and feed_type == "gnews_rss":
        poll_interval = 60

    record: dict[str, Any] = {
        "id": candidate.id,
        "name_en": candidate.name_en,
        "name_bn": candidate.name_bn,
        "domain": resolved_domain,
        "feed_url": feed_url,
        "feed_type": feed_type,
        "tier": candidate.tier,
        "language": candidate.language,
        "scope": candidate.scope,
        "district_id": candidate.district_id,
        "division_id": candidate.division_id,
        "poll_interval_minutes": poll_interval,
        "rate_limit_rpm": candidate.rate_limit_rpm,
        "is_active": True,
    }
    if candidate.section_map:
        record["section_map"] = candidate.section_map
    return record


async def probe_all_outlets(
    candidates: list[CuratedOutletCandidate],
    *,
    concurrency: int = 12,
    timeout_seconds: float = 8.0,
) -> list[dict[str, Any]]:
    """Concurrently probe all curated outlet candidates with bounded semaphore."""
    sem = asyncio.Semaphore(concurrency)
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36 "
            "AparajeyoNewsBot/1.0"
        ),
        "Accept": "application/rss+xml,application/xml,text/xml,text/html;q=0.8,*/*;q=0.5",
    }

    async with httpx.AsyncClient(
        timeout=timeout_seconds,
        follow_redirects=True,
        headers=headers,
    ) as client:

        async def _run_one(cand: CuratedOutletCandidate) -> dict[str, Any]:
            async with sem:
                return await probe_outlet_feed(client, cand)

        results = await asyncio.gather(*(_run_one(c) for c in candidates))

    results.sort(
        key=lambda o: (
            0 if o["scope"] == "national" else 1,
            o.get("district_id") or "",
            o["tier"],
            o["id"],
        )
    )
    return results


async def run_probe(
    *,
    curated_path: Path = _DEFAULT_CURATED_PATH,
    outlets_path: Path = _DEFAULT_OUTLETS_PATH,
    write: bool = False,
) -> list[dict[str, Any]]:
    """Parse curatedList.md, carry over existing section_maps, probe feeds, and optionally write."""
    geo_path = settings.CONTRACT_DIR / "geo_codes.json"
    geo_codes = json.loads(geo_path.read_text(encoding="utf-8"))
    markdown_text = curated_path.read_text(encoding="utf-8")

    existing_outlets: list[dict[str, Any]] = []
    if outlets_path.is_file():
        existing_outlets = json.loads(outlets_path.read_text(encoding="utf-8"))

    candidates = parse_curated_outlets_markdown(
        markdown_text,
        geo_codes,
        existing_outlets=existing_outlets,
    )
    probed = await probe_all_outlets(candidates)

    if write:
        outlets_path.write_text(
            json.dumps(probed, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
    return probed


def main() -> None:
    """CLI entrypoint for probing curated news sources."""
    parser = argparse.ArgumentParser(
        description="Probe curated BD news outlets and build outlets.json"
    )
    parser.add_argument(
        "--curated-list",
        type=Path,
        default=_DEFAULT_CURATED_PATH,
        help="Path to curatedList.md",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=_DEFAULT_OUTLETS_PATH,
        help="Output path for outlets.json",
    )
    parser.add_argument(
        "--write",
        action="store_true",
        help="Write rebuilt outlets.json to disk (dry-run summary otherwise)",
    )
    args = parser.parse_args()

    outlets = asyncio.run(
        run_probe(
            curated_path=args.curated_list,
            outlets_path=args.output,
            write=args.write,
        )
    )
    national = [o for o in outlets if o["scope"] == "national"]
    local = [o for o in outlets if o["scope"] == "local"]
    by_type = {
        ft: sum(1 for o in outlets if o["feed_type"] == ft)
        for ft in ("rss", "sitemap", "gnews_rss")
    }
    print(
        f"Probed {len(outlets)} outlets "
        f"(national={len(national)}, local={len(local)}) -> {by_type}"
    )
    if args.write:
        print(f"Wrote {args.output}")


if __name__ == "__main__":
    main()
