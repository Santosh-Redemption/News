"""Single-source-of-truth scope filter for Aparajeyo News Intelligence Engine.

Keeps core Bangladesh factual news (`transport`, `weather_disaster`, `civic`, `crime`,
`economy`, `politics`, `education`), Bangladesh-nexus `sports`, `travel` (travel/tourism
& travel alerts), and `international` news with a clear Bangladesh nexus.

Drops `opinion`, `editorial`, `feature`, `analysis`, `health`, `entertainment` (except
Bangladesh crime/court stories), `technology`, non-Bangladesh `international`,
non-Bangladesh `sports`, casino/gambling SEO spam, job circulars, non-news sister
domains, commercial PR fluff, and junk/utility/lifestyle/trivia pages across pre-fetch
(Gate 1), post-extract (Gate 2), worker, and DB cleanup stages.
"""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import unquote, urlparse

from app.pipeline.classifier import (
    ClassificationResult,
    _extract_rss_section_tokens,
    _extract_url_section_tokens,
    classify_article,
    classify_from_url_and_sections,
    detect_content_type,
    detect_travel_alert,
)
from app.pipeline.normalize import is_junk_section_page, normalize_bangla

if TYPE_CHECKING:
    from app.db.models import NewsArticle, NewsCluster


@dataclass(frozen=True, slots=True)
class ScopeDecision:
    """Outcome of evaluating whether a candidate, article, or cluster is in scope."""

    in_scope: bool
    reason: str


_TRAVEL_SECTION_TOKENS: frozenset[str] = frozenset(
    normalize_bangla(tok).lower()
    for tok in (
        "travel",
        "tourism",
        "bhromon",
        "tour",
        "ভ্রমণ",
        "পর্যটন",
    )
)

_INTERNATIONAL_SECTION_TOKENS: frozenset[str] = frozenset(
    normalize_bangla(tok).lower()
    for tok in (
        "world",
        "international",
        "foreign",
        "global",
        "neighbour",
        "neighbours",
        "asia",
        "south-asia",
        "middle-east",
        "europe",
        "africa",
        "north-america",
        "latin-america",
        "united-states",
        "world-news",
        "আন্তর্জাতিক",
        "বিশ্ব",
    )
)

_BLOCKED_DOMAINS: tuple[str, ...] = (
    "bigganchinta.com",
    "kishoralo.com",
    "bondhushava.com",
    "haal.fashion",
    "nagorik.prothomalo.com",
    "trust.prothomalo.com",
)

_BLOCKED_URL_SECTIONS: frozenset[str] = frozenset(
    normalize_bangla(tok).lower()
    for tok in (
        "fun",
        "category",
        "tag",
        "author",
        "privacy",
        "affiliate",
        "terms",
        "contact",
        "about",
        "jobs",
        "career",
        "chakri",
    )
)

_BD_NEXUS_MARKERS: tuple[str, ...] = tuple(
    normalize_bangla(m).lower()
    for m in (
        "বাংলাদেশ",
        "বাংলাদেশি",
        "ঢাকা",
        "চট্টগ্রাম",
        "সিলেট",
        "খুলনা",
        "রাজশাহী",
        "বরিশাল",
        "রংপুর",
        "ময়মনসিংহ",
        "কক্সবাজার",
        "গাজীপুর",
        "নারায়ণগঞ্জ",
        "কুমিল্লা",
        "নরসিংদী",
        "বগুড়া",
        "যশোর",
        "সাতক্ষীরা",
        "চুয়াডাঙ্গা",
        "মৌলভীবাজার",
        "কিশোরগঞ্জ",
        "ফরিদপুর",
        "টাঙ্গাইল",
        "পাবনা",
        "দিনাজপুর",
        "নোয়াখালী",
        "ফেনী",
        "ভোলা",
        "পিরোজপুর",
        "পটুয়াখালী",
        "ঝিনাইদহ",
        "কুষ্টিয়া",
        "মেহেরপুর",
        "মাগুরা",
        "নড়াইল",
        "সুনামগঞ্জ",
        "হবিগঞ্জ",
        "ব্রাহ্মণবাড়িয়া",
        "চাঁদপুর",
        "লক্ষ্মীপুর",
        "মানিকগঞ্জ",
        "মুন্সীগঞ্জ",
        "শরীয়তপুর",
        "মাদারীপুর",
        "গোপালগঞ্জ",
        "রাজবাড়ী",
        "জামালপুর",
        "শেরপুর",
        "নেত্রকোনা",
        "সিরাজগঞ্জ",
        "নাটোর",
        "নওগাঁ",
        "চাঁপাইনবাবগঞ্জ",
        "জয়পুরহাট",
        "গাইবান্ধা",
        "কুড়িগ্রাম",
        "লালমনিরহাট",
        "নীলফামারী",
        "ঠাকুরগাঁও",
        "পঞ্চগড়",
        "ঝালকাঠি",
        "বরগুনা",
        "বাগেরহাট",
        "রোহিঙ্গা",
        "পদ্মা",
        "যমুনা",
        "বিজিবি",
        "বিসিবি",
        "র‍্যাব",
        "দুদক",
        "প্রবাসী",
        "বিমান বাংলাদেশ",
        "সেন্টমার্টিন",
        "সেন্ট মার্টিন",
        "সাজেক",
        "কুয়াকাটা",
        "সুন্দরবন",
        "বান্দরবান",
        "রাঙ্গামাটি",
        "রাঙামাটি",
        "খাগড়াছড়ি",
        "আরিচা",
        "পাটুরিয়া",
        "দৌলতদিয়া",
        "বঙ্গভবন",
        "সচিবালয়",
        "জাতীয় সংসদ",
        "বাংলাদেশ ব্যাংক",
        "বিএনপি",
        "জামায়াত",
        "আওয়ামী লীগ",
        "ছাত্রলীগ",
        "এনসিপি",
        "মুক্তিযুদ্ধ",
        "মুক্তিযোদ্ধা",
        "বিজয় দিবস",
        "শহীদ বুদ্ধিজীবী",
        "স্বাধীনতা দিবস",
        "জাতীয় স্মৃতিসৌধ",
        "বিসিএস",
        "ইউএনও",
        "ডিএমপি",
        "স্বাস্থ্য অধিদপ্তর",
        "আবহাওয়া অধিদপ্তর",
        "শেখ হাসিনা",
        "হাসিনা",
        "তারেক রহমান",
        "খালেদা জিয়া",
        "প্রধান উপদেষ্টা",
        "অন্তর্বর্তী সরকার",
        "গঙ্গার পানি",
        "গঙ্গা চুক্তি",
        "তিস্তা",
        "ফারাক্কা",
        "ঢাকা-দিল্লি",
        "বাংলাদেশ-ভারত",
        "ওয়াকার-উজ-জামান",
        "জে. ওয়াকার",
        "bangladesh",
        "bangladeshi",
        "dhaka",
        "chattogram",
        "chittagong",
        "sylhet",
        "khulna",
        "rajshahi",
        "barishal",
        "mymensingh",
        "rangpur",
        "cox's bazar",
        "coxs bazar",
        "coxs-bazar",
        "gazipur",
        "narayanganj",
        "cumilla",
        "comilla",
        "narsingdi",
        "bogura",
        "bogra",
        "jashore",
        "jessore",
        "satkhira",
        "chuadanga",
        "moulvibazar",
        "kishoreganj",
        "faridpur",
        "tangail",
        "pabna",
        "dinajpur",
        "noakhali",
        "feni",
        "bhola",
        "pirojpur",
        "patuakhali",
        "jhenaidah",
        "kushtia",
        "meherpur",
        "magura",
        "narail",
        "sunamganj",
        "habiganj",
        "brahmanbaria",
        "chandpur",
        "lakshmipur",
        "manikganj",
        "munshiganj",
        "shariatpur",
        "madaripur",
        "gopalganj",
        "rajbari",
        "jamalpur",
        "sherpur",
        "netrokona",
        "sirajganj",
        "natore",
        "naogaon",
        "chapainawabganj",
        "joypurhat",
        "gaibandha",
        "kurigram",
        "lalmonirhat",
        "nilphamari",
        "thakurgaon",
        "panchagarh",
        "jhalokati",
        "barguna",
        "bagerhat",
        "st-martin",
        "st martin",
        "saint martin",
        "sajek",
        "kuakata",
        "sundarbans",
        "bandarban",
        "rangamati",
        "khagrachhari",
        "aricha",
        "paturia",
        "rohingya",
        "padma",
        "bgb",
        "bcb",
        "biman",
        "probashi",
        "expatriate bangladeshi",
        "bangabhaban",
        "bangladesh bank",
        "bnp",
        "jamaat",
        "awami league",
        "chhatra league",
        "ncp",
        "liberation war",
        "victory day",
        "bcs",
        "dmp",
        "rab",
        "sheikh hasina",
        "tarique rahman",
        "khaleda zia",
        "chief adviser",
        "interim government",
        "ganges treaty",
        "ganges water",
        "teesta",
        "dhaka-delhi",
        "waker-uz-zaman",
    )
)

_BD_SPORTS_MARKERS: tuple[str, ...] = tuple(
    normalize_bangla(m).lower()
    for m in (
        "বিসিবি",
        "বিপিএল",
        "বাফুফে",
        "বিসিএল",
        "ডিপিএল",
        "টাইগার",
        "টাইগার্স",
        "মিরপুর",
        "শেরেবাংলা",
        "শহীদ চান্দু",
        "সাকিব",
        "তামিম",
        "মুশফিক",
        "মাহমুদউল্লাহ",
        "লিটন",
        "নাজমুল হোসেন শান্ত",
        "তাসকিন",
        "মুস্তাফিজ",
        "নাহিদ রানা",
        "তাওহিদ হৃদয়",
        "তানজিদ",
        "মেহেদী হাসান মিরাজ",
        "শামীম হোসেন",
        "হামজা চৌধুরী",
        "সাবিনা খাতুন",
        "আফিয়া আশিমা",
        "tigers",
        "bcb",
        "bpl",
        "bff",
        "shakib",
        "tamim",
        "mushfiqur",
        "mahmudullah",
        "litton",
        "shanto",
        "taskin",
        "mustafizur",
        "nahid rana",
        "towhid hridoy",
        "mehidy",
        "shamim hossain",
        "hamza choudhury",
        "mirpur",
        "sher-e-bangla",
        "afia ashima",
    )
)

_UPAZILA_COLLISION_BLOCKLIST: frozenset[str] = frozenset(
    normalize_bangla(tok).lower()
    for tok in (
        # Generic / directional words and common-word or person-name collisions
        "sadar",
        "sadar dakkhin",
        "bazar",
        "port",
        "city",
        "north",
        "south",
        "east",
        "west",
        "model",
        "kotwali",
        "new market",
        "mirpur",
        "sadarghat",
        "adarsha",
        "bandar",
        "birol",
        "tala",
        "bera",
        "bhanga",
        "bagha",
        "lama",
        "palash",
        "juri",
        "madan",
        "manda",
        "kalia",
        "ramu",
        "ruma",
        "boda",
        "itna",
        "anwara",
        "parashuram",
        "kalai",
        "সদর",
        "সদর দক্ষিণ",
        "বাজার",
        "বন্দর",
        "কোতোয়ালি",
        "কোতোয়ালী",
        "উত্তর",
        "দক্ষিণ",
        "পূর্ব",
        "পশ্চিম",
        "মডেল",
        "মিরপুর",
        "আদর্শ",
        "বিরল",
        "তালা",
        "বেড়া",
        "ভাঙ্গা",
        "ভাঙা",
        "বাঘা",
        "লামা",
        "পলাশ",
        "জুড়ী",
        "জুরি",
        "মদন",
        "মান্দা",
        "কালিয়া",
        "রামু",
        "রুমা",
        "বোদা",
        "ইটনা",
        "আনোয়ারা",
        "পরশুরাম",
        "কালাই",
        # Major Indian / Pakistani / foreign city homonyms
        "sreenagar",
        "raipur",
        "durgapur",
        "mirzapur",
        "rajarhat",
        "islampur",
        "karimganj",
        "shibpur",
        "nawabganj",
        "nababganj",
        "haripur",
        "nandigram",
        "ramgarh",
        "shajahanpur",
        "hakimpur",
        "kasba",
        "phulbari",
        "fulbari",
        "raninagar",
        "rayganj",
        "sreepur",
        "kaliganj",
        "shibganj",
        "rajnagar",
        "rajapur",
        "mohanpur",
        "daulatpur",
        "mohammadpur",
        "শ্রীনগর",
        "রায়পুর",
        "দুর্গাপুর",
        "মির্জাপুর",
        "রাজারহাট",
        "ইসলামপুর",
        "করিমগঞ্জ",
        "শিবপুর",
        "নবাবগঞ্জ",
        "হরিপুর",
        "নন্দীগ্রাম",
        "রামগড়",
        "শাজাহানপুর",
        "হাকিমপুর",
        "কসবা",
        "ফুলবাড়ী",
        "রাণীনগর",
        "রায়গঞ্জ",
        "শ্রীপুর",
        "কালীগঞ্জ",
        "কালিগঞ্জ",
        "শিবগঞ্জ",
        "রাজনগর",
        "রাজাপুর",
        "মোহনপুর",
        "দৌলতপুর",
        "মোহাম্মদপুর",
    )
)

_UPAZILA_SUFFIX_EN_RE = re.compile(
    r"\s+(?:sadar|upazila|city corporation)$",
    re.IGNORECASE,
)
_UPAZILA_SUFFIX_BN_RE = re.compile(
    r"\s+(?:সদর|উপজেলা|সিটি কর্পোরেশন|সিটি করপোরেশন)$",
    re.UNICODE,
)


def _load_bd_upazila_markers() -> tuple[str, ...]:
    """Load unambiguous Bangladesh upazila names from seed/geo_codes.json."""
    geo_path = Path(__file__).resolve().parents[2] / "seed" / "geo_codes.json"
    if not geo_path.is_file():
        return ()
    try:
        data = json.loads(geo_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return ()

    seen: set[str] = set()
    markers: list[str] = []
    for row in data.get("upazilas", ()):
        for key, suffix_re in (
            ("name_bn", _UPAZILA_SUFFIX_BN_RE),
            ("name_en", _UPAZILA_SUFFIX_EN_RE),
        ):
            raw = row.get(key)
            if not isinstance(raw, str):
                continue
            cleaned = suffix_re.sub("", normalize_bangla(raw).strip().lower()).strip()
            if len(cleaned) < 4 or cleaned in _UPAZILA_COLLISION_BLOCKLIST or cleaned in seen:
                continue
            seen.add(cleaned)
            markers.append(cleaned)
    return tuple(markers)


_ALL_BD_NEXUS_MARKERS: tuple[str, ...] = tuple(
    dict.fromkeys((*_BD_NEXUS_MARKERS, *_load_bd_upazila_markers()))
)

_ASCII_BD_MARKERS = tuple(m for m in _ALL_BD_NEXUS_MARKERS if m.isascii())
_BN_BD_MARKERS = tuple(m for m in _ALL_BD_NEXUS_MARKERS if not m.isascii())

_BD_ASCII_RE = re.compile(
    r"(?<![a-z0-9])(?:" + "|".join(re.escape(m) for m in _ASCII_BD_MARKERS) + r")(?![a-z0-9])",
    re.IGNORECASE,
)
_BD_BN_RE = re.compile(
    r"(?<![\u0980-\u09FF])(?:" + "|".join(re.escape(m) for m in _BN_BD_MARKERS) + r")",
    re.UNICODE,
)

_ASCII_BD_SPORTS_MARKERS = tuple(m for m in _BD_SPORTS_MARKERS if m.isascii())
_BN_BD_SPORTS_MARKERS = tuple(m for m in _BD_SPORTS_MARKERS if not m.isascii())

_BD_SPORTS_ASCII_RE = re.compile(
    r"(?<![a-z0-9])(?:"
    + "|".join(re.escape(m) for m in _ASCII_BD_SPORTS_MARKERS)
    + r")(?![a-z0-9])",
    re.IGNORECASE,
)
_BD_SPORTS_BN_RE = re.compile(
    r"(?<![\u0980-\u09FF])(?:" + "|".join(re.escape(m) for m in _BN_BD_SPORTS_MARKERS) + r")",
    re.UNICODE,
)

_FOREIGN_SUBJECT_TITLE_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:"
        r"ট্রাম্প|পুতিন|জেলেনস্কি|নেতানিয়াহু|নেতানিয়াহু|আইজেনকোট|বাইডেন|নরেন্দ্র\s+মোদি|"
        r"শুভেন্দু|কিম\s+জং|কিমের|ইউক্রেন|রাশিয়া|রাশিয়া|ক্রেমলিন|ইসরায়েল|ইসরাইল|গাজা|"
        r"ইরান|ইয়েমেন|হুতি|রিয়াদ|জেদ্দা|সৌদি|সউদী|বেলুচিস্তান|পশ্চিমবঙ্গ|"
        r"ভারত|ভারতীয়|চীন|চীনা|পাকিস্তান|মিয়ানমার|মায়ানমার|আমেরিকা|আমেরিকান|মার্কিন|"
        r"ব্রিটেন|ব্রিটিশ|দার্জিলিং|হরমুজ|আইপিএল|"
        r"যুক্তরাষ্ট্র|যুক্তরাজ্য|ইংল্যান্ড|ফ্রান্স|জার্মানি|ব্রাজিল|টেক্সাস|আর্জেন্টিনা|"
        r"মরক্কো|স্পেন|অস্ট্রেলিয়া|দক্ষিণ\s+আফ্রিকা|আফগানিস্তান|সিরিয়া|লেবানন|"
        r"পেন্টাগন|হোয়াইট\s+হাউস|নাসা|স্পেসএক্স|এনভিডিয়া|জি-?২০|"
        r"বার্মিংহাম|বামিংহাম|লন্ডন|নিউইয়র্ক|মস্কো|ওয়াশিংটন|প্যারিস|বার্লিন|বেইজিং|টোকিও|তেহরান|"
        r"কলকাতা|মুম্বাই|দিল্লি"
        r")(?:ের|ে|কে|তে|য়ে|য়|র|ও)?(?![\u0980-\u09FF])"
        r"|\b(?:"
        r"trump|putin|zelenskyy|zelensky|netanyahu|eisenkot|biden|modi|kim\s+jong|"
        r"ukraine|russia|kremlin|israel|gaza|iran|yemen|houthi|riyadh|jeddah|"
        r"saudi(?:\s+arabia)?|balochistan|west\s+bengal|uk\s+inflation|"
        r"india|indian|china|chinese|pakistan|myanmar|united\s+states|america|american|"
        r"britain|british|darjeeling|hormuz|us-(?:iran|china|israel|russia|ukraine|pakistan|india)|"
        r"bank\s+of\s+england|federal\s+reserve|spacex|nasa|nvidia|stonehenge|"
        r"cape\s+verde|afghanistan|syria|lebanon|united\s+kingdom|germany|"
        r"france|spain|brazil|texas|australia|south\s+africa|argentina|morocco|g-?20"
        r")\b"
        r"|(?-i:\b(?:U\.S\.(?!-?Bangla)|US(?!-?Bangla)|U\.K\.|UK|IPL)(?![A-Za-z0-9_]))"
    ),
    re.IGNORECASE | re.UNICODE,
)

_GAMBLING_SPAM_RE = re.compile(
    normalize_bangla(
        r"(?:\b(?:casino\s+review|online\s+casino|playing\s+from\s+a\s+phone|"
        r"1xbet|melbet|mostbet|dragon\s+money|slot\s+game|betting\s+app|jackpot\s+bonus)\b|"
        r"ক্যাসিনো\s+অ্যাপ|বেটিং\s+অ্যাপ)"
    ),
    re.IGNORECASE | re.UNICODE,
)

_GAMBLING_ENFORCEMENT_RE = re.compile(
    normalize_bangla(
        r"(?:\b(?:arrest(?:ed)?|police|raid(?:ed)?|ban(?:ned)?|detain(?:ed)?|court|case|illegal|crackdown)\b|"
        r"গ্রেফতার|গ্রেপ্তার|আটক|অভিযান|মামলা|পুলিশ|র‍্যাব|নিষিদ্ধ)"
    ),
    re.IGNORECASE | re.UNICODE,
)

_JOB_CIRCULAR_RE = re.compile(
    normalize_bangla(
        r"(?:^\s*নিয়োগ\s+বিজ্ঞপ্তি\s*$|"
        r"নিয়োগ\s+বিজ্ঞপ্তি|"
        r"অভিজ্ঞতা\s+ছাড়াই|"
        r"লাগবে\s+না\s+অভিজ্ঞতা|"
        r"বয়সসীমা|"
        r"স্নাতক\s+পাসে|"
        r"পদে\s+(?:একাধিক\s+)?(?:জনবল\s+)?নিয়োগ|"
        r"জনবল\s+নিয়োগ|"
        r"অফিসার\s+নিয়োগ|"
        r"নিয়োগ\s+দেবে|"
        r"ম্যানেজার\s+নেবে|"
        r"চাকরি\s+দেবে|"
        r"চাকরির\s+সুযোগ|"
        r"আবেদন\s+অনলাইনে|"
        r"\b(?:job\s+circular|announces\s+recruitment\s+for|trainee\s+engineering\s+officers|walk-in\s+interview)\b)"
    ),
    re.IGNORECASE | re.UNICODE,
)

_BARE_JOB_CIRCULAR_RE = re.compile(
    normalize_bangla(r"^\s*নিয়োগ\s+বিজ্ঞপ্তি\s*$"),
    re.UNICODE,
)

_GOVT_EMPLOYMENT_POLICY_RE = re.compile(
    normalize_bangla(
        r"(?:সরকার|মন্ত্রণালয়|মন্ত্রী|প্রতিমন্ত্রী|বিসিএস|পিএসসি|\b(?:government|ministry|minister|bcs|psc)\b)"
    ),
    re.IGNORECASE | re.UNICODE,
)

_JOB_CONTROVERSY_EXEMPT_RE = re.compile(
    normalize_bangla(
        r"(?:অভিযোগে|বাদ|বাতিল|স্থগিত|তদন্ত|দুর্নীতি|জালিয়াতি|প্রক্রিয়া\s+থেকে)"
    ),
    re.IGNORECASE | re.UNICODE,
)

_TRAVEL_TITLE_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:পর্যটন|ভ্রমণ|পর্যটক|সেন্টমার্টিন|সাজেক|কুয়াকাটা)"
        r"|\b(?:tourism|tourist|tourists|travel\s+advisory|travel\s+guide|traveler|traveller)\b"
    ),
    re.IGNORECASE | re.UNICODE,
)

_OFF_SCOPE_TITLE_RE = re.compile(
    normalize_bangla(
        r"(?:"
        r"ক্যানসারের\s+ঝুঁকি\s+কমায়|"
        r"রোগ\s+প্রতিরোধ|"
        r"ওজন\s+কমাতে|"
        r"ত্বকের\s+যত্ন|"
        r"চুল\s+পড়া|"
        r"যেসব\s+খাবার|"
        r"খাওয়ার\s+উপকারিতা|"
        r"লক্ষণ\s+দেখলে\s+সতর্ক|"
        r"পায়ে\s+দুর্গন্ধ|"
        r"সুস্থ\s+থাকতে|"
        r"হেলথ\s+টিপস|"
        r"স্বাস্থ্য\s+টিপস|"
        r"সবুজ\s+রঙের\s+আলু|"
        r"শরীরে\s+কী\s+হচ্ছে|"
        r"নেপথ্যে\s+কাজ\s+করছে\s+কোন\s+বিজ্ঞান|"
        r"কাঁচ\s+কি\s+সবসময়ই\s+স্বচ্ছ|"
        r"হাজার\s+বছরের\s+পুরোনো|"
        r"রিপলি.{0,3}স\s+বিলিভ\s+ইট\s+অর\s+নট|"
        r"আজকের\s+রাশিফল|"
        r"(?<![\u0980-\u09FF])রাশিফল(?![\u0980-\u09FF])|"
        r"নামাজের\s+সময়সূচি|"
        r"সেহরি-?ইফতারের.*সময়সূচি|"
        r"ইফতারের\s+সময়সূচি|"
        r"রান্নার\s+রেসিপি|"
        r"(?<![\u0980-\u09FF])রেসিপি(?![\u0980-\u09FF])|"
        r"অ্যাপ\s+স্টোর\s+অ্যাওয়ার্ডস|"
        r"মুছে\s+ফেলার\s+সহজ\s+উপায়|"
        r"ফোন\s+ঘাঁটার\s+অভ্যাস|"
        r"হোয়াটসঅ্যাপ\s+অ্যাকাউন্ট|"
        r"ব্যান\s+হতে\s+পারে\s+আপনার|"
        r"ফেরত\s+আনবেন\s+যেভাবে|"
        r"ফেসবুক-ইনস্টাগ্রাম\s+পোস্ট-রিলস|"
        r"বিয়ের\s+ছবি|"
        r"ট্রেলারে\s+খলনায়ক|"
        r"একতা\s+কাপুর|"
        r"ভাইরাল\s+ভিডিও|"
        r"\bhealth\s+tips\b|"
        r"\bweight\s+loss\b|"
        r"\bskin\s+care\b|"
        r"\bviral\s+video\b|"
        r"\bbelieve\s+it\s+or\s+not\b|"
        r"\bsupermarket\s+shop\s+you\b|"
        r"\bdate\s+palm\s+juice\b|"
        r"\brevisiting\s+.+\s+in\s+'"
        r")"
    ),
    re.IGNORECASE | re.UNICODE,
)

_PR_FLUFF_RE = re.compile(
    normalize_bangla(
        r"(?:কিডস\s+টাইম\s+ফেয়ার|\bwinter\s+fiesta\b|কিস্তিতে.*ওষুধ|"
        r"নির্বাহী\s+সম্পাদক\s+হলেন|লিডারশিপ\s+ট্রেনিং\s+কর্মশালা|"
        r"বিজ্ঞাপন\s+খাতের\s+পেশাজীবীদের\s+কর্মশালা|অ্যালামনাইয়ের\s+পুনর্মিলনী|"
        r"অভিষেক\s+অনুষ্ঠান|নবীনবরণ|প্রীতি\s+ম্যাচ|"
        r"ক্রীড়া\s+উৎসব|ক্রীড়া\s+প্রতিযোগিতা|বার্ষিক\s+ক্রীড়া)"
    ),
    re.IGNORECASE | re.UNICODE,
)

_CIVIC_OBSERVANCE_EXEMPT_RE = re.compile(
    normalize_bangla(
        r"(?:বিজয়\s+দিবস|বিজয়ের\s+দিন|মুক্তিযুদ্ধ|মুক্তিযোদ্ধা|শহীদ\s+বুদ্ধিজীবী|"
        r"স্বাধীনতা\s+দিবস|মাতৃভাষা\s+দিবস|স্মৃতিসৌধ|বঙ্গভবন|প্রধানমন্ত্রী|রাষ্ট্রপতি|"
        r"শিক্ষা\s+কার্যক্রমের\s+উদ্বোধন|"
        r"\b(?:victory\s+day|liberation\s+war|martyr|independence\s+day|"
        r"chief\s+justice|prime\s+minister|president)\b)"
    ),
    re.IGNORECASE | re.UNICODE,
)

_DEFENSE_SECURITY_RE = re.compile(
    normalize_bangla(
        r"(?:ইউএভি|ড্রোন|সামরিক|সীমান্ত|ক্ষেপণাস্ত্র|সেনাবাহিনী|"
        r"\b(?:uav|drone|military|border|missile|defence|defense)\b)"
    ),
    re.IGNORECASE | re.UNICODE,
)

_CRIME_COURT_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:আদালত|আদালতের|কারাগার|কারাগারে|গ্রেফতার|গ্রেপ্তার|আটক|মামলা|হত্যা|"
        r"ধর্ষণ|হামলা|রিমান্ড|জামিন|রায়|পুলিশ|র‍্যাব)(?![\u0980-\u09FF])"
        r"|\b(?:court|jail|prison|arrest(?:ed)?|detain(?:ed)?|murder|case|bail|verdict|remand|police)\b"
    ),
    re.IGNORECASE | re.UNICODE,
)

_BD_HEALTH_HAZARD_EXEMPT_RE = re.compile(
    normalize_bangla(
        r"(?:"
        r"মৃত্যু|নিহত|আহত|দগ্ধ|অগ্নিদগ্ধ|বিস্ফোরণ|অগ্নিকাণ্ড|আগুন|কারখানা|চুল্লি|ভবন\s*ধস|"
        r"ডেঙ্গু|নিপাহ|(?<![\u0980-\u09FF])(?:হাম|হামের)(?![\u0980-\u09FF])|"
        r"কলেরা|ম্যালেরিয়া|চিকুনগুনিয়া|ডায়রিয়া|অ্যানথ্রাক্স|মহামারি|প্রাদুর্ভাব|"
        r"হাসপাতাল.{0,30}(?:সংকট|অব্যবস্থাপনা|বন্ধ|বিকল|হামলা|আগুন|ভাঙচুর|শয্যা\s*সংকট)|"
        r"অক্সিজেন\s*সংকট|আইসিইউ\s*সংকট|চিকিৎসক\s*সংকট|স্বাস্থ্য\s*সংকট|রোগীর?\s*চাপ|"
        r"বায়ু\s*দূষণ|বাতাস\s*(?:বিপজ্জনক|অস্বাস্থ্যকর|দূষিত|অত্যন্ত\s*দূষিত|ঝুঁকিপূর্ণ)|"
        r"দূষিত\s*শহর|এয়ার\s*কোয়ালিটি|একিউআই|"
        r"\b(?:killed|dead|deaths?|died|burn(?:ed|s)?|furnace|explosion|blast|factory|"
        r"collapse|casualties|victims?|dengue|nipah|measles|cholera|malaria|chikungunya|"
        r"diarrh(?:oe|e)a|anthrax|epidemic|outbreak|oxygen\s+shortage|icu\s+shortage|"
        r"hospital\s+(?:crisis|shortage|fire|closed|shutdown|attack|overwhelmed|overload)|"
        r"health\s+crisis|medical\s+emergency|aqi|air\s+quality|hazardous\s+air|"
        r"toxic\s+air|most\s+polluted\s+cit(?:y|ies)|air\s+pollution|pm2\.5)\b"
        r")"
    ),
    re.IGNORECASE | re.UNICODE,
)

_DROPPED_SUBCATEGORIES = frozenset({"entertainment", "technology"})


def _section_tokens(
    url: str | None,
    rss_categories: Sequence[str] | None,
) -> list[str]:
    tokens: list[str] = []
    if url:
        tokens.extend(_extract_url_section_tokens(url))
    if rss_categories:
        tokens.extend(_extract_rss_section_tokens(rss_categories))
    return tokens


def _url_slug_text(url: str | None) -> str:
    if not url:
        return ""
    parsed = urlparse(url.strip())
    if (parsed.hostname or "").lower() == "news.google.com":
        return ""
    return normalize_bangla(unquote(parsed.path)).replace("-", " ").replace("_", " ").lower()


def _is_blocked_domain(url: str | None) -> bool:
    if not url:
        return False
    host = (urlparse(url.strip()).hostname or "").lower()
    if not host:
        return False
    return any(host == dom or host.endswith(f".{dom}") for dom in _BLOCKED_DOMAINS)


def _blocked_url_section_reason(url: str | None) -> str | None:
    if not url:
        return None
    parsed = urlparse(url.strip())
    host = (parsed.hostname or "").lower()
    if host == "news.google.com":
        return None
    path_lower = normalize_bangla(unquote(parsed.path)).lower()
    if "job-circular" in path_lower:
        return "off_scope:job_circular"
    tokens = _extract_url_section_tokens(url)
    for tok in tokens:
        if tok in _BLOCKED_URL_SECTIONS:
            if tok in (
                "category",
                "tag",
                "author",
                "privacy",
                "affiliate",
                "terms",
                "contact",
                "about",
            ):
                return "junk_section_page"
            if tok in ("jobs", "career", "chakri"):
                return "off_scope:job_circular"
            return "section:off_scope"
    return None


def _has_bangladesh_nexus(
    title: str,
    body: str = "",
    *,
    url: str | None = None,
) -> bool:
    """Return True when text or URL slug mentions Bangladesh entities/places."""
    combined = normalize_bangla(f"{title}\n{body}\n{_url_slug_text(url)}").lower()
    if not combined:
        return False
    return bool(_BD_ASCII_RE.search(combined) or _BD_BN_RE.search(combined))


def _has_bangladesh_sports_nexus(
    title: str,
    body: str = "",
    *,
    url: str | None = None,
) -> bool:
    """Return True when a sports story has a Bangladesh team/player/venue/board nexus."""
    if _has_bangladesh_nexus(title, body, url=url):
        return True
    combined = normalize_bangla(f"{title}\n{body}\n{_url_slug_text(url)}").lower()
    if not combined:
        return False
    return bool(_BD_SPORTS_ASCII_RE.search(combined) or _BD_SPORTS_BN_RE.search(combined))


def has_foreign_subject_title(title: str) -> bool:
    """Return True when headline explicitly centers on a foreign country, leader, or agency."""
    title_norm = normalize_bangla(title or "")
    if not title_norm:
        return False
    return bool(_FOREIGN_SUBJECT_TITLE_RE.search(title_norm))


def _is_gambling_spam(title: str, body: str = "") -> bool:
    t_norm = normalize_bangla(title or "")
    if not t_norm or not _GAMBLING_SPAM_RE.search(t_norm):
        return False
    combined = normalize_bangla(f"{title}\n{body[:400]}")
    return not bool(_GAMBLING_ENFORCEMENT_RE.search(combined))


def _is_job_circular(title: str, url: str | None = None) -> bool:
    t_norm = normalize_bangla(title or "")
    if not t_norm:
        return False
    if _BARE_JOB_CIRCULAR_RE.search(t_norm):
        return True
    if _JOB_CIRCULAR_RE.search(t_norm):
        if _GOVT_EMPLOYMENT_POLICY_RE.search(t_norm) or _JOB_CONTROVERSY_EXEMPT_RE.search(t_norm):
            return False
        return True
    if url and "job-circular" in normalize_bangla(unquote(url)).lower():
        return True
    return False


def _is_pr_fluff(title: str) -> bool:
    t_norm = normalize_bangla(title or "")
    if not t_norm or not _PR_FLUFF_RE.search(t_norm):
        return False
    return not bool(_CIVIC_OBSERVANCE_EXEMPT_RE.search(t_norm))


def _is_bd_crime_story(title: str, body: str = "", *, url: str | None = None) -> bool:
    t_norm = normalize_bangla(title or "")
    if not t_norm or not _CRIME_COURT_RE.search(t_norm):
        return False
    if has_foreign_subject_title(title) and not _has_bangladesh_nexus(title, body, url=url):
        return False
    # Keep domestic celebrity crime/court stories when there is a BD nexus (or no foreign subject)
    if _has_bangladesh_nexus(title, body, url=url):
        return True
    return False


def _is_bd_defense_security_story(
    title: str, body: str = "", *, url: str | None = None
) -> bool:
    """Return True when a tech-tagged headline covers Bangladesh defense or border security."""
    t_norm = normalize_bangla(title or "")
    if not t_norm or not _DEFENSE_SECURITY_RE.search(t_norm):
        return False
    return _has_bangladesh_nexus(title, body, url=url)


_HEALTH_ADVICE_TITLE_RE = re.compile(
    normalize_bangla(
        r"(?:চিকিৎসা\s+টিপস|উপকারিতা|ডায়েট|ওজন\s+কমাতে|ত্বকের\s+যত্ন|ভিটামিন|"
        r"রোগ\s+প্রতিরোধ|"
        r"\b(?:health\s+tips|benefits\s+of|weight\s+loss|diet|skin\s+care)\b)"
    ),
    re.IGNORECASE | re.UNICODE,
)

_POLITICAL_CIVIC_TITLE_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:"
        r"প্রধানমন্ত্রী|মন্ত্রী|উপদেষ্টা|আমীর|চেয়ারম্যান|মহাসচিব|এমপি|সংসদ|"
        r"বিএনপি|জামায়াত|হেফাজত|আওয়ামী\s+লীগ|ঐক্যবদ্ধ|সমাবেশ|বিক্ষোভ"
        r")(?![\u0980-\u09FF])"
        r"|\b(?:prime\s+minister|minister|adviser|bnp|jamaat|hefazat|awami\s+league)\b"
    ),
    re.IGNORECASE | re.UNICODE,
)


def _is_political_or_civic_not_health(title: str) -> bool:
    """Exempt political/civic news misclassified as health due to titles like 'ডাঃ' or 'হাসপাতালে'."""
    t_norm = normalize_bangla(title or "")
    if not t_norm:
        return False
    if has_foreign_subject_title(title):
        return False
    if _OFF_SCOPE_TITLE_RE.search(t_norm) or _HEALTH_ADVICE_TITLE_RE.search(t_norm):
        return False
    return bool(_POLITICAL_CIVIC_TITLE_RE.search(t_norm))


def _is_bd_public_health_or_hazard_story(
    title: str, body: str = "", *, url: str | None = None
) -> bool:
    """Return True for BD casualties, explosions, epidemics, hospital crises, or bad AQI."""
    t_norm = normalize_bangla(title or "")
    if not t_norm or _OFF_SCOPE_TITLE_RE.search(t_norm):
        return False
    if not _BD_HEALTH_HAZARD_EXEMPT_RE.search(t_norm):
        return False
    return _has_bangladesh_nexus(title, body, url=url)


def _is_dropped_subcategory_exempt(
    subcategory: str | None,
    title: str,
    body: str = "",
    *,
    url: str | None = None,
) -> bool:
    """Return True when a dropped-subcategory item qualifies for a mission exemption."""
    if subcategory == "entertainment":
        return _is_bd_crime_story(title, body, url=url)
    if subcategory == "technology":
        return _is_bd_defense_security_story(title, body, url=url)
    return False


def _url_has_international_section(
    url: str | None,
    rss_categories: Sequence[str] | None = None,
    outlet_id: str | None = None,
) -> bool:
    """Return True if URL path or RSS tags explicitly point to an international/world section."""
    if url or rss_categories:
        _, sec_sub, _ = classify_from_url_and_sections(
            url, rss_categories, outlet_id=outlet_id
        )
        if sec_sub == "international":
            return True
    tokens = _section_tokens(url, rss_categories)
    return any(tok in _INTERNATIONAL_SECTION_TOKENS for tok in tokens)


def is_foreign_subject_article(
    title: str,
    *,
    url: str | None = None,
    rss_categories: Sequence[str] | None = None,
    outlet_id: str | None = None,
) -> bool:
    """Return True if an article's headline/section indicates an international/foreign subject."""
    return has_foreign_subject_title(title) or _url_has_international_section(
        url, rss_categories, outlet_id=outlet_id
    )


def _is_travel_signal(
    title: str,
    body: str = "",
    *,
    url: str | None = None,
    rss_categories: Sequence[str] | None = None,
    outlet_id: str | None = None,
    classification: ClassificationResult | None = None,
) -> bool:
    """Return True if item is travel-related (travel alert, travel section, or tourism cue)."""
    if classification is not None and (
        classification.is_travel_alert or classification.subcategory == "travel"
    ):
        return True
    if url or rss_categories:
        _, sec_sub, _ = classify_from_url_and_sections(
            url, rss_categories, outlet_id=outlet_id
        )
        if sec_sub == "travel":
            return True
    tokens = _section_tokens(url, rss_categories)
    if any(tok in _TRAVEL_SECTION_TOKENS for tok in tokens):
        return True
    if detect_travel_alert(title, body):
        return True
    title_norm = normalize_bangla(title)
    return bool(title_norm and _TRAVEL_TITLE_RE.search(title_norm))


def check_candidate_scope(
    url: str,
    title: str = "",
    rss_categories: Sequence[str] | None = None,
    outlet_id: str | None = None,
) -> ScopeDecision:
    """Gate 1 pre-fetch scope check using feed URL, RSS categories, and feed headline."""
    sec_cat, sec_sub, sec_ct = classify_from_url_and_sections(
        url, rss_categories, outlet_id=outlet_id
    )
    if sec_ct in ("opinion", "editorial"):
        return ScopeDecision(False, f"content_type:{sec_ct}")

    if detect_travel_alert(title, ""):
        if _has_bangladesh_nexus(title, "", url=url):
            return ScopeDecision(True, "travel")
        return ScopeDecision(False, "travel:non_bd")

    if _is_travel_signal(
        title,
        "",
        url=url,
        rss_categories=rss_categories,
        outlet_id=outlet_id,
    ):
        if _has_bangladesh_nexus(title, "", url=url):
            return ScopeDecision(True, "travel")
        return ScopeDecision(False, "travel:non_bd")

    if sec_ct in ("feature", "analysis"):
        return ScopeDecision(False, f"content_type:{sec_ct}")

    if _is_blocked_domain(url):
        return ScopeDecision(False, "domain:off_scope")

    blocked_sec_reason = _blocked_url_section_reason(url)
    if blocked_sec_reason is not None:
        return ScopeDecision(False, blocked_sec_reason)

    if sec_sub == "sports":
        if _has_bangladesh_sports_nexus(title, "", url=url):
            return ScopeDecision(True, "sports")
        return ScopeDecision(False, "sports:non_bd")

    if sec_cat == "health":
        return ScopeDecision(False, "section:health")

    if sec_sub in _DROPPED_SUBCATEGORIES and not _is_dropped_subcategory_exempt(
        sec_sub, title, "", url=url
    ):
        return ScopeDecision(False, f"section:{sec_sub}")

    if sec_sub == "international" or _url_has_international_section(
        url, rss_categories, outlet_id=outlet_id
    ):
        if _has_bangladesh_nexus(title, "", url=url):
            return ScopeDecision(True, "international_bd_nexus")
        return ScopeDecision(False, "section:international_non_bd")

    if title.strip():
        if is_junk_section_page(title, ""):
            return ScopeDecision(False, "junk_section_page")
        if _is_gambling_spam(title):
            return ScopeDecision(False, "spam:gambling")
        if _is_job_circular(title, url=url):
            return ScopeDecision(False, "off_scope:job_circular")
        ct = detect_content_type(
            title, "", url=url, rss_categories=rss_categories, outlet_id=outlet_id
        )
        if ct != "news":
            return ScopeDecision(False, f"content_type:{ct}")
        if _OFF_SCOPE_TITLE_RE.search(normalize_bangla(title)):
            return ScopeDecision(False, "title:off_scope")
        if _is_pr_fluff(title):
            return ScopeDecision(False, "off_scope:pr_event")
        cls_title = classify_article(
            title, "", url=url, rss_categories=rss_categories, outlet_id=outlet_id
        )
        if cls_title.subcategory == "sports":
            if _has_bangladesh_sports_nexus(title, "", url=url):
                return ScopeDecision(True, "sports")
            return ScopeDecision(False, "sports:non_bd")
        if cls_title.subcategory == "entertainment" and not _is_bd_crime_story(
            title, "", url=url
        ):
            return ScopeDecision(False, "subcategory:entertainment")
        if has_foreign_subject_title(title) and not _has_bangladesh_nexus(
            title, "", url=url
        ):
            return ScopeDecision(False, "international:non_bd")

    return ScopeDecision(True, "in_scope")


def check_article_scope(
    title: str,
    body: str,
    *,
    url: str | None = None,
    rss_categories: Sequence[str] | None = None,
    outlet_id: str | None = None,
    classification: ClassificationResult | None = None,
) -> ScopeDecision:
    """Gate 2 / worker post-extraction scope check over full headline, body, URL, and RSS."""
    if is_junk_section_page(title, body):
        return ScopeDecision(False, "junk_section_page")

    cls_res = classification or classify_article(
        title,
        body,
        url=url,
        rss_categories=rss_categories,
        outlet_id=outlet_id,
    )

    if cls_res.content_type in ("opinion", "editorial"):
        return ScopeDecision(False, f"content_type:{cls_res.content_type}")

    if cls_res.is_travel_alert or detect_travel_alert(title, body):
        if _has_bangladesh_nexus(title, body, url=url):
            return ScopeDecision(True, "travel")
        return ScopeDecision(False, "travel:non_bd")

    if _is_travel_signal(
        title,
        body,
        url=url,
        rss_categories=rss_categories,
        outlet_id=outlet_id,
        classification=cls_res,
    ):
        if _has_bangladesh_nexus(title, body, url=url):
            return ScopeDecision(True, "travel")
        return ScopeDecision(False, "travel:non_bd")

    if cls_res.content_type != "news":
        return ScopeDecision(False, f"content_type:{cls_res.content_type}")

    if _is_blocked_domain(url):
        return ScopeDecision(False, "domain:off_scope")

    blocked_sec_reason = _blocked_url_section_reason(url)
    if blocked_sec_reason is not None:
        return ScopeDecision(False, blocked_sec_reason)

    if _is_gambling_spam(title, body):
        return ScopeDecision(False, "spam:gambling")

    if _is_job_circular(title, url=url):
        return ScopeDecision(False, "off_scope:job_circular")

    if cls_res.subcategory == "sports":
        if _has_bangladesh_sports_nexus(title, body, url=url):
            return ScopeDecision(True, "sports")
        return ScopeDecision(False, "sports:non_bd")

    sec_cat, sec_sub, _ = classify_from_url_and_sections(
        url, rss_categories, outlet_id=outlet_id
    )
    if sec_cat == "health" and not _is_bd_public_health_or_hazard_story(
        title, body, url=url
    ):
        return ScopeDecision(False, "section:health")
    if sec_sub in _DROPPED_SUBCATEGORIES and not _is_dropped_subcategory_exempt(
        sec_sub, title, body, url=url
    ):
        return ScopeDecision(False, f"section:{sec_sub}")
    if (
        sec_sub == "international"
        or _url_has_international_section(url, rss_categories, outlet_id=outlet_id)
    ) and not _has_bangladesh_nexus(title, body, url=url):
        return ScopeDecision(False, "section:international_non_bd")

    if (
        cls_res.category == "health"
        and not _is_bd_public_health_or_hazard_story(title, body, url=url)
        and not _is_political_or_civic_not_health(title)
    ):
        return ScopeDecision(False, "category:health")
    if (
        cls_res.subcategory in _DROPPED_SUBCATEGORIES
        and not _is_dropped_subcategory_exempt(
            cls_res.subcategory, title, body, url=url
        )
    ):
        return ScopeDecision(False, f"subcategory:{cls_res.subcategory}")
    if cls_res.subcategory == "international" and not _has_bangladesh_nexus(
        title, body, url=url
    ):
        return ScopeDecision(False, "subcategory:international_non_bd")

    if _OFF_SCOPE_TITLE_RE.search(normalize_bangla(title)):
        return ScopeDecision(False, "title:off_scope")

    if _is_pr_fluff(title):
        return ScopeDecision(False, "off_scope:pr_event")

    if has_foreign_subject_title(title) and not _has_bangladesh_nexus(
        title, body, url=url
    ):
        return ScopeDecision(False, "international:non_bd")

    if title.strip():
        cls_title = classify_article(
            title,
            "",
            url=url,
            rss_categories=rss_categories,
            outlet_id=outlet_id,
        )
        if cls_title.subcategory == "sports":
            if _has_bangladesh_sports_nexus(title, body, url=url):
                return ScopeDecision(True, "sports")
            return ScopeDecision(False, "sports:non_bd")
        if cls_title.subcategory == "entertainment" and not _is_bd_crime_story(
            title, body, url=url
        ):
            return ScopeDecision(False, "subcategory:entertainment")

    return ScopeDecision(True, "in_scope")


def check_cluster_scope(
    cluster: NewsCluster,
    *,
    articles: Sequence[NewsArticle] = (),
) -> ScopeDecision:
    """Evaluate an existing DB cluster (and its articles) for scope cleanup."""
    if cluster.content_type in ("opinion", "editorial"):
        return ScopeDecision(False, f"content_type:{cluster.content_type}")

    headlines = f"{cluster.headline_en or ''}\n{cluster.headline_bn or ''}".strip()
    summaries = f"{cluster.summary_en or ''}\n{cluster.summary_bn or ''}".strip()
    headline_primary = (cluster.headline_en or cluster.headline_bn or "").strip()

    if cluster.is_travel_alert or detect_travel_alert(headlines, summaries):
        has_bd = _has_bangladesh_nexus(headlines, summaries) or any(
            _has_bangladesh_nexus(art.title, (art.body or "").strip(), url=art.url)
            for art in articles
        )
        if has_bd:
            return ScopeDecision(True, "travel")
        return ScopeDecision(False, "travel:non_bd")

    if cluster.subcategory == "travel" or _is_travel_signal(headlines, summaries):
        has_bd = _has_bangladesh_nexus(headlines, summaries) or any(
            _has_bangladesh_nexus(art.title, (art.body or "").strip(), url=art.url)
            for art in articles
        )
        if has_bd:
            return ScopeDecision(True, "travel")
        return ScopeDecision(False, "travel:non_bd")

    if cluster.content_type != "news":
        return ScopeDecision(False, f"content_type:{cluster.content_type}")

    if articles:
        if all(_is_blocked_domain(art.url) for art in articles):
            return ScopeDecision(False, "domain:off_scope")
        blocked_reasons = [
            reason
            for art in articles
            if (reason := _blocked_url_section_reason(art.url)) is not None
        ]
        if len(blocked_reasons) == len(articles):
            return ScopeDecision(False, blocked_reasons[0])

    if headlines and is_junk_section_page(headlines, summaries):
        return ScopeDecision(False, "junk_section_page")
    if headline_primary and is_junk_section_page(headline_primary, summaries):
        return ScopeDecision(False, "junk_section_page")

    if _is_gambling_spam(headlines, summaries):
        return ScopeDecision(False, "spam:gambling")

    member_urls = " ".join(art.url or "" for art in articles)
    if _is_job_circular(headline_primary or headlines, url=member_urls):
        return ScopeDecision(False, "off_scope:job_circular")

    is_sports_cluster = cluster.subcategory == "sports" or (
        bool(headlines) and classify_article(headlines, "").subcategory == "sports"
    )
    if is_sports_cluster:
        has_bd_sports = _has_bangladesh_sports_nexus(
            headlines, summaries
        ) or any(
            _has_bangladesh_sports_nexus(art.title, (art.body or "").strip(), url=art.url)
            for art in articles
        )
        if has_bd_sports:
            return ScopeDecision(True, "sports")
        return ScopeDecision(False, "sports:non_bd")

    if cluster.category == "health":
        is_hazard_exempt = _is_bd_public_health_or_hazard_story(
            headlines, summaries, url=member_urls
        ) or any(
            _is_bd_public_health_or_hazard_story(
                art.title, (art.body or "").strip(), url=art.url
            )
            for art in articles
        )
        if not is_hazard_exempt:
            return ScopeDecision(False, "category:health")

    if cluster.subcategory in _DROPPED_SUBCATEGORIES:
        is_exempt = _is_dropped_subcategory_exempt(
            cluster.subcategory, headlines, summaries, url=member_urls
        ) or any(
            _is_dropped_subcategory_exempt(
                cluster.subcategory, art.title, (art.body or "").strip(), url=art.url
            )
            for art in articles
        )
        if not is_exempt:
            return ScopeDecision(False, f"subcategory:{cluster.subcategory}")

    if cluster.subcategory == "international" or has_foreign_subject_title(headlines):
        has_bd = _has_bangladesh_nexus(headlines, summaries) or any(
            _has_bangladesh_nexus(art.title, (art.body or "").strip(), url=art.url)
            for art in articles
        )
        if not has_bd:
            reason = (
                "subcategory:international_non_bd"
                if cluster.subcategory == "international"
                else "international:non_bd"
            )
            return ScopeDecision(False, reason)

    if _OFF_SCOPE_TITLE_RE.search(normalize_bangla(headlines)):
        return ScopeDecision(False, "title:off_scope")

    if _is_pr_fluff(headlines):
        return ScopeDecision(False, "off_scope:pr_event")

    if headlines:
        if classify_article(headlines, "").subcategory == "entertainment":
            has_bd_crime = _is_bd_crime_story(
                headlines, summaries, url=member_urls
            ) or any(
                _is_bd_crime_story(art.title, (art.body or "").strip(), url=art.url)
                for art in articles
            )
            if not has_bd_crime:
                return ScopeDecision(False, "subcategory:entertainment")

    if articles:
        first_rejection: ScopeDecision | None = None
        for art in articles:
            body_text = (art.body or "").strip() or summaries
            decision = check_article_scope(
                art.title,
                body_text,
                url=art.url,
                rss_categories=art.rss_categories,
                outlet_id=art.outlet_id,
            )
            if decision.in_scope:
                return decision
            if first_rejection is None:
                first_rejection = decision
        if first_rejection is not None:
            return first_rejection

    return ScopeDecision(True, "in_scope")
