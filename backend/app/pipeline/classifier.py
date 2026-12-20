"""Deterministic bilingual category, content-type, and travel-alert classifier."""

from __future__ import annotations

import json
import re
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import unquote, urlparse

import numpy as np

from app.pipeline.normalize import normalize_bangla, strip_article_boilerplate

NEWS_CATEGORIES: tuple[str, ...] = (
    "transport",
    "weather_disaster",
    "civic",
    "crime",
    "economy",
    "politics",
    "health",
    "education",
    "other",
)

CONTENT_TYPES: tuple[str, ...] = (
    "news",
    "opinion",
    "editorial",
    "feature",
    "analysis",
)

_NEWS_CATEGORY_SET: frozenset[str] = frozenset(NEWS_CATEGORIES)
_CONTENT_TYPE_SET: frozenset[str] = frozenset(CONTENT_TYPES)

# Longest Bangla case/plural suffixes first so "-গুলোতে" strips before "-তে"
# and "-ের" strips before "-র". Normalized at import time.
_BN_SUFFIXES: tuple[str, ...] = tuple(
    normalize_bangla(suffix)
    for suffix in (
        "গুলোতে",
        "গুলোর",
        "গুলো",
        "টির",
        "দের",
        "য়ে",
        "কে",
        "টি",
        "য়",
        "তে",
        "ের",
        "র",
        "ে",
    )
)

# Tokenizes into Bangla word runs, ASCII word runs (matching \b semantics),
# or punctuation barrier tokens so phrases only match whitespace-adjacent words.
_TOKEN_STREAM_RE = re.compile(r"[\u0980-\u09FF]+|[a-z0-9_]+|[^\s\u0980-\u09FFa-z0-9_]+")

_RAW_CATEGORY_KEYWORDS: dict[str, tuple[str, ...]] = {
    "transport": (
        "যানজট",
        "মহাসড়ক",
        "মহাসড়ক",
        "সড়ক দুর্ঘটনা",
        "সড়ক দুর্ঘটনা",
        "দুর্ঘটনা",
        "বাস",
        "ট্রাক",
        "ট্রেন",
        "রেল",
        "মেট্রোরেল",
        "মেট্রো",
        "ফেরি",
        "লঞ্চ",
        "সেতু",
        "নৌপথ",
        "বিমান",
        "ফ্লাইট",
        "অবরোধ",
        "হাইওয়ে",
        "হাইওয়ে",
        "tailback",
        "traffic",
        "highway",
        "roadblock",
        "gridlock",
        "accident",
        "collision",
        "bus",
        "truck",
        "train",
        "railway",
        "metro rail",
        "metro",
        "ferry",
        "launch",
        "bridge",
        "flight",
        "airport",
        "expressway",
        "নৌকাডুবি",
        "ফ্লাইওভার",
        "উড়ালসড়ক",
        "বিআরটিসি",
        "ড্রাইভিং",
        "মোটরসাইকেল",
        "অটোরিকশা",
        "যানবাহন",
        "flyover",
        "brtc",
        "boat capsize",
        "capsized",
        "cargo plane",
        "crash",
        "driving",
    ),
    "weather_disaster": (
        "বন্যা",
        "ঘূর্ণিঝড়",
        "ঘূর্ণিঝড়",
        "জলোচ্ছ্বাস",
        "বৃষ্টি",
        "বজ্রপাত",
        "ভূমিকম্প",
        "নদীভাঙন",
        "ভাঙন",
        "পাহাড়ধস",
        "পাহাড়ধস",
        "তাপপ্রবাহ",
        "শৈত্যপ্রবাহ",
        "কুয়াশা",
        "কুয়াশা",
        "আবহাওয়া",
        "আবহাওয়া",
        "দুর্যোগ",
        "অগ্নিকাণ্ড",
        "আগুন",
        "অগ্নিদগ্ধ",
        "পুড়ে ছাই",
        "দগ্ধ",
        "জলবায়ু",
        "flood",
        "cyclone",
        "storm",
        "rainfall",
        "heavy rain",
        "lightning",
        "earthquake",
        "landslide",
        "river erosion",
        "heatwave",
        "cold wave",
        "dense fog",
        "fog",
        "weather",
        "disaster",
        "fire",
        "blaze",
        "tunnel fire",
        "climate",
        "climate threats",
        "wildfire",
        "burnt",
        "gutted",
    ),
    "civic": (
        "পানি সংকট",
        "গ্যাস",
        "বিদ্যুৎ",
        "লোডশেডিং",
        "জলাবদ্ধতা",
        "বর্জ্য",
        "রাস্তা মেরামত",
        "পৌরসভা",
        "সিটি কর্পোরেশন",
        "সিটি করপোরেশন",
        "ওয়াসা",
        "ওয়াশা",
        "ড্রেন",
        "নাগরিক",
        "বিক্ষোভ",
        "মানববন্ধন",
        "waterlogging",
        "water crisis",
        "power outage",
        "load shedding",
        "electricity",
        "gas crisis",
        "municipal",
        "city corporation",
        "wasa",
        "civic",
        "protest",
        "demonstration",
        "sanitation",
    ),
    "crime": (
        "হত্যা",
        "খুন",
        "মরদেহ",
        "লাশ",
        "গ্রেপ্তার",
        "গ্রেফতার",
        "আটক",
        "মামলা",
        "পুলিশ",
        "র‍্যাব",
        "অভিযান",
        "ডাকাতি",
        "ছিনতাই",
        "চাঁদাবাজি",
        "ধর্ষণ",
        "মাদক",
        "ইয়াবা",
        "অস্ত্র",
        "সংঘর্ষ",
        "হামলা",
        "গুলি",
        "গুলিবিদ্ধ",
        "ছুরিকাঘাত",
        "জিম্মি",
        "স্বর্ণ উদ্ধার",
        "সোনা উদ্ধার",
        "স্বর্ণ চোরাচালান",
        "স্বর্ণের বার",
        "স্বর্ণ জব্দ",
        "চোরাচালান",
        "শুল্ক",
        "কাস্টমস",
        "রিমান্ড",
        "কারাবন্দি",
        "কারাগার",
        "কারাগারে",
        "কারাদণ্ড",
        "সাজা",
        "জামিন",
        "দুর্নীতি",
        "দুদক",
        "প্রতারণা",
        "অপহরণ",
        "নিখোঁজ",
        "সন্ত্রাসী",
        "জঙ্গি",
        "সশস্ত্র",
        "চুরি",
        "চুরি হওয়া",
        "বিস্ফোরণ",
        "ককটেল",
        "ককটেল নিক্ষেপ",
        "বোমা",
        "বোমা হামলা",
        "গোলাগুলি",
        "গুলিতে",
        "কুপিয়ে",
        "মারধর",
        "ভাঙচুর",
        "পাইপগান",
        "মব",
        "কেএনএফ",
        "জুয়া",
        "জব্দ",
        "মুক্তিপণ",
        "প্রাণ",
        "murder",
        "killed",
        "body recovered",
        "arrested",
        "detained",
        "police",
        "rab",
        "robbery",
        "mugging",
        "extortion",
        "drugs",
        "yaba",
        "arms",
        "clash",
        "fraud",
        "crime",
        "seize",
        "seized",
        "smuggling",
        "gold bars",
        "customs",
        "shooting",
        "shot",
        "stabbed",
        "knife attack",
        "hostage",
        "hostages",
        "militant",
        "militants",
        "ambush",
        "gunfight",
        "knf",
        "riots",
        "bomb",
        "set ablaze",
        "torched",
        "arson",
        "vandalised",
        "vandalism",
        "thefts",
        "remand",
        "jail",
        "prison",
        "jailed",
        "sentenced",
        "bail",
        "corruption",
        "kidnapped",
        "abducted",
        "theft",
        "stolen",
        "gunshot",
        "bullet",
        "bullet injuries",
        "mugger",
        "attack",
        "assault",
        "hacked",
        "critically injures",
    ),
    "economy": (
        "বাংলাদেশ ব্যাংক",
        "ব্যাংক",
        "মুদ্রানীতি",
        "মূল্যস্ফীতি",
        "মূল্যবৃদ্ধি",
        "রপ্তানি",
        "আমদানি",
        "শুল্ক",
        "রেমিট্যান্স",
        "রিজার্ভ",
        "শেয়ারবাজার",
        "শেয়ারবাজার",
        "পুঁজিবাজার",
        "বাজেট",
        "রাজস্ব",
        "এনবিআর",
        "সুদের হার",
        "ডলার",
        "টাকা",
        "স্বর্ণের দাম",
        "সোনার দাম",
        "বাজুস",
        "ভরি",
        "তেলের দাম",
        "সবজি বাজার",
        "বিনিয়োগ",
        "বিনিয়োগ",
        "গার্মেন্টস",
        "পোশাক",
        "বাজারদর",
        "দ্রব্যমূল্য",
        "আয়",
        "সরকারি কোষাগার",
        "কোষাগার",
        "খনি",
        "কয়লা",
        "কৃষক",
        "কৃষি",
        "আলুবীজ",
        "ফসল",
        "বস্ত্র",
        "শিল্প",
        "ব্যবসা",
        "বাণিজ্য",
        "বাণিজ্যমন্ত্রী",
        "মুনাফা",
        "লোকসান",
        "ভর্তুকি",
        "জ্বালানি",
        "বিদ্যুতের দাম",
        "ক্রেতা",
        "উৎপাদন",
        "অবকাঠামো",
        "পঞ্চবার্ষিক",
        "মোবাইল ব্যাংকিং",
        "গ্যাস ফিল্ড",
        "ব্যাংকিং",
        "স্বল্পোন্নত",
        "এলডিসি",
        "bangladesh bank",
        "central bank",
        "monetary policy",
        "inflation",
        "export",
        "exports",
        "import",
        "remittance",
        "forex",
        "reserve",
        "stock market",
        "dse",
        "budget",
        "revenue",
        "nbr",
        "interest rate",
        "economy",
        "economic",
        "gdp",
        "garment",
        "garments",
        "rmg",
        "tariff",
        "price hike",
        "gold price",
        "bhori",
        "bajus",
        "oil price",
        "oil rises",
        "business",
        "finance",
        "mobile finance",
        "ldc",
        "ldc graduation",
        "infrastructure",
        "five-year plan",
        "farmer",
        "farmers",
        "agriculture",
        "crop",
        "corporate",
        "country director",
        "market",
        "trade",
        "investment",
        "fuel price",
        "electricity price",
        "textile",
        "industry",
        "profit",
        "mining",
        "coal",
        "supply chain",
    ),
    "politics": (
        "নির্বাচন",
        "ইসি",
        "নির্বাচন কমিশন",
        "সংসদ",
        "মন্ত্রিসভা",
        "প্রধান উপদেষ্টা",
        "উপদেষ্টা",
        "প্রধানমন্ত্রী",
        "বিএনপি",
        "আওয়ামী লীগ",
        "আওয়ামী লীগ",
        "জামায়াত",
        "জামায়াত",
        "রাজনীতি",
        "রাজনৈতিক",
        "সমাবেশ",
        "হরতাল",
        "মন্ত্রণালয়",
        "মন্ত্রণালয়",
        "নির্বাচনী",
        "মন্ত্রী",
        "প্রতিমন্ত্রী",
        "স্বরাষ্ট্রমন্ত্রী",
        "পররাষ্ট্রমন্ত্রী",
        "তথ্যমন্ত্রী",
        "আইনমন্ত্রী",
        "অর্থমন্ত্রী",
        "পরিবেশমন্ত্রী",
        "রাষ্ট্রপতি",
        "ডেপুটি স্পিকার",
        "স্পিকার",
        "সংসদ সদস্য",
        "এমপি",
        "সরকার",
        "শেখ হাসিনা",
        "হাসিনা",
        "তারেক রহমান",
        "তারেক",
        "খালেদা জিয়া",
        "আ.লীগ",
        "ছাত্রলীগ",
        "যুবলীগ",
        "স্বেচ্ছাসেবক দল",
        "ছাত্রদল",
        "শিবির",
        "ছাত্রশিবির",
        "স্বৈরাচার",
        "গণতন্ত্র",
        "সীমান্ত",
        "বিজিবি",
        "কূটনীতি",
        "রাষ্ট্রদূত",
        "হোয়াইট হাউস",
        "জাতিসংঘ",
        "রোহিঙ্গা",
        "বিচ্ছিন্নতাবাদী",
        "কেএনএফ",
        "ক্ষমতাসীন দল",
        "বিরোধী দল",
        "সরকার গঠন",
        "বিল পাস",
        "হাইকমিশন",
        "সামরিক শক্তি",
        "সীমান্ত সম্মেলন",
        "জুলাই সনদ",
        "সংবিধান সংস্কার",
        "উপনির্বাচন",
        "মনোনয়ন",
        "সংলাপ",
        "বহিষ্কার",
        "শোক ও ক্ষোভ",
        "প্রবেশে নিষেধাজ্ঞা",
        "হামলার প্রতিবাদে",
        "election",
        "parliament",
        "cabinet",
        "ministry",
        "chief adviser",
        "prime minister",
        "bnp",
        "awami league",
        "jamaat",
        "political",
        "politics",
        "rally",
        "hartal",
        "diplomat",
        "bilateral",
        "minister",
        "state minister",
        "home minister",
        "foreign minister",
        "agriculture minister",
        "defence adviser",
        "pm",
        "mp",
        "government",
        "govt",
        "president",
        "speaker",
        "white house",
        "united nations",
        "human rights council",
        "rohingya",
        "border",
        "bgb",
        "bsf",
        "opposition",
        "opposition leader",
        "ruling party",
        "nominates",
        "by-election",
        "expels",
        "july charter",
        "constitutional reform",
        "nato",
        "summit",
        "sanctions",
        "dialogue",
        "condoles",
        "hegemonic",
        "destabilise",
    ),
    "health": (
        "ডেঙ্গু",
        "হাসপাতাল",
        "চিকিৎসা",
        "স্বাস্থ্য",
        "রোগী",
        "ডাক্তার",
        "চিকিৎসক",
        "টিকা",
        "ভ্যাকসিন",
        "সংক্রমণ",
        "ম্যালেরিয়া",
        "ডায়রিয়া",
        "ক্লিনিক",
        "ওষুধ",
        "dengue",
        "hospital",
        "medical",
        "health",
        "patient",
        "doctor",
        "vaccine",
        "infection",
        "clinic",
        "medicine",
        "epidemic",
        "outbreak",
    ),
    "education": (
        "শিক্ষা",
        "বিদ্যালয়",
        "বিদ্যালয়",
        "স্কুল",
        "কলেজ",
        "বিশ্ববিদ্যালয়",
        "বিশ্ববিদ্যালয়",
        "পরীক্ষা",
        "এসএসসি",
        "এইচএসসি",
        "ফলাফল",
        "ভর্তি",
        "পাঠ্যবই",
        "শিক্ষার্থী",
        "শিক্ষক",
        "মাদ্রাসা",
        "অলিম্পিয়াড",
        "বৃত্তি",
        "শিক্ষা বোর্ড",
        "education",
        "school",
        "college",
        "university",
        "exam",
        "ssc",
        "hsc",
        "admission",
        "student",
        "teacher",
        "campus",
        "olympiad",
        "scholarship",
        "curriculum",
        "education board",
    ),
}

# Secondary display-only subcategory keywords (used when URL/RSS gave no
# subcategory and no core category won, or for business cues under economy).
_RAW_SUBCATEGORY_KEYWORDS: dict[str, tuple[str, ...]] = {
    "sports": (
        "ক্রিকেট",
        "ফুটবল",
        "বিসিবি",
        "বিপিএল",
        "টুর্নামেন্ট",
        "বিশ্বকাপ",
        "খেলাধুলা",
        "উইকেট",
        "cricket",
        "football",
        "world cup",
        "tournament",
        "wicket",
        "batsman",
        "bowler",
        "bpl",
        "bcb",
        "fifa",
    ),
    "entertainment": (
        "বিনোদন",
        "সিনেমা",
        "চলচ্চিত্র",
        "অভিনেতা",
        "অভিনেত্রী",
        "নাটক",
        "কনসার্ট",
        "ট্রেইলার",
        "ট্রেলার",
        "খলনায়ক",
        "টিজার",
        "ওয়েব সিরিজ",
        "বলিউড",
        "হলিউড",
        "বক্স অফিস",
        "মিউজিক ভিডিও",
        "একতা কাপুর",
        "entertainment",
        "cinema",
        "movie",
        "film",
        "actor",
        "actress",
        "concert",
        "box office",
        "filmmaker",
        "trailer",
        "trailer",
        "teaser",
        "web series",
        "bollywood",
        "hollywood",
        "music video",
        "salman khan",
        "shah rukh khan",
        "hbo",
        "netflix",
    ),
    "technology": (
        "প্রযুক্তি",
        "তথ্যপ্রযুক্তি",
        "স্মার্টফোন",
        "সফটওয়্যার",
        "সাইবার",
        "কৃত্রিম বুদ্ধিমত্তা",
        "technology",
        "smartphone",
        "software",
        "cybersecurity",
        "artificial intelligence",
        "startup",
        "semiconductor",
    ),
    "international": (
        "জাতিসংঘ",
        "হোয়াইট হাউস",
        "পেন্টাগন",
        "আন্তর্জাতিক",
        "united nations",
        "white house",
        "pentagon",
        "geopolitics",
        "european union",
    ),
}

_RAW_BUSINESS_CUES: tuple[str, ...] = (
    "ব্যবসা",
    "বাণিজ্য",
    "শেয়ারবাজার",
    "পুঁজিবাজার",
    "গার্মেন্টস",
    "বিনিয়োগ",
    "business",
    "corporate",
    "stock market",
    "dse",
    "garment",
    "rmg",
    "startup",
)


def _normalize_dedup_keywords(raw: Sequence[str]) -> tuple[str, ...]:
    """Normalize Bangla/ASCII keyword literals and deduplicate preserving order."""
    seen: dict[str, None] = {}
    for kw in raw:
        norm = normalize_bangla(kw).lower()
        if norm:
            seen[norm] = None
    return tuple(seen.keys())


# B4: normalize and deduplicate all keyword literals at import time.
_CATEGORY_KEYWORDS: dict[str, tuple[str, ...]] = {
    category: _normalize_dedup_keywords(keywords)
    for category, keywords in _RAW_CATEGORY_KEYWORDS.items()
}

_SUBCATEGORY_KEYWORDS: dict[str, tuple[str, ...]] = {
    sub: _normalize_dedup_keywords(keywords)
    for sub, keywords in _RAW_SUBCATEGORY_KEYWORDS.items()
}

_BUSINESS_CUES: tuple[str, ...] = _normalize_dedup_keywords(_RAW_BUSINESS_CUES)


# Specificity weights for colliding action vs generic venue keywords (default = 1.0).
_RAW_KEYWORD_WEIGHTS: dict[str, float] = {
    # High-specificity action/event keywords
    "স্বর্ণ উদ্ধার": 2.0,
    "সোনা উদ্ধার": 2.0,
    "স্বর্ণ চোরাচালান": 2.0,
    "স্বর্ণের বার": 2.0,
    "স্বর্ণ জব্দ": 2.0,
    "চোরাচালান": 2.0,
    "স্বর্ণের দাম": 2.2,
    "সোনার দাম": 2.2,
    "বাজুস": 2.0,
    "ভরি": 1.6,
    "gold price": 2.2,
    "bajus": 2.0,
    "bhori": 1.6,
    "oil rises": 2.0,
    "oil price": 2.0,
    "গুলিবিদ্ধ": 2.0,
    "গোলাগুলি": 1.8,
    "ছুরিকাঘাত": 2.0,
    "কুপিয়ে": 1.8,
    "ককটেল": 2.0,
    "ককটেল নিক্ষেপ": 2.2,
    "বোমা": 1.8,
    "বোমা হামলা": 2.0,
    "হত্যা": 1.8,
    "খুন": 1.8,
    "ধর্ষণ": 2.0,
    "অপহরণ": 1.8,
    "চাঁদাবাজি": 1.8,
    "ডাকাতি": 1.8,
    "মরদেহ": 1.6,
    "লাশ": 1.6,
    "জিম্মি": 2.0,
    "অগ্নিকাণ্ড": 2.0,
    "আগুন": 2.0,
    "অগ্নিদগ্ধ": 1.8,
    "সড়ক দুর্ঘটনা": 2.0,
    "নৌকাডুবি": 2.0,
    "gold bars": 2.0,
    "customs": 1.8,
    "seized": 1.8,
    "seize": 1.8,
    "smuggling": 2.0,
    "murder": 1.8,
    "shooting": 2.0,
    "knife attack": 2.0,
    "hostage": 2.0,
    "hostages": 2.0,
    "ambush": 1.8,
    "gunfight": 1.8,
    "riots": 1.8,
    "set ablaze": 2.0,
    "torched": 2.0,
    "arson": 2.0,
    "fire": 2.0,
    "blaze": 2.0,
    "tunnel fire": 2.0,
    "boat capsize": 2.0,
    "cargo plane": 1.8,
    # Generic venue/party/context words that appear incidentally across stories
    "বিমানবন্দর": 0.6,
    "airport": 0.6,
    "বিমান": 0.6,
    "ফ্লাইট": 0.6,
    "flight": 0.6,
    "হাসপাতাল": 0.6,
    "hospital": 0.6,
    "পুলিশ": 0.6,
    "police": 0.6,
    "গ্যাস": 0.6,
    "শিক্ষার্থী": 0.6,
    "শিক্ষা": 0.55,
    "ছাত্র": 0.55,
    "মাদ্রাসা": 0.55,
    "student": 0.6,
    "টাকা": 0.5,
    "বিএনপি": 0.85,
    "আওয়ামী লীগ": 0.85,
    "আ.লীগ": 0.85,
    "জামায়াত": 0.85,
    "bnp": 0.85,
    "awami league": 0.85,
    "jamaat": 0.85,
}
_KEYWORD_WEIGHTS: dict[str, float] = {
    normalize_bangla(k).lower(): v for k, v in _RAW_KEYWORD_WEIGHTS.items()
}


@dataclass(frozen=True, slots=True)
class _KeywordIndex:
    """Pre-indexed O(T) lookup tables for single tokens and multi-word phrases."""

    single_bn: dict[str, tuple[tuple[str, str], ...]]
    single_en: dict[str, tuple[tuple[str, str], ...]]
    phrase_bn: dict[tuple[str, ...], tuple[tuple[str, str], ...]]
    phrase_en: dict[tuple[str, ...], tuple[tuple[str, str], ...]]
    phrase_bn_lengths: tuple[int, ...]
    phrase_en_lengths: tuple[int, ...]


def _build_keyword_index(keyword_map: dict[str, tuple[str, ...]]) -> _KeywordIndex:
    """Build hash indexes for single-token stems and multi-word phrases."""
    single_bn: dict[str, list[tuple[str, str]]] = defaultdict(list)
    single_en: dict[str, list[tuple[str, str]]] = defaultdict(list)
    phrase_bn: dict[tuple[str, ...], list[tuple[str, str]]] = defaultdict(list)
    phrase_en: dict[tuple[str, ...], list[tuple[str, str]]] = defaultdict(list)
    bn_lengths: set[int] = set()
    en_lengths: set[int] = set()

    for label, keywords in keyword_map.items():
        for kw in keywords:
            toks = tuple(_TOKEN_STREAM_RE.findall(kw))
            if not toks:
                continue
            entry = (label, kw)
            if kw.isascii():
                if len(toks) == 1:
                    single_en[toks[0]].append(entry)
                else:
                    phrase_en[toks].append(entry)
                    en_lengths.add(len(toks))
            else:
                if len(toks) == 1:
                    single_bn[toks[0]].append(entry)
                else:
                    phrase_bn[toks].append(entry)
                    bn_lengths.add(len(toks))

    return _KeywordIndex(
        single_bn={k: tuple(v) for k, v in single_bn.items()},
        single_en={k: tuple(v) for k, v in single_en.items()},
        phrase_bn={k: tuple(v) for k, v in phrase_bn.items()},
        phrase_en={k: tuple(v) for k, v in phrase_en.items()},
        phrase_bn_lengths=tuple(sorted(bn_lengths)),
        phrase_en_lengths=tuple(sorted(en_lengths)),
    )


_CATEGORY_INDEX: _KeywordIndex = _build_keyword_index(_CATEGORY_KEYWORDS)
_SUBCATEGORY_INDEX: _KeywordIndex = _build_keyword_index(_SUBCATEGORY_KEYWORDS)
_BUSINESS_CUE_INDEX: _KeywordIndex = _build_keyword_index({"business": _BUSINESS_CUES})

# B4: normalize all travel-alert pattern literals through normalize_bangla at import time.
_RAW_TRAVEL_ALERT_PATTERNS: tuple[str, ...] = (
    r"(?<![\u0980-\u09FF])যানজট",
    r"(?<![\u0980-\u09FF])মহাস[ড়ড়]ক(?:ে|ের)?\s*(?:অবরোধ|বন্ধ|যানজট)",
    r"(?<![\u0980-\u09FF])স[ড়ড়]ক(?:ে|ের)?\s*(?:অবরোধ|বন্ধ|যোগাযোগ\s*বিচ্ছিন্ন)",
    r"(?<![\u0980-\u09FF])(?:ফেরি|লঞ্চ|মেট্রোরেল|ট্রেন|নৌযান|যান)\s*(?:চলাচল\s*)?(?:বন্ধ|স্থগিত|ব্যাহত|বিঘ্নিত)",
    r"(?<![\u0980-\u09FF])সেতু(?:র|তে)?\s*(?:টোল|যানজট|বন্ধ|ক্ষতিগ্রস্ত)",
    r"(?<![\u0980-\u09FF])ঘন\s*কুয়াশা",
    r"(?<![\u0980-\u09FF])রেল\s*যোগাযোগ\s*(?:বন্ধ|বিচ্ছিন্ন)",
    r"\btailback\b",
    r"\broadblock\b",
    r"\bhighway\s*(?:blocked|blockade|closed|jam|gridlock|submerged)\b",
    r"\bgridlock\b",
    r"\b(?:ferry|launch|metro\s*rail|train)\s*(?:service|services|operations?)?\s*(?:suspended|halted|disrupted|stopped|closed)\b",
    r"\b(?:bridge|highway)\s*(?:closed|blocked|traffic\s*jam|tailback)\b",
    r"\bdense\s*fog\b",
    r"\broad\s*(?:closed|submerged|flooded|blocked)\b",
    r"\btraffic\s*(?:halt|halted|disrupted|gridlock|standstill)\b",
)

_TRAVEL_ALERT_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(normalize_bangla(pat), re.IGNORECASE) for pat in _RAW_TRAVEL_ALERT_PATTERNS
)

# Content-type text detection patterns (normalized at import time).
_EDITORIAL_TITLE_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(normalize_bangla(pat), re.IGNORECASE)
    for pat in (
        r"(?<![\u0980-\u09FF])(?:উপসম্পাদকীয়|সম্পাদকীয়)(?![\u0980-\u09FF])",
        r"(?:^\s*(?:\[\s*)?editorial(?:\s*[:|\-—–\]]|\s*$)|[:|\-—–]\s*editorial\s*$)",
    )
)
_EDITORIAL_BODY_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(normalize_bangla(pat), re.IGNORECASE)
    for pat in (
        r"^\s*(?:উপসম্পাদকীয়|সম্পাদকীয়|editorial)\s*[:|\-—–]",
    )
)

_OPINION_TITLE_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(normalize_bangla(pat), re.IGNORECASE)
    for pat in (
        r"(?:^\s*(?:\[\s*)?(?:মতামত|কলাম|মুক্তমত)(?:\s*[:|\-—–\]]|\s*$)|[:|\-—–]\s*(?:মতামত|কলাম|মুক্তমত)\s*$)",
        r"(?:^\s*(?:\[\s*)?(?:opinion|op-ed|column|commentary)(?:\s*[:|\-—–\]]|\s*$)|[:|\-—–]\s*(?:opinion|op-ed|column|commentary)\s*$)",
    )
)
_OPINION_BODY_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(normalize_bangla(pat), re.IGNORECASE)
    for pat in (
        r"(?<![\u0980-\u09FF])লেখক\s*[:—–-]",
        r"(?<![\u0980-\u09FF])(?:মতামতটি|এই\s+মতামত)\s+লেখকের\s+নিজস্ব",
        r"^\s*(?:মতামত|কলাম|মুক্তমত|opinion|op-ed|column|commentary)\s*[:|\-—–]",
        r"\bthe\s+(?:writer|author)\s+is\b",
        r"\b(?:views|opinions)\s+expressed\s+(?:here|in\s+this\s+(?:article|piece|column))\s+are\b",
    )
)

_ANALYSIS_TITLE_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(normalize_bangla(pat), re.IGNORECASE)
    for pat in (
        r"(?:^\s*(?:\[\s*)?(?:বিশ্লেষণ|analysis|explainer|in-depth)(?:\s*[:|\-—–\]]|\s*$)|[:|\-—–]\s*(?:বিশ্লেষণ|analysis|explainer)\s*$)",
        r"(?:কী\s+পরিস্থিতি\?|কাজ\s+করবে\?|হঠাৎ\s+.+\s+কেন|এলেই\s+.+\?$|বাস্তবতা\s+কী\?|নেপথ্যে\s+কী|^(?:why|how)\s+.+\?$|^who\s+(?:are|is)\s+.+\bwhat\s+is\s+behind|\bfaces\s+.+\s+key\s+questions\b|\bbuilding\s+blocks\s+vs\b|\b(?:window\s+of\s+opportunity|back\s+in\s+spotlight|perspective)\b)",
    )
)

_FEATURE_TITLE_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(normalize_bangla(pat), re.IGNORECASE)
    for pat in (
        r"(?:^\s*(?:\[\s*)?(?:ফিচার|বিশেষ\s+(?:প্রতিবেদন|সংবাদ|আয়োজন)|feature|special\s+report)(?:\s*[:|\-—–\]]|\s*$)|[:|\-—–]\s*(?:ফিচার|feature|বিশেষ\s+(?:সংবাদ|প্রতিবেদন))\s*$)",
        r"(?:সরেজমিনে|হারিয়ে\s+যাচ্ছে|স্বপ্ন\s+দেখছেন|উপাখ্যান|সংসার\s+চালাচ্ছেন|সংগ্রহশালা|দুর্দশার\s+জীবন|কীভাবে\s+ছড়ায়|অর্থ\s+ও\s+দাবি|একঝলক|যেভাবে\s+.+\s+থাকবেন|সতর্ক\s+থাকবেন\s+যেভাবে|জেনে\s+নিন|হেলথ\s+প্লাস|ট্রেনভ্রমণ!|কীভাবে\s+.+\s+করবেন|\bbuzzes\s+with\b|\bstories\s+from\b|\bvs\s+.+:\s+which\b)",
    )
)

_SPORTS_TITLE_RE = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:ম্যাচ|বোলিং|ব্যাটিং|উইকেট|বিশ্বকাপ|ক্রিকেট|ফুটবল|গোলরক্ষক|সেঞ্চুরি|টুর্নামেন্ট|"
        r"আইপিএল|বিপিএল|চ্যাম্পিয়ন্স\s+লিগ|প্রিমিয়ার\s+লিগ|সৌদি\s+লিগ|লাল\s+কার্ড|রোনালদো|মেসি|মরিনিও|কোহলি|বার্সেলোনা|আর্সেনাল|ম্যানইউ)(?![\u0980-\u09FF])"
        r"|\b(?:cricket|football|fifa|world\s+cup|match|wicket|tournament|pochettino|premier\s+league|"
        r"champions\s+league|ipl|bpl|la\s+liga|serie\s+a|bundesliga|ballon\s+d'?or|ronaldo|messi)\b"
    ),
    re.IGNORECASE | re.UNICODE,
)

_EDITORIAL_HEURISTIC_TITLE_RE = re.compile(
    normalize_bangla(
        r"(?:\bmust\s+(?:mend|ensure|act|stop|curb)\b|^protecting\s+trust\s+in\b)"
    ),
    re.IGNORECASE,
)
_BBC_READ_TIME_RE = re.compile(
    normalize_bangla(r"পড়ার\s*সময়\s*:\s*\d+\s*মিনিট"),
    re.UNICODE,
)
_QUOTED_ATTRIBUTION_RE = re.compile(
    normalize_bangla(r"(?:বলেন|জানান|জানিয়েছেন|বলেছেন|\bsaid\b|\btold\b)"),
    re.IGNORECASE | re.UNICODE,
)
_BREAKING_INCIDENT_TITLE_RE = re.compile(
    normalize_bangla(
        r"(?:নিহত|আহত|গ্রেপ্তার|গ্রেফতার|অগ্নিকাণ্ড|আগুন|উদ্ধার|সংঘর্ষ|\bkilled\b|\barrested\b|\bfire\b)"
    ),
    re.IGNORECASE | re.UNICODE,
)

# URL path segment & RSS category mappings for major Bangladesh outlets.
_RAW_SECTION_TOPIC_MAP: dict[str, tuple[str, str | None]] = {
    # Politics
    "politics": ("politics", None),
    "rajniti": ("politics", None),
    "election": ("politics", None),
    "elections": ("politics", None),
    "রাজনীতি": ("politics", None),
    "নির্বাচন": ("politics", None),
    # Economy / Business
    "business": ("economy", "business"),
    "trade": ("economy", "business"),
    "trade-market": ("economy", "business"),
    "markets": ("economy", "business"),
    "market": ("economy", "business"),
    "stock": ("economy", "business"),
    "stocks": ("economy", "business"),
    "share-market": ("economy", "business"),
    "stock-market": ("economy", "business"),
    "capital-market": ("economy", "business"),
    "banking": ("economy", "business"),
    "banks": ("economy", "business"),
    "bank": ("economy", "business"),
    "rmg": ("economy", "business"),
    "garments": ("economy", "business"),
    "industry": ("economy", "business"),
    "corporate": ("economy", "business"),
    "commerce": ("economy", "business"),
    "ব্যবসা": ("economy", "business"),
    "বাণিজ্য": ("economy", "business"),
    "ব্যবসা-বাণিজ্য": ("economy", "business"),
    "শেয়ারবাজার": ("economy", "business"),
    "পুঁজিবাজার": ("economy", "business"),
    "ব্যাংক": ("economy", "business"),
    "economy": ("economy", None),
    "economics": ("economy", None),
    "finance": ("economy", None),
    "budget": ("economy", None),
    "অর্থনীতি": ("economy", None),
    "বাজেট": ("economy", None),
    # Crime
    "crime": ("crime", None),
    "crime-justice": ("crime", None),
    "crime-and-justice": ("crime", None),
    "law-and-order": ("crime", None),
    "law-courts": ("crime", None),
    "law-and-courts": ("crime", None),
    "court": ("crime", None),
    "courts": ("crime", None),
    "অপরাধ": ("crime", None),
    "আইন-আদালত": ("crime", None),
    "আইন ও অপরাধ": ("crime", None),
    "আদালত": ("crime", None),
    # Transport / Accident
    "transport": ("transport", None),
    "transportation": ("transport", None),
    "road-transport": ("transport", None),
    "accident": ("transport", None),
    "accidents": ("transport", None),
    "traffic": ("transport", None),
    "aviation": ("transport", None),
    "দুর্ঘটনা": ("transport", None),
    "সড়ক দুর্ঘটনা": ("transport", None),
    "পরিবহন": ("transport", None),
    "যোগাযোগ": ("transport", None),
    # Weather / Disaster
    "weather": ("weather_disaster", None),
    "disaster": ("weather_disaster", None),
    "disasters": ("weather_disaster", None),
    "climate": ("weather_disaster", None),
    "climate-crisis": ("weather_disaster", None),
    "environment": ("weather_disaster", None),
    "আবহাওয়া": ("weather_disaster", None),
    "দুর্যোগ": ("weather_disaster", None),
    "পরিবেশ": ("weather_disaster", None),
    # Health
    "health": ("health", None),
    "healthcare": ("health", None),
    "medical": ("health", None),
    "medicine": ("health", None),
    "স্বাস্থ্য": ("health", None),
    "চিকিৎসা": ("health", None),
    # Education
    "education": ("education", None),
    "campus": ("education", None),
    "শিক্ষা": ("education", None),
    "শিক্ষাঙ্গন": ("education", None),
    "ক্যাম্পাস": ("education", None),
    # Civic
    "civic": ("civic", None),
    "municipal": ("civic", None),
    "utilities": ("civic", None),
    "utility": ("civic", None),
    "city-corporation": ("civic", None),
    "নাগরিক": ("civic", None),
    "নাগরিক সমস্যা": ("civic", None),
    # Display-only subcategories mapped under contract-safe "other"
    "sports": ("other", "sports"),
    "sport": ("other", "sports"),
    "cricket": ("other", "sports"),
    "football": ("other", "sports"),
    "খেলা": ("other", "sports"),
    "খেলাধুলা": ("other", "sports"),
    "ক্রিকেট": ("other", "sports"),
    "ফুটবল": ("other", "sports"),
    "entertainment": ("other", "entertainment"),
    "showtime": ("other", "entertainment"),
    "showbiz": ("other", "entertainment"),
    "glitz": ("other", "entertainment"),
    "binodon": ("other", "entertainment"),
    "arts-entertainment": ("other", "entertainment"),
    "culture": ("other", "entertainment"),
    "বিনোদন": ("other", "entertainment"),
    "সংস্কৃতি": ("other", "entertainment"),
    "world": ("other", "international"),
    "international": ("other", "international"),
    "global": ("other", "international"),
    "foreign": ("other", "international"),
    "world-news": ("other", "international"),
    "আন্তর্জাতিক": ("other", "international"),
    "বিশ্ব": ("other", "international"),
    "tech": ("other", "technology"),
    "technology": ("other", "technology"),
    "tech-startup": ("other", "technology"),
    "tech-and-gadget": ("other", "technology"),
    "gadgets-and-tech": ("other", "technology"),
    "sci-tech": ("other", "technology"),
    "science-tech": ("other", "technology"),
    "science-technology": ("other", "technology"),
    "science-technology-environment": ("other", "technology"),
    "tribune-tech": ("other", "technology"),
    "ict": ("other", "technology"),
    "it": ("other", "technology"),
    "gadgets": ("other", "technology"),
    "প্রযুক্তি": ("other", "technology"),
    "তথ্যপ্রযুক্তি": ("other", "technology"),
    "বিজ্ঞান ও প্রযুক্তি": ("other", "technology"),
    "travel": ("other", "travel"),
    "tourism": ("other", "travel"),
    "bhromon": ("other", "travel"),
    "tour": ("other", "travel"),
    "ভ্রমণ": ("other", "travel"),
    "পর্যটন": ("other", "travel"),
}

_RAW_SECTION_CONTENT_TYPE_MAP: dict[str, tuple[str, str | None]] = {
    "editorial": ("editorial", "opinion"),
    "editorials": ("editorial", "opinion"),
    "sub-editorial": ("editorial", "opinion"),
    "subeditorial": ("editorial", "opinion"),
    "সম্পাদকীয়": ("editorial", "opinion"),
    "উপসম্পাদকীয়": ("editorial", "opinion"),
    "opinion": ("opinion", "opinion"),
    "opinions": ("opinion", "opinion"),
    "op-ed": ("opinion", "opinion"),
    "oped": ("opinion", "opinion"),
    "views": ("opinion", "opinion"),
    "thoughts": ("opinion", "opinion"),
    "column": ("opinion", "opinion"),
    "columns": ("opinion", "opinion"),
    "commentary": ("opinion", "opinion"),
    "motamot": ("opinion", "opinion"),
    "muktomot": ("opinion", "opinion"),
    "open-discussion": ("opinion", "opinion"),
    "letters": ("opinion", "opinion"),
    "মতামত": ("opinion", "opinion"),
    "কলাম": ("opinion", "opinion"),
    "মুক্তমত": ("opinion", "opinion"),
    "দৃষ্টিভঙ্গি": ("opinion", "opinion"),
    "পাঠকের মতামত": ("opinion", "opinion"),
    "analysis": ("analysis", None),
    "explainer": ("analysis", None),
    "explainers": ("analysis", None),
    "in-depth": ("analysis", None),
    "perspective": ("analysis", None),
    "perspectives": ("analysis", None),
    "বিশ্লেষণ": ("analysis", None),
    "feature": ("feature", None),
    "features": ("feature", None),
    "special-report": ("feature", None),
    "special-reports": ("feature", None),
    "special-news": ("feature", None),
    "special_report": ("feature", None),
    "special_news": ("feature", None),
    "slow-reads": ("feature", None),
    "weekend": ("feature", None),
    "long-read": ("feature", None),
    "media_bn": ("feature", None),
    "media-en": ("feature", None),
    "photo": ("feature", None),
    "gallery": ("feature", None),
    "photo-gallery": ("feature", None),
    "video-gallery": ("feature", None),
    "glimpse": ("feature", None),
    "lifestyle": ("feature", None),
    "life-style": ("feature", None),
    "horoscope": ("feature", None),
    "rashifal": ("feature", None),
    "astrology": ("feature", None),
    "recipe": ("feature", None),
    "recipes": ("feature", None),
    "food-recipe": ("feature", None),
    "religion": ("feature", None),
    "islam": ("feature", None),
    "dhormo": ("feature", None),
    "literature": ("feature", None),
    "sahitya": ("feature", None),
    "books": ("feature", None),
    "book-review": ("feature", None),
    "art-and-literature": ("feature", None),
    "jobs": ("feature", None),
    "career": ("feature", None),
    "chakri": ("feature", None),
    "beauty": ("feature", None),
    "fashion": ("feature", None),
    "decor": ("feature", None),
    "relationship": ("feature", None),
    "parenting": ("feature", None),
    "health-plus": ("feature", None),
    "wellness": ("feature", None),
    "fitness": ("feature", None),
    "nutrition": ("feature", None),
    "tube": ("feature", None),
    "special": ("feature", None),
    "specials": ("feature", None),
    "onnoalo": ("feature", None),
    "অন্য আলো": ("feature", None),
    "poem": ("feature", None),
    "poems": ("feature", None),
    "কবিতা": ("feature", None),
    "comics": ("feature", None),
    "comic": ("feature", None),
    "কমিকস": ("feature", None),
    "kishoralo": ("feature", None),
    "কিশোর আলো": ("feature", None),
    "গল্প": ("feature", None),
    "ছড়া": ("feature", None),
    "ছড়া": ("feature", None),
    "journey": ("feature", None),
    "জার্নি": ("feature", None),
    "ফিচার": ("feature", None),
    "বিশেষ প্রতিবেদন": ("feature", None),
    "বিশেষ সংবাদ": ("feature", None),
    "বিশেষ আয়োজন": ("feature", None),
    "জীবনযাপন": ("feature", None),
    "লাইফস্টাইল": ("feature", None),
    "রাশিফল": ("feature", None),
    "ধর্ম": ("feature", None),
    "ধর্ম ও জীবন": ("feature", None),
    "ইসলাম": ("feature", None),
    "সাহিত্য": ("feature", None),
    "রেসিপি": ("feature", None),
    "রান্নাবান্না": ("feature", None),
    "রূপচর্চা": ("feature", None),
    "চাকরি": ("feature", None),
    "ছবি": ("feature", None),
    "ফটো গ্যালারি": ("feature", None),
    "ভিডিও গ্যালারি": ("feature", None),
}

_SECTION_TOPIC_MAP: dict[str, tuple[str, str | None]] = {
    normalize_bangla(k).lower(): v for k, v in _RAW_SECTION_TOPIC_MAP.items()
}
_SECTION_CONTENT_TYPE_MAP: dict[str, tuple[str, str | None]] = {
    normalize_bangla(k).lower(): v for k, v in _RAW_SECTION_CONTENT_TYPE_MAP.items()
}

# Content-type specificity rank when multiple section markers appear (e.g. /opinion/editorial/).
_CONTENT_TYPE_PRIORITY: dict[str, int] = {
    "news": 0,
    "feature": 1,
    "analysis": 2,
    "opinion": 3,
    "editorial": 4,
}

_RSS_SPLIT_RE = re.compile(r"[/|>»]+")


@dataclass(frozen=True, slots=True)
class ClassificationResult:
    """Category, subcategory, content type, and travel alert classification outcome."""

    category: str
    is_travel_alert: bool
    subcategory: str | None = None
    content_type: str = "news"
    confidence: float = 0.0
    source: str = "keywords"


def _strip_bn_suffixes(token: str) -> tuple[str, ...]:
    """Return unstripped token plus suffix-stripped stems (longest suffix first)."""
    candidates: list[str] = [token]
    for suffix in _BN_SUFFIXES:
        if token.endswith(suffix) and len(token) - len(suffix) >= 2:
            stem = token[: -len(suffix)]
            if stem not in candidates:
                candidates.append(stem)
    return tuple(candidates)


def _is_bangla_token(token: str) -> bool:
    """Return True if token starts with a Bangla Unicode character."""
    return bool(token) and "\u0980" <= token[0] <= "\u09ff"


def _is_ascii_word(token: str) -> bool:
    """Return True if token is an ASCII word token."""
    return bool(token) and token[0].isascii() and (token[0].isalnum() or token[0] == "_")


def _score_index_tokens(
    tokens: Sequence[str],
    index: _KeywordIndex,
) -> dict[str, int]:
    """Count distinct keyword hits per label in a single O(T) pass over tokens."""
    matched = _collect_index_matches(tokens, index)
    return {label: len(kws) for label, kws in matched.items()}


def _score_index_tokens_weighted(
    tokens: Sequence[str],
    index: _KeywordIndex,
) -> dict[str, float]:
    """Sum specificity-weighted distinct keyword hits per label in one O(T) pass."""
    matched = _collect_index_matches(tokens, index)
    return {
        label: sum(_KEYWORD_WEIGHTS.get(kw, 1.0) for kw in kws)
        for label, kws in matched.items()
    }


_NON_INFLECTED_EN_WORDS: frozenset[str] = frozenset(
    {
        "news",
        "this",
        "his",
        "its",
        "has",
        "was",
        "yes",
        "bus",
        "gas",
        "plus",
        "thus",
        "series",
        "species",
    }
)


def _stem_en_token(token: str) -> tuple[str, ...]:
    """Return raw ASCII token plus conservative English plural/inflection stems."""
    if len(token) <= 3 or token in _NON_INFLECTED_EN_WORDS:
        return (token,)
    candidates: list[str] = [token]
    if token.endswith("ies") and len(token) > 4:
        candidates.append(f"{token[:-3]}y")
    elif token.endswith(("ches", "shes", "xes", "zes", "sses", "oes")) and len(token) > 4:
        candidates.append(token[:-2])
    elif token.endswith("ses") and len(token) > 4:
        candidates.append(token[:-1])
        candidates.append(token[:-2])
    elif token.endswith("s") and not token.endswith(("ss", "us", "is")):
        candidates.append(token[:-1])
    elif token.endswith("ed") and len(token) > 4:
        base = token[:-2]
        candidates.append(base)
        candidates.append(token[:-1])
        if len(base) >= 3 and base[-1] == base[-2]:
            candidates.append(base[:-1])
    elif token.endswith("ing") and len(token) > 5:
        base = token[:-3]
        candidates.append(base)
        candidates.append(f"{base}e")
        if len(base) >= 3 and base[-1] == base[-2]:
            candidates.append(base[:-1])
    return tuple(candidates)


def _collect_index_matches(
    tokens: Sequence[str],
    index: _KeywordIndex,
) -> dict[str, set[str]]:
    """Collect distinct matched keywords per label in a single O(T) pass over tokens."""
    matched: dict[str, set[str]] = defaultdict(set)
    n_tokens = len(tokens)

    for i, tok in enumerate(tokens):
        if _is_ascii_word(tok):
            for stem in _stem_en_token(tok):
                single_hits = index.single_en.get(stem)
                if single_hits:
                    for label, kw in single_hits:
                        matched[label].add(kw)

            for plen in index.phrase_en_lengths:
                end = i + plen
                if end <= n_tokens:
                    window = tokens[i:end]
                    phrase_hits = index.phrase_en.get(tuple(window))
                    if phrase_hits:
                        for label, kw in phrase_hits:
                            matched[label].add(kw)
                    elif _is_ascii_word(window[-1]):
                        prefix = tuple(window[:-1])
                        for last_stem in _stem_en_token(window[-1])[1:]:
                            stem_hits = index.phrase_en.get((*prefix, last_stem))
                            if stem_hits:
                                for label, kw in stem_hits:
                                    matched[label].add(kw)

        elif _is_bangla_token(tok):
            for stem in _strip_bn_suffixes(tok):
                single_hits = index.single_bn.get(stem)
                if single_hits:
                    for label, kw in single_hits:
                        matched[label].add(kw)

            for plen in index.phrase_bn_lengths:
                end = i + plen
                if end <= n_tokens:
                    window = tokens[i:end]
                    if _is_bangla_token(window[-1]):
                        prefix = tuple(window[:-1])
                        for last_stem in _strip_bn_suffixes(window[-1]):
                            phrase_hits = index.phrase_bn.get((*prefix, last_stem))
                            if phrase_hits:
                                for label, kw in phrase_hits:
                                    matched[label].add(kw)

    return matched


def _extract_url_section_tokens(url: str) -> list[str]:
    """Extract normalized URL path segments suitable for section lookup."""
    parsed = urlparse(url.strip())
    host = (parsed.hostname or "").lower()
    if host == "news.google.com":
        return []
    raw_segments = [
        normalize_bangla(unquote(seg)).strip().lower()
        for seg in parsed.path.split("/")
        if seg.strip()
    ]
    if not raw_segments:
        return []
    # Skip trailing long article slugs when multiple path segments exist.
    if len(raw_segments) > 1 and (
        raw_segments[-1].count("-") >= 3 or raw_segments[-1].isdigit()
    ):
        return raw_segments[:-1]
    return raw_segments


def _extract_rss_section_tokens(rss_categories: Sequence[str]) -> list[str]:
    """Normalize RSS category tags, splitting composite breadcrumb labels."""
    tokens: list[str] = []
    for raw in rss_categories:
        norm = normalize_bangla(raw).strip().lower()
        if not norm:
            continue
        tokens.append(norm)
        parts = [p.strip() for p in _RSS_SPLIT_RE.split(norm) if p.strip()]
        if len(parts) > 1:
            tokens.extend(parts)
    return tokens


_OUTLETS_SEED_PATH = Path(__file__).resolve().parents[2] / "seed" / "outlets.json"


@dataclass(frozen=True, slots=True)
class _CompiledSectionRule:
    """Compiled per-outlet URL regex rule from seed/outlets.json section_map."""

    pattern: re.Pattern[str]
    category: str | None
    subcategory: str | None
    content_type: str


_OUTLET_SECTION_MAP_CACHE: dict[str, tuple[_CompiledSectionRule, ...]] | None = None


def _load_outlet_section_maps(
    outlets_path: Path | None = None,
) -> dict[str, tuple[_CompiledSectionRule, ...]]:
    """Lazily load and cache compiled per-outlet URL section_map regex rules."""
    global _OUTLET_SECTION_MAP_CACHE
    if outlets_path is None and _OUTLET_SECTION_MAP_CACHE is not None:
        return _OUTLET_SECTION_MAP_CACHE

    target_path = outlets_path or _OUTLETS_SEED_PATH
    if not target_path.exists():
        if outlets_path is None:
            _OUTLET_SECTION_MAP_CACHE = {}
        return {}

    with target_path.open("r", encoding="utf-8") as fh:
        outlets = json.load(fh)

    compiled: dict[str, tuple[_CompiledSectionRule, ...]] = {}
    for item in outlets:
        oid = str(item.get("id") or "").strip()
        raw_map = item.get("section_map")
        if not oid or not isinstance(raw_map, dict):
            continue
        rules: list[_CompiledSectionRule] = []
        for regex_str, mapping in raw_map.items():
            if (
                not isinstance(regex_str, str)
                or not isinstance(mapping, (list, tuple))
                or len(mapping) != 3
            ):
                continue
            cat, sub, ct = mapping
            cat_val = str(cat).strip() if cat is not None and str(cat).strip() else None
            sub_val = str(sub).strip() if sub is not None and str(sub).strip() else None
            ct_val = str(ct).strip() if ct is not None and str(ct).strip() else "news"
            rules.append(
                _CompiledSectionRule(
                    pattern=re.compile(regex_str, re.IGNORECASE),
                    category=cat_val,
                    subcategory=sub_val,
                    content_type=ct_val,
                )
            )
        if rules:
            compiled[oid] = tuple(rules)

    if outlets_path is None:
        _OUTLET_SECTION_MAP_CACHE = compiled
    return compiled


def _match_outlet_section_url(
    url: str,
    outlet_id: str,
) -> tuple[str | None, str | None, str | None, bool]:
    """Match URL path against per-outlet compiled section_map regexes."""
    parsed = urlparse(url.strip())
    host = (parsed.hostname or "").lower()
    if host == "news.google.com":
        return None, None, None, False
    path = normalize_bangla(unquote(parsed.path)).strip()
    if not path:
        return None, None, None, False

    rules = _load_outlet_section_maps().get(outlet_id)
    if not rules:
        return None, None, None, False

    for rule in rules:
        if rule.pattern.search(path):
            return rule.category, rule.subcategory, rule.content_type, True
    return None, None, None, False


def _match_section_tokens(
    tokens: Sequence[str],
) -> tuple[str | None, str | None, str | None]:
    """Map a list of normalized section tokens to (category, subcategory, content_type)."""
    category: str | None = None
    subcategory: str | None = None
    content_type: str | None = None
    content_priority = -1

    for tok in tokens:
        ct_hit = _SECTION_CONTENT_TYPE_MAP.get(tok)
        if ct_hit is not None:
            ct, ct_sub = ct_hit
            prio = _CONTENT_TYPE_PRIORITY.get(ct, 0)
            if prio > content_priority:
                content_type = ct
                content_priority = prio
                if ct_sub is not None:
                    subcategory = ct_sub

        topic_hit = _SECTION_TOPIC_MAP.get(tok)
        if topic_hit is not None:
            cat, topic_sub = topic_hit
            if category is None or (category == "other" and cat != "other"):
                category = cat
            if topic_sub is not None and subcategory is None:
                subcategory = topic_sub

    if subcategory == "travel" and content_type == "feature":
        content_type = "news"

    return category, subcategory, content_type


def _classify_from_url_and_sections_detailed(
    url: str | None,
    rss_categories: Sequence[str] | None = None,
    outlet_id: str | None = None,
) -> tuple[str | None, str | None, str, str | None]:
    """Internal helper returning (category, subcategory, content_type, source)."""
    url_cat: str | None = None
    url_sub: str | None = None
    url_ct: str | None = None

    if url:
        outlet_matched = False
        if outlet_id:
            url_cat, url_sub, url_ct, outlet_matched = _match_outlet_section_url(url, outlet_id)
        if not outlet_matched:
            url_cat, url_sub, url_ct = _match_section_tokens(_extract_url_section_tokens(url))
        elif url_cat is None or url_sub is None or url_ct is None:
            shared_cat, shared_sub, shared_ct = _match_section_tokens(
                _extract_url_section_tokens(url)
            )
            if url_cat is None:
                url_cat = shared_cat
            if url_sub is None:
                url_sub = shared_sub
            if url_ct is None:
                url_ct = shared_ct

    rss_cat: str | None = None
    rss_sub: str | None = None
    rss_ct: str | None = None
    if rss_categories:
        rss_cat, rss_sub, rss_ct = _match_section_tokens(
            _extract_rss_section_tokens(rss_categories)
        )

    category = url_cat if url_cat is not None else rss_cat
    subcategory = url_sub if url_sub is not None else rss_sub

    # Pick the highest-priority non-news content type across URL and RSS.
    url_prio = _CONTENT_TYPE_PRIORITY.get(url_ct or "news", 0)
    rss_prio = _CONTENT_TYPE_PRIORITY.get(rss_ct or "news", 0)
    if url_ct is not None and url_prio >= rss_prio:
        content_type = url_ct
    elif rss_ct is not None:
        content_type = rss_ct
    else:
        content_type = "news"

    if content_type in ("opinion", "editorial") and subcategory is None:
        subcategory = "opinion"
    elif subcategory == "travel" and content_type == "feature":
        content_type = "news"

    source: str | None = None
    if url_cat is not None or (url_ct is not None and url_ct != "news"):
        source = "url_section"
    elif rss_cat is not None or (rss_ct is not None and rss_ct != "news"):
        source = "rss_section"

    if subcategory == "travel" and content_type == "feature":
        content_type = "news"

    return category, subcategory, content_type, source


def classify_from_url_and_sections(
    url: str | None,
    rss_categories: Sequence[str] | None = None,
    outlet_id: str | None = None,
) -> tuple[str | None, str | None, str]:
    """Map BD outlet URL paths and RSS categories to (category, subcategory, content_type)."""
    category, subcategory, content_type, _ = _classify_from_url_and_sections_detailed(
        url, rss_categories, outlet_id=outlet_id
    )
    if subcategory == "travel" and content_type == "feature":
        content_type = "news"

    return category, subcategory, content_type


def detect_content_type(
    title: str,
    body: str,
    *,
    url: str | None = None,
    rss_categories: Sequence[str] | None = None,
    outlet_id: str | None = None,
) -> str:
    """Detect content_type in ('news', 'opinion', 'editorial', 'feature', 'analysis')."""
    _, _, section_ct = classify_from_url_and_sections(
        url, rss_categories, outlet_id=outlet_id
    )
    if section_ct != "news":
        return section_ct

    raw_body_norm = normalize_bangla(body)
    has_bbc_read_time = bool(_BBC_READ_TIME_RE.search(raw_body_norm))

    title_norm = normalize_bangla(title)
    body_norm = normalize_bangla(strip_article_boilerplate(body))

    if any(p.search(title_norm) for p in _EDITORIAL_TITLE_PATTERNS) or any(
        p.search(body_norm) for p in _EDITORIAL_BODY_PATTERNS
    ):
        return "editorial"

    if (
        _EDITORIAL_HEURISTIC_TITLE_RE.search(title_norm)
        and not _QUOTED_ATTRIBUTION_RE.search(body_norm)
    ):
        return "editorial"

    if any(p.search(title_norm) for p in _OPINION_TITLE_PATTERNS) or any(
        p.search(body_norm) for p in _OPINION_BODY_PATTERNS
    ):
        return "opinion"

    if any(p.search(title_norm) for p in _ANALYSIS_TITLE_PATTERNS):
        return "analysis"

    if (
        has_bbc_read_time
        and "?" in title_norm
        and not _BREAKING_INCIDENT_TITLE_RE.search(title_norm)
    ):
        return "analysis"

    if any(p.search(title_norm) for p in _FEATURE_TITLE_PATTERNS):
        return "feature"

    if has_bbc_read_time and not _BREAKING_INCIDENT_TITLE_RE.search(title_norm):
        return "feature"

    return "news"


_TRAVEL_LEAD_ROAD_CONTEXT_RE: re.Pattern[str] = re.compile(
    normalize_bangla(
        r"(?<![\u0980-\u09FF])(?:মহাস[ড়ড়]ক|স[ড়ড়]ক|সেতু|ফ্লাইওভার|এক্সপ্রেসওয়ে|হাইওয়ে)"
        r"|\b(?:highway|road|bridge|expressway)\b"
    ),
    re.IGNORECASE,
)


def detect_travel_alert(title: str, body: str) -> bool:
    """Return True if title/lead describes a roadblock, transit disruption, or closure."""
    title_norm = normalize_bangla(title or "")
    if any(pattern.search(title_norm) for pattern in _TRAVEL_ALERT_PATTERNS):
        return True

    clean_body = strip_article_boilerplate(body or "")
    lead_norm = normalize_bangla(clean_body[:260])
    if not lead_norm:
        return False

    has_road_context = bool(
        _TRAVEL_LEAD_ROAD_CONTEXT_RE.search(title_norm)
        or _TRAVEL_LEAD_ROAD_CONTEXT_RE.search(lead_norm)
    )
    for idx, pattern in enumerate(_TRAVEL_ALERT_PATTERNS):
        if idx == 0 and not has_road_context:
            continue
        if pattern.search(lead_norm):
            return True
    return False


def _keyword_confidence(best_score: float, second_score: float, cap: float = 0.85) -> float:
    """Compute bounded deterministic confidence in (0.0, cap] from weighted keyword scores."""
    if best_score <= 0.0:
        return 0.0
    base = 1.0 - (1.0 / (1.0 + 0.35 * best_score))
    margin_factor = (
        0.5 + 0.5 * ((best_score - second_score) / best_score) if second_score > 0.0 else 1.0
    )
    return round(min(cap, base * margin_factor), 4)


def classify_article(
    title: str,
    body: str,
    *,
    url: str | None = None,
    rss_categories: Sequence[str] | None = None,
    outlet_id: str | None = None,
) -> ClassificationResult:
    """Classify article into one of 9 NewsCategory slugs, subcategory, content_type, and alert."""
    is_travel = detect_travel_alert(title, body)

    sec_cat, sec_sub, sec_ct, sec_source = _classify_from_url_and_sections_detailed(
        url, rss_categories, outlet_id=outlet_id
    )

    content_type = sec_ct
    if content_type == "news":
        content_type = detect_content_type(
            title, body, url=url, rss_categories=rss_categories, outlet_id=outlet_id
        )

    subcategory = sec_sub
    if content_type in ("opinion", "editorial") and subcategory is None:
        subcategory = "opinion"
    elif subcategory == "travel" and content_type == "feature":
        content_type = "news"

    # High-precision outlet URL/RSS topic section takes precedence over keyword heuristics,
    # except /world/ / /international/ sections which can still belong to politics/crime/economy.
    if sec_cat is not None and not (sec_cat == "other" and sec_sub == "international"):
        source = sec_source or "url_section"
        confidence = 0.92 if source == "url_section" else 0.85
        return ClassificationResult(
            category=sec_cat if sec_cat in _NEWS_CATEGORY_SET else "other",
            is_travel_alert=is_travel,
            subcategory=subcategory,
            content_type=content_type,
            confidence=confidence,
            source=source,
        )

    title_norm = normalize_bangla(title).lower()
    if _SPORTS_TITLE_RE.search(title_norm) and sec_sub is None:
        return ClassificationResult(
            category="other",
            is_travel_alert=is_travel,
            subcategory="sports",
            content_type=content_type,
            confidence=0.75,
            source="keywords",
        )
    body_norm = normalize_bangla(strip_article_boilerplate(body)).lower()
    title_tokens = _TOKEN_STREAM_RE.findall(title_norm)
    body_tokens = _TOKEN_STREAM_RE.findall(body_norm)

    title_counts = _score_index_tokens_weighted(title_tokens, _CATEGORY_INDEX)
    body_counts = _score_index_tokens_weighted(body_tokens, _CATEGORY_INDEX)

    best_cat = "other"
    best_score = 0.0
    second_score = 0.0

    for category in NEWS_CATEGORIES:
        if category == "other":
            continue
        t_hits = title_counts.get(category, 0)
        b_hits = body_counts.get(category, 0)
        weighted = (2.5 * t_hits) + (1.0 * b_hits)
        if weighted > best_score:
            second_score = best_score
            best_score = weighted
            best_cat = category
        elif weighted > second_score:
            second_score = weighted

    if best_score > 0.0:
        if best_cat == "economy" and subcategory is None:
            biz_t = _score_index_tokens(title_tokens, _BUSINESS_CUE_INDEX).get("business", 0)
            biz_b = _score_index_tokens(body_tokens, _BUSINESS_CUE_INDEX).get("business", 0)
            if (2.5 * biz_t + biz_b) >= 2.0:
                subcategory = "business"

        confidence = _keyword_confidence(best_score, second_score)
        if content_type != "news" and sec_source is not None:
            confidence = max(confidence, 0.75)

        return ClassificationResult(
            category=best_cat,
            is_travel_alert=is_travel,
            subcategory=None if sec_sub == "international" else subcategory,
            content_type=content_type,
            confidence=confidence,
            source="keywords",
        )

    # No core category matched: check display-only subcategory keywords (sports, tech, etc.).
    if subcategory is None:
        sub_t = _score_index_tokens(title_tokens, _SUBCATEGORY_INDEX)
        sub_b = _score_index_tokens(body_tokens, _SUBCATEGORY_INDEX)
        best_sub: str | None = None
        best_sub_score = 0.0
        second_sub_score = 0.0
        for sub_name in _SUBCATEGORY_KEYWORDS:
            weighted = (2.5 * sub_t.get(sub_name, 0)) + (1.0 * sub_b.get(sub_name, 0))
            if weighted > best_sub_score:
                second_sub_score = best_sub_score
                best_sub_score = weighted
                best_sub = sub_name
            elif weighted > second_sub_score:
                second_sub_score = weighted

        if best_sub is not None and best_sub_score > 0.0:
            return ClassificationResult(
                category="other",
                is_travel_alert=is_travel,
                subcategory=best_sub,
                content_type=content_type,
                confidence=_keyword_confidence(best_sub_score, second_sub_score, cap=0.75),
                source="keywords",
            )

    has_section_ct = content_type != "news" and sec_source is not None
    default_conf = 0.75 if has_section_ct else 0.0
    default_source = sec_source if has_section_ct and sec_source is not None else "default"
    return ClassificationResult(
        category="other",
        is_travel_alert=is_travel,
        subcategory=subcategory,
        content_type=content_type,
        confidence=default_conf,
        source=default_source,
    )


class EmbeddingCategoryClassifier:
    """Zero-extra-dependency (numpy-only) L2-normalized ridge classifier over embeddings."""

    DEFAULT_MODEL_PATH: Path = (
        Path(__file__).resolve().parents[2] / "seed" / "category_classifier_bge_m3.npz"
    )

    def __init__(
        self,
        alpha: float = 1.0,
        temperature: float = 0.2,
        *,
        sample_weight_mode: str = "balanced",
        include_bias: bool = False,
        min_emb_conf: float = 0.45,
        override_high_lex_conf: float = 0.70,
    ) -> None:
        if alpha <= 0.0:
            raise ValueError("alpha must be > 0")
        if temperature <= 0.0:
            raise ValueError("temperature must be > 0")
        if sample_weight_mode not in ("balanced", "sqrt", "none"):
            raise ValueError(f"Unsupported sample_weight_mode: {sample_weight_mode}")
        self.alpha = float(alpha)
        self.temperature = float(temperature)
        self.sample_weight_mode = sample_weight_mode
        self.include_bias = bool(include_bias)
        self.min_emb_conf = float(min_emb_conf)
        self.override_high_lex_conf = float(override_high_lex_conf)
        self.classes_: tuple[str, ...] = ()
        self._weights: np.ndarray | None = None
        self._dim: int = 0

    @property
    def is_fitted(self) -> bool:
        """Return True when the classifier has fitted weights."""
        return self._weights is not None and len(self.classes_) > 0

    @staticmethod
    def _l2_normalize_rows(matrix: np.ndarray) -> np.ndarray:
        norms = np.linalg.norm(matrix, axis=1, keepdims=True)
        safe_norms = np.where(norms > 1e-12, norms, 1.0)
        return matrix / safe_norms

    def _augment_features(self, matrix: np.ndarray) -> np.ndarray:
        if not self.include_bias:
            return matrix
        return np.hstack([matrix, np.ones((matrix.shape[0], 1), dtype=matrix.dtype)])

    def fit(
        self,
        vectors: Sequence[Sequence[float]] | np.ndarray,
        labels: Sequence[str],
    ) -> EmbeddingCategoryClassifier:
        """Fit a class-weighted L2-normalized ridge classifier on (N, D) embeddings."""
        x = np.asarray(vectors, dtype=np.float64)
        if x.ndim != 2 or x.shape[0] == 0 or x.shape[1] == 0:
            raise ValueError("vectors must be a non-empty 2D array of shape (n_samples, dim)")
        if len(labels) != x.shape[0]:
            raise ValueError("vectors and labels must have the same length")

        n_samples, dim = x.shape
        classes = tuple(sorted(set(labels)))
        if not classes:
            raise ValueError("labels must contain at least one class")
        class_to_idx = {cls: idx for idx, cls in enumerate(classes)}
        n_classes = len(classes)

        x_norm = self._augment_features(self._l2_normalize_rows(x))
        feat_dim = x_norm.shape[1]

        y = np.zeros((n_samples, n_classes), dtype=np.float64)
        counts = np.zeros(n_classes, dtype=np.float64)
        for i, lbl in enumerate(labels):
            c_idx = class_to_idx[lbl]
            y[i, c_idx] = 1.0
            counts[c_idx] += 1.0

        if self.sample_weight_mode == "none":
            sample_weights = np.ones(n_samples, dtype=np.float64)
        else:
            raw_w = np.array(
                [n_samples / (n_classes * counts[class_to_idx[lbl]]) for lbl in labels],
                dtype=np.float64,
            )
            sample_weights = np.sqrt(raw_w) if self.sample_weight_mode == "sqrt" else raw_w
        sqrt_w = np.sqrt(sample_weights)[:, np.newaxis]
        xw = x_norm * sqrt_w
        yw = y * sqrt_w

        # Solve primal when N >= feat_dim and Woodbury dual when N < feat_dim.
        if n_samples >= feat_dim:
            gram = xw.T @ xw
            gram[np.diag_indices(feat_dim)] += self.alpha
            weights = np.linalg.solve(gram, xw.T @ yw)
        else:
            kernel = xw @ xw.T
            kernel[np.diag_indices(n_samples)] += self.alpha
            dual = np.linalg.solve(kernel, yw)
            weights = xw.T @ dual

        self.classes_ = classes
        self._weights = weights
        self._dim = dim
        return self

    def predict_proba(self, vector: Sequence[float] | np.ndarray) -> dict[str, float]:
        """Return softmax probability distribution over fitted classes for one embedding."""
        if not self.is_fitted or self._weights is None:
            raise RuntimeError("EmbeddingCategoryClassifier must be fitted before predict")

        q = np.asarray(vector, dtype=np.float64).reshape(-1)
        if q.shape[0] != self._dim:
            raise ValueError(f"Expected vector of dimension {self._dim}, got {q.shape[0]}")

        norm = float(np.linalg.norm(q))
        if norm <= 1e-12:
            return {cls: 0.0 for cls in self.classes_}

        q_norm = q / norm
        if self.include_bias:
            q_feat = np.concatenate([q_norm, np.array([1.0], dtype=np.float64)])
        else:
            q_feat = q_norm
        scores = q_feat @ self._weights

        if len(self.classes_) == 1:
            conf = float(np.clip(scores[0], 0.0, 1.0))
            return {self.classes_[0]: conf}

        scaled = scores / self.temperature
        scaled -= np.max(scaled)
        exp_scores = np.exp(scaled)
        probs = exp_scores / np.sum(exp_scores)
        return {cls: float(prob) for cls, prob in zip(self.classes_, probs, strict=True)}

    def predict(self, vector: Sequence[float] | np.ndarray) -> tuple[str, float]:
        """Predict (category, confidence) for a single embedding vector."""
        if not self.is_fitted or self._weights is None:
            raise RuntimeError("EmbeddingCategoryClassifier must be fitted before predict")

        q = np.asarray(vector, dtype=np.float64).reshape(-1)
        if q.shape[0] != self._dim:
            raise ValueError(f"Expected vector of dimension {self._dim}, got {q.shape[0]}")

        if float(np.linalg.norm(q)) <= 1e-12:
            return ("other", 0.0)

        probs = self.predict_proba(q)
        best_label = max(probs, key=lambda lbl: (probs[lbl], lbl != "other"))
        return (best_label, round(probs[best_label], 4))

    def save(self, path: Path) -> None:
        """Persist fitted ridge weights and calibrated fusion thresholds cleanly as .npz."""
        if not self.is_fitted or self._weights is None:
            raise RuntimeError("Cannot save an unfitted EmbeddingCategoryClassifier")
        path.parent.mkdir(parents=True, exist_ok=True)
        np.savez_compressed(
            path,
            weights=self._weights,
            classes=np.array(self.classes_, dtype=str),
            alpha=np.array([self.alpha], dtype=np.float64),
            temperature=np.array([self.temperature], dtype=np.float64),
            include_bias=np.array([1 if self.include_bias else 0], dtype=np.int64),
            dim=np.array([self._dim], dtype=np.int64),
            min_emb_conf=np.array([self.min_emb_conf], dtype=np.float64),
            override_high_lex_conf=np.array([self.override_high_lex_conf], dtype=np.float64),
            sample_weight_mode=np.array([self.sample_weight_mode], dtype=str),
        )

    @classmethod
    def load(cls, path: Path) -> EmbeddingCategoryClassifier:
        """Load a saved .npz classifier without pickle execution."""
        with np.load(path, allow_pickle=False) as data:
            weights = np.asarray(data["weights"], dtype=np.float64)
            classes = tuple(str(c) for c in data["classes"].tolist())
            alpha = float(data["alpha"][0])
            temperature = float(data["temperature"][0])
            include_bias = bool(int(data["include_bias"][0]))
            dim = int(data["dim"][0])
            min_emb_conf = (
                float(data["min_emb_conf"][0]) if "min_emb_conf" in data else 0.45
            )
            override_high_lex_conf = (
                float(data["override_high_lex_conf"][0])
                if "override_high_lex_conf" in data
                else 0.70
            )
            sample_weight_mode = (
                str(data["sample_weight_mode"][0])
                if "sample_weight_mode" in data
                else "balanced"
            )
        inst = cls(
            alpha=alpha,
            temperature=temperature,
            sample_weight_mode=sample_weight_mode,
            include_bias=include_bias,
            min_emb_conf=min_emb_conf,
            override_high_lex_conf=override_high_lex_conf,
        )
        inst.classes_ = classes
        inst._weights = weights
        inst._dim = dim
        return inst

    @classmethod
    def load_default(cls) -> EmbeddingCategoryClassifier | None:
        """Load the default calibrated classifier if present on disk, else None."""
        if cls.DEFAULT_MODEL_PATH.exists():
            return cls.load(cls.DEFAULT_MODEL_PATH)
        return None


def fuse_lexical_and_embedding(
    lex: ClassificationResult,
    emb_probs: dict[str, float],
    *,
    min_emb_conf: float = 0.45,
    override_high_lex_conf: float = 0.70,
) -> ClassificationResult:
    """Fuse deterministic lexical/URL rules with calibrated embedding class probabilities."""
    if not emb_probs:
        return lex
    if lex.subcategory == "travel":
        return lex
    if lex.subcategory == "sports" and lex.category == "other":
        return lex
    if lex.source in ("url_section", "rss_section") and (
        lex.category != "other" or lex.subcategory in ("sports", "entertainment", "travel")
    ):
        return lex

    emb_cat = max(emb_probs, key=lambda lbl: (emb_probs[lbl], lbl != "other"))
    emb_conf = round(float(emb_probs[emb_cat]), 4)
    effective_override_cap = min(override_high_lex_conf, 0.70)

    def _upgraded(cat: str, conf: float) -> ClassificationResult:
        sub = lex.subcategory
        if lex.content_type not in ("opinion", "editorial"):
            if cat == "other":
                sub = lex.subcategory
            elif cat == "economy" and sub == "business":
                sub = "business"
            else:
                sub = None
        return ClassificationResult(
            category=cat if cat in _NEWS_CATEGORY_SET else "other",
            is_travel_alert=lex.is_travel_alert,
            subcategory=sub,
            content_type=lex.content_type,
            confidence=conf,
            source="embedding",
        )

    if lex.category == "other" and emb_cat != "other" and emb_conf >= min_emb_conf:
        return _upgraded(emb_cat, emb_conf)

    if (
        lex.category != "other"
        and lex.confidence < effective_override_cap
        and emb_cat != lex.category
        and emb_conf >= max(min_emb_conf + 0.12, lex.confidence + 0.08)
    ):
        return _upgraded(emb_cat, emb_conf)

    if lex.category != "other" and emb_cat == lex.category:
        return ClassificationResult(
            category=lex.category,
            is_travel_alert=lex.is_travel_alert,
            subcategory=lex.subcategory,
            content_type=lex.content_type,
            confidence=max(lex.confidence, emb_conf),
            source=lex.source,
        )

    return lex


def resolve_cluster_classification(
    votes: Sequence[tuple[str, str | None, str, float]],
) -> tuple[str, str | None, str]:
    """Resolve cluster (category, subcategory, content_type) via equal-weight confidence vote.

    Each vote tuple is ``(category, subcategory, content_type, confidence)``.
    """
    if not votes:
        return ("other", None, "news")

    cat_weights: dict[str, float] = defaultdict(float)
    ctype_weights: dict[str, float] = defaultdict(float)
    weighted_votes: list[tuple[str, str | None, str, float]] = []

    for raw_cat, raw_sub, raw_ct, confidence in votes:
        cat = raw_cat if raw_cat in _NEWS_CATEGORY_SET else "other"
        ct = raw_ct if raw_ct in _CONTENT_TYPE_SET else "news"
        sub = raw_sub.strip().lower() if isinstance(raw_sub, str) and raw_sub.strip() else None

        weight = max(0.05, min(1.0, float(confidence)))

        cat_weights[cat] += weight
        ctype_weights[ct] += weight
        weighted_votes.append((cat, sub, ct, weight))

    best_category = max(
        cat_weights,
        key=lambda c: (cat_weights[c], c != "other", -NEWS_CATEGORIES.index(c)),
    )
    best_content_type = max(
        ctype_weights,
        key=lambda ct: (ctype_weights[ct], -CONTENT_TYPES.index(ct)),
    )

    # Vote on subcategory among votes consistent with the winning category.
    sub_weights: dict[str, float] = defaultdict(float)
    total_consistent_weight = 0.0
    is_opinion_like = best_content_type in ("opinion", "editorial")

    for cat, sub, _, weight in weighted_votes:
        if cat != best_category and not (is_opinion_like and sub == "opinion"):
            continue
        total_consistent_weight += weight
        if sub is None:
            continue
        if sub == "opinion" and not is_opinion_like:
            continue
        sub_weights[sub] += weight

    best_subcategory: str | None = None
    if sub_weights and total_consistent_weight > 0.0:
        candidate_sub = max(sub_weights, key=lambda s: (sub_weights[s], s))
        if sub_weights[candidate_sub] >= 0.25 * total_consistent_weight:
            best_subcategory = candidate_sub

    if best_subcategory is None and is_opinion_like:
        best_subcategory = "opinion"

    return (best_category, best_subcategory, best_content_type)
