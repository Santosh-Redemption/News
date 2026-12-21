"""3-way grey-zone cluster pair verifier (deterministic rules + optional LLM tie-breaker)."""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal, Protocol

import instructor
import litellm
from pydantic import BaseModel, field_validator
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db.repositories import get_today_llm_spend_usd, record_llm_usage
from app.pipeline.llm_profiles import get_llm_profile, get_model_spec, is_gemma4_model
from app.pipeline.llm_utils import (
    _maybe_savepoint,
    acquire_model_slot,
    build_instructor_client,
    build_llm_request_kwargs,
    estimate_messages_tokens,
    get_model_daily_exhausted_until,
    persist_model_exhausted_safe,
    persist_model_usage_safe,
    reconcile_model_slot,
    record_model_error,
    record_model_success,
    resolve_instructor_mode,
    select_candidates_for_task,
)
from app.worker_telemetry import LlmCallEvent, emit

logger = logging.getLogger(__name__)
litellm.drop_params = True

PairDecision = Literal["same_event", "followup", "different"]

_FALLBACK_INPUT_PRICE_PER_1M = 0.15
_FALLBACK_OUTPUT_PRICE_PER_1M = 0.60
PROXY_PAIR_VERIFIER_MAX_TOKENS = 512
DEFAULT_PAIR_VERIFIER_MAX_TOKENS = 40
_pair_verifier_gemma_calls_this_tick: int = 0


def reset_pair_verifier_tick_counters() -> None:
    """Reset per-tick pair-verifier counters at the start of each worker pass."""
    global _pair_verifier_gemma_calls_this_tick
    _pair_verifier_gemma_calls_this_tick = 0

_BN_TO_ASCII_DIGITS = str.maketrans("০১২৩৪৫৬৭৮৯", "0123456789")

# Mask clock times and calendar day+month phrases before numeric anchor extraction.
_CLOCK_TIME_RE = re.compile(
    r"(?:\b\d{1,2}:\d{2}(?:\s*(?:am|pm|a\.m\.|p\.m\.))?\b"
    r"|\b\d{1,2}\s*(?:am|pm|a\.m\.|p\.m\.)\b"
    r"|\d{1,2}\s*(?:টা(?:র|য়|য়|র\s+দিকে)?|মিনিট|ঘণ্টা))",
    re.IGNORECASE | re.UNICODE,
)
_MONTH_NAMES_EN = (
    r"january|february|march|april|may|june|july|august|september|october|november|december"
    r"|jan|feb|mar|apr|jun|jul|aug|sep|sept|oct|nov|dec"
)
_MONTH_NAMES_BN = (
    r"জানুয়ারি|জানুয়ারি|ফেব্রুয়ারি|ফেব্রুয়ারি|মার্চ|এপ্রিল|মে|জুন|জুলাই|আগস্ট|সেপ্টেম্বর|অক্টোবর|নভেম্বর|ডিসেম্বর"
    r"|বৈশাখ|জ্যৈষ্ঠ|আষাঢ়|আষাঢ়|শ্রাবণ|ভাদ্র|আশ্বিন|কার্তিক|অগ্রহায়ণ|অগ্রহায়ণ|পৌষ|মাঘ|ফাল্গুন|চৈত্র"
)
_DATE_PHRASE_RE = re.compile(
    rf"(?:\b\d{{1,2}}(?:st|nd|rd|th)?\s+(?:{_MONTH_NAMES_EN})\b"
    rf"|\b(?:{_MONTH_NAMES_EN})\s+\d{{1,2}}(?:st|nd|rd|th)?\b"
    rf"|\d{{1,2}}\s*(?:{_MONTH_NAMES_BN})"
    rf"|(?:{_MONTH_NAMES_BN})\s*\d{{1,2}})",
    re.IGNORECASE | re.UNICODE,
)
_DURATION_EN_RE = re.compile(
    r"\b\d+\s*(?:hours?|hrs?|days?|minutes?)\b",
    re.IGNORECASE,
)
_SOUTH_ASIAN_GROUPED_INT_RE = re.compile(r"\b\d{1,3}(?:,\d{2})+(?:,\d{3})\b")
_NUMBER_TOKEN_RE = re.compile(r"\d+(?:,\d{3})*(?:\.\d+)?")
_RARE_NUM_PREFIX_RE = re.compile(r"(?:(?:^|\b)(?:tk\.?|taka)|৳)\s*$", re.IGNORECASE)
_RARE_NUM_SUFFIX_RE = re.compile(
    r"^\s*(?:[-–]?\s*(?:years?|yrs?|crore|cr|lakh|lakhs|million|billion|tk|taka)\b|%|কোটি|লাখ|লক্ষ|বছর)",
    re.IGNORECASE | re.UNICODE,
)

# Reaction / protest / condemnation framing cues (checked on headline).
_REACTION_EN_RE = re.compile(
    r"\b(?:protest(?:s|ed|ing|er|ers)?|rall(?:y|ies|ied)|condemn(?:s|ed|ing|ation)?|"
    r"demand(?:s|ed|ing)?|human\s+chain|demonstrat(?:ion|ions|or|ors)|"
    r"outrage|slam(?:s|med)?|denounc(?:e|es|ed|ing)|calls?\s+for\s+justice|"
    r"protest\s+march|sit-in|vigil)\b",
    re.IGNORECASE,
)
_NON_PROTEST_DEMAND_RE = re.compile(
    r"\b(?:gas|power|electricity|energy|fuel|water|oil|coal|market|consumer|"
    r"domestic|export|import|credit|loan|dollar|peak|rising|growing|ransom|extortion)"
    r"(?:\s*(?:,|and)\s*(?:gas|power|electricity|energy|fuel|water|oil|coal))*"
    r"\s+demands?\b"
    r"|\bdemand(?:s|ed|ing)?\s+(?:ransom|extortion|money|tk|taka|crore|lakh)\b"
    r"|(?:চাঁদা(?:র)?|মুক্তিপণ(?:ের)?)\s+দাবি(?:তে|র)?",
    re.IGNORECASE | re.UNICODE,
)
_REACTION_BN_STRONG = (
    "বিক্ষোভ",
    "প্রতিবাদ",
    "মানববন্ধন",
    "নিন্দা",
    "উদ্বেগ",
    "ক্ষোভ",
    "প্রতিবাদে",
    "বিক্ষোভে",
    "বিচার দাবি",
    "বিচারের দাবি",
    "শাস্তির দাবি",
    "পদত্যাগ দাবি",
    "পদত্যাগের দাবি",
    "মুক্তির দাবি",
    "প্রত্যাহারের দাবি",
    "দাবিতে",
    "দাবি জানিয়ে",
    "দাবি জানিয়ে",
    "দাবি জানান",
)
# Exclude bare "দাবি করে/করেছে/করেছেন" (which means "claimed", not a protest demand).
_BN_DABI_CLAIM_RE = re.compile(
    r"(?:পুলিশের|র‍্যাবের|র্যাবের|তাদের|তার|তাঁর|ইসরায়েলের|ইসরায়েলের)\s+দাবি|"
    r"দাবি\s+(?:করে|করেছে|করেছেন|করেন|করা\s+হয়|করা\s+হয়)",
    re.UNICODE,
)

# Prospective vs completed stage-shift cues (headline).
_PROSPECTIVE_EN_RE = re.compile(
    r"\b(?:tomorrow|will\s+(?:visit|arrive|begin|start|hold|meet|launch|open|announce)|"
    r"set\s+to\s+(?:visit|arrive|begin|start|hold|meet|launch|open)|"
    r"scheduled\s+to|slated\s+for|ahead\s+of|expected\s+to\s+(?:visit|arrive|begin)|"
    r"to\s+(?:visit|arrive|begin|hold\s+talks))\b",
    re.IGNORECASE,
)
_PROSPECTIVE_BN_MARKERS = (
    "আগামীকাল",
    "সফর করবেন",
    "আসছেন",
    "শুরু হবে",
    "অনুষ্ঠিত হবে",
    "বৈঠকে বসবেন",
    "উদ্বোধন করবেন",
    "ঘোষণা দেবেন",
    "হতে যাচ্ছে",
    "যাচ্ছেন আগামীকাল",
)
_COMPLETED_EN_RE = re.compile(
    r"\b(?:arrived|arrives|reached|reaches|begins|began|started|concluded|concludes|"
    r"inaugurated|held\s+talks|returned\s+home)\b",
    re.IGNORECASE,
)
_COMPLETED_BN_MARKERS = (
    "পৌঁছেছেন",
    "পৌঁছেছে",
    "শুরু হয়েছে",
    "শুরু হয়েছে",
    "শেষ হয়েছে",
    "শেষ হয়েছে",
    "উদ্বোধন করেছেন",
    "বৈঠক সম্পন্ন",
    "সম্পন্ন হয়েছে",
    "সম্পন্ন হয়েছে",
    "সফর শেষে",
    "দেশে ফিরেছেন",
)
_TOLL_PROGRESSION_EN_RE = re.compile(
    r"\b(?:toll\s+(?:rises|climbs|reaches|hits)|death\s+toll|rises\s+to|climbs\s+to|"
    r"succumbs?\s+to|dies?\s+at\s+hospital|another\s+(?:dies|killed))\b",
    re.IGNORECASE,
)
_TOLL_PROGRESSION_BN_MARKERS = (
    "মৃত বেড়ে",
    "মৃত বেড়ে",
    "মৃত্যু বেড়ে",
    "মৃত্যু বেড়ে",
    "নিহত বেড়ে",
    "নিহত বেড়ে",
    "মৃতের সংখ্যা বেড়ে",
    "মৃতের সংখ্যা বেড়ে",
    "মৃত্যুর সংখ্যা",
    "চিকিৎসাধীন অবস্থায় মৃত্যু",
    "চিকিৎসাধীন অবস্থায় মৃত্যু",
    "আরও একজনের মৃত্যু",
)
_FOLLOWUP_LEGAL_EN_RE = re.compile(
    r"\b(?:case\s+filed|probe\s+(?:body|committee|panel)|investigation\s+committee|"
    r"remand(?:ed)?|chargesheet|charge\s+sheet|autopsy|post-mortem|inquiry\s+committee)\b",
    re.IGNORECASE,
)
_FOLLOWUP_LEGAL_BN_MARKERS = (
    "মামলা দায়ের",
    "মামলা দায়ের",
    "মামলা হয়েছে",
    "মামলা হয়েছে",
    "তদন্ত কমিটি",
    "রিমান্ডে",
    "রিমান্ড মঞ্জুর",
    "চার্জশিট",
    "অভিযোগপত্র",
    "ময়নাতদন্ত",
    "ময়নাতদন্ত",
)

# Referral location cues (hospital / court / headquarters briefing) for geo conflict relaxation.
_REFERRAL_EN_RE = re.compile(
    r"\b(?:dmch|dhaka\s+medical|burn\s+institute|high\s+court|supreme\s+court|"
    r"press\s+(?:briefing|conference)|ispr|police\s+headquarters|autopsy|post-mortem|"
    r"referred\s+to|shifted\s+to|admitted\s+to\s+dmch)\b",
    re.IGNORECASE,
)
_REFERRAL_BN_MARKERS = (
    "ঢামেক",
    "ঢাকা মেডিকেল",
    "মেডিকেল কলেজ হাসপাতাল",
    "বার্ন ইনস্টিটিউট",
    "হাইকোর্ট",
    "সুপ্রিম কোর্ট",
    "সংবাদ সম্মেলন",
    "ব্রিফিং",
    "আইএসপিআর",
    "পুলিশ সদর দপ্তর",
    "ডিবি কার্যালয়",
    "ডিবি কার্যালয়",
    "ময়নাতদন্ত",
    "ময়নাতদন্ত",
)

# Bilingual canonical entity map for cross-lingual (bn <-> en) anchor matching.
_CANONICAL_ENTITY_MAP: dict[str, str] = {
    "ঢাকা": "dhaka",
    "dhaka": "dhaka",
    "চট্টগ্রাম": "chattogram",
    "chattogram": "chattogram",
    "chittagong": "chattogram",
    "বান্দরবান": "bandarban",
    "bandarban": "bandarban",
    "সিলেট": "sylhet",
    "sylhet": "sylhet",
    "রাজশাহী": "rajshahi",
    "rajshahi": "rajshahi",
    "খুলনা": "khulna",
    "khulna": "khulna",
    "বরিশাল": "barishal",
    "barishal": "barishal",
    "barisal": "barishal",
    "রংপুর": "rangpur",
    "rangpur": "rangpur",
    "ময়মনসিংহ": "mymensingh",
    "ময়মনসিংহ": "mymensingh",
    "mymensingh": "mymensingh",
    "কক্সবাজার": "coxsbazar",
    "coxs": "coxsbazar",
    "cox": "coxsbazar",
    "গাজীপুর": "gazipur",
    "gazipur": "gazipur",
    "নারায়ণগঞ্জ": "narayanganj",
    "নারায়ণগঞ্জ": "narayanganj",
    "narayanganj": "narayanganj",
    "কুমিল্লা": "cumilla",
    "cumilla": "cumilla",
    "comilla": "cumilla",
    "বগুড়া": "bogura",
    "বগুড়া": "bogura",
    "bogura": "bogura",
    "bogra": "bogura",
    "যশোর": "jashore",
    "jashore": "jashore",
    "jessore": "jashore",
    "টাঙ্গাইল": "tangail",
    "tangail": "tangail",
    "ফেনী": "feni",
    "feni": "feni",
    "নোয়াখালী": "noakhali",
    "নোয়াখালী": "noakhali",
    "noakhali": "noakhali",
    "রাঙামাটি": "rangamati",
    "রাঙ্গামাটি": "rangamati",
    "rangamati": "rangamati",
    "খাগড়াছড়ি": "khagrachhari",
    "খাগড়াছড়ি": "khagrachhari",
    "khagrachhari": "khagrachhari",
    "khagrachari": "khagrachhari",
    "রুমা": "ruma",
    "ruma": "ruma",
    "থানচি": "thanchi",
    "thanchi": "thanchi",
    "টেকনাফ": "teknaf",
    "teknaf": "teknaf",
    "উখিয়া": "ukhiya",
    "উখিয়া": "ukhiya",
    "ukhiya": "ukhiya",
    "মিরপুর": "mirpur",
    "mirpur": "mirpur",
    "উত্তরা": "uttara",
    "uttara": "uttara",
    "গুলশান": "gulshan",
    "gulshan": "gulshan",
    "শাহবাগ": "shahbagh",
    "shahbagh": "shahbagh",
    "shahbag": "shahbagh",
    "মতিঝিল": "motijheel",
    "motijheel": "motijheel",
    "সাভার": "savar",
    "savar": "savar",
    "আশুলিয়া": "ashulia",
    "আশুলিয়া": "ashulia",
    "ashulia": "ashulia",
    "ঢামেক": "dmch",
    "dmch": "dmch",
    "কেএনএফ": "knf",
    "knf": "knf",
    "বিজিবি": "bgb",
    "bgb": "bgb",
    "র‍্যাব": "rab",
    "র্যাব": "rab",
    "rab": "rab",
    "বিএনপি": "bnp",
    "bnp": "bnp",
    "এনসিপি": "ncp",
    "ncp": "ncp",
    "জামায়াত": "jamaat",
    "জামায়াত": "jamaat",
    "jamaat": "jamaat",
    "আওয়ামী": "awami",
    "আওয়ামী": "awami",
    "awami": "awami",
    "হাইকোর্ট": "highcourt",
    "highcourt": "highcourt",
    "সুপ্রিম": "supremecourt",
    "পদ্মা": "padma",
    "padma": "padma",
    "যমুনা": "jamuna",
    "jamuna": "jamuna",
    "মেট্রোরেল": "metrorail",
    "metro": "metrorail",
    "metrorail": "metrorail",
    "বিমানবন্দর": "airport",
    "airport": "airport",
    "শাহজালাল": "shahjalal",
    "shahjalal": "shahjalal",
    "বিসিবি": "bcb",
    "bcb": "bcb",
    "আইএমএফ": "imf",
    "imf": "imf",
    "দুদক": "acc",
    "acc": "acc",
    "ডিএমপি": "dmp",
    "dmp": "dmp",
    "ইউনূস": "yunus",
    "ইউনুস": "yunus",
    "yunus": "yunus",
    "তারেক": "tarique",
    "tarique": "tarique",
    "হাসিনা": "hasina",
    "hasina": "hasina",
    "খালেদা": "khaleda",
    "khaleda": "khaleda",
    "রোহিঙ্গা": "rohingya",
    "rohingya": "rohingya",
    "ইরান": "iran",
    "iran": "iran",
    "ইসরায়েল": "israel",
    "ইসরায়েল": "israel",
    "israel": "israel",
    "পাকিস্তান": "pakistan",
    "pakistan": "pakistan",
    "ভারত": "india",
    "india": "india",
    "চীন": "china",
    "china": "china",
    "রাশিয়া": "russia",
    "রাশিয়া": "russia",
    "russia": "russia",
    "ইউক্রেন": "ukraine",
    "ukraine": "ukraine",
    "ট্রাম্প": "trump",
    "trump": "trump",
}

_EN_STOPWORDS = frozenset(
    {
        "the",
        "and",
        "for",
        "with",
        "from",
        "that",
        "this",
        "have",
        "has",
        "had",
        "are",
        "was",
        "were",
        "been",
        "will",
        "would",
        "could",
        "should",
        "into",
        "over",
        "after",
        "before",
        "under",
        "about",
        "between",
        "through",
        "during",
        "their",
        "there",
        "they",
        "them",
        "then",
        "than",
        "also",
        "more",
        "most",
        "some",
        "such",
        "only",
        "other",
        "said",
        "says",
        "told",
        "today",
        "yesterday",
        "news",
        "report",
        "reports",
        "bangladesh",
        "people",
        "police",
        "government",
        "official",
        "officials",
        "local",
        "country",
        "national",
        "killed",
        "injured",
        "dead",
        "death",
        "fire",
        "crash",
        "crashes",
        "accident",
        "attack",
        "road",
        "roads",
        "truck",
        "trucks",
        "bus",
        "buses",
        "court",
        "courts",
        "case",
        "cases",
        "arrest",
        "arrests",
        "arrested",
        "hospital",
        "hospitals",
        "student",
        "students",
        "worker",
        "workers",
        "victory",
        "day",
        "days",
        "rally",
        "rallies",
        "one",
        "two",
        "three",
        "four",
        "five",
        "six",
        "seven",
        "eight",
        "nine",
        "ten",
        "hurt",
        "filed",
        "sent",
    }
)
_BN_STOPWORDS = frozenset(
    {
        "এবং",
        "করে",
        "করেছে",
        "করেছেন",
        "হয়েছে",
        "হয়েছে",
        "হয়",
        "হয়",
        "থেকে",
        "জন্য",
        "সঙ্গে",
        "নিয়ে",
        "নিয়ে",
        "মধ্যে",
        "একটি",
        "বলেন",
        "জানান",
        "বলেছেন",
        "জানিয়েছেন",
        "জানিয়েছেন",
        "আজ",
        "গতকাল",
        "সকালে",
        "বিকেলে",
        "রাতে",
        "দুপুরে",
        "নতুন",
        "বাংলাদেশ",
        "বাংলাদেশে",
        "বাংলাদেশের",
        "দেশ",
        "দেশে",
        "দেশের",
        "সরকার",
        "পুলিশ",
        "জন",
        "জনের",
        "টাকা",
        "কোটি",
        "লাখ",
        "হাজার",
        "বছর",
        "দিন",
        "মাস",
        "ঘণ্টা",
        "সাল",
        "খবর",
        "প্রতিবেদন",
        "ভিডিও",
        "নিহত",
        "আহত",
        "মৃত্যু",
        "ঘটনা",
        "ঘটনায়",
        "ঘটনায়",
        "এলাকায়",
        "এলাকায়",
        "জেলায়",
        "জেলায়",
        "উপজেলায়",
        "উপজেলায়",
        "সদর",
        "সড়ক",
        "সড়ক",
        "দুর্ঘটনা",
        "আদালত",
        "মামলা",
        "গ্রেপ্তার",
        "গ্রেফতার",
        "আটক",
        "হাসপাতাল",
        "আগুন",
        "দাবি",
        "শিক্ষার্থী",
        "শ্রমিক",
        "বিজয়",
        "বিজয়",
        "দিবস",
        "সমাবেশ",
        "ট্রাক",
        "বাস",
    }
)
_BN_CASE_SUFFIXES = ("গুলো", "দের", "ের", "তে", "কে", "য়ে", "য়ে", "য়", "য়", "ে", "র")
_TOKEN_RE = re.compile(r"[A-Za-z][A-Za-z0-9'-]{1,}|[\u0980-\u09FF]{2,}", re.UNICODE)


@dataclass(slots=True)
class PairContext:
    """Context describing an incoming article (A) and candidate cluster/article (B)."""

    title_a: str
    body_a: str
    lang_a: str
    pub_a: datetime
    district_a: str | None
    extracted_districts_a: list[str] = field(default_factory=list)
    title_b: str = ""
    body_b: str = ""
    lang_b: str = ""
    pub_b: datetime | None = None
    district_b: str | None = None
    mentioned_districts_b: list[str] = field(default_factory=list)
    cos_title: float = 0.0
    cos_body: float = 0.0
    sem_score: float = 0.0


class ClusterPairVerifierProtocol(Protocol):
    """Protocol for 3-way grey-zone pair verifiers (injectable in worker & tests)."""

    async def verify(
        self,
        session: AsyncSession | None,
        ctx: PairContext,
    ) -> PairDecision:
        """Classify pair as 'same_event', 'followup', or 'different'."""
        ...


class _LlmPairDecisionOutput(BaseModel):
    decision: PairDecision

    @field_validator("decision", mode="before")
    @classmethod
    def _coerce_decision(cls, value: Any) -> Any:
        if isinstance(value, dict) and set(value.keys()) == {"decision"}:
            value = value["decision"]
        if isinstance(value, (list, tuple)) and len(value) == 1:
            value = value[0]
        if isinstance(value, str):
            cleaned = (
                value.strip()
                .strip("'\"`.")
                .strip()
                .lower()
                .replace("-", "_")
                .replace(" ", "_")
            )
            if cleaned == "follow_up":
                return "followup"
            return cleaned
        return value


def extract_significant_numbers(text: str) -> set[str]:
    """Extract normalized significant numbers (Bangla+ASCII), ignoring years/dates/times."""
    if not text:
        return set()
    ascii_text = text.translate(_BN_TO_ASCII_DIGITS)
    masked = _CLOCK_TIME_RE.sub(" ", ascii_text)
    masked = _DURATION_EN_RE.sub(" ", masked)
    masked = _DATE_PHRASE_RE.sub(" ", masked)
    masked = _SOUTH_ASIAN_GROUPED_INT_RE.sub(lambda m: m.group(0).replace(",", ""), masked)

    numbers: set[str] = set()
    for match in _NUMBER_TOKEN_RE.finditer(masked):
        raw = match.group(0).replace(",", "")
        try:
            val = float(raw)
        except ValueError:
            continue
        is_int = "." not in raw
        if is_int:
            ival = int(val)
            # Ignore trivial <=0, calendar years 1950..2039, and standalone counts < 10.
            if ival <= 0 or 1950 <= ival <= 2039:
                continue
            if ival < 10:
                prefix = masked[max(0, match.start() - 12) : match.start()]
                suffix = masked[match.end() : match.end() + 24]
                if not (
                    _RARE_NUM_PREFIX_RE.search(prefix)
                    or _RARE_NUM_SUFFIX_RE.search(suffix)
                ):
                    continue
            numbers.add(str(ival))
        else:
            if val <= 0.0:
                continue
            numbers.add(raw.rstrip("0").rstrip(".") if "." in raw else raw)
    return numbers


def has_reaction_framing(title: str, body: str = "") -> bool:
    """Return True when headline frames the story as a protest/reaction/condemnation."""
    del body  # Intentionally headline-only to avoid body-paragraph noise.
    if not title:
        return False
    cleaned = _NON_PROTEST_DEMAND_RE.sub(" ", title)
    if _REACTION_EN_RE.search(cleaned):
        return True
    if any(marker in cleaned for marker in _REACTION_BN_STRONG):
        return True
    if "দাবি" in cleaned and not _BN_DABI_CLAIM_RE.search(cleaned):
        return True
    return False


def has_referral_cue(title: str, body: str = "") -> bool:
    """Return True if text mentions a hospital/court/briefing referral locus (e.g. DMCH)."""
    combined = f"{title} {body[:300]}"
    if _REFERRAL_EN_RE.search(combined):
        return True
    return any(marker in combined for marker in _REFERRAL_BN_MARKERS)


def _strip_bn_suffix(token: str) -> str:
    """Lightly stem Bangla noun case suffixes while keeping root length >= 2."""
    if token in _CANONICAL_ENTITY_MAP:
        return _CANONICAL_ENTITY_MAP[token]
    if token in _BN_STOPWORDS:
        return token
    for suf in _BN_CASE_SUFFIXES:
        if token.endswith(suf) and len(token) - len(suf) >= 2:
            stem = token[: -len(suf)]
            if stem in _CANONICAL_ENTITY_MAP:
                return _CANONICAL_ENTITY_MAP[stem]
            if stem in _BN_STOPWORDS:
                return stem
    for suf in _BN_CASE_SUFFIXES:
        if token.endswith(suf) and len(token) - len(suf) >= 2:
            stem = token[: -len(suf)]
            if len(stem) >= 3:
                return stem
    return token


def extract_entity_tokens(title: str, body: str = "") -> set[str]:
    """Extract canonicalized proper-noun/entity tokens from headline and optional lead."""
    snippet = f"{title} {body[:200]}".strip()
    if not snippet:
        return set()

    tokens: set[str] = set()
    for raw in _TOKEN_RE.findall(snippet):
        if raw[0].isascii():
            low = raw.lower().strip("'-")
            if len(low) < 2:
                continue
            if low in _CANONICAL_ENTITY_MAP:
                tokens.add(_CANONICAL_ENTITY_MAP[low])
                continue
            if low in _EN_STOPWORDS:
                continue
            # Keep acronyms, capitalized proper nouns, or distinctive content words >= 4 chars.
            if raw.isupper() or raw[0].isupper() or len(low) >= 4:
                tokens.add(low)
        else:
            if raw in _BN_STOPWORDS:
                continue
            canon = _strip_bn_suffix(raw)
            if canon in _BN_STOPWORDS:
                continue
            if canon in _CANONICAL_ENTITY_MAP:
                tokens.add(_CANONICAL_ENTITY_MAP[canon])
            elif len(canon) >= 3:
                tokens.add(canon)
    return tokens


def _to_utc(dt: datetime) -> datetime:
    """Normalize naive or offset datetimes to timezone-aware UTC."""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _time_gap_hours(pub_a: datetime | None, pub_b: datetime | None) -> float:
    """Return absolute hours between two timestamps, normalizing naive values to UTC."""
    if pub_a is None or pub_b is None:
        return 0.0
    return abs((_to_utc(pub_a) - _to_utc(pub_b)).total_seconds()) / 3600.0


def detect_stage_shift(
    title_a: str,
    body_a: str,
    pub_a: datetime | None,
    title_b: str,
    body_b: str,
    pub_b: datetime | None,
) -> bool:
    """Return True if pair exhibits a clear prospective->completed or delayed progression shift."""
    del body_a, body_b
    prosp_a = bool(_PROSPECTIVE_EN_RE.search(title_a)) or any(
        m in title_a for m in _PROSPECTIVE_BN_MARKERS
    )
    prosp_b = bool(_PROSPECTIVE_EN_RE.search(title_b)) or any(
        m in title_b for m in _PROSPECTIVE_BN_MARKERS
    )
    comp_a = bool(_COMPLETED_EN_RE.search(title_a)) or any(
        m in title_a for m in _COMPLETED_BN_MARKERS
    )
    comp_b = bool(_COMPLETED_EN_RE.search(title_b)) or any(
        m in title_b for m in _COMPLETED_BN_MARKERS
    )
    if (prosp_a and comp_b and not prosp_b) or (prosp_b and comp_a and not prosp_a):
        return True

    dt_hours = _time_gap_hours(pub_a, pub_b)

    if dt_hours > 6.0:
        toll_a = bool(_TOLL_PROGRESSION_EN_RE.search(title_a)) or any(
            m in title_a for m in _TOLL_PROGRESSION_BN_MARKERS
        )
        toll_b = bool(_TOLL_PROGRESSION_EN_RE.search(title_b)) or any(
            m in title_b for m in _TOLL_PROGRESSION_BN_MARKERS
        )
        if toll_a != toll_b:
            return True

        legal_a = bool(_FOLLOWUP_LEGAL_EN_RE.search(title_a)) or any(
            m in title_a for m in _FOLLOWUP_LEGAL_BN_MARKERS
        )
        legal_b = bool(_FOLLOWUP_LEGAL_EN_RE.search(title_b)) or any(
            m in title_b for m in _FOLLOWUP_LEGAL_BN_MARKERS
        )
        if legal_a != legal_b:
            return True

    return False


def compute_anchor_delta(
    *,
    title_a: str,
    body_a: str = "",
    district_a: str | None = None,
    extracted_districts_a: Sequence[str] = (),
    title_b: str = "",
    body_b: str = "",
    district_b: str | None = None,
    mentioned_districts_b: Sequence[str] = (),
) -> tuple[float, bool]:
    """Compute deterministic anchor score adjustment (+0.03) and reaction-mismatch flag."""
    reaction_mismatch = has_reaction_framing(title_a) != has_reaction_framing(title_b)

    nums_a = extract_significant_numbers(f"{title_a} {body_a[:180]}")
    nums_b = extract_significant_numbers(f"{title_b} {body_b[:180]}")
    shared_nums = nums_a & nums_b

    ents_a = extract_entity_tokens(title_a, body_a[:200])
    ents_b = extract_entity_tokens(title_b, body_b[:200])
    shared_ents = ents_a & ents_b

    dist_set_a = set(extracted_districts_a) | ({district_a} if district_a else set())
    dist_set_b = set(mentioned_districts_b) | ({district_b} if district_b else set())
    has_geo_overlap = bool(dist_set_a & dist_set_b)

    delta = 0.03 if (shared_nums and (shared_ents or has_geo_overlap)) else 0.0
    return delta, reaction_mismatch


def _shared_anchor_summary(ctx: PairContext) -> tuple[set[str], set[str], bool, bool, bool]:
    """Return (shared_nums, shared_ents, same_dist, dist_overlap, dist_conflict)."""
    nums_a = extract_significant_numbers(f"{ctx.title_a} {ctx.body_a[:200]}")
    nums_b = extract_significant_numbers(f"{ctx.title_b} {ctx.body_b[:200]}")
    shared_nums = nums_a & nums_b

    ents_a = extract_entity_tokens(ctx.title_a, ctx.body_a[:200])
    ents_b = extract_entity_tokens(ctx.title_b, ctx.body_b[:200])
    shared_ents = ents_a & ents_b

    same_dist = ctx.district_a is not None and ctx.district_a == ctx.district_b
    set_a = set(ctx.extracted_districts_a) | ({ctx.district_a} if ctx.district_a else set())
    set_b = set(ctx.mentioned_districts_b) | ({ctx.district_b} if ctx.district_b else set())
    dist_overlap = bool(set_a & set_b)
    dist_conflict = (
        ctx.district_a is not None
        and ctx.district_b is not None
        and ctx.district_a != ctx.district_b
        and not dist_overlap
    )
    return shared_nums, shared_ents, same_dist, dist_overlap, dist_conflict


class RuleBasedPairVerifier:
    """100% deterministic offline 3-way grey-zone verifier."""

    def decide_with_confidence(self, ctx: PairContext) -> tuple[PairDecision, bool]:
        """Return (decision, is_ambiguous) for optional LLM tie-breaking."""
        shared_nums, shared_ents, same_dist, dist_overlap, dist_conflict = (
            _shared_anchor_summary(ctx)
        )
        both_national = ctx.district_a is None and ctx.district_b is None
        is_cross_lingual = bool(ctx.lang_a and ctx.lang_b and ctx.lang_a != ctx.lang_b)
        dt_hours = _time_gap_hours(ctx.pub_a, ctx.pub_b)

        # 1. Reaction / protest framing mismatch -> NEVER merge into incident pin.
        if has_reaction_framing(ctx.title_a) != has_reaction_framing(ctx.title_b):
            if ctx.sem_score >= 0.65 and (
                shared_ents or dist_overlap or same_dist or both_national
            ):
                return "followup", False
            if ctx.sem_score >= 0.72:
                return "followup", False
            return "different", False

        # 2. Clear stage shift (prospective vs arrived, delayed casualty progression, legal probe).
        if detect_stage_shift(
            ctx.title_a, ctx.body_a, ctx.pub_a, ctx.title_b, ctx.body_b, ctx.pub_b
        ):
            if ctx.sem_score >= 0.65 and (
                shared_ents or dist_overlap or same_dist or both_national
            ):
                return "followup", False
            return "different", False

        # 3. Hard district conflict unless referral cue with strong title similarity.
        referral_ok = (
            (has_referral_cue(ctx.title_a, ctx.body_a) or has_referral_cue(ctx.title_b, ctx.body_b))
            and dist_overlap
            and ctx.cos_title >= 0.83
        )
        if dist_conflict and not referral_ok:
            return "different", False

        geo_compatible = same_dist or both_national or dist_overlap

        # 4. Strong anchor confirmation -> clear same_event.
        anchor_count = len(shared_ents) + len(shared_nums)
        if anchor_count >= 2 and ctx.sem_score >= 0.78 and dt_hours <= 48.0:
            if shared_nums and (shared_ents or same_dist or dist_overlap):
                return "same_event", False
            if len(shared_ents) >= 2 and geo_compatible:
                return "same_event", False

        # 5. Borderline / grey-zone heuristics (marked ambiguous so Hybrid LLM can tie-break).
        if is_cross_lingual:
            if (
                ctx.sem_score >= 0.71
                and dt_hours <= 48.0
                and (shared_ents or same_dist or dist_overlap or ctx.cos_title >= 0.73)
            ):
                return "same_event", True
            if (
                dt_hours > 24.0
                and ctx.sem_score >= 0.68
                and (shared_ents or same_dist or dist_overlap)
            ):
                return "followup", True
            return "different", ctx.sem_score >= 0.68

        if (
            ctx.sem_score >= 0.77
            and dt_hours <= 36.0
            and len(shared_ents) >= 1
            and geo_compatible
        ):
            return "same_event", True

        if dt_hours > 24.0 and ctx.sem_score >= 0.74 and (shared_ents or same_dist or dist_overlap):
            return "followup", True

        return "different", ctx.sem_score >= 0.74

    async def verify(
        self,
        session: AsyncSession | None,
        ctx: PairContext,
    ) -> PairDecision:
        """Deterministically classify pair into same_event, followup, or different."""
        del session
        decision, _ = self.decide_with_confidence(ctx)
        return decision


def _conservative_fallback(rule_decision: PairDecision, sem_score: float) -> PairDecision:
    """Map unverified ambiguous same_event decisions to different below 0.785."""
    if rule_decision == "same_event" and sem_score < 0.785:
        return "different"
    return rule_decision


class HybridLlmPairVerifier:
    """Deterministic anchor/reaction rules first + tiny LiteLLM tie-breaker in grey zone."""

    def __init__(self, rule_verifier: RuleBasedPairVerifier | None = None) -> None:
        self.rule_verifier = rule_verifier or RuleBasedPairVerifier()

    async def verify(
        self,
        session: AsyncSession | None,
        ctx: PairContext,
    ) -> PairDecision:
        """Run deterministic rules; optionally call CLOUD_LLM_MODEL for ambiguous pairs."""
        rule_decision, is_ambiguous = self.rule_verifier.decide_with_confidence(ctx)
        if not is_ambiguous:
            return rule_decision

        fallback_decision = _conservative_fallback(rule_decision, ctx.sem_score)
        verifier_mode = str(getattr(settings, "GREY_ZONE_VERIFIER", "hybrid")).strip().lower()
        llm_enabled = bool(getattr(settings, "GREY_ZONE_LLM_ENABLED", True))
        api_key = settings.LLM_API_KEY.strip()
        if (
            verifier_mode in {"rules", "rule_based", "offline", "none"}
            or not llm_enabled
            or not api_key
        ):
            return fallback_decision

        global _pair_verifier_gemma_calls_this_tick

        prompt = (
            "Classify the relationship between two Bangladeshi news reports.\n"
            'Respond ONLY with JSON matching {"decision": "<value>"} where <value> is one of:\n'
            '- "same_event": both report the exact same specific incident/event '
            "(including translations or minor updates).\n"
            '- "followup": Report A is a protest, reaction, condemnation, '
            "investigation, or next-stage development of Report B.\n"
            '- "different": distinct incidents or merely similar generic topics '
            "(e.g. separate road crashes, separate court cases, or different venues/victims).\n\n"
            f"Report A ({ctx.lang_a}, district={ctx.district_a or 'National'}):\n"
            f"Headline: {ctx.title_a[:220]}\n"
            f"Lead: {ctx.body_a[:260]}\n\n"
            f"Report B ({ctx.lang_b}, district={ctx.district_b or 'National'}):\n"
            f"Headline: {ctx.title_b[:220]}\n"
            f"Lead: {ctx.body_b[:260]}"
        )

        messages = [
            {
                "role": "system",
                "content": (
                    "You are a strict news event clustering verifier. "
                    'Output ONLY valid JSON: {"decision": "same_event" | "followup" | "different"}.'
                ),
            },
            {"role": "user", "content": prompt},
        ]
        estimated_tokens = estimate_messages_tokens(messages)
        profile = get_llm_profile(
            settings.LLM_PROFILE,
            settings.CLOUD_LLM_MODEL,
            task_models=settings.llm_task_models,
        )
        candidate_models = select_candidates_for_task(
            "pair_verifier",
            profile=profile,
            estimated_tokens=estimated_tokens,
            pair_verifier_gemma_used=_pair_verifier_gemma_calls_this_tick,
        )
        if not candidate_models:
            lane_models = profile.lanes.get("pair_verifier") or [settings.CLOUD_LLM_MODEL]
            emit(
                LlmCallEvent(
                    caller="pair_verifier",
                    model=lane_models[0],
                    status="cooldown",
                    items=1,
                    detail="no_candidates",
                )
            )
            return fallback_decision

        if profile.enforce_usd_budget and session is not None:
            try:
                async with _maybe_savepoint(session):
                    today_spend = await get_today_llm_spend_usd(session)
            except Exception:
                today_spend = 0.0
            if today_spend >= settings.DAILY_LLM_BUDGET_USD:
                emit(
                    LlmCallEvent(
                        caller="pair_verifier",
                        model=candidate_models[0],
                        status="budget_skip",
                        items=1,
                        detail=f"${today_spend:.4f} >= ${settings.DAILY_LLM_BUDGET_USD:.2f}",
                    )
                )
                return fallback_decision

        client = build_instructor_client(
            instructor,
            litellm.acompletion,
            mode_name=resolve_instructor_mode(settings.LLM_INSTRUCTOR_MODE, profile),
        )
        api_base = settings.effective_llm_api_base
        parsed: _LlmPairDecisionOutput | None = None
        raw_completion: Any = None
        last_exc: Exception | None = None
        used_model: str = ""
        used_slot_id: str | None = None
        used_req_started_at: float | None = None

        for candidate_model in candidate_models:
            is_gemma = is_gemma4_model(candidate_model)
            if (
                is_gemma
                and profile.pair_verifier_gemma_cap_per_tick > 0
                and _pair_verifier_gemma_calls_this_tick >= profile.pair_verifier_gemma_cap_per_tick
            ):
                continue

            spec = get_model_spec(candidate_model, profile)
            slot_id = await acquire_model_slot(
                candidate_model,
                spec=spec,
                estimated_tokens=estimated_tokens,
            )
            if not slot_id:
                continue

            extra: dict[str, Any] = {"response_model": _LlmPairDecisionOutput}

            llm_kwargs = build_llm_request_kwargs(
                candidate_model,
                spec=spec,
                api_key=api_key,
                messages=messages,
                default_timeout=12,
                temperature=0.0,
                max_tokens=(
                    PROXY_PAIR_VERIFIER_MAX_TOKENS
                    if profile.name == "proxy"
                    else DEFAULT_PAIR_VERIFIER_MAX_TOKENS
                ),
                api_base=api_base,
                extra=extra,
            )
            if profile.name == "proxy":
                llm_kwargs["timeout"] = min(float(llm_kwargs["timeout"]), 15.0)
            llm_kwargs["max_retries"] = 1

            req_started_at = time.monotonic()
            try:
                parsed, raw_completion = await asyncio.wait_for(
                    client.chat.completions.create_with_completion(**llm_kwargs),
                    timeout=float(llm_kwargs["timeout"]) + 2.0,
                )
                if is_gemma:
                    _pair_verifier_gemma_calls_this_tick += 1
                if parsed is None:
                    reconcile_model_slot(candidate_model, slot_id)
                    continue
                used_model = candidate_model
                used_slot_id = slot_id
                used_req_started_at = req_started_at
                break
            except Exception as exc:
                last_exc = exc
                classified = record_model_error(
                    candidate_model,
                    exc,
                    spec=spec,
                    allow_daily_parking=profile.allow_daily_parking,
                    slot_id=slot_id,
                    request_started_at=req_started_at,
                )
                if profile.allow_daily_parking and classified.kind in ("daily_quota", "not_found"):
                    until_utc = get_model_daily_exhausted_until(candidate_model)
                    if until_utc is not None:
                        await persist_model_exhausted_safe(
                            session,
                            profile_name=profile.name,
                            api_key=api_key,
                            model=candidate_model,
                            exhausted_until=until_utc,
                        )
                emit(
                    LlmCallEvent(
                        caller="pair_verifier",
                        model=candidate_model,
                        status="error",
                        items=1,
                        detail=str(exc) or type(exc).__name__,
                    )
                )
                logger.debug(
                    "Grey-zone LLM verifier failed for %s: %s",
                    candidate_model,
                    exc,
                )

        if parsed is None:
            emit(
                LlmCallEvent(
                    caller="pair_verifier",
                    model=candidate_models[0],
                    status="fallback",
                    items=1,
                    detail=f"rule={fallback_decision}",
                )
            )
            logger.warning(
                "Grey-zone LLM verifier failed (model=%s); using conservative decision '%s': %s",
                candidate_models[-1],
                fallback_decision,
                last_exc,
            )
            return fallback_decision

        usage = getattr(raw_completion, "usage", None)
        prompt_tokens = int(getattr(usage, "prompt_tokens", 0) or 0)
        completion_tokens = int(getattr(usage, "completion_tokens", 0) or 0)
        active_model = used_model or candidate_models[0]
        record_model_success(
            active_model,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            slot_id=used_slot_id,
            request_started_at=used_req_started_at,
        )
        await persist_model_usage_safe(
            session,
            profile_name=profile.name,
            api_key=api_key,
            model=active_model,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
        )
        try:
            cost_usd = float(litellm.completion_cost(completion_response=raw_completion))
        except Exception:
            cost_usd = (
                (prompt_tokens * _FALLBACK_INPUT_PRICE_PER_1M)
                + (completion_tokens * _FALLBACK_OUTPUT_PRICE_PER_1M)
            ) / 1_000_000.0

        if session is not None:
            try:
                async with _maybe_savepoint(session):
                    await record_llm_usage(
                        session,
                        prompt_tokens=prompt_tokens,
                        completion_tokens=completion_tokens,
                        cost_usd=cost_usd,
                    )
            except Exception as exc:
                logger.warning("Failed to record grey-zone verifier LLM usage: %s", exc)

        emit(
            LlmCallEvent(
                caller="pair_verifier",
                model=active_model,
                status="ok",
                items=1,
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                cost_usd=cost_usd,
            )
        )
        return parsed.decision


def build_pair_verifier(mode: str | None = None) -> ClusterPairVerifierProtocol:
    """Instantiate configured grey-zone pair verifier."""
    resolved = (
        str(getattr(settings, "GREY_ZONE_VERIFIER", "hybrid")) if mode is None else mode
    ).strip().lower()
    if resolved in {"rules", "rule_based", "offline", "none"}:
        return RuleBasedPairVerifier()
    return HybridLlmPairVerifier()
