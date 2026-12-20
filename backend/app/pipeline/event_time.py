"""Bangla & English incident event_time extractor in Asia/Dhaka (BST)."""

from __future__ import annotations

import calendar
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from app.pipeline.normalize import normalize_bangla

BST = ZoneInfo("Asia/Dhaka")
_BN_DIGIT_TRANS = str.maketrans("০১২৩৪৫৬৭৮৯", "0123456789")


def _norm(text: str) -> str:
    return normalize_bangla(text)


def _norm_preserve_lines(text: str) -> str:
    """Normalize each line with normalize_bangla while preserving newline boundaries."""
    if not text:
        return ""
    return "\n".join(normalize_bangla(line) for line in text.splitlines())


@dataclass(frozen=True)
class EventTimeResult:
    """Structured incident event-time extraction output."""

    event_time: datetime
    confidence: str
    evidence: str | None
    span: tuple[int, int] | None


@dataclass(frozen=True)
class _DateMatch:
    start: int
    end: int
    resolved_date: date
    sent_idx: int
    is_future: bool = False
    is_today_only: bool = False
    is_yesterday: bool = False
    is_weekday_without_modifier: bool = False
    relative_dt: datetime | None = None


@dataclass(frozen=True)
class _Candidate:
    event_time: datetime
    confidence: str
    start: int
    end: int
    score: float


# Confidence ranking for cluster-level consensus resolution.
_CONFIDENCE_RANK: dict[str, int] = {
    "fallback": 0,
    "medium": 1,
    "high": 2,
}

# Common Bangladeshi news outlet names stripped (masked with spaces) before scanning
# so names like "ভোরের কাগজ" or "সকালের সময়" never false-trigger time anchors.
_BN_OUTLET_NAMES: tuple[str, ...] = tuple(
    sorted(
        {
            _norm(name).translate(_BN_DIGIT_TRANS)
            for name in (
                "ভোরের কাগজ",
                "ভোরের পাতা",
                "ভোরের ডাক",
                "সকালের খবর",
                "সকালের সময়",
                "সময়ের আলো",
                "সময় নিউজ",
                "সময় টিভি",
                "রাতের খবর",
                "প্রতিদিনের সংবাদ",
                "বাংলাদেশ প্রতিদিন",
                "আজকের পত্রিকা",
                "কালের কণ্ঠ",
                "কালবেলা",
                "দৈনিক ইত্তেফাক",
                "দৈনিক জনকণ্ঠ",
                "দৈনিক ইনকিলাব",
                "দৈনিক যুগান্তর",
                "দৈনিক সমকাল",
                "দৈনিক প্রথম আলো",
                "দৈনিক আমাদের সময়",
                "আমাদের সময়",
                "প্রথম আলো",
                "যুগান্তর",
                "সমকাল",
                "ইত্তেফাক",
                "নয়া দিগন্ত",
                "বণিক বার্তা",
                "মানবজমিন",
                "মানবকণ্ঠ",
                "দেশ রূপান্তর",
                "ঢাকা পোস্ট",
                "ঢাকা ট্রিবিউন",
                "বাংলা ট্রিবিউন",
                "বিডিনিউজ২৪ বাংলা",
                "বিডিনিউজ২৪",
                "জাগো নিউজ ২৪",
                "রাইজিংবিডি",
                "সিলেটভিউ২৪",
                "একাত্তর টিভি",
                "যমুনা টিভি",
                "চ্যানেল আই অনলাইন",
                "চ্যানেল আই",
                "বিবিসি বাংলা",
                "দ্য ডেইলি স্টার",
                "ডেইলি স্টার",
                "ডেইলি সান",
                "দ্য ফিন্যান্সিয়াল এক্সপ্রেস",
                "নিউ এজ",
                "টিবিএস",
                "বাসস",
                "ইউএনবি",
            )
        },
        key=len,
        reverse=True,
    )
)

_EN_OUTLET_NAMES: tuple[str, ...] = tuple(
    sorted(
        {
            "Bhorer Kagoj",
            "Bhorer Pata",
            "Bhorer Dak",
            "The Daily Star",
            "Daily Star",
            "Daily Sun",
            "Daily Ittefaq",
            "Dhaka Tribune",
            "Dhaka Post",
            "Bangla Tribune",
            "Bangladesh Pratidin",
            "Prothom Alo",
            "Kaler Kantho",
            "Samakal",
            "Jugantor",
            "Somoy News",
            "Somoy TV",
            "Kalbela",
            "Naya Diganta",
            "Bonik Barta",
            "ManabZamin",
            "Desh Rupantor",
            "RisingBD",
            "Jago News 24",
            "bdnews24.com",
            "bdnews24 Bangla",
            "bdnews24",
            "BBC Bangla",
            "BSS News",
            "New Age",
            "The Financial Express",
            "The Business Standard",
            "Channel i Online",
            "Jamuna TV",
            "Ekattor TV",
            "SylhetView24",
            "Ajker Patrika",
            "Shomoyer Alo",
            "Amader Shomoy",
        },
        key=len,
        reverse=True,
    )
)

_BN_OUTLET_RE = re.compile(
    r"(?<![\u0980-\u09FF])(?:"
    + "|".join(re.escape(name) for name in _BN_OUTLET_NAMES)
    + r")(?:"
    + _norm("ের|ে|র|কে")
    + r")?(?![\u0980-\u09FF])",
    re.UNICODE,
)
_EN_OUTLET_RE = re.compile(
    r"\b(?:" + "|".join(re.escape(name) for name in _EN_OUTLET_NAMES) + r")\b",
    re.IGNORECASE,
)

_ANCHOR_DEFAULTS: dict[str, tuple[int, int]] = {
    _norm("মধ্যরাত"): (0, 0),
    _norm("ভোর"): (5, 0),
    _norm("সকাল"): (9, 0),
    _norm("বেলা"): (11, 0),
    _norm("দুপুর"): (13, 0),
    _norm("বিকাল"): (16, 30),
    _norm("বিকেল"): (16, 30),
    _norm("সন্ধ্যা"): (18, 30),
    _norm("রাত"): (21, 30),
}

_PERIOD_PATTERN = (
    r"(?<![\u0980-\u09FF])("
    + _norm(
        r"গত[ \t]*রাত(?:ে|ের)?|"
        r"মধ্যরাত(?:ে|ের)?|"
        r"ভোর(?:ে|বেলা|ের)?|"
        r"সকাল(?:ে|বেলা|ের)?|"
        r"বেলা|"
        r"দুপুর(?:ে|বেলা|ের)?|"
        r"বিকাল(?:ে|বেলা|ের)?|"
        r"বিকেল(?:ে|বেলা|ের)?|"
        r"সন্ধ্যা(?:য়|বেলা|র)?|"
        r"রাত(?:ে|বেলা|ের)?"
    )
    + r")(?![\u0980-\u09FF])"
)

# Special Bangla half-hour words without explicit digit: দেড়টা (1:30), আড়াইটা (2:30)
_SPECIAL_HALF_RE = re.compile(
    rf"(?:{_PERIOD_PATTERN}[ \t]*)?"
    + r"(?<![\u0980-\u09FF])("
    + _norm(r"দেড়|আড়াই")
    + r")[ \t]*"
    + _norm(r"টা(?:র|য়)?")
    + r"(?![\u0980-\u09FF])"
    + r"(?:[ \t]*(?:"
    + _norm(r"দিকে|নাগাদ")
    + r")(?![\u0980-\u09FF]))?",
    re.UNICODE,
)

# Fractional modifiers: সাড়ে Xটা, সোয়া Xটা, পৌনে Xটা
_FRACTIONAL_RE = re.compile(
    rf"(?:{_PERIOD_PATTERN}[ \t]*)?"
    + r"(?<![\u0980-\u09FF])("
    + _norm(r"সাড়ে|সোয়া|পৌনে")
    + r")[ \t]*(\d{1,2})[ \t]*"
    + _norm(r"টা(?:র|য়)?")
    + r"(?![\u0980-\u09FF])"
    + r"(?:[ \t]*(?:"
    + _norm(r"দিকে|নাগাদ")
    + r")(?![\u0980-\u09FF]))?",
    re.UNICODE,
)

# Explicit Bangla clock time with period: "রাত ১১টায়", "সকাল ১০টা ১৫ মিনিটে", "সকাল ১০:৩০"
_BN_CLOCK_RE = re.compile(
    rf"{_PERIOD_PATTERN}[ \t]*(\d{{1,2}})[ \t]*"
    + r"(?:"
    + _norm(r"টা(?:র|য়)?")
    + r"(?![\u0980-\u09FF])(?:[ \t]*(\d{1,2})[ \t]*"
    + _norm(r"মিনিট(?:ে|ের)?")
    + r"(?![\u0980-\u09FF]))?"
    + r"|:(\d{2})(?!\d)(?:[ \t]*"
    + _norm(r"মিনিট(?:ে|ের)?")
    + r"(?![\u0980-\u09FF]))?"
    + r")"
    + r"(?:[ \t]*(?:"
    + _norm(r"দিকে|নাগাদ")
    + r")(?![\u0980-\u09FF]))?",
    re.UNICODE,
)

# Standalone Bangla clock without period anchor: "১০টা ১৫ মিনিটে", "৮টার দিকে", "১০টায়".
# Negative lookahead (?![\u0980-\u09FF]) prevents matching "২০ টাকা", "১০ টার্মিনাল", etc.,
# and requiring inflected টার/টায়, minutes, or a time cue prevents numeric counters ("৫টা বাস").
_BN_BARE_CLOCK_RE = re.compile(
    r"(?<![\u0980-\u09FF\d:])(\d{1,2})[ \t]*"
    + r"(?:"
    + _norm(r"টা(?:র|য়)")
    + r"(?![\u0980-\u09FF])(?:[ \t]*(\d{1,2})[ \t]*"
    + _norm(r"মিনিট(?:ে|ের)?")
    + r"(?![\u0980-\u09FF]))?"
    + r"|"
    + _norm(r"টা")
    + r"(?![\u0980-\u09FF])[ \t]*(\d{1,2})[ \t]*"
    + _norm(r"মিনিট(?:ে|ের)?")
    + r"(?![\u0980-\u09FF])"
    + r"|"
    + _norm(r"টা")
    + r"(?![\u0980-\u09FF])[ \t]*(?:"
    + _norm(r"দিকে|নাগাদ|সময়|থেকে|পর্যন্ত|বাজে|বাজতে")
    + r")(?![\u0980-\u09FF])"
    + r")"
    + r"(?:[ \t]*(?:"
    + _norm(r"দিকে|নাগাদ")
    + r")(?![\u0980-\u09FF]))?",
    re.UNICODE,
)

_PRECEDING_PERIOD_RE = re.compile(
    rf"{_PERIOD_PATTERN}[^\n।!?]{{0,25}}$",
    re.UNICODE,
)

# Anchor-only mention with strict Bangla letter boundaries (fixes B2: "ভোরের কাগজ", "রাতারাতি").
_BN_ANCHOR_ONLY_RE = re.compile(
    r"(?<![\u0980-\u09FF])("
    + _norm(
        r"গত[ \t]*রাত(?:ে|ের)?|"
        r"মধ্যরাত(?:ে|ের[ \t]+দিকে)?|"
        r"ভোর(?:ে|বেলা|ের[ \t]+দিকে)?|"
        r"সকাল(?:ে|বেলা|ের[ \t]+দিকে)?|"
        r"দুপুর(?:ে|বেলা|ের[ \t]+দিকে)?|"
        r"বিকাল(?:ে|বেলা|ের[ \t]+দিকে)?|"
        r"বিকেল(?:ে|বেলা|ের[ \t]+দিকে)?|"
        r"সন্ধ্যা(?:য়|বেলা|র[ \t]+দিকে)?|"
        r"রাত(?:ে|বেলা|ের[ \t]+দিকে)?"
    )
    + r")(?![\u0980-\u09FF])",
    re.UNICODE,
)

# Explicit English/Bangla-AM/PM clock time: "8:30 AM", "10:15 p.m.", "14:30", "8 pm", "৩:২২ পিএম"
_EN_TIME_RE = re.compile(
    r"(?<!\d)(?:"
    r"(\d{1,2}):(\d{2})(?!\d)(?:[ \t]*(a\.?m\.?|p\.?m\.?|"
    + _norm("এএম|পিএম")
    + r")(?![a-z\u0980-\u09FF]))?"
    r"|(\d{1,2})[ \t]*(a\.?m\.?|p\.?m\.?|"
    + _norm("এএম|পিএম")
    + r")(?![a-z\u0980-\u09FF])"
    r")",
    re.IGNORECASE | re.UNICODE,
)

_EN_ANCHOR_DEFAULTS: dict[str, tuple[int, int]] = {
    "early morning": (5, 30),
    "morning": (9, 0),
    "noon": (12, 30),
    "afternoon": (15, 30),
    "evening": (18, 30),
    "last night": (22, 0),
    "midnight": (0, 0),
    "night": (21, 30),
}
_EN_ANCHOR_RE = re.compile(
    r"\b(early morning|morning|noon|afternoon|evening|last night|midnight|night)\b",
    re.IGNORECASE,
)

# --- Date extraction tables & patterns (§2.2) ---

_BN_WEEKDAYS: dict[str, int] = {
    _norm("সোমবার"): 0,
    _norm("মঙ্গলবার"): 1,
    _norm("বুধবার"): 2,
    _norm("বৃহস্পতিবার"): 3,
    _norm("শুক্রবার"): 4,
    _norm("শনিবার"): 5,
    _norm("রবিবার"): 6,
    _norm("রোববার"): 6,
}

_BN_WEEKDAY_RE = re.compile(
    r"(?<![\u0980-\u09FF])(?:("
    + _norm("গত|আগামী")
    + r")[ \t]+)?("
    + "|".join(re.escape(k) for k in _BN_WEEKDAYS)
    + r")(?:"
    + _norm("ে|ের")
    + r")?(?![\u0980-\u09FF])",
    re.UNICODE,
)

_EN_WEEKDAYS: dict[str, int] = {
    "monday": 0,
    "tuesday": 1,
    "wednesday": 2,
    "thursday": 3,
    "friday": 4,
    "saturday": 5,
    "sunday": 6,
}
_EN_WEEKDAY_RE = re.compile(
    r"\b(?:(last|next)[ \t]+)?(monday|tuesday|wednesday|thursday|friday|saturday|sunday)\b",
    re.IGNORECASE,
)

_BN_GREG_MONTHS: dict[str, int] = {
    _norm("জানুয়ারি"): 1,
    _norm("জানুয়ারী"): 1,
    _norm("ফেব্রুয়ারি"): 2,
    _norm("ফেব্রুয়ারী"): 2,
    _norm("মার্চ"): 3,
    _norm("এপ্রিল"): 4,
    _norm("মে"): 5,
    _norm("জুন"): 6,
    _norm("জুলাই"): 7,
    _norm("আগস্ট"): 8,
    _norm("অগাস্ট"): 8,
    _norm("অগস্ট"): 8,
    _norm("সেপ্টেম্বর"): 9,
    _norm("অক্টোবর"): 10,
    _norm("নভেম্বর"): 11,
    _norm("ডিসেম্বর"): 12,
}
_BN_GREG_MONTH_ALT = "|".join(
    re.escape(k) for k in sorted(_BN_GREG_MONTHS, key=len, reverse=True)
)
_BN_ORD_SUFFIX = _norm("লা|রা|ঠা|ই|শে|এ")

_BN_DMY_RE = re.compile(
    r"(?<![\u0980-\u09FF\d])(?:("
    + _norm("গত|আগামী")
    + r")[ \t]+)?(\d{1,2})(?:"
    + _BN_ORD_SUFFIX
    + r")?[ \t]+("
    + _BN_GREG_MONTH_ALT
    + r")(?:"
    + _norm("ের|ে|র")
    + r")?(?![\u0980-\u09FF])(?:[ \t]*,?[ \t]*(\d{4})(?!\d))?",
    re.UNICODE,
)
_BN_MDY_RE = re.compile(
    r"(?<![\u0980-\u09FF])(?:("
    + _norm("গত|আগামী")
    + r")[ \t]+)?("
    + _BN_GREG_MONTH_ALT
    + r")[ \t]+(\d{1,2})(?:"
    + _BN_ORD_SUFFIX
    + r")?(?![\u0980-\u09FF\d])(?:[ \t]*,?[ \t]*(\d{4})(?!\d))?",
    re.UNICODE,
)

_EN_GREG_MONTHS: dict[str, int] = {
    "january": 1,
    "jan": 1,
    "february": 2,
    "feb": 2,
    "march": 3,
    "mar": 3,
    "april": 4,
    "apr": 4,
    "may": 5,
    "june": 6,
    "jun": 6,
    "july": 7,
    "jul": 7,
    "august": 8,
    "aug": 8,
    "september": 9,
    "sept": 9,
    "sep": 9,
    "october": 10,
    "oct": 10,
    "november": 11,
    "nov": 11,
    "december": 12,
    "dec": 12,
}
_EN_GREG_MONTH_ALT = "|".join(
    re.escape(k) for k in sorted(_EN_GREG_MONTHS, key=len, reverse=True)
)

_EN_DMY_RE = re.compile(
    rf"(?<!\d)(\d{{1,2}})(?:st|nd|rd|th)?[ \t]+({_EN_GREG_MONTH_ALT})\.?\b"
    r"(?:[ \t]*,?[ \t]*(\d{4})(?!\d))?",
    re.IGNORECASE,
)
_EN_MDY_RE = re.compile(
    rf"\b({_EN_GREG_MONTH_ALT})\.?[ \t]+(\d{{1,2}})(?:st|nd|rd|th)?(?!\d)"
    r"(?:[ \t]*,[ \t]*(\d{4})(?!\d))?",
    re.IGNORECASE,
)

# Revised Bangladesh Bangla Calendar (Bangla Academy 2019):
# Each Bangla month starts on a fixed Gregorian month/day every year.
_BN_CALENDAR_MONTHS: dict[str, tuple[int, int, int]] = {
    _norm("বৈশাখ"): (4, 14, 31),
    _norm("জ্যৈষ্ঠ"): (5, 15, 31),
    _norm("জৈষ্ঠ্য"): (5, 15, 31),
    _norm("জ্যৈষ্ঠ্য"): (5, 15, 31),
    _norm("আষাঢ়"): (6, 15, 31),
    _norm("শ্রাবণ"): (7, 16, 31),
    _norm("ভাদ্র"): (8, 16, 31),
    _norm("আশ্বিন"): (9, 16, 31),
    _norm("কার্তিক"): (10, 17, 30),
    _norm("অগ্রহায়ণ"): (11, 16, 30),
    _norm("অঘ্রাণ"): (11, 16, 30),
    _norm("পৌষ"): (12, 16, 30),
    _norm("মাঘ"): (1, 15, 30),
    _norm("ফাল্গুন"): (2, 14, 30),
    _norm("ফাগুন"): (2, 14, 30),
    _norm("চৈত্র"): (3, 15, 30),
}
_BN_CAL_MONTH_ALT = "|".join(
    re.escape(k) for k in sorted(_BN_CALENDAR_MONTHS, key=len, reverse=True)
)

_BN_CAL_DMY_RE = re.compile(
    r"(?<![\u0980-\u09FF\d])(?:("
    + _norm("গত|আগামী")
    + r")[ \t]+)?(?:(\d{1,2})(?:"
    + _BN_ORD_SUFFIX
    + r")?|("
    + _norm("পহেলা|পয়লা")
    + r"))[ \t]+("
    + _BN_CAL_MONTH_ALT
    + r")(?:"
    + _norm("ের|ে|র")
    + r")?(?![\u0980-\u09FF])(?:[ \t]*,?[ \t]*(\d{4})(?!\d))?",
    re.UNICODE,
)
_BN_CAL_MDY_RE = re.compile(
    r"(?<![\u0980-\u09FF])(?:("
    + _norm("গত|আগামী")
    + r")[ \t]+)?("
    + _BN_CAL_MONTH_ALT
    + r")[ \t]+(\d{1,2})(?:"
    + _BN_ORD_SUFFIX
    + r")?(?![\u0980-\u09FF\d])(?:[ \t]*,?[ \t]*(\d{4})(?!\d))?",
    re.UNICODE,
)

# Relative days & hours
_BN_NUM_WORDS: dict[str, int] = {
    _norm("এক"): 1,
    _norm("দুই"): 2,
    _norm("দু"): 2,
    _norm("তিন"): 3,
    _norm("চার"): 4,
    _norm("পাঁচ"): 5,
    _norm("ছয়"): 6,
    _norm("সাত"): 7,
    _norm("আট"): 8,
    _norm("নয়"): 9,
    _norm("দশ"): 10,
    _norm("এগারো"): 11,
    _norm("বারো"): 12,
    _norm("পনেরো"): 15,
}
_BN_NUM_WORD_ALT = "|".join(
    re.escape(k) for k in sorted(_BN_NUM_WORDS, key=len, reverse=True)
)

_EN_NUM_WORDS: dict[str, int] = {
    "a": 1,
    "an": 1,
    "one": 1,
    "two": 2,
    "three": 3,
    "four": 4,
    "five": 5,
    "six": 6,
    "seven": 7,
    "eight": 8,
    "nine": 9,
    "ten": 10,
}
_EN_NUM_WORD_ALT = "|".join(
    re.escape(k) for k in sorted(_EN_NUM_WORDS, key=len, reverse=True)
)

_BN_REL_DAY_WORD_RE = re.compile(
    r"(?<![\u0980-\u09FF])("
    + _norm(
        r"গত[ \t]*পরশু|"
        r"আগামী[ \t]*পরশু|"
        r"পরশু|"
        r"গতকাল(?:ের)?|"
        r"আগামীকাল(?:ের)?|"
        r"আজ(?:কে|কের)?"
    )
    + r")(?![\u0980-\u09FF])",
    re.UNICODE,
)
_BN_DAYS_AGO_RE = re.compile(
    r"(?<![\u0980-\u09FF\d])(?:(\d{1,2})|("
    + _BN_NUM_WORD_ALT
    + r"))[ \t]*"
    + _norm(r"দিন[ \t]*(?:আগে|পূর্বে)")
    + r"(?![\u0980-\u09FF])",
    re.UNICODE,
)
_BN_HOURS_AGO_RE = re.compile(
    r"(?<![\u0980-\u09FF\d])(?:(\d{1,2})|("
    + _BN_NUM_WORD_ALT
    + r"))[ \t]*"
    + _norm(r"(?:ঘণ্টা|ঘন্টা)[ \t]*(?:আগে|পূর্বে)")
    + r"(?![\u0980-\u09FF])",
    re.UNICODE,
)

_EN_REL_DAY_WORD_RE = re.compile(
    r"\b(day before yesterday|yesterday|last night|tomorrow|today)\b",
    re.IGNORECASE,
)
_EN_DAYS_AGO_RE = re.compile(
    rf"\b(?:(\d{{1,2}})|({_EN_NUM_WORD_ALT}))[ \t]+days?[ \t]+ago\b",
    re.IGNORECASE,
)
_EN_HOURS_AGO_RE = re.compile(
    rf"\b(?:(\d{{1,2}})|({_EN_NUM_WORD_ALT}))[ \t]+hours?[ \t]+ago\b",
    re.IGNORECASE,
)

# --- Scoring cues (§2.1) ---

_INCIDENT_VERBS_BN: tuple[str, ...] = tuple(
    _norm(v)
    for v in (
        "ঘটে",
        "ঘটেছে",
        "ঘটনা ঘটে",
        "সংঘটিত",
        "নিহত",
        "আহত",
        "মারা যান",
        "মারা যায়",
        "মৃত্যু হয়",
        "প্রাণ হারান",
        "আগুন লাগে",
        "অগ্নিকাণ্ড",
        "বিস্ফোরণ",
        "ধসে পড়ে",
        "ডুবে যায়",
        "উল্টে যায়",
        "চাপা পড়ে",
        "ধাক্কা লাগে",
        "সংঘর্ষ",
        "হামলা",
        "গুলিবিদ্ধ",
        "ছুরিকাঘাত",
        "কুপিয়ে",
        "গোলাগুলি",
        "খুন",
        "হত্যাকাণ্ড",
        "অপহরণ",
        "ধর্ষণ",
        "ডাকাতি",
        "ছিনতাই",
        "গ্রেপ্তার",
        "আটক",
        "অভিযান",
        "উদ্ধার",
        "অবরোধ",
        "বিক্ষোভ",
        "মিছিল",
        "ভাঙচুর",
        "অগ্নিসংযোগ",
        "যানজট",
        "বিকল",
        "লাইনচ্যুত",
        "ভূমিকম্প",
        "ঘূর্ণিঝড়",
        "বজ্রপাত",
        "প্লাবিত",
        "দুর্ঘটনা",
    )
)
_INCIDENT_VERBS_EN: tuple[str, ...] = (
    "occurred",
    "happened",
    "took place",
    "broke out",
    "erupted",
    "struck",
    "was killed",
    "were killed",
    "killed",
    "died",
    "injured",
    "wounded",
    "shot",
    "stabbed",
    "murdered",
    "caught fire",
    "fire broke",
    "exploded",
    "collapsed",
    "capsized",
    "derailed",
    "crashed",
    "collided",
    "overturned",
    "arrested",
    "detained",
    "raided",
    "recovered",
    "seized",
    "attacked",
    "clashed",
    "blocked",
    "stalled",
    "halted",
    "accident",
)

_INCIDENT_CUE_RE = re.compile(
    r"(?<![\u0980-\u09FF])(?:"
    + "|".join(re.escape(v) for v in _INCIDENT_VERBS_BN)
    + r")|\b(?:"
    + "|".join(re.escape(v) for v in _INCIDENT_VERBS_EN)
    + r")\b",
    re.IGNORECASE | re.UNICODE,
)

_FUTURE_CUES_BN: tuple[str, ...] = tuple(
    _norm(c)
    for c in (
        "আগামীকাল",
        "আগামী পরশু",
        "আগামী",
        "অনুষ্ঠিত হবে",
        "শুরু হবে",
        "শেষ হবে",
        "বসবে",
        "করা হবে",
        "দেওয়া হবে",
        "পালন করা হবে",
        "আয়োজন করা হবে",
        "উদ্বোধন করা হবে",
        "প্রকাশ করা হবে",
        "ঘোষণা করা হবে",
        "জমা দেবে",
        "সমাবেশ হবে",
        "বৈঠক হবে",
        "কর্মসূচি হবে",
        "নির্ধারিত",
        "পূর্বনির্ধারিত",
        "পূর্বাভাস",
    )
)
_FUTURE_CUES_EN: tuple[str, ...] = (
    "tomorrow",
    "next week",
    "next month",
    "next monday",
    "next tuesday",
    "next wednesday",
    "next thursday",
    "next friday",
    "next saturday",
    "next sunday",
    "upcoming",
    "will be held",
    "will take place",
    "will begin",
    "will start",
    "will end",
    "will launch",
    "will meet",
    "will address",
    "is scheduled",
    "was scheduled",
    "scheduled to",
    "scheduled for",
    "scheduled",
    "set to",
    "slated for",
    "expected to",
    "forecast",
)

_FUTURE_CUE_RE = re.compile(
    r"(?<![\u0980-\u09FF])(?:"
    + "|".join(re.escape(c) for c in _FUTURE_CUES_BN)
    + r")(?![\u0980-\u09FF])|\b(?:"
    + "|".join(re.escape(c) for c in _FUTURE_CUES_EN)
    + r")\b",
    re.IGNORECASE | re.UNICODE,
)

_REPORTING_CUE_RE = re.compile(
    r"(?<![\u0980-\u09FF])(?:"
    + "|".join(
        re.escape(_norm(c))
        for c in ("সংবাদ সম্মেলন", "প্রেস ব্রিফিং", "বিবৃতিতে")
    )
    + r")|\b(?:press conference|press briefing|told reporters)\b",
    re.IGNORECASE | re.UNICODE,
)

# Speech, statement, or ceremonial verbs that indicate an anchor-only mention is not
# a breaking-incident timestamp when no explicit clock time or incident verb is present.
_STATEMENT_OR_CEREMONY_RE = re.compile(
    r"(?<![\u0980-\u09FF])(?:"
    + "|".join(
        re.escape(_norm(c))
        for c in (
            "বলেন",
            "বলেছেন",
            "বলেছিলেন",
            "জানান",
            "জানিয়েছেন",
            "আশ্বস্ত",
            "সূচনা",
            "উদ্বোধন",
            "মন্তব্য",
            "বক্তব্য",
            "দাবি",
            "বৈঠক",
            "সাক্ষাৎ",
            "সম্মেলন",
            "সেমিনার",
            "নির্দেশনা",
            "প্রকাশ করেছে",
            "কারাদণ্ড",
            "সফর",
            "হুঁশিয়ারি",
            "শোক",
            "আহ্বান",
            "প্রতিবাদ",
            "দাফন",
            "জানাজা",
            "মামলা",
            "বিবৃতি",
            "নির্বাচিত",
            "নির্বাচন",
            "সংলাপ",
            "মোতায়েন",
            "র‍্যালি",
        )
    )
    + r")(?![\u0980-\u09FF])|\b(?:said|told|stated|assured|remember|inaugurates|"
    r"inaugurated|addressed|spoke|claimed|admits|defends|elected|condoles|"
    r"warned|warns|urged|urges|stressed|deploys|deployed|recommends|"
    r"dialogue|rally|funeral|buried)\b",
    re.IGNORECASE | re.UNICODE,
)

_FORECAST_CUE_RE = re.compile(
    r"(?<![\u0980-\u09FF])(?:"
    + "|".join(
        re.escape(_norm(c))
        for c in ("আবহাওয়া অধিদপ্তর", "অধিদপ্তর", "থেকে আগামী", "থেকে পরবর্তী", "পূর্বাভাস")
    )
    + r")(?![\u0980-\u09FF])|\b(?:24 hours from|next 24 hours|predicts)\b",
    re.IGNORECASE | re.UNICODE,
)

_SOCIAL_POST_CUE_RE = re.compile(
    r"(?<![\u0980-\u09FF])(?:"
    + "|".join(re.escape(_norm(c)) for c in ("ফেসবুক পোস্ট", "স্ট্যাটাস"))
    + r")(?![\u0980-\u09FF])|\b(?:facebook post|posted on|wrote on facebook)\b",
    re.IGNORECASE | re.UNICODE,
)

_SCHEDULE_PROGRAM_CUE_RE = re.compile(
    r"(?<![\u0980-\u09FF])(?:"
    + "|".join(
        re.escape(_norm(c))
        for c in (
            "ভর্তি পরীক্ষা",
            "শুরু শনিবার",
            "শুরু রবিবার",
            "শুরু সোমবার",
            "শুরু মঙ্গলবার",
            "শুরু বুধবার",
            "শুরু বৃহস্পতিবার",
            "শুরু শুক্রবার",
            "মিটিং",
        )
    )
    + r"|"
    + _norm(r"থেকে[^\n।!?]{1,30}পর্যন্ত")
    + r")(?![\u0980-\u09FF])|\b(?:admission test|free specialist consultations)\b",
    re.IGNORECASE | re.UNICODE,
)

# Equal-length boilerplate masking regexes (applied strictly to scan_text after
# normalize_bangla + digit translation so offsets into `combined` stay exact).
_BOILERPLATE_EN_PUB_RE = re.compile(
    r"\b(?:Published|Updated|Last\s+Updated)\s*:\s*"
    r"(?:(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)[A-Za-z]*\.?[ \t]*,?[ \t]*)?"
    r"(?:\d{1,2}[ \t]+(?:"
    + _EN_GREG_MONTH_ALT
    + r")\.?[ \t]+\d{4}"
    r"|(?:"
    + _EN_GREG_MONTH_ALT
    + r")\.?[ \t]+\d{1,2},?[ \t]+\d{4}"
    r"|\d{4}-\d{2}-\d{2})"
    r"(?:[ \t]*(?:,|at|\|)?[ \t]*\d{1,2}:\d{2}(?:[ \t]*(?:a\.?m\.?|p\.?m\.?))?"
    r"(?:[ \t]*(?:BST|UTC|GMT|\+06:?00))?)?",
    re.IGNORECASE,
)
_BOILERPLATE_EN_BARE_PUB_RE = re.compile(
    r"^[ \t\n]*(?:\d{1,2}[ \t]+(?:"
    + _EN_GREG_MONTH_ALT
    + r")\.?[ \t]+\d{4}"
    r"|(?:"
    + _EN_GREG_MONTH_ALT
    + r")\.?[ \t]+\d{1,2},?[ \t]+\d{4})"
    r"[ \t]*,?[ \t]*\d{1,2}:\d{2}(?:[ \t]*(?:a\.?m\.?|p\.?m\.?))?"
    r"(?:[ \t]*(?:BST|UTC|GMT|\+06:?00))?",
    re.IGNORECASE,
)
_BOILERPLATE_BN_PUB_RE = re.compile(
    r"(?<![\u0980-\u09FF])"
    + _norm(r"(?:প্রকাশিত|প্রকাশ|আপডেট(?:েড)?)")
    + r"\s*:\s*(?:\d{1,2}[ \t]+(?:"
    + _BN_GREG_MONTH_ALT
    + r")|(?:"
    + _BN_GREG_MONTH_ALT
    + r")[ \t]+\d{1,2},?)[ \t]+\d{4}"
    r"(?:[ \t]*[|,–—\-]?[ \t]*\d{1,2}:\d{2}(?:[ \t]*(?:"
    + _norm("পিএম|এএম")
    + r"|a\.?m\.?|p\.?m\.?))?(?:[ \t]*(?:BST|UTC|GMT|\+06:?00))?)?",
    re.UNICODE | re.IGNORECASE,
)
_BOILERPLATE_JAGO_TAIL_RE = re.compile(
    _norm(
        r"(?:পাঠকপ্রিয়\s+অনলাইন\s+নিউজ\s+পোর্টাল\s+জাগোনিউজ২৪|"
        r"জাগোনিউজ২৪\.কমে\s+লিখতে\s+পারেন)"
    )
    + r"[\s\S]*$",
    re.UNICODE,
)
_BOILERPLATE_FOOTER_PUB_TAIL_RE = re.compile(
    r"(?<![\u0980-\u09FF])"
    + _norm(r"(?:প্রকাশিত|আপডেট(?:েড)?)")
    + r"\s*:[\s\S]{0,360}$",
    re.UNICODE,
)
_BOILERPLATE_EPAPER_RE = re.compile(
    r"(?<=\n)[^\n]*(?:"
    + _norm(r"ইপেপার|প্রথম\s+সংস্করণ")
    + r"|e-?paper|Page\s*:\s*\d+)[^\n]*",
    re.IGNORECASE | re.UNICODE,
)
_BOILERPLATE_BBC_READ_RE = re.compile(
    _norm(r"(?:-\s*)?পড়ার\s*সময়\s*:\s*\d+\s*মিনিট"),
    re.UNICODE,
)

# Sentence & clause splitters for positional scoring and localized cue windows.
_SENT_SPLIT_RE = re.compile(
    r"(?:[।!?]+|\.(?!\d|m\b|p\b|a\b))(?:\s+|$)",
    re.IGNORECASE,
)
_CLAUSE_SPLIT_RE = re.compile(
    r"(?:[;।!?\n]|(?<![\u0980-\u09FF])(?:"
    + _norm("এবং|তবে|কিন্তু|অপরদিকে|এদিকে")
    + r")(?![\u0980-\u09FF])|\b(?:and|but|while|whereas|meanwhile)\b)",
    re.IGNORECASE | re.UNICODE,
)
_DATE_TIME_GAP_RE = re.compile(
    r"^[ \t,:\-–—]*(?:at|on|around|about|"
    + _norm("তারিখ|তারিখে|এর")
    + r")?[ \t,:\-–—]*$",
    re.IGNORECASE | re.UNICODE,
)

# Minimum score to accept a candidate (prevents pure future-scheduled events from winning).
_MIN_ACCEPT_SCORE = 15.0


def _canonical_anchor(raw_anchor: str | None) -> str | None:
    """Map inflected Bangla period anchor to canonical stem."""
    if not raw_anchor:
        return None
    # Check longest stems first so "মধ্যরাত" matches before "রাত".
    for stem in sorted(_ANCHOR_DEFAULTS, key=len, reverse=True):
        if stem in raw_anchor:
            return stem
    return None


def _apply_period_anchor(hour: int, anchor: str | None) -> int:
    """Convert 12-hour clock value to 24-hour BST using Bangla period anchor."""
    if anchor is None:
        return hour % 24

    if anchor == _norm("মধ্যরাত"):
        return 0 if hour == 12 else hour % 24
    if anchor == _norm("ভোর"):
        return 0 if hour == 12 else hour
    if anchor == _norm("সকাল"):
        return 12 if hour == 12 else hour
    if anchor == _norm("বেলা"):
        if 1 <= hour <= 5:
            return hour + 12
        return hour
    if anchor == _norm("দুপুর"):
        if 1 <= hour <= 5:
            return hour + 12
        return hour
    if anchor in (_norm("বিকাল"), _norm("বিকেল")):
        if 1 <= hour <= 7:
            return hour + 12
        return hour
    if anchor == _norm("সন্ধ্যা"):
        if 1 <= hour <= 9:
            return hour + 12
        return hour
    if anchor == _norm("রাত"):
        if hour == 12:
            return 0
        if 7 <= hour <= 11:
            return hour + 12
        return hour
    return hour % 24


def _to_bst(dt: datetime) -> datetime:
    """Ensure datetime is timezone-aware in Asia/Dhaka."""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=BST)
    return dt.astimezone(BST)


def _apply_future_rollback(
    candidate: datetime,
    published_bst: datetime,
    *,
    force_previous_day: bool = False,
) -> datetime:
    """Roll back candidate by 1 day if it exceeds published_bst + 5 minutes."""
    if force_previous_day and candidate.date() >= published_bst.date():
        candidate = candidate - timedelta(days=1)
    if candidate > published_bst + timedelta(minutes=5):
        candidate = candidate - timedelta(days=1)
    return candidate


def _mask_outlet_names(text: str) -> str:
    """Replace Bangladeshi outlet names with equal-length spaces to preserve offsets."""
    masked = _BN_OUTLET_RE.sub(lambda m: " " * (m.end() - m.start()), text)
    masked = _EN_OUTLET_RE.sub(lambda m: " " * (m.end() - m.start()), masked)
    return masked


def _mask_boilerplate(text: str) -> str:
    """Replace scraper publish headers, footers, and tickers with equal-length spaces."""
    def _spaces(m: re.Match[str]) -> str:
        return "".join("\n" if ch == "\n" else " " for ch in m.group(0))

    masked = _BOILERPLATE_JAGO_TAIL_RE.sub(_spaces, text)
    # If a trailing প্রকাশিত: footer sits near the end of an article (>40% in), mask the tail.
    m_tail = _BOILERPLATE_FOOTER_PUB_TAIL_RE.search(masked)
    if m_tail and m_tail.start() > max(80, int(len(masked) * 0.4)):
        masked = masked[: m_tail.start()] + _spaces(m_tail)
    masked = _BOILERPLATE_EN_PUB_RE.sub(_spaces, masked)
    nl_pos = masked.find("\n")
    if nl_pos != -1:
        head_slice = masked[nl_pos + 1 : nl_pos + 121]
        masked_head = _BOILERPLATE_EN_BARE_PUB_RE.sub(_spaces, head_slice)
        if masked_head != head_slice:
            masked = masked[: nl_pos + 1] + masked_head + masked[nl_pos + 121 :]
    masked = _BOILERPLATE_BN_PUB_RE.sub(_spaces, masked)
    masked = _BOILERPLATE_EPAPER_RE.sub(_spaces, masked)
    masked = _BOILERPLATE_BBC_READ_RE.sub(_spaces, masked)
    # Mask New Age style leading '●' breaking-news ticker lines strictly when
    # bullet_indices[0] <= 2 (matching normalize.strip_article_boilerplate).
    if nl_pos != -1:
        body_part = masked[nl_pos + 1 :]
        body_lines = body_part.splitlines(keepends=True)
        bullet_indices = [idx for idx, ln in enumerate(body_lines[:15]) if "●" in ln]
        if bullet_indices and bullet_indices[0] <= 2:
            last_bullet = bullet_indices[-1]
            prefix = "".join(body_lines[: last_bullet + 1])
            rest = "".join(body_lines[last_bullet + 1 :])
            masked_prefix = "".join("\n" if ch == "\n" else " " for ch in prefix)
            masked = masked[: nl_pos + 1] + masked_prefix + rest
    return masked


def _build_sentences(
    norm_title: str, norm_body: str
) -> tuple[str, list[tuple[int, int, int]]]:
    """Combine normalized title + body and return sentence spans (start, end, sent_idx).

    sent_idx == 0 is the title; sent_idx >= 1 are body sentences in order.
    """
    sentences: list[tuple[int, int, int]] = []
    if norm_title and norm_body:
        combined = f"{norm_title}\n{norm_body}"
        sentences.append((0, len(norm_title), 0))
        body_offset = len(norm_title) + 1
    elif norm_title:
        combined = norm_title
        sentences.append((0, len(norm_title), 0))
        return combined, sentences
    else:
        combined = norm_body
        body_offset = 0

    if norm_body:
        cur = 0
        sent_idx = 1
        for m in _SENT_SPLIT_RE.finditer(norm_body):
            seg_end = m.end()
            if seg_end > cur:
                sentences.append((body_offset + cur, body_offset + seg_end, sent_idx))
                sent_idx += 1
            cur = seg_end
        if cur < len(norm_body):
            sentences.append(
                (body_offset + cur, body_offset + len(norm_body), sent_idx)
            )

    return combined, sentences


def _locate_sentence(
    pos: int, sentences: list[tuple[int, int, int]]
) -> tuple[int, int, int]:
    """Return (sent_start, sent_end, sent_idx) containing character offset pos."""
    for s_start, s_end, s_idx in sentences:
        if s_start <= pos < s_end:
            return s_start, s_end, s_idx
    if sentences:
        return sentences[-1]
    return 0, 0, 1


def _clause_window(
    text: str, start: int, end: int, sent_start: int, sent_end: int
) -> str:
    """Return the clause slice within the sentence that contains [start, end)."""
    sent_text = text[sent_start:sent_end]
    rel_start = max(0, start - sent_start)
    rel_end = max(rel_start, end - sent_start)

    clause_start = 0
    clause_end = len(sent_text)
    for m in _CLAUSE_SPLIT_RE.finditer(sent_text):
        if m.end() <= rel_start:
            clause_start = m.end()
        elif m.start() >= rel_end:
            clause_end = m.start()
            break
    return sent_text[clause_start:clause_end]


def _resolve_gregorian_date(
    day: int,
    month: int,
    explicit_year: int | None,
    published_bst: datetime,
    modifier: str | None = None,
) -> tuple[date, bool] | None:
    """Validate and resolve a Gregorian date relative to published_bst."""
    if not (1 <= month <= 12 and 1 <= day <= 31):
        return None
    pub_date = published_bst.date()

    if explicit_year is not None:
        try:
            resolved = date(explicit_year, month, day)
        except ValueError:
            return None
        is_future = resolved > pub_date or modifier == _norm("আগামী")
        return resolved, is_future

    year = pub_date.year
    try:
        resolved = date(year, month, day)
    except ValueError:
        # Handle Feb 29 when published in a non-leap year.
        for alt_year in (year - 1, year + 1):
            try:
                resolved = date(alt_year, month, day)
                break
            except ValueError:
                continue
        else:
            return None

    delta_days = (resolved - pub_date).days
    if modifier == _norm("গত") and resolved > pub_date:
        try:
            resolved = date(year - 1, month, day)
        except ValueError:
            return None
    elif modifier == _norm("আগামী") and resolved < pub_date:
        try:
            resolved = date(year + 1, month, day)
        except ValueError:
            return None
    elif modifier is None:
        if delta_days > 180:
            try:
                resolved = date(year - 1, month, day)
            except ValueError:
                pass
        elif delta_days < -180:
            try:
                resolved = date(year + 1, month, day)
            except ValueError:
                pass

    is_future = resolved > pub_date or modifier == _norm("আগামী")
    return resolved, is_future


def _bn_month_max_days(month_name: str, greg_year: int) -> int:
    """Return days in Revised Bangladesh Bangla Calendar month (Falgun: 30 leap / 29 common)."""
    start_month, _, default_max = _BN_CALENDAR_MONTHS[month_name]
    if start_month == 2:
        return 30 if calendar.isleap(greg_year) else 29
    return default_max


def _resolve_bangla_calendar_date(
    bn_day: int,
    month_name: str,
    bangla_year: int | None,
    published_bst: datetime,
    modifier: str | None = None,
) -> tuple[date, bool] | None:
    """Convert Revised Bangladesh Bangla Calendar date to Gregorian date."""
    spec = _BN_CALENDAR_MONTHS.get(month_name)
    if spec is None:
        return None
    start_month, start_day, _ = spec
    if bn_day < 1:
        return None

    pub_date = published_bst.date()

    if bangla_year is not None:
        if 1300 <= bangla_year <= 1600:
            base_year = bangla_year + (593 if start_month >= 4 else 594)
        elif 1900 <= bangla_year <= 2100:
            base_year = bangla_year
        else:
            return None
        if bn_day > _bn_month_max_days(month_name, base_year):
            return None
        resolved = date(base_year, start_month, start_day) + timedelta(days=bn_day - 1)
        is_future = resolved > pub_date or modifier == _norm("আগামী")
        return resolved, is_future

    # Pick the candidate year closest to published_bst.date() where bn_day is valid.
    options: list[date] = [
        date(y, start_month, start_day) + timedelta(days=bn_day - 1)
        for y in (pub_date.year - 1, pub_date.year, pub_date.year + 1)
        if bn_day <= _bn_month_max_days(month_name, y)
    ]
    if not options:
        return None
    if modifier == _norm("গত"):
        past = [d for d in options if d <= pub_date]
        resolved = max(past) if past else min(options, key=lambda d: abs((d - pub_date).days))
    elif modifier == _norm("আগামী"):
        future = [d for d in options if d >= pub_date]
        resolved = min(future) if future else min(options, key=lambda d: abs((d - pub_date).days))
    else:
        resolved = min(options, key=lambda d: abs((d - pub_date).days))

    is_future = resolved > pub_date or modifier == _norm("আগামী")
    return resolved, is_future


def _collect_date_matches(
    scan_text: str,
    sentences: list[tuple[int, int, int]],
    published_bst: datetime,
) -> list[_DateMatch]:
    """Collect all Bangla and English date/weekday/relative-day expressions."""
    matches: list[_DateMatch] = []
    occupied: list[tuple[int, int]] = []
    pub_date = published_bst.date()
    pub_wd = pub_date.weekday()

    def _overlaps(s: int, e: int) -> bool:
        return any(s < oe and e > os for os, oe in occupied)

    def _add(dm: _DateMatch) -> None:
        occupied.append((dm.start, dm.end))
        matches.append(dm)

    # 1. Explicit Gregorian dates (Bangla & English)
    for m in _BN_DMY_RE.finditer(scan_text):
        if _overlaps(m.start(), m.end()):
            continue
        modifier = m.group(1)
        day = int(m.group(2))
        month = _BN_GREG_MONTHS[m.group(3)]
        year = int(m.group(4)) if m.group(4) else None
        res = _resolve_gregorian_date(day, month, year, published_bst, modifier)
        if res is not None:
            resolved, is_future = res
            _, _, s_idx = _locate_sentence(m.start(), sentences)
            _add(_DateMatch(m.start(), m.end(), resolved, s_idx, is_future=is_future))

    for m in _BN_MDY_RE.finditer(scan_text):
        if _overlaps(m.start(), m.end()):
            continue
        modifier = m.group(1)
        month = _BN_GREG_MONTHS[m.group(2)]
        day = int(m.group(3))
        year = int(m.group(4)) if m.group(4) else None
        res = _resolve_gregorian_date(day, month, year, published_bst, modifier)
        if res is not None:
            resolved, is_future = res
            _, _, s_idx = _locate_sentence(m.start(), sentences)
            _add(_DateMatch(m.start(), m.end(), resolved, s_idx, is_future=is_future))

    for m in _EN_DMY_RE.finditer(scan_text):
        if _overlaps(m.start(), m.end()):
            continue
        day = int(m.group(1))
        month = _EN_GREG_MONTHS[m.group(2).lower()]
        year = int(m.group(3)) if m.group(3) else None
        res = _resolve_gregorian_date(day, month, year, published_bst)
        if res is not None:
            resolved, is_future = res
            _, _, s_idx = _locate_sentence(m.start(), sentences)
            _add(_DateMatch(m.start(), m.end(), resolved, s_idx, is_future=is_future))

    for m in _EN_MDY_RE.finditer(scan_text):
        if _overlaps(m.start(), m.end()):
            continue
        month = _EN_GREG_MONTHS[m.group(1).lower()]
        day = int(m.group(2))
        year = int(m.group(3)) if m.group(3) else None
        res = _resolve_gregorian_date(day, month, year, published_bst)
        if res is not None:
            resolved, is_future = res
            _, _, s_idx = _locate_sentence(m.start(), sentences)
            _add(_DateMatch(m.start(), m.end(), resolved, s_idx, is_future=is_future))

    # 2. Bangla calendar dates (e.g., "১১ অগ্রহায়ণ", "পহেলা বৈশাখ")
    for m in _BN_CAL_DMY_RE.finditer(scan_text):
        if _overlaps(m.start(), m.end()):
            continue
        modifier = m.group(1)
        bn_day = int(m.group(2)) if m.group(2) else 1
        month_name = m.group(4)
        bn_year = int(m.group(5)) if m.group(5) else None
        res = _resolve_bangla_calendar_date(
            bn_day, month_name, bn_year, published_bst, modifier
        )
        if res is not None:
            resolved, is_future = res
            _, _, s_idx = _locate_sentence(m.start(), sentences)
            _add(_DateMatch(m.start(), m.end(), resolved, s_idx, is_future=is_future))

    for m in _BN_CAL_MDY_RE.finditer(scan_text):
        if _overlaps(m.start(), m.end()):
            continue
        modifier = m.group(1)
        month_name = m.group(2)
        bn_day = int(m.group(3))
        bn_year = int(m.group(4)) if m.group(4) else None
        res = _resolve_bangla_calendar_date(
            bn_day, month_name, bn_year, published_bst, modifier
        )
        if res is not None:
            resolved, is_future = res
            _, _, s_idx = _locate_sentence(m.start(), sentences)
            _add(_DateMatch(m.start(), m.end(), resolved, s_idx, is_future=is_future))

    # 3. Bangla & English weekdays
    for m in _BN_WEEKDAY_RE.finditer(scan_text):
        if _overlaps(m.start(), m.end()):
            continue
        modifier = m.group(1)
        target_wd = _BN_WEEKDAYS[m.group(2)]
        s_start, s_end, s_idx = _locate_sentence(m.start(), sentences)
        clause = _clause_window(scan_text, m.start(), m.end(), s_start, s_end)
        if modifier == _norm("আগামী"):
            delta = (target_wd - pub_wd) % 7 or 7
            resolved = pub_date + timedelta(days=delta)
            _add(_DateMatch(m.start(), m.end(), resolved, s_idx, is_future=True))
        elif modifier == _norm("গত"):
            delta = (pub_wd - target_wd) % 7 or 7
            resolved = pub_date - timedelta(days=delta)
            _add(_DateMatch(m.start(), m.end(), resolved, s_idx, is_future=False))
        else:
            if _FUTURE_CUE_RE.search(clause):
                delta = (target_wd - pub_wd) % 7 or 7
                resolved = pub_date + timedelta(days=delta)
                _add(_DateMatch(m.start(), m.end(), resolved, s_idx, is_future=True))
            else:
                delta = (pub_wd - target_wd) % 7
                resolved = pub_date - timedelta(days=delta)
                _add(
                    _DateMatch(
                        m.start(),
                        m.end(),
                        resolved,
                        s_idx,
                        is_future=False,
                        is_weekday_without_modifier=True,
                    )
                )

    for m in _EN_WEEKDAY_RE.finditer(scan_text):
        if _overlaps(m.start(), m.end()):
            continue
        modifier = m.group(1).lower() if m.group(1) else None
        target_wd = _EN_WEEKDAYS[m.group(2).lower()]
        s_start, s_end, s_idx = _locate_sentence(m.start(), sentences)
        clause = _clause_window(scan_text, m.start(), m.end(), s_start, s_end)
        if modifier == "next":
            delta = (target_wd - pub_wd) % 7 or 7
            resolved = pub_date + timedelta(days=delta)
            _add(_DateMatch(m.start(), m.end(), resolved, s_idx, is_future=True))
        elif modifier == "last":
            delta = (pub_wd - target_wd) % 7 or 7
            resolved = pub_date - timedelta(days=delta)
            _add(_DateMatch(m.start(), m.end(), resolved, s_idx, is_future=False))
        else:
            if _FUTURE_CUE_RE.search(clause):
                delta = (target_wd - pub_wd) % 7 or 7
                resolved = pub_date + timedelta(days=delta)
                _add(_DateMatch(m.start(), m.end(), resolved, s_idx, is_future=True))
            else:
                delta = (pub_wd - target_wd) % 7
                resolved = pub_date - timedelta(days=delta)
                _add(
                    _DateMatch(
                        m.start(),
                        m.end(),
                        resolved,
                        s_idx,
                        is_future=False,
                        is_weekday_without_modifier=True,
                    )
                )

    # 4. Relative days & hours (Bangla & English)
    for m in _BN_DAYS_AGO_RE.finditer(scan_text):
        if _overlaps(m.start(), m.end()):
            continue
        days = int(m.group(1)) if m.group(1) else _BN_NUM_WORDS[m.group(2)]
        if 1 <= days <= 60:
            _, _, s_idx = _locate_sentence(m.start(), sentences)
            _add(
                _DateMatch(
                    m.start(), m.end(), pub_date - timedelta(days=days), s_idx
                )
            )

    for m in _BN_HOURS_AGO_RE.finditer(scan_text):
        if _overlaps(m.start(), m.end()):
            continue
        hours = int(m.group(1)) if m.group(1) else _BN_NUM_WORDS[m.group(2)]
        if 1 <= hours <= 48:
            rel_dt = (published_bst - timedelta(hours=hours)).replace(
                second=0, microsecond=0
            )
            _, _, s_idx = _locate_sentence(m.start(), sentences)
            _add(
                _DateMatch(
                    m.start(),
                    m.end(),
                    rel_dt.date(),
                    s_idx,
                    relative_dt=rel_dt,
                )
            )

    for m in _BN_REL_DAY_WORD_RE.finditer(scan_text):
        if _overlaps(m.start(), m.end()):
            continue
        tok = m.group(1)
        s_start, s_end, s_idx = _locate_sentence(m.start(), sentences)
        if tok.startswith(_norm("আগামীকাল")):
            _add(
                _DateMatch(
                    m.start(),
                    m.end(),
                    pub_date + timedelta(days=1),
                    s_idx,
                    is_future=True,
                )
            )
        elif tok.startswith(_norm("আগামী")):
            _add(
                _DateMatch(
                    m.start(),
                    m.end(),
                    pub_date + timedelta(days=2),
                    s_idx,
                    is_future=True,
                )
            )
        elif tok.startswith(_norm("গতকাল")):
            _add(
                _DateMatch(
                    m.start(),
                    m.end(),
                    pub_date - timedelta(days=1),
                    s_idx,
                    is_yesterday=True,
                )
            )
        elif _norm("পরশু") in tok:
            if tok.startswith(_norm("গত")):
                _add(
                    _DateMatch(
                        m.start(), m.end(), pub_date - timedelta(days=2), s_idx
                    )
                )
            else:
                clause = _clause_window(scan_text, m.start(), m.end(), s_start, s_end)
                if _FUTURE_CUE_RE.search(clause):
                    _add(
                        _DateMatch(
                            m.start(),
                            m.end(),
                            pub_date + timedelta(days=2),
                            s_idx,
                            is_future=True,
                        )
                    )
                else:
                    _add(
                        _DateMatch(
                            m.start(),
                            m.end(),
                            pub_date - timedelta(days=2),
                            s_idx,
                        )
                    )
        elif tok.startswith(_norm("আজ")):
            _add(
                _DateMatch(
                    m.start(),
                    m.end(),
                    pub_date,
                    s_idx,
                    is_today_only=True,
                )
            )

    for m in _EN_DAYS_AGO_RE.finditer(scan_text):
        if _overlaps(m.start(), m.end()):
            continue
        days = int(m.group(1)) if m.group(1) else _EN_NUM_WORDS[m.group(2).lower()]
        if 1 <= days <= 60:
            _, _, s_idx = _locate_sentence(m.start(), sentences)
            _add(
                _DateMatch(
                    m.start(), m.end(), pub_date - timedelta(days=days), s_idx
                )
            )

    for m in _EN_HOURS_AGO_RE.finditer(scan_text):
        if _overlaps(m.start(), m.end()):
            continue
        hours = int(m.group(1)) if m.group(1) else _EN_NUM_WORDS[m.group(2).lower()]
        if 1 <= hours <= 48:
            rel_dt = (published_bst - timedelta(hours=hours)).replace(
                second=0, microsecond=0
            )
            _, _, s_idx = _locate_sentence(m.start(), sentences)
            _add(
                _DateMatch(
                    m.start(),
                    m.end(),
                    rel_dt.date(),
                    s_idx,
                    relative_dt=rel_dt,
                )
            )

    for m in _EN_REL_DAY_WORD_RE.finditer(scan_text):
        if _overlaps(m.start(), m.end()):
            continue
        tok = m.group(1).lower()
        _, _, s_idx = _locate_sentence(m.start(), sentences)
        if tok == "day before yesterday":
            _add(
                _DateMatch(
                    m.start(), m.end(), pub_date - timedelta(days=2), s_idx
                )
            )
        elif tok in ("yesterday", "last night"):
            _add(
                _DateMatch(
                    m.start(),
                    m.end(),
                    pub_date - timedelta(days=1),
                    s_idx,
                    is_yesterday=True,
                )
            )
        elif tok == "tomorrow":
            _add(
                _DateMatch(
                    m.start(),
                    m.end(),
                    pub_date + timedelta(days=1),
                    s_idx,
                    is_future=True,
                )
            )
        elif tok == "today":
            _add(
                _DateMatch(
                    m.start(), m.end(), pub_date, s_idx, is_today_only=True
                )
            )

    matches.sort(key=lambda dm: dm.start)
    return matches


def _find_associated_date(
    time_start: int,
    time_end: int,
    sent_idx: int,
    sent_start: int,
    sent_end: int,
    scan_text: str,
    date_matches: list[_DateMatch],
) -> _DateMatch | None:
    """Find the most relevant date expression for a time/anchor match."""
    # Prefer date matches in the same sentence (skipping relative-hour matches).
    same_sent = [
        dm
        for dm in date_matches
        if dm.sent_idx == sent_idx
        and dm.relative_dt is None
        and not (dm.start < time_end and dm.end > time_start)
    ]
    if same_sent:
        # Check same clause first so compound sentences ("গতকাল ... এবং আগামীকাল ...")
        # never cross-contaminate dates across clauses.
        clause_start = sent_start
        clause_end = sent_end
        sent_text = scan_text[sent_start:sent_end]
        rel_start = max(0, time_start - sent_start)
        rel_end = max(rel_start, time_end - sent_start)
        for m in _CLAUSE_SPLIT_RE.finditer(sent_text):
            if m.end() <= rel_start:
                clause_start = sent_start + m.end()
            elif m.start() >= rel_end:
                clause_end = sent_start + m.start()
                break

        in_clause = [
            dm for dm in same_sent if dm.start >= clause_start and dm.end <= clause_end
        ]
        pool = in_clause if in_clause else same_sent

        # Prefer a date immediately before the time expression, else closest in distance.
        before = [dm for dm in pool if dm.end <= time_start]
        if before:
            return max(before, key=lambda dm: dm.end)
        return min(pool, key=lambda dm: abs(dm.start - time_end))

    # Fallback: inherit an unambiguous non-future past date from the title (sent 0)
    # or from the lead sentence (sent 1) when scoring sentence 2.
    for fallback_sent in ([0] if sent_idx == 1 else ([0, 1] if sent_idx == 2 else [0])):
        if fallback_sent == sent_idx:
            continue
        candidates = [
            dm
            for dm in date_matches
            if dm.sent_idx == fallback_sent
            and dm.relative_dt is None
            and not dm.is_today_only
            and not dm.is_future
        ]
        if candidates:
            return candidates[0]

    return None


def _score_candidate(
    base_score: float,
    start: int,
    end: int,
    sent_idx: int,
    sent_start: int,
    sent_end: int,
    scan_text: str,
    *,
    confidence: str = "high",
    is_future_date: bool = False,
    has_paired_date: bool = False,
) -> float:
    """Score a time/date candidate by position, incident verbs, and future cues."""
    score = base_score

    # Position weighting: title > lead sentence > sentence 2 > sentence 3 > rest.
    if sent_idx == 0:
        score += 16.0
    elif sent_idx == 1:
        score += 12.0
    elif sent_idx == 2:
        score += 8.0
    elif sent_idx == 3:
        score += 3.0

    if has_paired_date:
        score += 3.0

    clause = _clause_window(scan_text, start, end, sent_start, sent_end)
    sentence = scan_text[sent_start:sent_end]

    # Boost nearness to incident verbs.
    has_incident_in_clause = bool(_INCIDENT_CUE_RE.search(clause))
    has_incident_in_sent = bool(_INCIDENT_CUE_RE.search(sentence))
    if has_incident_in_clause:
        score += 10.0
    elif has_incident_in_sent:
        score += 4.0

    # Forecast / weather bulletin penalty
    if _FORECAST_CUE_RE.search(sentence):
        score -= 45.0

    # Social media post timestamp penalty
    if _SOCIAL_POST_CUE_RE.search(clause):
        score -= 35.0

    # Schedule / exam / medical camp / date-range program penalty when no incident verb
    if not has_incident_in_clause and _SCHEDULE_PROGRAM_CUE_RE.search(sentence):
        score -= 30.0

    # Deep-body background story penalty
    if sent_idx >= 5 or start > 900:
        score -= 18.0
    if start > 1150 and not has_incident_in_clause:
        score -= 15.0

    # Mild penalty for press-briefing / reporting context when no incident verb is present.
    if not has_incident_in_clause and _REPORTING_CUE_RE.search(clause):
        score -= 5.0

    # Suppress anchor-only (medium) candidates on background/non-incident clauses.
    if confidence == "medium":
        if not has_incident_in_sent and _STATEMENT_OR_CEREMONY_RE.search(sentence):
            score -= 30.0
        if sent_idx >= 2:
            score -= 25.0
        if len(scan_text) > 160 and not has_incident_in_clause:
            score -= 25.0
        if has_paired_date and sent_idx >= 1 and _STATEMENT_OR_CEREMONY_RE.search(sentence):
            score -= 35.0

    # Strong penalty for future/scheduling cues in the same clause or future dates.
    if is_future_date or _FUTURE_CUE_RE.search(clause):
        score -= 50.0

    # Tiny deterministic tie-breaker favoring earlier mentions.
    score -= start * 1e-4
    return score


def _build_datetime_with_date(
    hour: int,
    minute: int,
    published_bst: datetime,
    assoc_date: _DateMatch | None,
    *,
    force_previous_day: bool = False,
    is_night_midnight: bool = False,
) -> tuple[datetime, bool]:
    """Combine hour:minute with an associated date (or published_bst with rollback).

    Returns (resolved_datetime, is_future_timestamp).
    """
    max_allowed = published_bst + timedelta(minutes=15)
    if force_previous_day:
        if assoc_date is not None and not assoc_date.is_today_only:
            base_dt = datetime(
                assoc_date.resolved_date.year,
                assoc_date.resolved_date.month,
                assoc_date.resolved_date.day,
                hour,
                minute,
                tzinfo=BST,
            )
            if (
                is_night_midnight
                and assoc_date.is_yesterday
                and base_dt + timedelta(days=1) <= max_allowed
            ):
                base_dt = base_dt + timedelta(days=1)
            return base_dt, assoc_date.is_future or base_dt > max_allowed
        candidate = published_bst.replace(hour=hour, minute=minute, second=0, microsecond=0)
        if 0 <= hour < 4 and candidate <= max_allowed:
            return candidate, False
        return _apply_future_rollback(candidate, published_bst, force_previous_day=True), False

    if assoc_date is not None:
        base_dt = datetime(
            assoc_date.resolved_date.year,
            assoc_date.resolved_date.month,
            assoc_date.resolved_date.day,
            hour,
            minute,
            tzinfo=BST,
        )
        if (
            is_night_midnight
            and assoc_date.is_yesterday
            and base_dt + timedelta(days=1) <= max_allowed
        ):
            return base_dt + timedelta(days=1), False
        if assoc_date.is_future:
            return base_dt, True
        if base_dt > max_allowed:
            if assoc_date.is_weekday_without_modifier:
                # Hard-news guard: never emit a same-day future weekday (> +15m).
                if base_dt.date() == published_bst.date():
                    return base_dt, True
                return base_dt - timedelta(days=7), False
            return base_dt, True
        return base_dt, False

    candidate = published_bst.replace(hour=hour, minute=minute, second=0, microsecond=0)
    return _apply_future_rollback(candidate, published_bst), False


def _merge_span(
    time_start: int,
    time_end: int,
    assoc_date: _DateMatch | None,
    scan_text: str,
) -> tuple[int, int]:
    """Extend span to include an immediately preceding associated date expression."""
    if assoc_date is not None and assoc_date.end <= time_start:
        gap = scan_text[assoc_date.end : time_start]
        if _DATE_TIME_GAP_RE.match(gap):
            return assoc_date.start, time_end
    return time_start, time_end


def _parse_en_clock(m: re.Match[str]) -> tuple[int, int, bool] | None:
    """Parse English clock regex match -> (hour_24, minute, has_ampm)."""
    if m.group(1) is not None:
        raw_hour = int(m.group(1))
        minute = int(m.group(2))
        ampm = m.group(3)
    else:
        raw_hour = int(m.group(4))
        minute = 0
        ampm = m.group(5)

    if not (0 <= minute <= 59):
        return None

    if ampm:
        norm_ampm = ampm.lower().replace(".", "")
        if norm_ampm == _norm("এএম"):
            norm_ampm = "am"
        elif norm_ampm == _norm("পিএম"):
            norm_ampm = "pm"
        if not (1 <= raw_hour <= 12):
            return None
        if norm_ampm == "am":
            hour = 0 if raw_hour == 12 else raw_hour
        else:
            hour = 12 if raw_hour == 12 else raw_hour + 12
        return hour, minute, True

    if not (0 <= raw_hour <= 23):
        return None
    return raw_hour, minute, False


def _collect_all_candidates(
    scan_text: str,
    sentences: list[tuple[int, int, int]],
    published_bst: datetime,
) -> list[_Candidate]:
    """Gather and score all time, anchor, and date candidates across title + body."""
    date_matches = _collect_date_matches(scan_text, sentences, published_bst)
    candidates: list[_Candidate] = []
    occupied_time_spans: list[tuple[int, int]] = []
    consumed_date_spans: set[tuple[int, int]] = set()

    def _overlaps_time(s: int, e: int) -> bool:
        return any(s < oe and e > os for os, oe in occupied_time_spans)

    def _register_time(
        start: int,
        end: int,
        hour: int,
        minute: int,
        confidence: str,
        base_score: float,
        *,
        force_previous_day: bool = False,
        is_night_midnight: bool = False,
    ) -> None:
        occupied_time_spans.append((start, end))
        s_start, s_end, s_idx = _locate_sentence(start, sentences)
        assoc_date = _find_associated_date(
            start, end, s_idx, s_start, s_end, scan_text, date_matches
        )
        dt, is_future = _build_datetime_with_date(
            hour,
            minute,
            published_bst,
            assoc_date,
            force_previous_day=force_previous_day,
            is_night_midnight=is_night_midnight,
        )
        span_start, span_end = _merge_span(start, end, assoc_date, scan_text)
        if assoc_date is not None and span_start == assoc_date.start:
            consumed_date_spans.add((assoc_date.start, assoc_date.end))

        score = _score_candidate(
            base_score,
            span_start,
            span_end,
            s_idx,
            s_start,
            s_end,
            scan_text,
            confidence=confidence,
            is_future_date=is_future,
            has_paired_date=(
                assoc_date is not None and not assoc_date.is_today_only and not assoc_date.is_future
            ),
        )
        candidates.append(_Candidate(dt, confidence, span_start, span_end, score))

    # 1. Special Bangla half-hour words: দেড়টা / আড়াইটা
    for m in _SPECIAL_HALF_RE.finditer(scan_text):
        if _overlaps_time(m.start(), m.end()):
            continue
        raw_period = m.group(1)
        anchor = _canonical_anchor(raw_period)
        force_prev = bool(raw_period and _norm("গত") in raw_period)
        base_hour = 1 if _norm("দে") in m.group(2) else 2
        if anchor is None and published_bst.hour >= 13:
            hour = base_hour + 12
        else:
            hour = _apply_period_anchor(base_hour, anchor)
        base_score = 44.0 if anchor is not None else 38.0
        _register_time(
            m.start(),
            m.end(),
            hour,
            30,
            "high",
            base_score,
            force_previous_day=force_prev,
            is_night_midnight=(
                anchor in (_norm("রাত"), _norm("মধ্যরাত")) and 0 <= hour < 4
            ),
        )

    # 2. Bangla fractional modifiers: সাড়ে Xটা / সোয়া Xটা / পৌনে Xটা
    for m in _FRACTIONAL_RE.finditer(scan_text):
        if _overlaps_time(m.start(), m.end()):
            continue
        raw_period = m.group(1)
        anchor = _canonical_anchor(raw_period)
        force_prev = bool(raw_period and _norm("গত") in raw_period)
        modifier = m.group(2)
        raw_hour = int(m.group(3))
        if not (0 <= raw_hour <= 23):
            continue
        if modifier == _norm("সাড়ে"):
            minute = 30
            adj_hour = raw_hour
        elif modifier == _norm("সোয়া"):
            minute = 15
            adj_hour = raw_hour
        else:  # পৌনে
            minute = 45
            adj_hour = 12 if raw_hour == 1 else (raw_hour - 1 if raw_hour > 0 else 23)
        if anchor is None and published_bst.hour >= 13 and 1 <= adj_hour <= 6:
            hour = adj_hour + 12
        else:
            hour = _apply_period_anchor(adj_hour, anchor)
        base_score = 44.0 if anchor is not None else 38.0
        _register_time(
            m.start(),
            m.end(),
            hour,
            minute,
            "high",
            base_score,
            force_previous_day=force_prev,
            is_night_midnight=(
                anchor in (_norm("রাত"), _norm("মধ্যরাত")) and 0 <= hour < 4
            ),
        )

    # 3. Bangla period + explicit clock: "রাত ১১টায়", "সকাল ১০টা ১৫ মিনিটে"
    for m in _BN_CLOCK_RE.finditer(scan_text):
        if _overlaps_time(m.start(), m.end()):
            continue
        raw_period = m.group(1)
        anchor = _canonical_anchor(raw_period)
        force_prev = bool(raw_period and _norm("গত") in raw_period)
        raw_hour = int(m.group(2))
        min_str = m.group(3) if m.group(3) is not None else m.group(4)
        minute = int(min_str) if min_str is not None else 0
        if not (0 <= raw_hour <= 23 and 0 <= minute <= 59):
            continue
        hour = _apply_period_anchor(raw_hour, anchor)
        _register_time(
            m.start(),
            m.end(),
            hour,
            minute,
            "high",
            44.0,
            force_previous_day=force_prev,
            is_night_midnight=(
                anchor in (_norm("রাত"), _norm("মধ্যরাত")) and 0 <= hour < 4
            ),
        )

    # 4. English explicit clock times: "7:15 AM", "10:15 p.m.", "14:30"
    for m in _EN_TIME_RE.finditer(scan_text):
        if _overlaps_time(m.start(), m.end()):
            continue
        parsed = _parse_en_clock(m)
        if parsed is None:
            continue
        hour, minute, has_ampm = parsed
        if not has_ampm:
            s_start, s_end, s_idx = _locate_sentence(m.start(), sentences)
            if s_idx >= 3 or (hour < 13 and not _INCIDENT_CUE_RE.search(scan_text[s_start:s_end])):
                continue
        _register_time(
            m.start(),
            m.end(),
            hour,
            minute,
            "high",
            44.0 if has_ampm else 40.0,
        )

    # 5. Bare Bangla clock times without period anchor: "১০টা ১৫ মিনিটে", "৮টার দিকে"
    for m in _BN_BARE_CLOCK_RE.finditer(scan_text):
        if _overlaps_time(m.start(), m.end()):
            continue
        raw_hour = int(m.group(1))
        if raw_hour == 0:
            continue
        min_str = m.group(2) if m.group(2) is not None else m.group(3)
        minute = int(min_str) if min_str is not None else 0
        if not (1 <= raw_hour <= 23 and 0 <= minute <= 59):
            continue
        prefix_ctx = scan_text[max(0, m.start() - 25) : m.start()]
        m_pre = _PRECEDING_PERIOD_RE.search(prefix_ctx)
        if m_pre is not None:
            anchor = _canonical_anchor(m_pre.group(1))
            adj_hour = _apply_period_anchor(raw_hour, anchor)
            force_prev = _norm("গত") in m_pre.group(1)
        elif published_bst.hour >= 13 and 1 <= raw_hour <= 6:
            anchor = None
            adj_hour = raw_hour + 12
            force_prev = False
        else:
            anchor = None
            adj_hour = raw_hour
            force_prev = False
        _register_time(
            m.start(),
            m.end(),
            adj_hour,
            minute,
            "high",
            36.0,
            force_previous_day=force_prev,
            is_night_midnight=(
                anchor in (_norm("রাত"), _norm("মধ্যরাত")) and 0 <= adj_hour < 4
            ),
        )

    # 6. Period-of-day anchors (Bangla & English) -> medium confidence
    for m in _BN_ANCHOR_ONLY_RE.finditer(scan_text):
        if _overlaps_time(m.start(), m.end()):
            continue
        raw = m.group(1)
        force_prev = _norm("গত") in raw
        anchor = _canonical_anchor(raw)
        if anchor is None:
            continue
        hour, minute = _ANCHOR_DEFAULTS[anchor]
        _register_time(
            m.start(),
            m.end(),
            hour,
            minute,
            "medium",
            22.0,
            force_previous_day=force_prev,
            is_night_midnight=(anchor == _norm("মধ্যরাত")),
        )

    for m in _EN_ANCHOR_RE.finditer(scan_text):
        if _overlaps_time(m.start(), m.end()):
            continue
        key = m.group(1).lower()
        force_prev = key == "last night"
        hour, minute = _EN_ANCHOR_DEFAULTS[key]
        _register_time(
            m.start(),
            m.end(),
            hour,
            minute,
            "medium",
            22.0,
            force_previous_day=force_prev,
        )

    # 7. Standalone date / relative-day / relative-hour candidates -> medium confidence
    pub_date = published_bst.date()
    for dm in date_matches:
        if dm.is_today_only or dm.is_weekday_without_modifier:
            continue
        if (dm.start, dm.end) in consumed_date_spans or _overlaps_time(dm.start, dm.end):
            continue
        s_start, s_end, s_idx = _locate_sentence(dm.start, sentences)
        sentence = scan_text[s_start:s_end]
        if dm.relative_dt is None and not _INCIDENT_CUE_RE.search(sentence):
            continue
        if dm.relative_dt is not None:
            dt = dm.relative_dt
            base_score = 24.0
        elif dm.resolved_date < pub_date:
            dt = datetime(
                dm.resolved_date.year,
                dm.resolved_date.month,
                dm.resolved_date.day,
                12,
                0,
                tzinfo=BST,
            )
            base_score = 18.0
        elif dm.resolved_date == pub_date:
            noon = published_bst.replace(hour=12, minute=0, second=0, microsecond=0)
            dt = min(noon, published_bst.replace(second=0, microsecond=0))
            base_score = 18.0
        else:
            dt = datetime(
                dm.resolved_date.year,
                dm.resolved_date.month,
                dm.resolved_date.day,
                12,
                0,
                tzinfo=BST,
            )
            base_score = 18.0

        score = _score_candidate(
            base_score,
            dm.start,
            dm.end,
            s_idx,
            s_start,
            s_end,
            scan_text,
            confidence="medium",
            is_future_date=dm.is_future,
        )
        candidates.append(_Candidate(dt, "medium", dm.start, dm.end, score))

    return candidates


def extract_event_time_detailed(
    title: str,
    body: str,
    published_time: datetime,
    *,
    body_quality: str = "full",
) -> EventTimeResult:
    """Extract incident time in Asia/Dhaka BST with confidence, evidence, and span.

    Never mutates raw title/body; operates strictly on a normalized copy.
    When ``body_quality == "snippet"``, confidence is capped at ``"medium"``.
    """
    published_bst = _to_bst(published_time)
    norm_title = normalize_bangla(title)
    norm_body = _norm_preserve_lines(body)
    combined, sentences = _build_sentences(norm_title, norm_body)
    if not combined:
        return EventTimeResult(
            event_time=published_bst,
            confidence="fallback",
            evidence=None,
            span=None,
        )

    # 1-to-1 digit translation + equal-length boilerplate & outlet masking preserves all offsets.
    scan_text = _mask_outlet_names(
        _mask_boilerplate(combined.translate(_BN_DIGIT_TRANS))
    )
    candidates = _collect_all_candidates(scan_text, sentences, published_bst)

    max_allowed = published_bst + timedelta(minutes=15)
    valid = [
        c
        for c in candidates
        if c.score > _MIN_ACCEPT_SCORE and c.event_time <= max_allowed
    ]
    if not valid:
        return EventTimeResult(
            event_time=published_bst,
            confidence="fallback",
            evidence=None,
            span=None,
        )

    best = max(valid, key=lambda c: c.score)
    confidence = best.confidence
    if body_quality == "snippet" and confidence == "high":
        confidence = "medium"

    return EventTimeResult(
        event_time=best.event_time,
        confidence=confidence,
        evidence=combined[best.start : best.end],
        span=(best.start, best.end),
    )


def extract_event_time(
    title: str, body: str, published_time: datetime
) -> tuple[datetime, str]:
    """Extract incident time in Asia/Dhaka BST and confidence ('high'|'medium'|'fallback').

    Never mutates raw title/body; operates strictly on a normalized, digit-translated copy.
    """
    result = extract_event_time_detailed(title, body, published_time)
    return result.event_time, result.confidence


def resolve_cluster_event_time(
    candidates: Sequence[
        tuple[datetime, str, str | None, str]
        | tuple[datetime, str, str | None, str, str | None]
    ],
) -> tuple[datetime, str, str | None]:
    """Resolve cluster-level event_time across articles (§2.4 modal consensus).

    Each candidate is ``(event_time, confidence, evidence, outlet_id)`` or
    ``(event_time, confidence, evidence, outlet_id, body_quality)``.
    Highest confidence wins; among equal confidence, prefer the largest
    agreeing modal cluster (±30 minutes, >=2 distinct outlets). Ties break
    by count of agreeing ``full``-body outlets, then earliest representative;
    within any cluster, ``full``-body evidence beats ``snippet``.
    """
    if not candidates:
        raise ValueError("candidates must not be empty")

    normalized: list[tuple[datetime, str, str | None, str, str]] = []
    for item in candidates:
        if len(item) == 5:
            dt, conf, evidence, outlet_id, body_quality = item
            bq = body_quality or "full"
        else:
            dt, conf, evidence, outlet_id = item
            bq = "full"
        normalized.append((_to_bst(dt), conf, evidence, outlet_id, bq))

    max_rank = max(_CONFIDENCE_RANK.get(conf, -1) for _, conf, _, _, _ in normalized)
    top = [
        item
        for item in normalized
        if _CONFIDENCE_RANK.get(item[1], -1) == max_rank
    ]
    # Sort earliest first; prefer full-body and non-None evidence on ties.
    top.sort(key=lambda item: (item[0], item[4] != "full", item[2] is None))

    window_seconds = 30 * 60
    best_key: tuple[int, int, int, float] | None = None
    best_rep: tuple[datetime, str, str | None] | None = None

    for dt_i, _conf_i, _ev_i, _outlet_i, _bq_i in top:
        cluster_members = [
            member
            for member in top
            if abs((member[0] - dt_i).total_seconds()) <= window_seconds
        ]
        agreeing_outlets = {m[3] for m in cluster_members}
        if len(agreeing_outlets) < 2:
            continue
        full_outlets = {m[3] for m in cluster_members if m[4] == "full"}
        rep = min(
            cluster_members,
            key=lambda m: (m[4] != "full", m[2] is None, m[0]),
        )
        key = (
            len(agreeing_outlets),
            len(full_outlets),
            1 if rep[4] == "full" else 0,
            -rep[0].timestamp(),
        )
        if best_key is None or key > best_key:
            best_key = key
            best_rep = (rep[0], rep[1], rep[2])

    if best_rep is not None:
        return best_rep

    best_single = min(
        top,
        key=lambda m: (m[4] != "full", m[2] is None, m[0]),
    )
    return best_single[0], best_single[1], best_single[2]
