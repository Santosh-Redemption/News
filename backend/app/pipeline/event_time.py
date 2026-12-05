"""Bangla & English incident event_time extractor in Asia/Dhaka (BST)."""

from __future__ import annotations

import re
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import dateparser

from app.pipeline.normalize import normalize_bangla

BST = ZoneInfo("Asia/Dhaka")
_BN_DIGIT_TRANS = str.maketrans("০১২৩৪৫৬৭৮৯", "0123456789")

_ANCHOR_DEFAULTS: dict[str, tuple[int, int]] = {
    "ভোর": (5, 0),
    "সকাল": (9, 0),
    "দুপুর": (13, 0),
    "বিকাল": (16, 30),
    "বিকেল": (16, 30),
    "সন্ধ্যা": (18, 30),
    "রাত": (21, 30),
}

_PERIOD_PATTERN = (
    r"(ভোর(?:ে|বেলা|ের)?|সকাল(?:ে|বেলা|ের)?|দুপুর(?:ে|বেলা|ের)?|"
    r"বিকাল(?:ে|বেলা|ের)?|বিকেল(?:ে|বেলা|ের)?|সন্ধ্যা(?:য়|য়|বেলা|র)?|রাত(?:ে|বেলা|ের)?)"
)

# Special Bangla half-hour words without explicit digit: দেড়টা (1:30), আড়াইটা (2:30)
_SPECIAL_HALF_RE = re.compile(
    rf"(?:{_PERIOD_PATTERN}\s*)?(দেড়|দেড়|আড়াই|আড়াই)\s*টা(?:র|য়|য়|য় দিকে|র দিকে| নাগাদ)?",
    re.UNICODE,
)

# Fractional modifiers: সাড়ে Xটা, সোয়া Xটা, পৌনে Xটা
_FRACTIONAL_RE = re.compile(
    rf"(?:{_PERIOD_PATTERN}\s*)?(সাড়ে|সাড়ে|সোয়া|সোয়া|পৌনে)\s*(\d{{1,2}})\s*টা(?:র|য়|য়)?",
    re.UNICODE,
)

# Explicit Bangla clock time: [period]? Xটা Y মিনিট | X:Y | Xটা
_BN_CLOCK_RE = re.compile(
    rf"{_PERIOD_PATTERN}\s*(\d{{1,2}})\s*(?:টা|টার|টায়|টায়|:)\s*(?:(\d{{1,2}})\s*(?:মিনিট|মিনিটে|মিনিটের)?)?",
    re.UNICODE,
)

# Standalone Bangla clock without period anchor: "১০টা ১৫ মিনিটে", "৮টার দিকে"
_BN_BARE_CLOCK_RE = re.compile(
    r"\b(\d{1,2})\s*(?:টা|টার|টায়|টায়)\s*(?:(\d{1,2})\s*(?:মিনিট|মিনিটে|মিনিটের)?)?",
    re.UNICODE,
)

# Anchor-only mention: "গতরাতে", "ভোরে", "সকালে", "দুপুরে", "বিকালে", "সন্ধ্যায়", "রাতে"
_BN_ANCHOR_ONLY_RE = re.compile(
    r"(গত\s*রাত(?:ে|ের)?|ভোর(?:ে|বেলা|ের দিকে)?|সকাল(?:ে|বেলা|ের দিকে)?|দুপুর(?:ে|বেলা|ের দিকে)?|"
    r"বিকাল(?:ে|বেলা|ের দিকে)?|বিকেল(?:ে|বেলা|ের দিকে)?|সন্ধ্যা(?:য়|য়|বেলা|র দিকে)?|রাত(?:ে|বেলা|ের দিকে)?)",
    re.UNICODE,
)

# Explicit English clock time: "8:30 AM", "10:15 p.m.", "14:30"
_EN_TIME_RE = re.compile(
    r"\b(\d{1,2}):(\d{2})\s*(a\.?m\.?|p\.?m\.?)?\b|\b(\d{1,2})\s*(a\.?m\.?|p\.?m\.?)\b",
    re.IGNORECASE,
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
_EN_DATE_PHRASE_RE = re.compile(
    r"\b(?:yesterday|today|(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\s+\d{1,2}(?:,\s*\d{4})?)\b",
    re.IGNORECASE,
)


def _canonical_anchor(raw_anchor: str | None) -> str | None:
    """Map inflected Bangla period anchor to canonical stem."""
    if not raw_anchor:
        return None
    for stem in _ANCHOR_DEFAULTS:
        if stem in raw_anchor:
            return stem
    return None


def _apply_period_anchor(hour: int, anchor: str | None) -> int:
    """Convert 12-hour clock value to 24-hour BST using Bangla period anchor."""
    if anchor is None:
        return hour % 24

    if anchor == "ভোর":
        return 0 if hour == 12 else hour
    if anchor == "সকাল":
        return 12 if hour == 12 else hour
    if anchor == "দুপুর":
        if 1 <= hour <= 5:
            return hour + 12
        return hour
    if anchor in ("বিকাল", "বিকেল"):
        if 1 <= hour <= 7:
            return hour + 12
        return hour
    if anchor == "সন্ধ্যা":
        if 1 <= hour <= 9:
            return hour + 12
        return hour
    if anchor == "রাত":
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


def _extract_bangla_explicit(
    text: str, published_bst: datetime
) -> tuple[datetime, str] | None:
    """Match fractional and clock Bangla time expressions on digit-translated text."""
    yesterday_hint = bool(re.search(r"(?:গতকাল|গত\s*রাত)", text))

    # 1. Special fractional words: দেড়টা / আড়াইটা
    m_special = _SPECIAL_HALF_RE.search(text)
    if m_special:
        anchor = _canonical_anchor(m_special.group(1))
        word = m_special.group(2)
        base_hour = 1 if "দে" in word else 2
        hour = _apply_period_anchor(base_hour, anchor)
        candidate = published_bst.replace(hour=hour, minute=30, second=0, microsecond=0)
        return (
            _apply_future_rollback(
                candidate, published_bst, force_previous_day=yesterday_hint
            ),
            "high",
        )

    # 2. Fractional modifiers: সাড়ে Xটা / সোয়া Xটা / পৌনে Xটা
    m_frac = _FRACTIONAL_RE.search(text)
    if m_frac:
        anchor = _canonical_anchor(m_frac.group(1))
        modifier = m_frac.group(2)
        raw_hour = int(m_frac.group(3))
        if 0 <= raw_hour <= 23:
            if modifier in ("সাড়ে", "সাড়ে"):
                minute = 30
                adj_hour = raw_hour
            elif modifier in ("সোয়া", "সোয়া"):
                minute = 15
                adj_hour = raw_hour
            else:  # পৌনে
                minute = 45
                adj_hour = 12 if raw_hour == 1 else (raw_hour - 1 if raw_hour > 0 else 23)
            hour = _apply_period_anchor(adj_hour, anchor)
            candidate = published_bst.replace(
                hour=hour, minute=minute, second=0, microsecond=0
            )
            return (
                _apply_future_rollback(
                    candidate, published_bst, force_previous_day=yesterday_hint
                ),
                "high",
            )

    # 3. Period + clock time: "রাত ১১টায়", "সকাল ১০টা ১৫ মিনিটে"
    m_clock = _BN_CLOCK_RE.search(text)
    if m_clock:
        anchor = _canonical_anchor(m_clock.group(1))
        raw_hour = int(m_clock.group(2))
        minute = int(m_clock.group(3)) if m_clock.group(3) is not None else 0
        if 0 <= raw_hour <= 23 and 0 <= minute <= 59:
            hour = _apply_period_anchor(raw_hour, anchor)
            candidate = published_bst.replace(
                hour=hour, minute=minute, second=0, microsecond=0
            )
            return (
                _apply_future_rollback(
                    candidate, published_bst, force_previous_day=yesterday_hint
                ),
                "high",
            )

    # 4. Bare Bangla clock time: "১০টা ১৫ মিনিট"
    m_bare = _BN_BARE_CLOCK_RE.search(text)
    if m_bare:
        raw_hour = int(m_bare.group(1))
        minute = int(m_bare.group(2)) if m_bare.group(2) is not None else 0
        if 0 <= raw_hour <= 23 and 0 <= minute <= 59:
            candidate = published_bst.replace(
                hour=raw_hour, minute=minute, second=0, microsecond=0
            )
            return (
                _apply_future_rollback(
                    candidate, published_bst, force_previous_day=yesterday_hint
                ),
                "high",
            )

    return None


def _extract_english_explicit(
    text: str, published_bst: datetime
) -> tuple[datetime, str] | None:
    """Match English clock times and parse via dateparser in Asia/Dhaka."""
    m_en = _EN_TIME_RE.search(text)
    if not m_en:
        return None

    phrase = m_en.group(0)
    date_prefix_match = _EN_DATE_PHRASE_RE.search(text)
    date_prefix = f"{date_prefix_match.group(0)} " if date_prefix_match else ""
    parsed = dateparser.parse(
        f"{date_prefix}{phrase}",
        settings={
            "RELATIVE_BASE": published_bst.replace(tzinfo=None),
            "TIMEZONE": "Asia/Dhaka",
            "RETURN_AS_TIMEZONE_AWARE": True,
        },
    )
    if parsed is None:
        return None
    candidate = _to_bst(parsed).replace(second=0, microsecond=0)
    return _apply_future_rollback(candidate, published_bst), "high"


def _extract_anchor_only(
    text: str, published_bst: datetime
) -> tuple[datetime, str] | None:
    """Fallback to Bangla or English period-of-day anchor defaults."""
    m_bn = _BN_ANCHOR_ONLY_RE.search(text)
    if m_bn:
        raw = m_bn.group(1)
        yesterday_hint = "গত" in raw
        anchor = _canonical_anchor(raw)
        if anchor is not None:
            hour, minute = _ANCHOR_DEFAULTS[anchor]
            candidate = published_bst.replace(
                hour=hour, minute=minute, second=0, microsecond=0
            )
            return (
                _apply_future_rollback(
                    candidate, published_bst, force_previous_day=yesterday_hint
                ),
                "medium",
            )

    m_en = _EN_ANCHOR_RE.search(text)
    if m_en:
        key = m_en.group(1).lower()
        yesterday_hint = key == "last night" or bool(
            re.search(r"\byesterday\b", text, re.IGNORECASE)
        )
        hour, minute = _EN_ANCHOR_DEFAULTS[key]
        candidate = published_bst.replace(
            hour=hour, minute=minute, second=0, microsecond=0
        )
        return (
            _apply_future_rollback(
                candidate, published_bst, force_previous_day=yesterday_hint
            ),
            "medium",
        )

    return None


def extract_event_time(
    title: str, body: str, published_time: datetime
) -> tuple[datetime, str]:
    """Extract incident time in Asia/Dhaka BST and confidence ('high'|'medium'|'fallback').

    Never mutates raw title/body; operates strictly on a normalized, digit-translated copy.
    """
    published_bst = _to_bst(published_time)
    # Translate Bangla digits on a fresh normalized copy (never mutate caller text).
    text_copy = normalize_bangla(f"{title}\n{body}").translate(_BN_DIGIT_TRANS)

    bangla_hit = _extract_bangla_explicit(text_copy, published_bst)
    if bangla_hit is not None:
        return bangla_hit

    english_hit = _extract_english_explicit(text_copy, published_bst)
    if english_hit is not None:
        return english_hit

    anchor_hit = _extract_anchor_only(text_copy, published_bst)
    if anchor_hit is not None:
        return anchor_hit

    return published_bst, "fallback"
