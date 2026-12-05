"""Bangla Unicode normalization preserving precomposed nuktas and digits."""

import re
import unicodedata

_NUKTA_MAP = (
    ("\u09af\u09bc", "\u09df"),  # য + ় -> য়
    ("\u09a1\u09bc", "\u09dc"),  # ড + ় -> ড়
    ("\u09a2\u09bc", "\u09dd"),  # ঢ + ় -> ঢ়
    ("\u09ac\u09bc", "\u09b0"),  # ব + ় -> র
)
_ZW_RE = re.compile(r"[\u200b-\u200d\ufeff]")
_WS_RE = re.compile(r"\s+")

# Leading/inline scraper metadata and promo/footer patterns (general across BD outlets).
_LEADING_EN_PUB_RE = re.compile(
    r"^\s*(?:Published|Updated|Last\s+Updated)\s*:[^\n]*$",
    re.IGNORECASE | re.MULTILINE,
)
_LEADING_BN_PUB_RE = re.compile(
    r"^\s*(?:প্রকাশিত|আপডেট(?:েড)?)\s*:[^\n]*$",
    re.UNICODE | re.MULTILINE,
)
_EPAPER_LINE_RE = re.compile(
    r"^[^\n]*(?:ইপেপার|e-?paper|প্রথম\s+সংস্করণ|Page\s*:\s*\d+)[^\n]*$",
    re.IGNORECASE | re.UNICODE | re.MULTILINE,
)
_BBC_META_LINE_RE = re.compile(
    r"^\s*(?:-\s*(?:Author|Role|Published|পড়ার\s*সময়\s*:|পড়ার\s*সময়\s*:)|"
    r"পড়ার\s*সময়\s*:|পড়ার\s*সময়\s*:|"
    r"বিবিসি\s+বাংলার\s+সর্বশেষ\s+খবর|"
    r"ফলো\s+করুন,\s*নোটিফিকেশন|"
    r"End\s+of\s+(?:বিবিসি\s+বাংলায়\s+আরও\s+পড়তে\s+পারেন|YouTube\s+post)|"
    r"এই\s+নিবন্ধে\s+Google\s+YouTubeএর\s+কনটেন্ট\s+রয়েছে[^\n]*|"
    r"কোনো?\s+কিছু\s+লোড\s+করার\s+আগে\s+আমরা\s+আপনার\s+অনুমতি[^\n]*|"
    r"বিবিসি\s+বাংলার\s+সাথে\s+থাকার\s+জন্য\s+ধন্যবাদ[^\n]*)[^\n]*$",
    re.IGNORECASE | re.UNICODE | re.MULTILINE,
)
_TRAILING_JAGO_PROMO_RE = re.compile(
    r"(?:পাঠকপ্রিয়|পাঠকপ্রিয়)\s+অনলাইন\s+নিউজ\s+পোর্টাল\s+জাগোনিউজ২৪|"
    r"জাগোনিউজ২৪\.কমে\s+লিখতে\s+পারেন",
    re.UNICODE,
)
_TRAILING_RELATED_HDR_RE = re.compile(
    r"(?:\n|^)\s*(?:আরও\s+(?:পড়ুন|পড়ুন)|সংশ্লিষ্ট\s+খবর|Related\s+(?:News|Stories))\s*[:\-–—]?\s*(?:\n|$)",
    re.IGNORECASE | re.UNICODE,
)
_TRAILING_FOOTER_PUB_RE = re.compile(
    r"\n\s*(?:প্রকাশিত|আপডেট(?:েড)?)\s*:\s*[^\n]*(?:\n|$)",
    re.UNICODE,
)
_JUNK_TITLE_RE = re.compile(
    r"(?:^\s*(?:জাতীয়|জাতীয়|সারাদেশ|খেলা|বিনোদন|আন্তর্জাতিক|অর্থনীতি|রাজনীতি)\s*[-–—|]\s*[a-z0-9.-]+\.[a-z]{2,}\s*$|"
    r"(?:ইপেপার|e-?paper)\s*$|"
    r"সর্বশেষ\s+খবর\s*\|\s*|"
    r"\bPage\s*:\s*\d+\b)",
    re.IGNORECASE | re.UNICODE,
)


def normalize_bangla(text: str) -> str:
    """NFC FIRST, precomposed Bangla nuktas SECOND (never NFC after!), digits untouched."""
    s = unicodedata.normalize("NFC", text)
    for decomposed, precomposed in _NUKTA_MAP:
        s = s.replace(decomposed, precomposed)
    s = _ZW_RE.sub("", s)
    return _WS_RE.sub(" ", s).strip()


def strip_article_boilerplate(body: str) -> str:
    """Strip scraper site headers, breaking tickers, and related-article footers.

    Preserves paragraph newlines and leaves raw Bangla/ASCII digits untouched.
    """
    if not body:
        return ""

    text = unicodedata.normalize("NFC", body)
    for decomposed, precomposed in _NUKTA_MAP:
        text = text.replace(decomposed, precomposed)
    text = _ZW_RE.sub("", text)

    # 1. Strip New Age / breaking-ticker leading '●' block at top of body.
    lines = text.splitlines()
    if lines:
        bullet_indices = [
            idx for idx, ln in enumerate(lines[:15]) if "●" in ln
        ]
        if bullet_indices:
            last_bullet = bullet_indices[-1]
            # Drop everything up through the last leading bullet line.
            if bullet_indices[0] <= 2:
                lines = lines[last_bullet + 1 :]
                text = "\n".join(lines)

    # 2. Truncate trailing promo/related-article footers (e.g. jagonews24 promo + related list).
    m_jago = _TRAILING_JAGO_PROMO_RE.search(text)
    if m_jago and m_jago.start() > 40:
        text = text[: m_jago.start()]

    m_rel = _TRAILING_RELATED_HDR_RE.search(text)
    if m_rel and m_rel.start() > 60:
        tail_lines = [ln.strip() for ln in text[m_rel.end() :].splitlines() if ln.strip()]
        if tail_lines and all(len(ln) < 160 for ln in tail_lines[:4]):
            text = text[: m_rel.start()]

    m_fpub = _TRAILING_FOOTER_PUB_RE.search(text)
    if m_fpub and m_fpub.start() > 80:
        after = text[m_fpub.end() :].strip()
        # Footer timestamp followed by a short related-story teaser or nothing -> truncate.
        if not after or len(after) < 300:
            text = text[: m_fpub.start()]

    # 3. Strip leading/inline scraper metadata lines.
    text = _LEADING_EN_PUB_RE.sub("", text)
    text = _LEADING_BN_PUB_RE.sub("", text)
    text = _EPAPER_LINE_RE.sub("", text)
    text = _BBC_META_LINE_RE.sub("", text)

    cleaned_lines = [
        _WS_RE.sub(" ", ln).strip() for ln in text.splitlines()
    ]
    return "\n".join(ln for ln in cleaned_lines if ln)


def is_junk_section_page(title: str, body: str) -> bool:
    """Return True for scraper/Google News section, e-paper, or tag landing pages."""
    t_norm = normalize_bangla(title)
    b_norm = normalize_bangla(body)
    if not t_norm:
        return True
    if _JUNK_TITLE_RE.search(t_norm) and len(b_norm) < 260:
        return True
    return False
