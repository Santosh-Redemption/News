"""Single-source-of-truth scope filter for Aparajeyo News Intelligence Engine.

Keeps core Bangladesh factual news (`transport`, `weather_disaster`, `civic`, `crime`,
`economy`, `politics`, `education`), `sports`, `travel` (travel/tourism & travel alerts),
and `international` news with a clear Bangladesh nexus.

Drops `opinion`, `editorial`, `feature`, `analysis`, `health`, `entertainment`,
`technology`, non-Bangladesh `international`, and lifestyle/wellness/horoscope/recipe/trivia
pieces across pre-fetch (Gate 1), post-extract (Gate 2), worker, and DB cleanup stages.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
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
    )
)

_ASCII_BD_MARKERS = tuple(m for m in _BD_NEXUS_MARKERS if m.isascii())
_BN_BD_MARKERS = tuple(m for m in _BD_NEXUS_MARKERS if not m.isascii())

_BD_ASCII_RE = re.compile(
    r"(?<![a-z0-9])(?:" + "|".join(re.escape(m) for m in _ASCII_BD_MARKERS) + r")(?![a-z0-9])",
    re.IGNORECASE,
)
_BD_BN_RE = re.compile(
    r"(?<![\u0980-\u09FF])(?:" + "|".join(re.escape(m) for m in _BN_BD_MARKERS) + r")",
    re.UNICODE,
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
        r"আজকের\s+রাশিফল|"
        r"(?<![\u0980-\u09FF])রাশিফল(?![\u0980-\u09FF])|"
        r"নামাজের\s+সময়সূচি|"
        r"রান্নার\s+রেসিপি|"
        r"(?<![\u0980-\u09FF])রেসিপি(?![\u0980-\u09FF])|"
        r"অ্যাপ\s+স্টোর\s+অ্যাওয়ার্ডস|"
        r"মুছে\s+ফেলার\s+সহজ\s+উপায়|"
        r"ফোন\s+ঘাঁটার\s+অভ্যাস|"
        r"ভাইরাল\s+ভিডিও|"
        r"\bhealth\s+tips\b|"
        r"\bweight\s+loss\b|"
        r"\bskin\s+care\b|"
        r"\bviral\s+video\b"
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
        return ScopeDecision(True, "travel")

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

    if sec_sub == "sports":
        return ScopeDecision(True, "sports")

    if sec_cat == "health":
        return ScopeDecision(False, "section:health")

    if sec_sub in _DROPPED_SUBCATEGORIES:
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
        ct = detect_content_type(
            title, "", url=url, rss_categories=rss_categories, outlet_id=outlet_id
        )
        if ct != "news":
            return ScopeDecision(False, f"content_type:{ct}")
        if _OFF_SCOPE_TITLE_RE.search(normalize_bangla(title)):
            return ScopeDecision(False, "title:off_scope")
        cls_title = classify_article(
            title, "", url=url, rss_categories=rss_categories, outlet_id=outlet_id
        )
        if cls_title.subcategory == "entertainment":
            return ScopeDecision(False, "subcategory:entertainment")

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
        return ScopeDecision(True, "travel")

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

    if cls_res.subcategory == "sports":
        return ScopeDecision(True, "sports")

    sec_cat, sec_sub, _ = classify_from_url_and_sections(
        url, rss_categories, outlet_id=outlet_id
    )
    if sec_cat == "health":
        return ScopeDecision(False, "section:health")
    if sec_sub in _DROPPED_SUBCATEGORIES:
        return ScopeDecision(False, f"section:{sec_sub}")
    if (
        sec_sub == "international"
        or _url_has_international_section(url, rss_categories, outlet_id=outlet_id)
    ) and not _has_bangladesh_nexus(title, body, url=url):
        return ScopeDecision(False, "section:international_non_bd")

    if cls_res.category == "health":
        return ScopeDecision(False, "category:health")
    if cls_res.subcategory in _DROPPED_SUBCATEGORIES:
        return ScopeDecision(False, f"subcategory:{cls_res.subcategory}")
    if cls_res.subcategory == "international" and not _has_bangladesh_nexus(
        title, body, url=url
    ):
        return ScopeDecision(False, "subcategory:international_non_bd")

    if _OFF_SCOPE_TITLE_RE.search(normalize_bangla(title)):
        return ScopeDecision(False, "title:off_scope")

    if title.strip():
        cls_title = classify_article(
            title,
            "",
            url=url,
            rss_categories=rss_categories,
            outlet_id=outlet_id,
        )
        if cls_title.subcategory == "entertainment":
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

    if cluster.is_travel_alert or detect_travel_alert(headlines, summaries):
        return ScopeDecision(True, "travel")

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

    if cluster.subcategory == "sports":
        return ScopeDecision(True, "sports")

    if cluster.category == "health":
        return ScopeDecision(False, "category:health")

    if cluster.subcategory in _DROPPED_SUBCATEGORIES:
        return ScopeDecision(False, f"subcategory:{cluster.subcategory}")

    if cluster.subcategory == "international" and not _has_bangladesh_nexus(
        headlines, summaries
    ):
        return ScopeDecision(False, "subcategory:international_non_bd")

    if _OFF_SCOPE_TITLE_RE.search(normalize_bangla(headlines)):
        return ScopeDecision(False, "title:off_scope")

    if headlines:
        if not articles and is_junk_section_page(headlines, summaries):
            return ScopeDecision(False, "junk_section_page")
        if classify_article(headlines, "").subcategory == "entertainment":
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
