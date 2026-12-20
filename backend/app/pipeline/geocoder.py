"""Hierarchical Bangla/English geocoder against HDX COD-AB geo_codes.json."""

from __future__ import annotations

import json
import re
from collections import Counter, defaultdict, deque
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol
from uuid import UUID

from geoalchemy2.shape import to_shape
from sqlalchemy.ext.asyncio import AsyncSession

try:
    import ahocorasick as _pyahocorasick
except ImportError:  # pragma: no cover - optional C accelerator fallback
    _pyahocorasick = None

from app.config import settings
from app.db.repositories import (
    list_districts,
    list_divisions,
    list_landmarks,
    list_unions,
    list_upazilas,
)
from app.pipeline.normalize import normalize_bangla, strip_article_boilerplate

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
    "ctg": "chattogram",
    "bilaichhari": "belaichhari",
}

# Positional and explicit admin-cue weighting constants (§3.2).
TITLE_WEIGHT = 3
LEAD_WEIGHT = 2
BODY_WEIGHT = 1
ADMIN_CUE_MULTIPLIER = 3

# Longest suffixes first so "-গুলোতে" strips before "-তে" and "-ের" before "-র".
_BN_SUFFIXES: tuple[str, ...] = (
    "গুলোতে",
    "গুলোর",
    "বাসীর",
    "বাসী",
    "তেই",
    "এতে",
    "স্থ",
    "য়ে",
    "য়ে",
    "েই",
    "েও",
    "তে",
    "ের",
    "কে",
    "য়",
    "র",
    "ে",
    "ই",
    "ও",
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

# Always-scrubbed institutional, financial, and media phrases (§3.1).
_ALWAYS_STOP_PHRASES: tuple[str, ...] = (
    # Stock exchanges, banks, chambers, national agencies
    "dhaka stock exchange",
    "ঢাকা স্টক এক্সচেঞ্জ",
    "chattogram stock exchange",
    "চট্টগ্রাম স্টক এক্সচেঞ্জ",
    "bangladesh bank",
    "বাংলাদেশ ব্যাংক",
    "dhaka bank",
    "ঢাকা ব্যাংক",
    "uttara bank",
    "উত্তরা ব্যাংক",
    "jamuna bank",
    "যমুনা ব্যাংক",
    "padma bank",
    "পদ্মা ব্যাংক",
    "meghna bank",
    "মেঘনা ব্যাংক",
    "sylhet gas fields",
    "সিলেট গ্যাস ফিল্ডস",
    "সিলেট গ্যাস ফিল্ড",
    "dhaka chamber of commerce",
    "ঢাকা চেম্বার অব কমার্স",
    "ঢাকা চেম্বার",
    "chattogram chamber of commerce",
    "চট্টগ্রাম চেম্বার অব কমার্স",
    "চট্টগ্রাম চেম্বার",
    "dhaka reporters unity",
    "ঢাকা রিপোর্টার্স ইউনিটি",
    "dhaka bar association",
    "ঢাকা আইনজীবী সমিতি",
    # Port authority references
    "chattogram port authority",
    "chattogram port",
    "চট্টগ্রাম বন্দর কর্তৃপক্ষ",
    "চট্টগ্রাম বন্দর",
    # Media & news outlets containing place names
    "dhaka tribune",
    "ঢাকা ট্রিবিউন",
    "dhaka post",
    "ঢাকা পোস্ট",
    "dhaka mail",
    "ঢাকা মেইল",
    "dhaka times",
    "ঢাকা টাইমস",
    "dhaka courier",
    "dhaka correspondent",
    "ঢাকা প্রতিনিধি",
    "chattogram pratidin",
    "চট্টগ্রাম প্রতিদিন",
    "sylhet view",
    "সিলেট ভিউ",
    "jamuna television",
    "jamuna tv",
    "যমুনা টেলিভিশন",
    "যমুনা টিভি",
    "somoy tv",
    "সময় টিভি",
    "bangla tribune",
    "বাংলা ট্রিবিউন",
    "prothom alo",
    "প্রথম আলো",
    "daily star",
    "ডেইলি স্টার",
    "bhorer kagoj",
    "ভোরের কাগজ",
    # Sports franchises containing district names
    "dhaka dynamites",
    "dhaka dominators",
    "dhaka capitals",
    "durbar rajshahi",
    "chattogram challengers",
    "chattogram kings",
    "sylhet strikers",
    "khulna tigers",
    "rangpur riders",
    "fortune barishal",
    "cumilla victorians",
    "chattogram abahani",
    "ঢাকা ক্যাপিটালস",
    "চট্টগ্রাম কিংস",
    "চট্টগ্রাম আবাহনী",
    "ঢাকা আবাহনী",
    "ঢাকা মোহামেডান",
    "সিলেট স্ট্রাইকার্স",
    "খুলনা টাইগার্স",
    "রংপুর রাইডার্স",
    "ফরচুন বরিশাল",
    "কুমিল্লা ভিক্টোরিয়ান্স",
    "দুর্বার রাজশাহী",
)

# Institutional affiliation phrases (universities, metropolitan police, utilities, boards).
# Scrubbed when used as speaker/organizational affiliation, but preserved when an
# explicit campus/local event cue appears (e.g., "Dhaka University IBA admission test").
_AFFILIATION_STOP_PHRASES: tuple[str, ...] = (
    "university of dhaka",
    "dhaka university",
    "ঢাকা বিশ্ববিদ্যালয়",
    "ঢাবি",
    "dhaka college",
    "ঢাকা কলেজ",
    "chattogram university",
    "university of chattogram",
    "চট্টগ্রাম বিশ্ববিদ্যালয়",
    "rajshahi university",
    "university of rajshahi",
    "রাজশাহী বিশ্ববিদ্যালয়",
    "khulna university",
    "খুলনা বিশ্ববিদ্যালয়",
    "cumilla university",
    "কুমিল্লা বিশ্ববিদ্যালয়",
    "barishal university",
    "বরিশাল বিশ্ববিদ্যালয়",
    "dhaka metropolitan police",
    "ঢাকা মেট্রোপলিটন পুলিশ",
    "ডিএমপি",
    "dmp",
    "chattogram metropolitan police",
    "চট্টগ্রাম মেট্রোপলিটন পুলিশ",
    "সিএমপি",
    "cmp",
    "rajshahi metropolitan police",
    "রাজশাহী মেট্রোপলিটন পুলিশ",
    "khulna metropolitan police",
    "খুলনা মেট্রোপলিটন পুলিশ",
    "sylhet metropolitan police",
    "সিলেট মেট্রোপলিটন পুলিশ",
    "barishal metropolitan police",
    "বরিশাল মেট্রোপলিটন পুলিশ",
    "rangpur metropolitan police",
    "রংপুর মেট্রোপলিটন পুলিশ",
    "gazipur metropolitan police",
    "গাজীপুর মেট্রোপলিটন পুলিশ",
    "dhaka wasa",
    "ঢাকা ওয়াসা",
    "chattogram wasa",
    "চট্টগ্রাম ওয়াসা",
    "khulna wasa",
    "খুলনা ওয়াসা",
    "rajshahi wasa",
    "রাজশাহী ওয়াসা",
    "dhaka education board",
    "dhaka board",
    "ঢাকা শিক্ষা বোর্ড",
    "ঢাকা বোর্ড",
    "chattogram education board",
    "চট্টগ্রাম শিক্ষা বোর্ড",
    "rajshahi education board",
    "রাজশাহী শিক্ষা বোর্ড",
    "sylhet education board",
    "সিলেট শিক্ষা বোর্ড",
    "cumilla education board",
    "কুমিল্লা শিক্ষা বোর্ড",
    "barishal education board",
    "বরিশাল শিক্ষা বোর্ড",
    "jashore education board",
    "যশোর শিক্ষা বোর্ড",
    "dinajpur education board",
    "দিনাজপুর শিক্ষা বোর্ড",
    "mymensingh education board",
    "ময়মনসিংহ শিক্ষা বোর্ড",
)

INSTITUTIONAL_STOP_PHRASES: tuple[str, ...] = (
    *_ALWAYS_STOP_PHRASES,
    *_AFFILIATION_STOP_PHRASES,
)

# Sentence boundary regex and common abbreviations for splitting lead from rest of body.
_LEAD_SPLIT_RE = re.compile(r"(?:[।!?]|\n+|(?<!\d)\.(?!\d)(?=\s|$))", re.UNICODE)
_ABBREV_WORDS: frozenset[str] = frozenset(
    {
        "dr",
        "mr",
        "mrs",
        "ms",
        "md",
        "st",
        "no",
        "prof",
        "gen",
        "col",
        "maj",
        "capt",
        "lt",
        "sgt",
        "jr",
        "sr",
        "vs",
        "etc",
        "fig",
        "vol",
    }
)

# Explicit admin cues immediately following or preceding a place mention (§3.2).
_CUE_TOK = r"[^\s.,;:!?()\[\]{}\"'‘’“”।—–\-/\\|]+"
_FOLLOWING_CUE_RE = re.compile(rf"^\s+({_CUE_TOK}(?:\s+{_CUE_TOK})?)")
_PRECEDING_EN_CUE_RE = re.compile(
    r"(?:\b(district|upazila|thana|union|village)\s+of)\s+$",
    re.IGNORECASE,
)

_TOKEN_TRIM_CHARS = ".,;:!?()[]{}\"'‘’“”।—–-/\\|"
_DEFAULT_SEED_DIR = Path(__file__).resolve().parents[2] / "seed"


def _bn_relaxed_key(bn_norm: str) -> str:
    """Secondary Bangla phonetic key collapsing common vowel/nasal variants."""
    return bn_norm.replace("ী", "ি").replace("ূ", "ু").replace("ণ", "ন")


_BN_SUFFIXES_RELAXED: frozenset[str] = frozenset(
    _bn_relaxed_key(normalize_bangla(s)) for s in _BN_SUFFIXES
) | frozenset(_BN_SUFFIXES)

_DISTRICT_CUE_TOKENS: frozenset[str] = frozenset(
    _bn_relaxed_key(normalize_bangla(w)).lower()
    for w in ("জেলা", "জেলার", "জেলায়", "জেলাতে", "district", "districts")
)
_UPAZILA_CUE_TOKENS: frozenset[str] = frozenset(
    _bn_relaxed_key(normalize_bangla(w)).lower()
    for w in ("উপজেলা", "উপজেলার", "উপজেলায়", "উপজেলাতে", "upazila", "upazilas")
)
_THANA_CUE_TOKENS: frozenset[str] = frozenset(
    _bn_relaxed_key(normalize_bangla(w)).lower()
    for w in (
        "থানা",
        "থানার",
        "থানায়",
        "থানাতে",
        "মডেল থানা",
        "মডেল থানার",
        "মডেল থানায়",
        "thana",
        "thanas",
        "police station",
    )
)
_SUBADMIN_CUE_TOKENS: frozenset[str] = frozenset(
    _bn_relaxed_key(normalize_bangla(w)).lower()
    for w in (
        "ইউনিয়ন",
        "ইউনিয়নের",
        "ইউনিয়নে",
        "গ্রাম",
        "গ্রামের",
        "গ্রামে",
        "পৌরসভা",
        "পৌরসভার",
        "পৌরসভায়",
        "union",
        "village",
        "municipality",
        "pourashava",
    )
)

class _PurePythonAhoCorasickAutomaton[T]:
    """Pure-Python single-pass Aho-Corasick automaton (O(|text| + |matches|))."""

    __slots__ = ("_next", "_fail", "_out", "_built")

    def __init__(self) -> None:
        self._next: list[dict[str, int]] = [{}]
        self._fail: list[int] = [0]
        self._out: list[list[tuple[str, T]]] = [[]]
        self._built: bool = False

    def add(self, pattern: str, payload: T) -> None:
        """Register a non-empty pattern and its payload."""
        if not pattern:
            return
        state = 0
        for ch in pattern:
            nxt = self._next[state].get(ch)
            if nxt is None:
                nxt = len(self._next)
                self._next[state][ch] = nxt
                self._next.append({})
                self._fail.append(0)
                self._out.append([])
            state = nxt
        self._out[state].append((pattern, payload))
        self._built = False

    def build(self) -> None:
        """Compute failure links and merge dictionary outputs via BFS."""
        queue: deque[int] = deque()
        for nxt in self._next[0].values():
            self._fail[nxt] = 0
            queue.append(nxt)
        while queue:
            curr = queue.popleft()
            for ch, nxt in self._next[curr].items():
                queue.append(nxt)
                f = self._fail[curr]
                while f != 0 and ch not in self._next[f]:
                    f = self._fail[f]
                self._fail[nxt] = self._next[f].get(ch, 0)
                if self._out[self._fail[nxt]]:
                    self._out[nxt].extend(self._out[self._fail[nxt]])
        self._built = True

    def iter_matches(self, text: str) -> Iterator[tuple[int, int, str, T]]:
        """Yield (start, end, pattern, payload) for all occurrences in text."""
        if not self._built:
            self.build()
        state = 0
        transitions = self._next
        fail = self._fail
        outputs = self._out
        for idx, ch in enumerate(text):
            while state != 0 and ch not in transitions[state]:
                state = fail[state]
            state = transitions[state].get(ch, 0)
            if outputs[state]:
                end = idx + 1
                for pattern, payload in outputs[state]:
                    yield end - len(pattern), end, pattern, payload


class _AhoCorasickAutomaton[T]:
    """Single-pass Aho-Corasick automaton using C pyahocorasick when available."""

    __slots__ = ("_fallback", "_patterns", "_auto", "_built")

    def __init__(self) -> None:
        if _pyahocorasick is None:
            self._fallback: _PurePythonAhoCorasickAutomaton[T] | None = (
                _PurePythonAhoCorasickAutomaton()
            )
            self._patterns: dict[str, list[tuple[str, T]]] = {}
            self._auto: Any = None
            self._built: bool = False
        else:
            self._fallback = None
            self._patterns = {}
            self._auto = None
            self._built = False

    def add(self, pattern: str, payload: T) -> None:
        """Register a non-empty pattern and its payload."""
        if self._fallback is not None:
            self._fallback.add(pattern, payload)
            return
        if not pattern:
            return
        bucket = self._patterns.get(pattern)
        if bucket is None:
            self._patterns[pattern] = [(pattern, payload)]
        else:
            bucket.append((pattern, payload))
        self._built = False

    def build(self) -> None:
        """Compile registered patterns into the underlying Aho-Corasick automaton."""
        if self._fallback is not None:
            self._fallback.build()
            return
        if not self._patterns:
            self._auto = None
            self._built = True
            return
        auto = _pyahocorasick.Automaton()
        for pat, entries in self._patterns.items():
            auto.add_word(pat, tuple(entries))
        auto.make_automaton()
        self._auto = auto
        self._built = True

    def iter_matches(self, text: str) -> Iterator[tuple[int, int, str, T]]:
        """Yield (start, end, pattern, payload) for all occurrences in text."""
        if self._fallback is not None:
            yield from self._fallback.iter_matches(text)
            return
        if not self._built:
            self.build()
        if self._auto is None:
            return
        for end_idx, entries in self._auto.iter(text):
            end = end_idx + 1
            for pattern, payload in entries:
                yield end - len(pattern), end, pattern, payload


def _is_word_char(ch: str) -> bool:
    """Return True if ch is an alphanumeric, underscore, or Bangla script character."""
    return ch.isalnum() or ch == "_" or ("\u0980" <= ch <= "\u09ff")


def _validate_match_span(
    text_relaxed: str,
    start: int,
    end: int,
    is_ascii: bool,
) -> int | None:
    """Validate word boundaries for ASCII terms and suffix tolerance for Bangla terms."""
    if start > 0 and _is_word_char(text_relaxed[start - 1]):
        return None
    n = len(text_relaxed)
    if is_ascii:
        if end < n and _is_word_char(text_relaxed[end]):
            return None
        return end
    word_end = end
    while word_end < n and _is_word_char(text_relaxed[word_end]):
        word_end += 1
    if word_end == end:
        return end
    tail = text_relaxed[end:word_end]
    if tail in _BN_SUFFIXES_RELAXED:
        return word_end
    return None


def _build_stop_phrase_automaton(
    phrases: tuple[str, ...],
) -> _AhoCorasickAutomaton[bool]:
    """Build single-pass Aho-Corasick automaton for institutional stop-phrases."""
    ac: _AhoCorasickAutomaton[bool] = _AhoCorasickAutomaton()
    seen: set[str] = set()
    for phrase in phrases:
        norm = _bn_relaxed_key(normalize_bangla(phrase).lower())
        if norm and norm not in seen:
            seen.add(norm)
            ac.add(norm, norm.isascii())
    ac.build()
    return ac


_ALWAYS_STOP_AC = _build_stop_phrase_automaton(_ALWAYS_STOP_PHRASES)
_STOP_PHRASE_AC = _build_stop_phrase_automaton(INSTITUTIONAL_STOP_PHRASES)

# Common-word upazila names that collide with everyday Bangla/English nouns unless
# explicitly qualified by an admin cue ("উপজেলা"/"থানা") or parent district.
_COMMON_WORD_UPAZILAS: frozenset[str] = frozenset(
    _bn_relaxed_key(normalize_bangla(w)).lower()
    for w in (
        "বন্দর",
        "bandar",
        "বেড়া",
        "bera",
        "বিরল",
        "birol",
        "তালা",
        "tala",
        "লামা",
        "lama",
        "পলাশ",
        "palash",
        "জুরি",
        "juri",
        "সদর",
        "sadar",
        "হাতিয়া",
        "hatiya",
        "মেঘনা",
        "meghna",
        "তিতাস",
        "titas",
        "মদন",
        "madan",
        "বাঘা",
        "bagha",
    )
)

_RAJDHANI_KEY = _bn_relaxed_key(normalize_bangla("রাজধানী"))
_FOREIGN_COUNTRY_PREFIX_RE = re.compile(
    r"(?:"
    + "|".join(
        re.escape(_bn_relaxed_key(normalize_bangla(c)))
        for c in (
            "ভারতের",
            "ভারত",
            "পাকিস্তানের",
            "পাকিস্তান",
            "ইরানের",
            "ইরান",
            "রাশিয়ার",
            "রাশিয়া",
            "চীনের",
            "চীন",
            "যুক্তরাষ্ট্রের",
            "যুক্তরাষ্ট্র",
            "আমেরিকার",
            "ইউক্রেনের",
            "ইসরায়েলের",
            "আফগানিস্তানের",
            "মিয়ানমারের",
            "নেপালের",
            "শ্রীলঙ্কার",
            "ভুটানের",
            "মালদ্বীপের",
            "সৌদি",
            "তুরস্কের",
            "ফ্রান্সের",
            "যুক্তরাজ্যের",
            "জার্মানির",
            "জাপানের",
            "কোরিয়ার",
            "থাইল্যান্ডের",
            "মালয়েশিয়ার",
            "ইন্দোনেশিয়ার",
            "ইতালির",
        )
    )
    + r")\s+$",
    re.UNICODE,
)

_CAMPUS_EVENT_CUE_RE = re.compile(
    r"(?:"
    + "|".join(
        re.escape(_bn_relaxed_key(normalize_bangla(w)))
        for w in (
            "ক্যাম্পাস",
            "ভর্তি পরীক্ষা",
            "বিক্ষোভ",
            "সমাবেশ",
            "সংঘর্ষ",
            "উপাচার্য",
            "উপাচার্যের",
            "প্রকৌশলী সমিতি",
            "রাজু ভাস্কর্য",
            "বিএনসিসি",
            "অলিম্পিয়াড",
            "অলিম্পিয়াডের",
            "পুরস্কার",
            "ফেস্ট",
        )
    )
    + r"|(?<![\u0980-\u09FF])"
    + re.escape(_bn_relaxed_key(normalize_bangla("হল")))
    + r"(?![\u0980-\u09FF])"
    + r"|\b(?:campus|admission|hall|demonstration|protest|iba|bncc|olympiad|fest|"
    r"migratory\s+birds|raju\s+sculpture)\b)",
    re.IGNORECASE | re.UNICODE,
)
_FORMER_AFFIL_RE = re.compile(
    r"(?:"
    + "|".join(
        re.escape(_bn_relaxed_key(normalize_bangla(w)))
        for w in ("সাবেক", "প্রাক্তন")
    )
    + r"|\bformer\b)",
    re.IGNORECASE | re.UNICODE,
)
_EXPERT_AFFIL_RE = re.compile(
    r"(?:"
    + "|".join(
        re.escape(_bn_relaxed_key(normalize_bangla(w)))
        for w in (
            "অধ্যাপক",
            "শিক্ষক",
            "গবেষক",
            "সাবেক",
            "প্রাক্তন",
            "সেমিনার",
            "সাক্ষাৎকার",
            "সভাপতি",
            "সাধারণ সম্পাদক",
            "সমন্বয়ক",
            "শাখা",
        )
    )
    + r"|\b(?:professor|teacher|lecturer|researcher|researching|economist|analyst|"
    r"seminar|signed\s+an\s+agreement|agreement|mou|memorandum|partnership)\b)",
    re.IGNORECASE | re.UNICODE,
)
_FOREIGN_TITLE_RE = re.compile(
    r"(?:(?<![\u0980-\u09FF])(?:"
    + "|".join(
        re.escape(_bn_relaxed_key(normalize_bangla(w)))
        for w in (
            "পাকিস্তান",
            "পাকিস্তানেই",
            "ইরান",
            "আমেরিকা",
            "যুক্তরাষ্ট্র",
            "ক্যারোলাইনা",
            "চীন",
            "ভূমধ্যসাগর",
            "ইতালি",
            "তালেবান",
            "আফগানিস্তান",
            "ইউক্রেন",
            "রাশিয়া",
            "ইসরায়েল",
            "ইসরাইল",
            "গাজা",
            "মস্কো",
            "ওয়াশিংটন",
            "তেহরান",
            "লন্ডন",
            "ভারত",
            "নয়াদিল্লি",
            "দিল্লি",
            "মুম্বাই",
            "আসাম",
            "তেলেঙ্গানা",
            "দক্ষিণ কোরিয়া",
            "উত্তর কোরিয়া",
            "ফ্রান্স",
            "নরওয়ে",
            "ভেনেজুয়েলা",
            "ইন্দোনেশিয়া",
            "পাপুয়া",
            "শ্রীলঙ্কা",
            "কলম্বো",
            "মঙ্গোলিয়া",
            "ফিনল্যান্ড",
            "জাপান",
            "লিবিয়া",
            "সৌদি",
            "গঙ্গা",
            "মালয়েশিয়া",
            "সংযুক্ত আরব আমিরাত",
            "কাতার",
            "মিশর",
            "নেপাল",
            "ভুটান",
            "মিয়ানমার",
            "থাইল্যান্ড",
        )
    )
    + r")(?:"
    + _bn_relaxed_key(normalize_bangla("ের|ে|র|য়|তে|কে"))
    + r")?(?![\u0980-\u09FF])|\b(?:iran|texas|pakistan|china|israel|ukraine|russia|"
    r"us\s+forces|united\s+states|california|new\s+york|north\s+carolina|"
    r"south\s+korea|indonesia|papua|venezuela|norway|france|colombo|sri\s+lanka|"
    r"assam|telangana|new\s+delhi|mumbai|libya|mongolia|finland|japan|saudi|"
    r"ganges|nato|europe|india|myanmar|nepal|malaysia|qatar|dubai|egypt|"
    r"london|moscow|tehran|gaza|karachi|mediterranean)\b)",
    re.IGNORECASE | re.UNICODE,
)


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


def _scrub_with_automaton(
    text_norm_lower: str,
    ac: _AhoCorasickAutomaton[bool],
) -> str:
    """Scrub stop-phrases matched by `ac` in a single pass."""
    if not text_norm_lower:
        return text_norm_lower
    text_relaxed = _bn_relaxed_key(text_norm_lower)
    spans: list[tuple[int, int]] = []
    for start, end, _pat, is_ascii in ac.iter_matches(text_relaxed):
        valid_end = _validate_match_span(text_relaxed, start, end, is_ascii)
        if valid_end is not None:
            spans.append((start, valid_end))
    if not spans:
        return text_norm_lower
    spans.sort()
    merged: list[tuple[int, int]] = [spans[0]]
    for s, e in spans[1:]:
        prev_s, prev_e = merged[-1]
        if s <= prev_e:
            merged[-1] = (prev_s, max(prev_e, e))
        else:
            merged.append((s, e))
    parts: list[str] = []
    cursor = 0
    for s, e in merged:
        if s > cursor:
            parts.append(text_norm_lower[cursor:s])
        parts.append(" ")
        cursor = e
    if cursor < len(text_norm_lower):
        parts.append(text_norm_lower[cursor:])
    return "".join(parts)


def strip_institutional_phrases(text_norm_lower: str) -> str:
    """Scrub institutional, media, and organization stop-phrases in a single AC pass."""
    return _scrub_with_automaton(text_norm_lower, _STOP_PHRASE_AC)


def _strip_zone_stop_phrases(text_norm_lower: str, _zone_idx: int) -> str:
    """Scrub always-stop phrases everywhere; scrub affiliation phrases unless local campus cue."""
    if not text_norm_lower:
        return text_norm_lower
    relaxed = _bn_relaxed_key(text_norm_lower)
    if _CAMPUS_EVENT_CUE_RE.search(relaxed) and not _EXPERT_AFFIL_RE.search(relaxed):
        return _scrub_with_automaton(text_norm_lower, _ALWAYS_STOP_AC)
    return _scrub_with_automaton(text_norm_lower, _STOP_PHRASE_AC)


def _normalize_multiline(text: str) -> str:
    """Normalize Bangla line-by-line while preserving paragraph newlines."""
    if not text:
        return ""
    lines = [normalize_bangla(line) for line in text.splitlines()]
    return "\n".join(line for line in lines if line)


def _split_lead_and_rest(body: str) -> tuple[str, str]:
    """Split article body into (lead_sentence, remaining_body)."""
    stripped = body.strip()
    if not stripped:
        return "", ""
    for m in _LEAD_SPLIT_RE.finditer(stripped):
        if m.group(0) == ".":
            prefix = stripped[: m.start()].rstrip()
            last_word = re.split(r"[\s(\[\"'‘’“”]+", prefix)[-1].lower() if prefix else ""
            if last_word in _ABBREV_WORDS or len(last_word) == 1:
                continue
        lead = stripped[: m.end()].strip()
        rest = stripped[m.end() :].strip()
        return lead, rest
    return stripped, ""


def _detect_admin_cue(
    text_relaxed: str,
    start: int,
    end: int,
    matched_pattern: str,
) -> str | None:
    """Detect explicit admin cue (district/upazila/thana/subadmin) adjacent to match."""
    # Check if the matched phrase itself ends with an explicit thana cue.
    if matched_pattern.endswith((" thana", " থানা")):
        return "thana"

    # Check immediately following 1-2 tokens.
    m_after = _FOLLOWING_CUE_RE.match(text_relaxed[end:])
    if m_after is not None:
        phrase = m_after.group(1)
        first_tok = phrase.split()[0]
        if phrase in _THANA_CUE_TOKENS or first_tok in _THANA_CUE_TOKENS:
            return "thana"
        if first_tok in _UPAZILA_CUE_TOKENS:
            return "upazila"
        if first_tok in _DISTRICT_CUE_TOKENS:
            return "district"
        if first_tok in _SUBADMIN_CUE_TOKENS:
            return "subadmin"

    # Check immediately preceding English "district/upazila/thana of" phrase.
    if start > 0:
        prefix_window = text_relaxed[max(0, start - 24) : start]
        m_before = _PRECEDING_EN_CUE_RE.search(prefix_window)
        if m_before is not None:
            cue_word = m_before.group(1).lower()
            if cue_word == "district":
                return "district"
            if cue_word == "upazila":
                return "upazila"
            if cue_word == "thana":
                return "thana"
            return "subadmin"
    return None


def _cue_applies_to_kind(cue: str | None, kind: str) -> bool:
    """Return True if the detected admin cue boosts the given candidate kind."""
    if cue is None:
        return False
    if cue == "district":
        return kind == "district"
    if cue == "upazila":
        return kind == "upazila"
    if cue == "thana":
        return kind in ("thana", "upazila")
    if cue == "subadmin":
        return kind in ("upazila", "thana", "landmark", "union")
    return False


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

    _BN_MODEL_ID = "sagorsarker/mbert-bengali-ner"
    _EN_MODEL_ID = "urchade/gliner_small-v2.1"

    def __init__(self) -> None:
        self._gliner_model: object | None = None
        self._bn_pipeline: object | None = None
        self._bn_failed: bool = False
        self._gliner_failed: bool = False

    def _load_bn_pipeline(self) -> object:
        """Load Bangla NER pipeline from local cache first, falling back to Hub on miss."""
        from transformers import (
            AutoModelForTokenClassification,
            AutoTokenizer,
            pipeline,
        )

        try:
            tokenizer = AutoTokenizer.from_pretrained(
                self._BN_MODEL_ID, local_files_only=True
            )
            model = AutoModelForTokenClassification.from_pretrained(
                self._BN_MODEL_ID, local_files_only=True
            )
            return pipeline(
                "ner",
                model=model,
                tokenizer=tokenizer,
                aggregation_strategy="simple",
            )
        except OSError:
            return pipeline(
                "ner",
                model=self._BN_MODEL_ID,
                aggregation_strategy="simple",
            )

    def _load_gliner_model(self) -> object:
        """Load GLiNER model from local cache first, falling back to Hub on miss."""
        from gliner import GLiNER

        try:
            return GLiNER.from_pretrained(self._EN_MODEL_ID, local_files_only=True)
        except OSError:
            return GLiNER.from_pretrained(self._EN_MODEL_ID)

    def extract_locations(self, text: str, language: str) -> list[str]:
        """Extract GPE/LOC spans using GLiNER (en) or mbert-bengali-ner (bn)."""
        snippet = text[:1200]
        if not snippet.strip():
            return []
        try:
            if language == "bn":
                if self._bn_failed:
                    return []
                if self._bn_pipeline is None:
                    try:
                        self._bn_pipeline = self._load_bn_pipeline()
                    except Exception:
                        self._bn_failed = True
                        return []
                preds = self._bn_pipeline(snippet)  # type: ignore[operator]
                return [
                    str(p["word"]).strip()
                    for p in preds
                    if "LOC" in str(p.get("entity_group", ""))
                ]
            if self._gliner_failed:
                return []
            if self._gliner_model is None:
                try:
                    self._gliner_model = self._load_gliner_model()
                except Exception:
                    self._gliner_failed = True
                    return []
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
class UnionEntry:
    """Bangladesh ADM4 union parishad mapped to parent upazila/district/division."""

    id: str
    upazila_id: str
    district_id: str
    division_id: str
    name_en: str
    name_bn: str
    name_bn_norm: str
    centroid: tuple[float, float]


@dataclass(frozen=True, slots=True)
class ThanaEntry:
    """Metro thana / urban locality mapped to its parent city corporation upazila."""

    name_en: str
    name_bn: str
    name_bn_norm: str
    aliases_norm: tuple[str, ...]
    district_id: str
    upazila_id: str
    coordinates: tuple[float, float]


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
    locality_name_en: str | None = None
    locality_name_bn: str | None = None
    ambiguous_upazilas: list[str] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class _AcPayload:
    kind: str  # "division" | "district" | "upazila" | "thana" | "landmark" | "union"
    is_ascii: bool
    value: Any
    pattern_len: int
    also_district: bool = False
    is_common_word: bool = False


@dataclass(slots=True)
class _ZoneScanResult:
    division_scores: Counter[str] = field(default_factory=Counter)
    district_scores: Counter[str] = field(default_factory=Counter)
    upazila_hits: list[
        tuple[list[UpazilaEntry], int, str | None, tuple[int, int, int], bool]
    ] = field(default_factory=list)
    thana_hits: list[tuple[list[int], int, str | None, tuple[int, int, int]]] = field(
        default_factory=list
    )
    landmark_hits: list[tuple[list[int], int, int, int]] = field(default_factory=list)
    landmark_spans: list[tuple[int, int, int]] = field(default_factory=list)
    union_hits: list[
        tuple[list[UnionEntry], int, str | None, tuple[int, int, int], bool]
    ] = field(default_factory=list)


def _select_non_overlapping(
    matches: list[tuple[Any, ...]],
) -> list[tuple[Any, ...]]:
    """Keep longest-span-first non-overlapping matches (start, end, pat_len, ...)."""
    if len(matches) <= 1:
        return matches
    ordered = sorted(
        matches,
        key=lambda item: (item[1] - item[0], item[2], -item[0]),
        reverse=True,
    )
    selected: list[tuple[Any, ...]] = []
    occupied: list[tuple[int, int]] = []
    for item in ordered:
        s, e = item[0], item[1]
        if any(not (e <= os_ or s >= oe) for os_, oe in occupied):
            continue
        occupied.append((s, e))
        selected.append(item)
    selected.sort(key=lambda item: item[0])
    return selected


def _load_unions_seed(unions_path: Path | None = None) -> list[UnionEntry]:
    """Load ADM4 unions from seed/unions_seed.json if available."""
    path = unions_path or (_DEFAULT_SEED_DIR / "unions_seed.json")
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8") as fh:
        raw_list: list[dict[str, Any]] = json.load(fh)
    entries: list[UnionEntry] = []
    for item in raw_list:
        name_bn = str(item["name_bn"])
        entries.append(
            UnionEntry(
                id=str(item["id"]),
                upazila_id=str(item["upazila_id"]),
                district_id=str(item["district_id"]),
                division_id=str(item["division_id"]),
                name_en=str(item["name_en"]),
                name_bn=name_bn,
                name_bn_norm=normalize_bangla(name_bn),
                centroid=(
                    float(item["coordinates"][0]),
                    float(item["coordinates"][1]),
                ),
            )
        )
    return entries


def _load_thanas_seed(thanas_path: Path | None = None) -> list[ThanaEntry]:
    """Load metro thanas/localities from seed/thanas_seed.json if available."""
    path = thanas_path or (_DEFAULT_SEED_DIR / "thanas_seed.json")
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8") as fh:
        raw_list: list[dict[str, Any]] = json.load(fh)
    entries: list[ThanaEntry] = []
    for item in raw_list:
        name_bn = str(item["name_bn"])
        aliases = tuple(
            normalize_bangla(str(a)).lower() for a in item.get("aliases_norm", [])
        )
        entries.append(
            ThanaEntry(
                name_en=str(item["name_en"]),
                name_bn=name_bn,
                name_bn_norm=normalize_bangla(name_bn),
                aliases_norm=aliases,
                district_id=str(item["district_id"]),
                upazila_id=str(item["upazila_id"]),
                coordinates=(
                    float(item["coordinates"][0]),
                    float(item["coordinates"][1]),
                ),
            )
        )
    return entries


class GeoGazetteer:
    """In-memory hierarchical Bangladesh gazetteer supporting DB or JSON loading."""

    def __init__(
        self,
        divisions: list[DivisionEntry],
        districts: list[DistrictEntry],
        upazilas: list[UpazilaEntry],
        landmarks: list[LandmarkEntry],
        thanas: list[ThanaEntry] | None = None,
        unions: list[UnionEntry] | None = None,
    ) -> None:
        self.divisions = {d.id: d for d in divisions}
        self.districts = {d.id: d for d in districts}
        self.upazilas = {u.id: u for u in upazilas}
        self.landmarks = landmarks
        self.thanas: list[ThanaEntry] = list(thanas) if thanas is not None else []
        self.unions: dict[str, UnionEntry] = {
            u.id: u for u in (unions if unions is not None else [])
        }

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
            if upz not in self._upz_en[upz.name_en.lower()]:
                self._upz_en[upz.name_en.lower()].append(upz)
            if en_clean and en_clean != upz.name_en.lower():
                if upz not in self._upz_en[en_clean]:
                    self._upz_en[en_clean].append(upz)
            if upz not in self._upz_bn[upz.name_bn_norm]:
                self._upz_bn[upz.name_bn_norm].append(upz)
            relaxed = _bn_relaxed_key(upz.name_bn_norm)
            if upz not in self._upz_bn[relaxed]:
                self._upz_bn[relaxed].append(upz)
            if en_clean.endswith(" sadar") and upz not in self._upz_en["sadar"]:
                self._upz_en["sadar"].append(upz)
            if relaxed.endswith(" সদর") and upz not in self._upz_bn["সদর"]:
                self._upz_bn["সদর"].append(upz)

        # Index metro thanas by normalized/relaxed alias.
        self._thana_by_alias: dict[str, list[int]] = defaultdict(list)
        for t_idx, thana in enumerate(self.thanas):
            seen_t: set[str] = set()
            raw_aliases = [
                normalize_bangla(thana.name_en).lower(),
                normalize_bangla(thana.name_bn).lower(),
                *thana.aliases_norm,
            ]
            for alias in raw_aliases:
                norm_alias = _bn_relaxed_key(normalize_bangla(alias).lower())
                if norm_alias and norm_alias not in seen_t:
                    seen_t.add(norm_alias)
                    if t_idx not in self._thana_by_alias[norm_alias]:
                        self._thana_by_alias[norm_alias].append(t_idx)

        # Sort landmark aliases longest-first for deterministic reference.
        self._landmark_aliases: list[tuple[str, LandmarkEntry]] = []
        self._landmark_by_alias: dict[str, list[int]] = defaultdict(list)
        for lm_idx, lm in enumerate(landmarks):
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
                    relaxed_alias = _bn_relaxed_key(norm_alias)
                    if lm_idx not in self._landmark_by_alias[relaxed_alias]:
                        self._landmark_by_alias[relaxed_alias].append(lm_idx)
        self._landmark_aliases.sort(key=lambda item: len(item[0]), reverse=True)

        # Index ADM4 unions by normalized/relaxed English and Bangla names.
        self._union_by_alias: dict[str, list[UnionEntry]] = defaultdict(list)
        for union in self.unions.values():
            en_full = normalize_bangla(union.name_en).lower()
            en_clean = self._clean_upazila_en(union.name_en)
            bn_relaxed = _bn_relaxed_key(union.name_bn_norm).lower()
            cand_keys: list[str] = []
            for key in (en_full, en_clean, bn_relaxed):
                if key and key not in cand_keys:
                    cand_keys.append(key)
            for key in cand_keys:
                if union not in self._union_by_alias[key]:
                    self._union_by_alias[key].append(union)

        # Build single-pass Aho-Corasick automaton once over ALL gazetteer entries (§6).
        self._ac: _AhoCorasickAutomaton[_AcPayload] = self._build_automaton()

    def _build_automaton(self) -> _AhoCorasickAutomaton[_AcPayload]:
        """Build a unified single-pass Aho-Corasick automaton over all place names."""
        ac: _AhoCorasickAutomaton[_AcPayload] = _AhoCorasickAutomaton()

        # 1. Divisions (English + Bangla relaxed)
        div_patterns: dict[str, str] = {}
        for name_en, div_id in self._div_en.items():
            div_patterns[name_en] = div_id
        for name_bn, div_id in self._div_bn.items():
            div_patterns[_bn_relaxed_key(name_bn)] = div_id
        for pat, div_id in div_patterns.items():
            ac.add(pat, _AcPayload("division", pat.isascii(), div_id, len(pat)))

        # 2. Districts (English + Bangla relaxed)
        dist_patterns: dict[str, str] = {}
        for name_en, dist_id in self._dist_en.items():
            dist_patterns[name_en] = dist_id
        for name_bn, dist_id in self._dist_bn.items():
            dist_patterns[_bn_relaxed_key(name_bn)] = dist_id
        # Map Bangla "রাজধানী" ("the capital") to Dhaka unless preceded by a foreign country.
        if "BD3026" in self.districts:
            dist_patterns[_RAJDHANI_KEY] = "BD3026"
        for pat, dist_id in dist_patterns.items():
            ac.add(pat, _AcPayload("district", pat.isascii(), dist_id, len(pat)))

        # 3. Upazilas (English + Bangla relaxed)
        upz_patterns: dict[str, list[UpazilaEntry]] = defaultdict(list)
        for name_en, entries in self._upz_en.items():
            for e in entries:
                if e not in upz_patterns[name_en]:
                    upz_patterns[name_en].append(e)
        for name_bn, entries in self._upz_bn.items():
            key = _bn_relaxed_key(name_bn)
            for e in entries:
                if e not in upz_patterns[key]:
                    upz_patterns[key].append(e)
        for pat, entries in upz_patterns.items():
            also_dist = pat in dist_patterns
            ac.add(
                pat,
                _AcPayload(
                    "upazila",
                    pat.isascii(),
                    entries,
                    len(pat),
                    also_dist,
                    pat in _COMMON_WORD_UPAZILAS,
                ),
            )

        # 4. Metro thanas / localities
        for pat, thana_indices in self._thana_by_alias.items():
            ac.add(
                pat,
                _AcPayload("thana", pat.isascii(), thana_indices, len(pat)),
            )

        # 5. Landmarks (store full candidate list so shared aliases disambiguate in context)
        for pat, lm_indices in self._landmark_by_alias.items():
            ac.add(
                pat,
                _AcPayload("landmark", pat.isascii(), list(lm_indices), len(pat)),
            )

        # 6. ADM4 Unions
        higher_admin_pats: set[str] = (
            set(div_patterns)
            | set(dist_patterns)
            | set(upz_patterns)
            | set(self._thana_by_alias)
        )
        for pat, entries in self._union_by_alias.items():
            if len(pat) < 3:
                continue
            collides_higher = pat in higher_admin_pats
            is_short_or_common = len(pat) < 4 or pat in _COMMON_WORD_UPAZILAS
            ac.add(
                pat,
                _AcPayload(
                    "union",
                    pat.isascii(),
                    entries,
                    len(pat),
                    also_district=collides_higher,
                    is_common_word=is_short_or_common,
                ),
            )

        ac.build()
        return ac

    @staticmethod
    def _clean_upazila_en(name_en: str) -> str:
        """Remove parenthetical suffix like 'Barishal Sadar (Kotwali)' -> 'barishal sadar'."""
        return re.sub(r"\s*\([^)]*\)", "", name_en).strip().lower()

    @classmethod
    def from_json(
        cls,
        contract_dir: Path | None = None,
        landmarks_path: Path | None = None,
        thanas_path: Path | None = None,
        unions_path: Path | None = None,
    ) -> GeoGazetteer:
        """Load gazetteer from geo_codes.json, landmarks, thanas, and unions JSON."""
        c_dir = contract_dir or settings.CONTRACT_DIR
        geo_path = c_dir / "geo_codes.json"
        lm_path = landmarks_path or (_DEFAULT_SEED_DIR / "landmarks_seed.json")
        with geo_path.open("r", encoding="utf-8") as fh:
            geo = json.load(fh)
        landmarks_raw: list[dict[str, Any]] = []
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
                    for a in lm.get("aliases_norm", [])
                ),
                coordinates=(
                    float(lm["coordinates"][0]),
                    float(lm["coordinates"][1]),
                ),
            )
            for lm in landmarks_raw
        ]
        thanas = _load_thanas_seed(thanas_path)
        unions = _load_unions_seed(unions_path)
        return cls(divisions, districts, upazilas, landmarks, thanas, unions)

    @classmethod
    async def from_db(
        cls,
        session: AsyncSession,
        *,
        thanas_path: Path | None = None,
        unions_path: Path | None = None,
    ) -> GeoGazetteer:
        """Load gazetteer from PostgreSQL plus seed fallbacks for thanas/unions."""
        div_rows = await list_divisions(session)
        dist_rows = await list_districts(session)
        upz_rows = await list_upazilas(session)
        lm_rows = await list_landmarks(session)
        union_rows = await list_unions(session)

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
        thanas = _load_thanas_seed(thanas_path)
        unions: list[UnionEntry] = []
        for un in union_rows:
            pt = to_shape(un.centroid)
            unions.append(
                UnionEntry(
                    id=un.id,
                    upazila_id=un.upazila_id,
                    district_id=un.district_id,
                    division_id=un.division_id,
                    name_en=un.name_en,
                    name_bn=un.name_bn,
                    name_bn_norm=un.name_bn_norm,
                    centroid=(float(pt.x), float(pt.y)),
                )
            )
        if not unions:
            unions = _load_unions_seed(unions_path)
        return cls(divisions, districts, upazilas, landmarks, thanas, unions)

    def _scan_zone(
        self,
        text_norm_lower: str,
        zone_idx: int,
        zone_weight: int,
        order_offset: int = 0,
    ) -> _ZoneScanResult:
        """Scan one text zone in a single Aho-Corasick pass with admin-cue weighting."""
        res = _ZoneScanResult()
        if not text_norm_lower:
            return res

        text_relaxed = _bn_relaxed_key(text_norm_lower)
        by_kind: dict[str, list[tuple[Any, ...]]] = {
            "division": [],
            "district": [],
            "upazila": [],
            "thana": [],
            "landmark": [],
            "union": [],
        }

        for start, end, pat, payload in self._ac.iter_matches(text_relaxed):
            valid_end = _validate_match_span(text_relaxed, start, end, payload.is_ascii)
            if valid_end is None:
                continue
            if payload.kind == "district" and pat == _RAJDHANI_KEY:
                # Isolated NER spans (zone_idx == 3) lack prefix context, so never pin bare রাজধানী.
                if zone_idx == 3:
                    continue
                prefix = text_relaxed[max(0, start - 32) : start]
                if _FOREIGN_COUNTRY_PREFIX_RE.search(prefix):
                    continue
            cue = _detect_admin_cue(text_relaxed, start, valid_end, pat)
            if payload.kind == "upazila" and payload.also_district and cue != "upazila":
                # Skip bare upazila names identical to a district (e.g. Sherpur, Faridpur,
                # Kishoreganj) unless explicitly qualified with an upazila admin cue.
                continue
            if payload.kind == "upazila" and pat in ("সদর", "sadar") and cue != "upazila":
                # Skip bare "সদর"/"sadar" (e.g. সদর দপ্তর, সদর হাসপাতাল) unless explicit upazila cue.
                continue
            if (
                payload.kind == "union"
                and (payload.also_district or payload.is_common_word)
                and cue != "subadmin"
            ):
                continue
            cand_value = payload.value
            if payload.kind == "landmark" and zone_idx > 0:
                after_win = text_relaxed[valid_end : valid_end + 64]
                is_affil_ctx = bool(
                    _FORMER_AFFIL_RE.search(after_win)
                    or (
                        _EXPERT_AFFIL_RE.search(after_win)
                        and not _CAMPUS_EVENT_CUE_RE.search(after_win)
                    )
                )
                if is_affil_ctx:
                    kept_indices = []
                    for idx_cand in payload.value:
                        lm = self.landmarks[idx_cand]
                        lm_low = lm.name_en.lower()
                        is_univ = (
                            "university" in lm_low
                            or "buet" in lm_low
                            or normalize_bangla("বিশ্ববিদ্যালয়") in normalize_bangla(lm.name_bn)
                        ) and "tsc" not in lm_low and "sculpture" not in lm_low
                        if not is_univ:
                            kept_indices.append(idx_cand)
                    if not kept_indices:
                        continue
                    cand_value = kept_indices
            by_kind[payload.kind].append(
                (
                    start,
                    valid_end,
                    payload.pattern_len,
                    cand_value,
                    cue,
                    payload.is_common_word,
                )
            )

        for _start, _end, _plen, div_id, _cue, _cw in _select_non_overlapping(
            by_kind["division"]
        ):
            res.division_scores[div_id] += zone_weight

        for _start, _end, _plen, dist_id, cue, _cw in _select_non_overlapping(
            by_kind["district"]
        ):
            mult = ADMIN_CUE_MULTIPLIER if _cue_applies_to_kind(cue, "district") else 1
            res.district_scores[dist_id] += zone_weight * mult

        for start, end, _plen, entries, cue, is_cw in _select_non_overlapping(
            by_kind["upazila"]
        ):
            mult = ADMIN_CUE_MULTIPLIER if _cue_applies_to_kind(cue, "upazila") else 1
            requires_parent = is_cw and cue not in ("upazila", "thana", "subadmin")
            res.upazila_hits.append(
                (entries, zone_weight * mult, cue, (zone_idx, start, end), requires_parent)
            )

        for start, end, _plen, thana_indices, cue, _cw in _select_non_overlapping(
            by_kind["thana"]
        ):
            mult = ADMIN_CUE_MULTIPLIER if _cue_applies_to_kind(cue, "thana") else 1
            res.thana_hits.append(
                (thana_indices, zone_weight * mult, cue, (zone_idx, start, end))
            )

        for idx, (start, end, plen, lm_indices, cue, _cw) in enumerate(
            _select_non_overlapping(by_kind["landmark"])
        ):
            mult = ADMIN_CUE_MULTIPLIER if _cue_applies_to_kind(cue, "landmark") else 1
            res.landmark_hits.append(
                (lm_indices, zone_weight * mult, plen, order_offset + idx)
            )
            res.landmark_spans.append((zone_idx, start, end))

        for start, end, _plen, entries, cue, is_cw in _select_non_overlapping(
            by_kind["union"]
        ):
            mult = ADMIN_CUE_MULTIPLIER if _cue_applies_to_kind(cue, "union") else 1
            res.union_hits.append(
                (entries, zone_weight * mult, cue, (zone_idx, start, end), is_cw)
            )

        return res

    def _match_landmark(self, text_norm_lower: str) -> LandmarkEntry | None:
        """Match the highest-specificity landmark alias present in text via AC."""
        scan = self._scan_zone(text_norm_lower, zone_idx=0, zone_weight=1)
        if not scan.landmark_hits:
            return None
        best_lm_indices, _, _, _ = max(
            scan.landmark_hits,
            key=lambda item: (item[2], item[1], -item[3]),
        )
        return self.landmarks[best_lm_indices[0]]

    def _scan_tokens_and_phrases(
        self, text_norm_lower: str
    ) -> tuple[Counter[str], Counter[str], list[tuple[list[UpazilaEntry], int]]]:
        """Extract division, district, and upazila candidates via single-pass AC."""
        scan = self._scan_zone(text_norm_lower, zone_idx=0, zone_weight=1)
        upz_hits = [(entries, weight) for entries, weight, _, _ in scan.upazila_hits]
        return scan.division_scores, scan.district_scores, upz_hits

    def geocode(
        self,
        title: str,
        body: str,
        *,
        language: str = "bn",
        ner: LocationNerProtocol | None = None,
        outlet_district_id: str | None = None,
    ) -> GeocodeResult:
        """Resolve article text to Exact, Upazila, District-wide, or National."""
        title_clean = strip_leading_dateline(normalize_bangla(title))
        body_clean = strip_leading_dateline(_normalize_multiline(strip_article_boilerplate(body)))
        lead_clean, rest_clean = _split_lead_and_rest(body_clean)

        zones: tuple[tuple[int, str, int], ...] = (
            (0, title_clean, TITLE_WEIGHT),
            (1, lead_clean, LEAD_WEIGHT),
            (2, rest_clean, BODY_WEIGHT),
        )

        division_scores: Counter[str] = Counter()
        base_district_scores: Counter[str] = Counter()
        upazila_hits: list[
            tuple[list[UpazilaEntry], int, str | None, tuple[int, int, int], bool]
        ] = []
        thana_hits: list[tuple[list[int], int, str | None, tuple[int, int, int]]] = []
        landmark_hits: list[tuple[list[int], int, int, int]] = []
        landmark_spans: set[tuple[int, int, int]] = set()
        union_hits: list[
            tuple[list[UnionEntry], int, str | None, tuple[int, int, int], bool]
        ] = []

        order_offset = 0
        title_had_bd_hit = False
        for zone_idx, zone_text, zone_weight in zones:
            if not zone_text:
                continue
            z_lower = apply_english_exonyms(zone_text.lower())
            z_scrubbed = _strip_zone_stop_phrases(z_lower, zone_idx)
            scan = self._scan_zone(
                z_scrubbed,
                zone_idx=zone_idx,
                zone_weight=zone_weight,
                order_offset=order_offset,
            )
            if zone_idx == 0:
                title_had_bd_hit = bool(
                    scan.division_scores
                    or scan.district_scores
                    or scan.upazila_hits
                    or scan.thana_hits
                    or scan.landmark_hits
                    or any(h[2] == "subadmin" for h in scan.union_hits)
                )
            division_scores.update(scan.division_scores)
            base_district_scores.update(scan.district_scores)
            upazila_hits.extend(scan.upazila_hits)
            thana_hits.extend(scan.thana_hits)
            landmark_hits.extend(scan.landmark_hits)
            landmark_spans.update(scan.landmark_spans)
            union_hits.extend(scan.union_hits)
            order_offset += len(scan.landmark_hits) + 1

        # Foreign-title guard: international headline with zero Bangladesh places in title
        # must resolve to National instead of latching onto passing body mentions.
        if (
            title_clean
            and not title_had_bd_hit
            and _FOREIGN_TITLE_RE.search(
                _bn_relaxed_key(apply_english_exonyms(title_clean.lower()))
            )
        ):
            return GeocodeResult(
                location_precision="National",
                district_id=None,
                upazila_id=None,
                landmark_id=None,
                resolved_landmark=None,
                coordinates=None,
                extracted_district_ids=[],
                ambiguous_upazilas=[],
            )

        # Optional lazy NER fallback only if rules matched nothing
        if (
            not base_district_scores
            and not upazila_hits
            and not thana_hits
            and not landmark_hits
            and not any(h[2] == "subadmin" for h in union_hits)
            and ner is not None
        ):
            combined = f"{title_clean}\n{body_clean}".strip()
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
                combined_relaxed = _bn_relaxed_key(
                    apply_english_exonyms(normalize_bangla(combined).lower())
                )
                safe_spans: list[str] = []
                for raw_span in ner_spans:
                    span_norm = normalize_bangla(raw_span).lower().strip()
                    if not span_norm:
                        continue
                    span_relaxed = _bn_relaxed_key(apply_english_exonyms(span_norm))
                    if span_relaxed == _RAJDHANI_KEY:
                        continue
                    # Drop spans that only appear immediately after a foreign country prefix.
                    occurrences = [
                        m.start()
                        for m in re.finditer(re.escape(span_relaxed), combined_relaxed)
                    ]
                    if occurrences and all(
                        _FOREIGN_COUNTRY_PREFIX_RE.search(
                            combined_relaxed[max(0, pos - 32) : pos]
                        )
                        for pos in occurrences
                    ):
                        continue
                    safe_spans.append(span_norm)
                if safe_spans:
                    ner_text = strip_institutional_phrases(
                        apply_english_exonyms("\n".join(safe_spans))
                    )
                    ner_scan = self._scan_zone(
                        ner_text,
                        zone_idx=3,
                        zone_weight=BODY_WEIGHT,
                        order_offset=order_offset,
                    )
                    division_scores.update(ner_scan.division_scores)
                    base_district_scores.update(ner_scan.district_scores)
                    upazila_hits.extend(ner_scan.upazila_hits)
                    thana_hits.extend(ner_scan.thana_hits)
                    landmark_hits.extend(ner_scan.landmark_hits)
                    landmark_spans.update(ner_scan.landmark_spans)
                    union_hits.extend(ner_scan.union_hits)

        # Resolve spans that matched BOTH an upazila and a metro thana (e.g. Mirpur, Mohammadpur).
        upz_by_span = {h[3]: h for h in upazila_hits}
        thana_by_span = {h[3]: h for h in thana_hits}
        shared_spans = set(upz_by_span).intersection(thana_by_span)
        drop_upz_spans: set[tuple[int, int, int]] = set()
        drop_thana_spans: set[tuple[int, int, int]] = set()

        for span_key in shared_spans:
            u_entries, _uw, u_cue, _, _u_cw = upz_by_span[span_key]
            t_indices, _tw, t_cue, _ = thana_by_span[span_key]
            cue = u_cue or t_cue
            u_dist_best = max(
                (base_district_scores.get(u.district_id, 0) for u in u_entries),
                default=0,
            )
            t_dist_best = max(
                (
                    base_district_scores.get(self.thanas[i].district_id, 0)
                    for i in t_indices
                ),
                default=0,
            )
            if cue == "upazila":
                drop_thana_spans.add(span_key)
            elif cue == "thana":
                if u_dist_best > t_dist_best:
                    drop_thana_spans.add(span_key)
                else:
                    drop_upz_spans.add(span_key)
            elif u_dist_best > t_dist_best:
                drop_thana_spans.add(span_key)
            elif t_dist_best > u_dist_best:
                drop_upz_spans.add(span_key)
            elif any(
                self.thanas[i].district_id in ("BD3026", "BD2015") for i in t_indices
            ):
                # Default bare Dhaka/Chattogram metro localities (e.g. Mirpur/Mohammadpur)
                # to the metro thana when no conflicting district or upazila cue is present.
                drop_upz_spans.add(span_key)
            else:
                drop_thana_spans.add(span_key)

        filtered_upazila_hits = [h for h in upazila_hits if h[3] not in drop_upz_spans]
        filtered_thana_hits = [h for h in thana_hits if h[3] not in drop_thana_spans]

        valid_prior = (
            outlet_district_id
            if (outlet_district_id and outlet_district_id in self.districts)
            else None
        )
        district_scores: Counter[str] = Counter(base_district_scores)
        ambiguous_upazilas: list[str] = []

        def _record_ambiguous(name: str) -> None:
            if name and name not in ambiguous_upazilas:
                ambiguous_upazilas.append(name)

        # Disambiguate upazila hits and track unresolved duplicates (§3.6).
        resolved_upazilas: Counter[str] = Counter()
        for entries, weight, _cue, _span_key, requires_parent in filtered_upazila_hits:
            if requires_parent:
                # Common-noun upazilas (e.g. বন্দর/বেড়া/বিরল/হাতিয়া) require co-occurring
                # parent district when no explicit admin cue was given.
                valid_entries = [
                    u for u in entries if base_district_scores.get(u.district_id, 0) > 0
                ]
                if not valid_entries and valid_prior is not None and not base_district_scores:
                    valid_entries = [u for u in entries if u.district_id == valid_prior]
                if not valid_entries:
                    continue
                entries = valid_entries
            if len(entries) == 1:
                u = entries[0]
                resolved_upazilas[u.id] += weight
                district_scores[u.district_id] += weight
            else:
                dist_matches = [
                    u for u in entries if base_district_scores.get(u.district_id, 0) > 0
                ]
                if len(dist_matches) == 1:
                    resolved_upazilas[dist_matches[0].id] += weight
                    district_scores[dist_matches[0].district_id] += weight
                elif len(dist_matches) > 1:
                    best_dist = max(
                        dist_matches,
                        key=lambda u: base_district_scores[u.district_id],
                    )
                    resolved_upazilas[best_dist.id] += weight
                    district_scores[best_dist.district_id] += weight
                else:
                    div_matches = [
                        u
                        for u in entries
                        if division_scores.get(u.division_id, 0) > 0
                    ]
                    if len(div_matches) == 1:
                        resolved_upazilas[div_matches[0].id] += weight
                        district_scores[div_matches[0].district_id] += weight
                    elif valid_prior is not None and not base_district_scores:
                        prior_matches = [u for u in entries if u.district_id == valid_prior]
                        if len(prior_matches) == 1:
                            resolved_upazilas[prior_matches[0].id] += weight
                            district_scores[prior_matches[0].district_id] += weight
                        else:
                            for entry in entries:
                                _record_ambiguous(entry.name_en)
                    else:
                        for entry in entries:
                            _record_ambiguous(entry.name_en)

        # Disambiguate metro thana hits.
        resolved_thanas: Counter[int] = Counter()
        for t_indices, weight, _cue, _span_key in filtered_thana_hits:
            if len(t_indices) == 1:
                t_idx = t_indices[0]
                resolved_thanas[t_idx] += weight
                district_scores[self.thanas[t_idx].district_id] += weight
            else:
                dist_matches_t = [
                    i
                    for i in t_indices
                    if district_scores.get(self.thanas[i].district_id, 0) > 0
                ]
                if len(dist_matches_t) == 1:
                    chosen = dist_matches_t[0]
                    resolved_thanas[chosen] += weight
                    district_scores[self.thanas[chosen].district_id] += weight
                elif len(dist_matches_t) > 1:
                    chosen = max(
                        dist_matches_t,
                        key=lambda i: district_scores[self.thanas[i].district_id],
                    )
                    resolved_thanas[chosen] += weight
                    district_scores[self.thanas[chosen].district_id] += weight
                elif valid_prior is not None and not base_district_scores:
                    prior_t = [
                        i for i in t_indices if self.thanas[i].district_id == valid_prior
                    ]
                    if len(prior_t) == 1:
                        chosen = prior_t[0]
                        resolved_thanas[chosen] += weight
                        district_scores[self.thanas[chosen].district_id] += weight
                    else:
                        _record_ambiguous(self.thanas[t_indices[0]].name_en)
                else:
                    _record_ambiguous(self.thanas[t_indices[0]].name_en)

        # Disambiguate ADM4 union hits with precision-preserving rules:
        # (a) explicit subadmin cue, OR (b) unique union + parent district/upazila.
        direct_upazila_ids: set[str] = set(resolved_upazilas.keys())
        resolved_union_by_upazila: dict[str, tuple[UnionEntry, int]] = {}
        for entries, weight, cue, span_key, is_cw in union_hits:
            if span_key in landmark_spans:
                continue
            if cue != "subadmin" and (
                is_cw
                or span_key in upz_by_span
                or span_key in thana_by_span
            ):
                continue
            unique_upz_ids = {u.upazila_id for u in entries}
            chosen_union: UnionEntry | None = None
            if cue == "subadmin":
                if len(unique_upz_ids) == 1:
                    chosen_union = entries[0]
                else:
                    upz_matches = [u for u in entries if u.upazila_id in direct_upazila_ids]
                    if len({u.upazila_id for u in upz_matches}) == 1:
                        chosen_union = upz_matches[0]
                    else:
                        dist_matches_u = [
                            u for u in entries if base_district_scores.get(u.district_id, 0) > 0
                        ]
                        if len({u.upazila_id for u in dist_matches_u}) == 1:
                            chosen_union = dist_matches_u[0]
                        elif valid_prior is not None and not base_district_scores:
                            prior_u = [u for u in entries if u.district_id == valid_prior]
                            if len({u.upazila_id for u in prior_u}) == 1:
                                chosen_union = prior_u[0]
            elif len(unique_upz_ids) == 1:
                cand = entries[0]
                if (
                    base_district_scores.get(cand.district_id, 0) > 0
                    or cand.upazila_id in direct_upazila_ids
                    or (
                        valid_prior is not None
                        and not base_district_scores
                        and cand.district_id == valid_prior
                    )
                ):
                    chosen_union = cand
            if chosen_union is not None:
                resolved_upazilas[chosen_union.upazila_id] += weight
                district_scores[chosen_union.district_id] += weight
                if chosen_union.upazila_id not in direct_upazila_ids:
                    prev_un = resolved_union_by_upazila.get(chosen_union.upazila_id)
                    if prev_un is None or weight > prev_un[1]:
                        resolved_union_by_upazila[chosen_union.upazila_id] = (
                            chosen_union,
                            weight,
                        )

        # Aggregate landmark scores and add their weighted contributions to district_scores.
        # Medical landmarks (hospitals) frequently act as secondary referral destinations for
        # incidents in another district; suppress them when a competing outside district
        # (direct or inferred from upazila/thana/union) appears in title/lead or outweighs it.
        context_district_scores: Counter[str] = Counter(district_scores)
        max_ctx_dist_score = max(context_district_scores.values(), default=0)
        landmark_scores: Counter[int] = Counter()
        landmark_max_alias_len: dict[int, int] = {}
        landmark_first_order: dict[int, int] = {}
        for lm_indices, weight, plen, order in landmark_hits:
            surviving: list[int] = []
            for lm_idx in lm_indices:
                lm = self.landmarks[lm_idx]
                is_hospital = (
                    "hospital" in lm.name_en.lower()
                    or normalize_bangla("মেডিকেল") in normalize_bangla(lm.name_bn)
                    or normalize_bangla("হাসপাতাল") in normalize_bangla(lm.name_bn)
                )
                if is_hospital and context_district_scores:
                    other_dist_score = max(
                        (
                            sc
                            for d_id, sc in context_district_scores.items()
                            if d_id != lm.district_id
                        ),
                        default=0,
                    )
                    own_dist_score = context_district_scores.get(lm.district_id, 0)
                    if other_dist_score >= 2 and other_dist_score >= own_dist_score:
                        continue
                    if other_dist_score > 0 and max_ctx_dist_score > own_dist_score:
                        continue
                surviving.append(lm_idx)
            if not surviving:
                continue
            chosen_candidates = surviving
            if len(surviving) > 1:
                ctx_hits = [
                    i
                    for i in surviving
                    if context_district_scores.get(self.landmarks[i].district_id, 0) > 0
                ]
                if ctx_hits:
                    chosen_candidates = ctx_hits
                elif valid_prior is not None:
                    prior_hits = [
                        i
                        for i in surviving
                        if self.landmarks[i].district_id == valid_prior
                    ]
                    if prior_hits:
                        chosen_candidates = prior_hits
            credited_districts: set[str] = set()
            for lm_idx in chosen_candidates:
                lm = self.landmarks[lm_idx]
                landmark_scores[lm_idx] += weight
                if plen > landmark_max_alias_len.get(lm_idx, 0):
                    landmark_max_alias_len[lm_idx] = plen
                if lm_idx not in landmark_first_order:
                    landmark_first_order[lm_idx] = order
                if lm.district_id not in credited_districts:
                    district_scores[lm.district_id] += weight
                    credited_districts.add(lm.district_id)

        # Multi-district nationwide guard before sub-district localization when title has no BD hit.
        if not title_had_bd_hit and len(base_district_scores) >= 3:
            sorted_base = base_district_scores.most_common()
            if sorted_base[0][1] < sorted_base[1][1] * 2:
                return GeocodeResult(
                    location_precision="National",
                    district_id=None,
                    upazila_id=None,
                    landmark_id=None,
                    resolved_landmark=None,
                    coordinates=None,
                    extracted_district_ids=[d for d, _ in sorted_base],
                    ambiguous_upazilas=ambiguous_upazilas,
                )

        all_district_ids = [
            d_id
            for d_id, _ in sorted(
                district_scores.items(),
                key=lambda kv: (
                    -kv[1],
                    0 if (valid_prior and kv[0] == valid_prior) else 1,
                ),
            )
        ]
        top_dist_score = district_scores[all_district_ids[0]] if all_district_ids else 0

        # 1. Competing Landmark resolution (§3.3): pick best_lm per winning district
        # and exclude thanas that lie inside best_lm.upazila_id.
        if landmark_scores:
            top_dist_ids = {
                d_id for d_id, sc in district_scores.items() if sc == top_dist_score
            }
            winning_lm_indices = [
                i
                for i in landmark_scores
                if self.landmarks[i].district_id in top_dist_ids
            ]
            if winning_lm_indices:
                best_lm_idx = max(
                    winning_lm_indices,
                    key=lambda i: (
                        landmark_scores[i],
                        landmark_max_alias_len[i],
                        1
                        if (valid_prior and self.landmarks[i].district_id == valid_prior)
                        else 0,
                        -landmark_first_order[i],
                    ),
                )
                best_lm = self.landmarks[best_lm_idx]
                best_lm_score = landmark_scores[best_lm_idx]

                max_conflicting_upz = max(
                    (
                        sc
                        for upz_id, sc in resolved_upazilas.items()
                        if upz_id != best_lm.upazila_id
                    ),
                    default=0,
                )
                max_conflicting_thana = max(
                    (
                        sc
                        for t_idx, sc in resolved_thanas.items()
                        if best_lm.upazila_id is None
                        or self.thanas[t_idx].upazila_id != best_lm.upazila_id
                    ),
                    default=0,
                )
                sub_agrees = max(max_conflicting_upz, max_conflicting_thana) <= best_lm_score

                if sub_agrees:
                    return GeocodeResult(
                        location_precision="Exact",
                        district_id=best_lm.district_id,
                        upazila_id=best_lm.upazila_id,
                        landmark_id=best_lm.id,
                        resolved_landmark=best_lm.name_en,
                        coordinates=best_lm.coordinates,
                        extracted_district_ids=all_district_ids,
                        ambiguous_upazilas=ambiguous_upazilas,
                    )

        # 2. Upazila / Metro Thana resolution (must agree with top-scored district).
        qualifying_thanas = [
            (t_idx, sc)
            for t_idx, sc in resolved_thanas.items()
            if district_scores.get(self.thanas[t_idx].district_id, 0) >= top_dist_score
        ]
        qualifying_upazilas = [
            (upz_id, sc)
            for upz_id, sc in resolved_upazilas.items()
            if district_scores.get(self.upazilas[upz_id].district_id, 0) >= top_dist_score
        ]

        if qualifying_thanas or qualifying_upazilas:
            best_thana_pair = (
                max(qualifying_thanas, key=lambda item: item[1])
                if qualifying_thanas
                else None
            )
            best_upz_pair = (
                max(qualifying_upazilas, key=lambda item: item[1])
                if qualifying_upazilas
                else None
            )
            choose_thana = False
            if best_thana_pair is not None and best_upz_pair is None:
                choose_thana = True
            elif best_thana_pair is not None and best_upz_pair is not None:
                t_idx, t_score = best_thana_pair
                u_id, u_score = best_upz_pair
                if t_score > u_score or (
                    t_score == u_score and self.thanas[t_idx].upazila_id == u_id
                ):
                    choose_thana = True

            if choose_thana and best_thana_pair is not None:
                thana = self.thanas[best_thana_pair[0]]
                return GeocodeResult(
                    location_precision="Upazila",
                    district_id=thana.district_id,
                    upazila_id=thana.upazila_id,
                    landmark_id=None,
                    resolved_landmark=None,
                    coordinates=thana.coordinates,
                    extracted_district_ids=all_district_ids,
                    locality_name_en=thana.name_en,
                    locality_name_bn=thana.name_bn,
                    ambiguous_upazilas=ambiguous_upazilas,
                )
            if best_upz_pair is not None:
                upz = self.upazilas[best_upz_pair[0]]
                union_pair = resolved_union_by_upazila.get(upz.id)
                if union_pair is not None and upz.id not in direct_upazila_ids:
                    union_entry = union_pair[0]
                    return GeocodeResult(
                        location_precision="Upazila",
                        district_id=upz.district_id,
                        upazila_id=upz.id,
                        landmark_id=None,
                        resolved_landmark=None,
                        coordinates=union_entry.centroid,
                        extracted_district_ids=all_district_ids,
                        locality_name_en=union_entry.name_en,
                        locality_name_bn=union_entry.name_bn,
                        ambiguous_upazilas=ambiguous_upazilas,
                    )
                return GeocodeResult(
                    location_precision="Upazila",
                    district_id=upz.district_id,
                    upazila_id=upz.id,
                    landmark_id=None,
                    resolved_landmark=None,
                    coordinates=upz.centroid,
                    extracted_district_ids=all_district_ids,
                    ambiguous_upazilas=ambiguous_upazilas,
                )

        # 3. Nationwide multi-district guard (3+ districts without a dominant locus -> National)
        if len(all_district_ids) >= 3:
            top_count = district_scores[all_district_ids[0]]
            second_count = district_scores[all_district_ids[1]]
            if top_count < second_count * 2:
                return GeocodeResult(
                    location_precision="National",
                    district_id=None,
                    upazila_id=None,
                    landmark_id=None,
                    resolved_landmark=None,
                    coordinates=None,
                    extracted_district_ids=all_district_ids,
                    ambiguous_upazilas=ambiguous_upazilas,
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
                ambiguous_upazilas=ambiguous_upazilas,
            )

        # 5. National fallback (outlet_district_id is tie-breaker-only, never invents a pin)
        return GeocodeResult(
            location_precision="National",
            district_id=None,
            upazila_id=None,
            landmark_id=None,
            resolved_landmark=None,
            coordinates=None,
            extracted_district_ids=[],
            ambiguous_upazilas=ambiguous_upazilas,
        )
