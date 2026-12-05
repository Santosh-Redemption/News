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


def normalize_bangla(text: str) -> str:
    """NFC FIRST, precomposed Bangla nuktas SECOND (never NFC after!), digits untouched."""
    s = unicodedata.normalize("NFC", text)
    for decomposed, precomposed in _NUKTA_MAP:
        s = s.replace(decomposed, precomposed)
    s = _ZW_RE.sub("", s)
    return _WS_RE.sub(" ", s).strip()
