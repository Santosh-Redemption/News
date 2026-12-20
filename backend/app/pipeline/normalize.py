"""Bangla Unicode normalization preserving precomposed nuktas and digits."""

import re
import unicodedata

_NUKTA_MAP = (
    ("\u09af\u09bc", "\u09df"),  # য + ় -> য়
    ("\u09a1\u09bc", "\u09dc"),  # ড + ় -> ড়
    ("\u09a2\u09bc", "\u09dd"),  # ঢ + ় -> ঢ়
    ("\u09ac\u09bc", "\u09b0"),  # ব + ় -> র
)
_ZW_RE = re.compile(r"[\u200b\u200c\ufeff]")
# Preserve Bangla ra-yaphala ZWJ in standard (র + ZWJ + ্ + য) and alternate (র + ্ + ZWJ + য)
# conjunct orders; strip stray ZWJ everywhere else.
_STRAY_ZWJ_RE = re.compile(r"(\u09b0\u200d\u09cd\u09af|\u09b0\u09cd\u200d\u09af)|\u200d")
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
    r"^[^\n]*(?:ই-?পেপার|e-?paper|প্রথম\s+সংস্করণ|Page\s*:\s*\d+)[^\n]*$",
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
def _precompose_nuktas(text: str) -> str:
    """Replace decomposed Bangla nukta sequences with precomposed codepoints."""
    for decomposed, precomposed in _NUKTA_MAP:
        text = text.replace(decomposed, precomposed)
    return text


def _strip_zero_width(text: str) -> str:
    """Strip zero-width characters while keeping Bangla ra-yaphala ZWJ contexts."""
    return _STRAY_ZWJ_RE.sub(lambda m: m.group(1) or "", _ZW_RE.sub("", text))


_SENTENCE_END_RE = re.compile(r"[।?!]\s*$|[a-z0-9)\"']\.\s*$", re.IGNORECASE | re.UNICODE)
_TAKEAWAY_INTRO_RE = re.compile(
    _precompose_nuktas(
        r"(?::\s*$|^\s*(?:এক\s+নজরে|মূল\s+তথ্য|সংক্ষেপে|সারাংশ|"
        r"takeaways?|highlights?|at\s+a\s+glance|summary|key\s+points?)\b)"
    ),
    re.IGNORECASE | re.UNICODE,
)
_NAV_CHROME_LINE_RE = re.compile(
    _precompose_nuktas(
        r"^\s*(?:login|log\s+in|sign\s+in|sign\s+up|logout|log\s+out|register|"
        r"subscribe|menu|home|search|latest|bangladesh|politics|world|sports|"
        r"business|opinion|entertainment|lifestyle|technology|tech|video|videos|"
        r"photo|photos|e-?paper|english|bangla|edition|share|follow\s+us|more|"
        r"privacy\s+policy|terms|contact|about|archive|advertisement|jobs?|"
        r"youth|education|health|economy|national|country|international|"
        r"editorial|features?|metro|city|crime|all\s+news|breaking|top\s+news|"
        r"trending|most\s+read|recommended|skip\s+to\s+content|close|account|"
        r"profile|notifications?|settings?|newsletter|download\s+app|font\s+size|"
        r"লগইন|লগ\s+ইন|সাইন\s+ইন|সাইন\s+আপ|নিবন্ধন|সর্বশেষ|বাংলাদেশ|রাজনীতি|"
        r"বিশ্ব|আন্তর্জাতিক|খেলা|খেলাধুলা|বাণিজ্য|অর্থনীতি|মতামত|বিনোদন|"
        r"জীবনযাপন|লাইফস্টাইল|প্রযুক্তি|বিজ্ঞান|ভিডিও|ছবি|ফটো|ই-?পেপার|"
        r"ইংরেজি|বাংলা|সংস্করণ|শেয়ার|আরও|জাতীয়|সারাদেশ|দেশ|রাজধানী|মহানগর|"
        r"অপরাধ|শিক্ষা|স্বাস্থ্য|ধর্ম|সাহিত্য|অন্য\s+আলো|কিশোর\s+আলো|বিজ্ঞানচিন্তা|"
        r"চাকরি|চাকরির\s+খবর|আর্কাইভ|প্রচ্ছদ|হোম|অনুসন্ধান|সার্চ|মেনু|"
        r"সকল\s+খবর|জনপ্রিয়|সর্বাধিক\s+পঠিত|বিজ্ঞাপন|যোগাযোগ|আমাদের\s+সম্পর্কে|"
        r"গোপনীয়তা\s+নীতি|শর্তাবলি|অ্যাকাউন্ট|প্রোফাইল|বিজ্ঞপ্তি|নোটিফিকেশন|"
        r"সংস্কৃতি|পরিবেশ|কৃষি|আইন(?:\s+ও\s+|-)আদালত|প্রবাস|ভ্রমণ|রান্না|"
        r"ফ্যাশন|সেলিব্রিটি|টিভি|চলচ্চিত্র|গান|বই|সম্পাদকীয়|ফিচার|"
        r"বিশেষ\s+সংবাদ|আজকের\s+পত্রিকা|বিবিধ|অন্যান্য)\s*$"
    ),
    re.IGNORECASE | re.UNICODE,
)
_ARCHIVE_TAIL_RE = re.compile(
    _precompose_nuktas(
        r"^(?:\.{2,}|…+|সর্বশেষ(?:\s+খবর)?|সকল\s+খবর|খবর|সংবাদ|পত্রিকা|"
        r"নিউজ|বার্তা|আর্কাইভ|পাতা|অনলাইন|"
        r"news|latest(?:\s+news)?|archive|edition|page|online|today|home|all\s+news)$"
    ),
    re.IGNORECASE | re.UNICODE,
)
_GEO_ADMIN_SUFFIX_RE = re.compile(
    _precompose_nuktas(r"\s+(?:বিভাগ|জেলা|division|district)$"),
    re.IGNORECASE | re.UNICODE,
)
_BD_GEO_ARCHIVE_NAMES: frozenset[str] = frozenset(
    _strip_zero_width(_precompose_nuktas(unicodedata.normalize("NFC", name))).casefold()
    for name in (
        # 8 Divisions + 64 Districts (EN + common aliases)
        "bagerhat", "bandarban", "barguna", "barishal", "barisal", "bhola",
        "bogura", "bogra", "brahmanbaria", "chandpur", "chapainababganj",
        "chapainawabganj", "chattogram", "chittagong", "chuadanga", "comilla",
        "cox's bazar", "coxs bazar", "coxbazar", "cumilla", "dhaka", "dinajpur",
        "faridpur", "feni", "gaibandha", "gazipur", "gopalganj", "habiganj",
        "jamalpur", "jashore", "jessore", "jhalakathi", "jhalokati", "jhenaidah",
        "joypurhat", "khagrachhari", "khulna", "kishoreganj", "kurigram",
        "kushtia", "lakshmipur", "lalmonirhat", "madaripur", "magura",
        "manikganj", "meherpur", "moulvibazar", "munshiganj", "mymensingh",
        "naogaon", "narail", "narayanganj", "narsingdi", "natore", "netrakona",
        "netrokona", "nilphamari", "noakhali", "pabna", "panchagarh",
        "patuakhali", "pirojpur", "rajbari", "rajshahi", "rangamati", "rangpur",
        "satkhira", "shariatpur", "sherpur", "sirajganj", "sunamganj", "sylhet",
        "tangail", "thakurgaon",
        # 8 Divisions + 64 Districts (BN)
        "কক্সবাজার", "কিশোরগঞ্জ", "কুমিল্লা", "কুষ্টিয়া", "কুড়িগ্রাম",
        "খাগড়াছড়ি", "খুলনা", "গাইবান্ধা", "গাজীপুর", "গোপালগঞ্জ",
        "চট্টগ্রাম", "চাঁদপুর", "চাঁপাইনবাবগঞ্জ", "চুয়াডাঙ্গা", "জামালপুর",
        "জয়পুরহাট", "ঝালকাঠি", "ঝিনাইদহ", "টাঙ্গাইল", "ঠাকুরগাঁও", "ঢাকা",
        "দিনাজপুর", "নওগাঁ", "নড়াইল", "নরসিংদী", "নাটোর", "নারায়ণগঞ্জ",
        "নীলফামারী", "নেত্রকোণা", "নোয়াখালী", "পঞ্চগড়", "পটুয়াখালী",
        "পাবনা", "পিরোজপুর", "ফরিদপুর", "ফেনী", "বগুড়া", "বরগুনা", "বরিশাল",
        "বাগেরহাট", "বান্দরবান", "ব্রাহ্মণবাড়িয়া", "ভোলা", "মাগুরা",
        "মাদারীপুর", "মানিকগঞ্জ", "মুন্সিগঞ্জ", "মেহেরপুর", "মৌলভীবাজার",
        "ময়মনসিংহ", "যশোর", "রংপুর", "রাঙ্গামাটি", "রাজবাড়ী", "রাজশাহী",
        "লক্ষ্মীপুর", "লালমনিরহাট", "শরীয়তপুর", "শেরপুর", "সাতক্ষীরা",
        "সিরাজগঞ্জ", "সিলেট", "সুনামগঞ্জ", "হবিগঞ্জ",
    )
)


_JUNK_TITLE_RE = re.compile(
    _precompose_nuktas(
        r"(?:^\s*(?:জাতীয়|সারাদেশ|খেলা|বিনোদন|আন্তর্জাতিক|অর্থনীতি|রাজনীতি)\s*[-–—|]\s*[a-z0-9.-]+\.[a-z]{2,}\s*$|"
        r"(?:ই-?পেপার|\be-?paper\b)|"
        r"সর্বশেষ\s+খবর\s*\|\s*|"
        r"\bPage\s*:\s*\d+\b|"
        r"^\s*পত্রিকা\s+(?:20\d{2}|২০[০-৯]{2})(?:[-/]\d{1,2}[-/]\d{1,2})?\b|"
        r"^\s*(?:January|February|March|April|May|June|July|August|September|October|November|December|"
        r"Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)\.?\s+\d{1,2},?\s+20\d{2}\s*$|"
        r"^\s*\d{1,2}\s+(?:January|February|March|April|May|June|July|August|September|October|November|December)"
        r"\s*,?\s*20\d{2}\s*$|"
        r"^\s*20\d{2}[-/]\d{2}[-/]\d{2}\s*$|"
        r"(?:[-–—|:]\s*আর্কাইভ\s*$|^\s*আর্কাইভ\s*[-–—|:]|[-–—|:]\s*Archive\s*$)|"
        r"^\s*(?:Video\s+Gallery|Photo\s+Gallery|ভিডিও\s+গ্যালারি|ফটো\s+গ্যালারি)\b|"
        r"^\s*(?:Prayer\s+Timings?|নামাজের\s+সময়সূচি)\b|"
        r"^\s*(?:ইতিহাসের\s+)?এই\s+দিনে\b|"
        r"^\s*পুরোনো\s+সংখ্যা\b|"
        r"^\s*WEEKENDER\b)"
    ),
    re.IGNORECASE | re.UNICODE,
)

_ALWAYS_JUNK_TITLE_RE = re.compile(
    _precompose_nuktas(
        r"(?:^\s*(?:caption(?:\s+[0-9০-৯]+)?|country|trade|stock|politics|economy|national|bangladesh|"
        r"law\s*(?:&|and)\s*order|privacy\s+policy|affiliate\s+disclosure|"
        r"terms\s+(?:of\s+service|&\s*conditions|and\s+conditions)|contact\s+us|about\s+us|"
        r"test\s+schedule|news\s+weather|agriculture\s+news|"
        r"budget(?:-\d{4}-\d{2}|\s+\d{4}-\d{2}))\s*$|"
        r"^\s*[0-9০-৯]+\s*$|"
        r"^\s*আজকের\s+কার্টুন\b|"
        r"^\s*(?:ইতিহাসের\s+)?এই\s+দিনে\s*(?:$|[-–—|:([0-9০-৯])|"
        r"^\s*(?:business|special|national|politics|economy|sports|world|international|"
        r"entertainment|opinion|মুক্ত\s+সময়)\s*[-–—|]\s*"
        r"(?:united\s+news\s+of\s+bangladesh|amader\s+shomoy|bss|unb|prothom\s+alo|daily\s+star)\s*$|"
        r"সকল\s+খবর\s*$)"
    ),
    re.IGNORECASE | re.UNICODE,
)

_TRAILING_CMS_ID_RE = re.compile(r"\s*(?:\|\|?|::)\s*[0-9০-৯]{5,}\s*$")
_TRAILING_MEDIA_PAREN_RE = re.compile(
    r"\s*[\(\[]\s*(?:video|videos|ভিডিও|photo|photos|ছবি)\s*[\)\]]\s*$",
    re.IGNORECASE | re.UNICODE,
)
_TRAILING_SEP_RE = re.compile(
    r"(?:\s*(?:\|\|?|::|—|–)\s*|\s+-\s+|\s*:\s+|\s+:\s*)"
)
_STANDALONE_MEDIA_TAG_RE = re.compile(
    r"^(?:video|videos|ভিডিও|photo|photos|photo\s+gallery|video\s+gallery|ছবি|"
    r"live|লাইভ|breaking(?:\s+news)?|e-?paper|ইপেপার|online|অনলাইন)$",
    re.IGNORECASE | re.UNICODE,
)
_DOMAIN_FULL_RE = re.compile(
    r"^(?:www\.)?[a-z0-9-]+(?:\.[a-z0-9-]+)+$",
    re.IGNORECASE,
)
_MASTHEAD_LEADING_PREFIX_RE = re.compile(
    r"^(?:the\s+daily\s+|the\s+|daily\s+|দৈনিক\s+)",
    re.IGNORECASE | re.UNICODE,
)
_MASTHEAD_TRAILING_SUFFIX_RE = re.compile(
    r"(?:\s+(?:online|অনলাইন|news|নিউজ|bangla|বাংলা|english|tv|টিভি|bd|com)|\.(?:com|net|org|tv|news|bd))+$",
    re.IGNORECASE | re.UNICODE,
)
_PAREN_CONTENT_RE = re.compile(r"\(([^)]+)\)")

_RAW_KNOWN_MASTHEADS = (
    "prothom alo",
    "প্রথম আলো",
    "the daily star",
    "daily star",
    "দ্য ডেইলি স্টার",
    "tbs",
    "tbs news",
    "the business standard",
    "টিবিএস",
    "bdnews24",
    "bdnews24.com",
    "bdnews24 bangla",
    "বিডিনিউজ২৪",
    "বিডিনিউজ২৪ বাংলা",
    "dhaka tribune",
    "ঢাকা ট্রিবিউন",
    "jugantor",
    "যুগান্তর",
    "daily ittefaq",
    "ittefaq",
    "দৈনিক ইত্তেফাক",
    "ইত্তেফাক",
    "samakal",
    "সমকাল",
    "kaler kantho",
    "কালের কণ্ঠ",
    "the financial express",
    "financial express",
    "দ্য ফিন্যান্সিয়াল এক্সপ্রেস",
    "ফিন্যান্সিয়াল এক্সপ্রেস",
    "bbc bangla",
    "bbc news bangla",
    "bbc news বাংলা",
    "বিবিসি বাংলা",
    "bss",
    "bss news",
    "বাসস",
    "unb",
    "ইউএনবি",
    "bonik barta",
    "বণিক বার্তা",
    "new age",
    "নিউ এজ",
    "somoy news",
    "somoy tv",
    "সময় নিউজ",
    "সময় টিভি",
    "jago news 24",
    "jago news",
    "jagonews24",
    "জাগো নিউজ ২৪",
    "জাগো নিউজ",
    "জাগোনিউজ২৪",
    "sylhetview24",
    "সিলেটভিউ২৪",
    "bangla tribune",
    "বাংলা ট্রিবিউন",
    "bangladesh pratidin",
    "bd pratidin",
    "bd-pratidin",
    "বাংলাদেশ প্রতিদিন",
    "daily sun",
    "ডেইলি সান",
    "jamuna tv",
    "যমুনা টিভি",
    "channel i online",
    "channel i",
    "চ্যানেল আই অনলাইন",
    "চ্যানেল আই",
    "ekattor tv",
    "একাত্তর টিভি",
    "dhaka post",
    "ঢাকা পোস্ট",
    "desh rupantor",
    "দেশ রূপান্তর",
    "naya diganta",
    "daily naya diganta",
    "দৈনিক নয়া দিগন্ত",
    "নয়া দিগন্ত",
    "risingbd",
    "rising bd",
    "রাইজিংবিডি",
    "kalbela",
    "কালবেলা",
    "manabzamin",
    "manab zamin",
    "মানবজমিন",
)


def normalize_bangla(text: str) -> str:
    """NFC FIRST, precomposed Bangla nuktas SECOND (never NFC after!), digits untouched."""
    s = unicodedata.normalize("NFC", text)
    for decomposed, precomposed in _NUKTA_MAP:
        s = s.replace(decomposed, precomposed)
    s = _strip_zero_width(s)
    return _WS_RE.sub(" ", s).strip()


def _strip_masthead_affixes(val: str) -> str:
    """Strip common leading/trailing masthead affixes for exact publisher comparison."""
    s = _WS_RE.sub(" ", val).strip(" .,-–—|:\"'()[]")
    s = _MASTHEAD_LEADING_PREFIX_RE.sub("", s).strip()
    s = _MASTHEAD_TRAILING_SUFFIX_RE.sub("", s).strip(" .,-–—|:")
    return s


_GENERIC_SINGLE_WORD_MASTHEADS: frozenset[str] = frozenset(
    normalize_bangla(w).casefold()
    for w in (
        "সময়",
        "somoy",
        "sun",
        "star",
        "স্টার",
        "সান",
        "যমুনা",
        "jamuna",
        "একাত্তর",
        "ekattor",
        "জাগো",
        "jago",
        "rising",
        "আলো",
        "alo",
        "পোস্ট",
        "post",
        "বার্তা",
        "barta",
        "সংবাদ",
        "news",
        "টাইমস",
        "times",
        "ডেইলি",
        "daily",
        "ট্রিবিউন",
        "tribune",
    )
)


def _is_generic_single_word(key: str) -> bool:
    """Return True when a normalized key is a single generic word prone to false stripping."""
    return " " not in key and key in _GENERIC_SINGLE_WORD_MASTHEADS


_KNOWN_MASTHEAD_KEYS: frozenset[str] = frozenset(
    key
    for raw in _RAW_KNOWN_MASTHEADS
    for norm in (normalize_bangla(raw).casefold(),)
    for stripped in (_strip_masthead_affixes(norm),)
    for key in (norm, "" if _is_generic_single_word(stripped) else stripped)
    if key
)


def _build_dynamic_masthead_keys(
    outlet_name_en: str | None,
    outlet_name_bn: str | None,
    domain: str | None,
) -> tuple[set[str], set[str]]:
    """Build normalized publisher name keys and domain tokens from optional outlet hints."""
    name_keys: set[str] = set()
    domain_keys: set[str] = set()
    for raw in (outlet_name_en, outlet_name_bn):
        if raw and raw.strip():
            norm = normalize_bangla(raw).casefold()
            name_keys.add(norm)
            stripped = _strip_masthead_affixes(norm)
            if stripped and not _is_generic_single_word(stripped):
                name_keys.add(stripped)
    if domain and domain.strip():
        clean_dom = domain.strip().lower().removeprefix("www.")
        domain_keys.add(clean_dom)
        name_keys.add(clean_dom)
        root = clean_dom.split(".", 1)[0]
        if len(root) >= 4 and not _is_generic_single_word(root):
            name_keys.add(root)
            name_keys.add(root.replace("-", " "))
            name_keys.add(root.replace("-", ""))
    return name_keys, domain_keys


def _is_masthead_or_media_suffix(
    tail: str,
    *,
    extra_name_keys: set[str],
    extra_domain_keys: set[str],
    separator: str = "",
) -> bool:
    """Return True when a trailing headline segment is an outlet masthead, domain, or media tag."""
    t_norm = normalize_bangla(tail).strip(" .,-–—|:")
    if not t_norm:
        return True
    if len(t_norm) > 85:
        return False
    if _STANDALONE_MEDIA_TAG_RE.fullmatch(t_norm):
        return True

    t_low = t_norm.casefold()
    if _DOMAIN_FULL_RE.fullmatch(t_low):
        return True
    if any(dom in t_low for dom in extra_domain_keys) and len(t_norm) <= 65:
        return True

    # Never strip ": <single generic word>" (e.g. ": সময়", ": Sun", ": Star") unless it
    # matches the outlet's exact known masthead name key.
    if separator.strip() == ":" and len(t_norm.split()) == 1 and _is_generic_single_word(t_low):
        return t_low in extra_name_keys

    all_keys = _KNOWN_MASTHEAD_KEYS | extra_name_keys

    def _matches_known(candidate: str) -> bool:
        c = _WS_RE.sub(" ", candidate).strip(" .,-–—|:\"'()[]")
        if not c:
            return False
        if c in all_keys:
            return True
        if _is_generic_single_word(c):
            return False
        stripped = _strip_masthead_affixes(c)
        return bool(stripped and not _is_generic_single_word(stripped) and stripped in all_keys)

    if _matches_known(t_low):
        return True

    # Handle bilingual parenthetical mastheads like "Daily Naya Diganta (দৈনিক নয়া দিগন্ত)".
    outer = _PAREN_CONTENT_RE.sub(" ", t_low)
    outer_clean = _WS_RE.sub(" ", outer).strip()
    if outer_clean and _matches_known(outer_clean):
        return True

    for inner in _PAREN_CONTENT_RE.findall(t_low):
        if _matches_known(inner) and len(outer_clean.split()) <= 5:
            return True

    return False


def clean_headline_for_matching(
    title: str,
    *,
    outlet_name_en: str | None = None,
    outlet_name_bn: str | None = None,
    domain: str | None = None,
) -> str:
    """Normalize headline and strip trailing outlet mastheads, media tags, and CMS IDs.

    Preserves raw Bangla/ASCII digits and never mutates the original title stored for UI.
    """
    text = normalize_bangla(title)
    if not text:
        return ""

    extra_name_keys, extra_domain_keys = _build_dynamic_masthead_keys(
        outlet_name_en, outlet_name_bn, domain
    )

    for _ in range(5):
        changed = False

        # 1. Trailing CMS IDs like "|1334515" or ":: 1334515"
        m_cms = _TRAILING_CMS_ID_RE.search(text)
        if m_cms and m_cms.start() >= 6:
            text = text[: m_cms.start()].strip()
            changed = True
            continue

        # 2. Trailing parenthetical media tag like "(Video)" or "[ভিডিও]"
        m_paren = _TRAILING_MEDIA_PAREN_RE.search(text)
        if m_paren and m_paren.start() >= 6:
            text = text[: m_paren.start()].strip()
            changed = True
            continue

        # 3. Trailing masthead / domain / media tag after |, ::, :, —, –, or " - "
        matches = list(_TRAILING_SEP_RE.finditer(text))
        if matches:
            last = matches[-1]
            head = text[: last.start()].strip()
            tail = text[last.end() :].strip()
            if len(head) >= 6 and _is_masthead_or_media_suffix(
                tail,
                extra_name_keys=extra_name_keys,
                extra_domain_keys=extra_domain_keys,
                separator=last.group(0),
            ):
                text = head
                changed = True

        if not changed:
            break

    return _WS_RE.sub(" ", text).strip()


def _is_nav_chrome_line(line: str) -> bool:
    """Return True if a single line matches a known navigation/menu label."""
    stripped = line.strip(" |-–—•·›»")
    return bool(stripped and _NAV_CHROME_LINE_RE.fullmatch(stripped))


def _is_short_no_punct_line(line: str) -> bool:
    """Return True for short menu-like lines without terminal sentence punctuation."""
    stripped = line.strip()
    if not stripped or len(stripped) > 30:
        return False
    if len(stripped.split()) > 4:
        return False
    return _SENTENCE_END_RE.search(stripped) is None


def _is_opening_prose_line(line: str) -> bool:
    """Return True if a line looks like real prose rather than a ticker headline or nav item."""
    stripped = line.strip()
    if not stripped or _is_nav_chrome_line(stripped):
        return False
    return bool(len(stripped) >= 120 or _SENTENCE_END_RE.search(stripped))


def _is_takeaway_intro(line: str) -> bool:
    """Return True if a line introduces a bulleted takeaway summary box."""
    stripped = line.strip()
    return bool(
        stripped
        and not _is_nav_chrome_line(stripped)
        and _TAKEAWAY_INTRO_RE.search(stripped)
    )


def _is_mostly_nav_chrome(lines: list[str]) -> bool:
    """Return True when a sequence of lines is predominantly navigation menu chrome."""
    nonempty = [ln.strip() for ln in lines if ln.strip()]
    if len(nonempty) < 4:
        return False
    if any(_is_opening_prose_line(ln) for ln in nonempty):
        return False
    nav_hits = sum(1 for ln in nonempty if _is_nav_chrome_line(ln))
    short_hits = sum(1 for ln in nonempty if _is_short_no_punct_line(ln))
    n = len(nonempty)
    if short_hits / n >= 0.70 and (nav_hits >= 2 or nav_hits / n >= 0.50):
        return True
    if (
        nav_hits >= 1
        and short_hits == n
        and all(len(ln) <= 25 and len(ln.split()) <= 3 for ln in nonempty)
    ):
        return True
    return False


def _strip_nav_chrome_lines(raw_lines: list[str]) -> tuple[list[str], bool]:
    """Strip stacked navigation menu blocks and report whether leading nav chrome was removed."""
    lines = [ln.strip() for ln in raw_lines if ln.strip()]
    if not lines:
        return ([], False)
    if _is_mostly_nav_chrome(lines):
        return ([], True)

    is_nav_like = [_is_nav_chrome_line(ln) or _is_short_no_punct_line(ln) for ln in lines]
    is_nav_exact = [_is_nav_chrome_line(ln) for ln in lines]
    n = len(lines)
    keep = [True] * n
    stripped_leading = False

    i = 0
    while i < n:
        if not is_nav_like[i]:
            i += 1
            continue
        j = i
        while j < n and is_nav_like[j]:
            j += 1
        block_len = j - i
        exact_hits = sum(is_nav_exact[i:j])
        at_start = i == 0
        at_end = j == n
        is_nav_block = False
        if (at_start or at_end) and (
            (block_len >= 3 and exact_hits >= 2)
            or (block_len >= 2 and exact_hits == block_len)
        ):
            is_nav_block = True
        elif block_len >= 4 and exact_hits >= 2:
            is_nav_block = True
        if is_nav_block:
            for k in range(i, j):
                keep[k] = False
            if at_start:
                stripped_leading = True
        i = j

    return ([lines[idx] for idx in range(n) if keep[idx]], stripped_leading)


def _is_bare_geo_archive_title(t_norm: str) -> bool:
    """Return True for bare BD division/district names or '<geo> - <masthead/archive>' titles."""
    base = _GEO_ADMIN_SUFFIX_RE.sub("", t_norm).strip(" .,-–—|:")
    if base.casefold() in _BD_GEO_ARCHIVE_NAMES:
        return True

    matches = list(_TRAILING_SEP_RE.finditer(t_norm))
    if not matches:
        return False
    m = matches[-1]
    head = _GEO_ADMIN_SUFFIX_RE.sub("", t_norm[: m.start()].strip()).strip(" .,-–—|:")
    if head.casefold() not in _BD_GEO_ARCHIVE_NAMES:
        return False
    tail = t_norm[m.end() :].strip()
    if not tail or _ARCHIVE_TAIL_RE.fullmatch(tail):
        return True
    return _is_masthead_or_media_suffix(
        tail,
        extra_name_keys=set(),
        extra_domain_keys=set(),
        separator=m.group(0),
    )


def strip_article_boilerplate(body: str) -> str:
    """Strip scraper site headers, breaking tickers, and related-article footers.

    Preserves paragraph newlines and leaves raw Bangla/ASCII digits untouched.
    """
    if not body:
        return ""

    text = unicodedata.normalize("NFC", body)
    for decomposed, precomposed in _NUKTA_MAP:
        text = text.replace(decomposed, precomposed)
    text = _strip_zero_width(text)

    # 1. Strip Boilerpipe-style stacked nav-chrome menus before bullet-ticker check.
    lines, stripped_leading_nav = _strip_nav_chrome_lines(text.splitlines())
    if not lines:
        return ""

    # 2. Strip New Age / breaking-ticker leading '●' block only when preceded by nav chrome
    #    or short non-prose ticker header lines — preserve bulleted takeaways and opening prose.
    bullet_indices = [idx for idx, ln in enumerate(lines[:15]) if "●" in ln]
    if bullet_indices and bullet_indices[0] <= 2:
        last_bullet = bullet_indices[-1]
        leading_nonempty = [ln.strip() for ln in lines[: bullet_indices[0]] if ln.strip()]
        has_prose_or_takeaway = any(
            _is_opening_prose_line(ln) or _is_takeaway_intro(ln) for ln in leading_nonempty
        )
        is_ticker_header_before = bool(leading_nonempty) and not has_prose_or_takeaway
        if (stripped_leading_nav or is_ticker_header_before) and not has_prose_or_takeaway:
            lines = lines[last_bullet + 1 :]
    text = "\n".join(lines)

    # 3. Truncate trailing promo/related-article footers (e.g. jagonews24 promo + related list).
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

    # 4. Strip leading/inline scraper metadata lines.
    text = _LEADING_EN_PUB_RE.sub("", text)
    text = _LEADING_BN_PUB_RE.sub("", text)
    text = _EPAPER_LINE_RE.sub("", text)
    text = _BBC_META_LINE_RE.sub("", text)

    cleaned_lines = [
        _WS_RE.sub(" ", ln).strip() for ln in text.splitlines()
    ]
    return "\n".join(ln for ln in cleaned_lines if ln)


def is_junk_section_page(title: str, body: str) -> bool:
    """Return True for scraper/Google News section, e-paper, date, archive, or utility pages."""
    t_norm = normalize_bangla(title)
    b_norm = normalize_bangla(body)
    if not t_norm:
        return True
    if _ALWAYS_JUNK_TITLE_RE.search(t_norm):
        return True
    if _is_bare_geo_archive_title(t_norm):
        return True
    if b_norm:
        body_norm_lines = _strip_zero_width(_precompose_nuktas(unicodedata.normalize("NFC", body)))
        if _is_mostly_nav_chrome(body_norm_lines.splitlines()):
            return True
    if len(b_norm) < 350:
        if _JUNK_TITLE_RE.search(t_norm):
            return True
        t_clean = clean_headline_for_matching(t_norm)
        if t_clean and t_clean != t_norm and (
            _ALWAYS_JUNK_TITLE_RE.search(t_clean)
            or _JUNK_TITLE_RE.search(t_clean)
            or _is_bare_geo_archive_title(t_clean)
        ):
            return True
    return False
