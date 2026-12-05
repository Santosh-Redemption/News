"""Unit tests for Bangla/English Asia/Dhaka event_time extraction."""

from datetime import datetime
from zoneinfo import ZoneInfo

from app.pipeline.event_time import extract_event_time

BST = ZoneInfo("Asia/Dhaka")


def test_bangla_fractional_morning_and_raw_text_immutability() -> None:
    """Extract 'সকাল সাড়ে ৮টার দিকে' as 08:30+06:00 without mutating raw strings."""
    pub = datetime(2026, 11, 26, 9, 5, tzinfo=BST)
    raw_title = "যমুনা সেতুতে ১৪ কিলোমিটার যানজট"
    raw_body = "সকাল সাড়ে ৮টার দিকে ট্রাক বিকল হয়ে ১৪ কিলোমিটার যানজট সৃষ্টি হয়।"

    evt, conf = extract_event_time(raw_title, raw_body, pub)
    assert conf == "high"
    assert evt == datetime(2026, 11, 26, 8, 30, tzinfo=BST)
    assert evt.tzinfo == BST
    # Raw Bangla digits must remain untouched
    assert "৮" in raw_body
    assert "১৪" in raw_body


def test_bangla_fractional_modifiers_and_period_anchors() -> None:
    """Verify সোয়া, পৌনে, দেড়টা, আড়াইটা, and 12h period anchor adjustments."""
    pub = datetime(2026, 11, 26, 20, 0, tzinfo=BST)

    evt_soya, conf1 = extract_event_time(
        "খবর", "বিকাল সোয়া ৪টায় সড়ক অবরোধ শুরু হয়।", pub
    )
    assert conf1 == "high"
    assert (evt_soya.hour, evt_soya.minute) == (16, 15)

    evt_poune, conf2 = extract_event_time(
        "খবর", "সন্ধ্যা পৌনে ৭টার দিকে সমাবেশ শেষ হয়।", pub
    )
    assert conf2 == "high"
    assert (evt_poune.hour, evt_poune.minute) == (18, 45)

    evt_der, conf3 = extract_event_time(
        "খবর", "দুপুর দেড়টার দিকে আগুন নিয়ন্ত্রণে আসে।", pub
    )
    assert conf3 == "high"
    assert (evt_der.hour, evt_der.minute) == (13, 30)

    evt_arhai, conf4 = extract_event_time(
        "খবর", "বিকাল আড়াইটায় মানববন্ধন হয়।", pub
    )
    assert conf4 == "high"
    assert (evt_arhai.hour, evt_arhai.minute) == (14, 30)


def test_nighttime_future_rollback() -> None:
    """When published at 01:30 BST and text says 'রাত ১১টায়', roll back 1 day."""
    pub = datetime(2026, 11, 26, 1, 30, tzinfo=BST)
    evt, conf = extract_event_time(
        "মহাসড়কে দুর্ঘটনা",
        "রাত ১১টায় এ দুর্ঘটনা ঘটে বলে পুলিশ জানিয়েছে।",
        pub,
    )
    assert conf == "high"
    assert evt == datetime(2026, 11, 25, 23, 0, tzinfo=BST)


def test_rat_12_maps_to_midnight_and_english_time() -> None:
    """Verify 'রাত ১২টা' -> 00:00 and English AM/PM parsing."""
    pub = datetime(2026, 11, 26, 8, 0, tzinfo=BST)
    evt_mid, conf_mid = extract_event_time(
        "ঘটনা", "রাত ১২টায় অভিযান শুরু হয়।", pub
    )
    assert conf_mid == "high"
    assert evt_mid == datetime(2026, 11, 26, 0, 0, tzinfo=BST)

    evt_en, conf_en = extract_event_time(
        "Traffic halt at Farmgate",
        "Metro rail operations stalled around 7:15 AM due to a technical glitch.",
        pub,
    )
    assert conf_en == "high"
    assert evt_en == datetime(2026, 11, 26, 7, 15, tzinfo=BST)


def test_anchor_only_medium_and_fallback_to_published_time() -> None:
    """Anchor-only returns 'medium', and unstated time falls back to published_time."""
    pub = datetime(2026, 11, 26, 18, 0, tzinfo=BST)

    evt_med, conf_med = extract_event_time(
        "সমাবেশ", "সকালে শহরে বিক্ষোভ মিছিল হয়েছে।", pub
    )
    assert conf_med == "medium"
    assert evt_med == datetime(2026, 11, 26, 9, 0, tzinfo=BST)

    evt_fb, conf_fb = extract_event_time(
        "অর্থনৈতিক প্রবৃদ্ধি",
        "বাংলাদেশ ব্যাংক নতুন প্রতিবেদন প্রকাশ করেছে।",
        pub,
    )
    assert conf_fb == "fallback"
    assert evt_fb == pub
