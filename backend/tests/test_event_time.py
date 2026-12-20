"""Unit tests for Bangla/English Asia/Dhaka event_time extraction."""

from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from app.pipeline.event_time import (
    EventTimeResult,
    extract_event_time,
    extract_event_time_detailed,
    resolve_cluster_event_time,
)
from app.pipeline.normalize import normalize_bangla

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


# --- B1: Taka & quantity false positives ---


def test_b1_taka_amounts_do_not_match_clock_regexes() -> None:
    """Bangla Taka amounts ('২০ টাকা', '১৫ টাকায়', '২০টাকা') must not match clock times."""
    pub = datetime(2026, 11, 26, 22, 0, tzinfo=BST)

    for body in (
        "বাজারে পেঁয়াজের দাম ২০ টাকা বেড়েছে।",
        "ভোজ্যতেলের দাম ১৫ টাকায় নামিয়ে আনা হয়েছে।",
        "খুচরা বাজারে আলুর দাম ২০টাকা কমেছে।",
        "পুলিশ অভিযান চালিয়ে ৫টা গাড়ি জব্দ করেছে।",
    ):
        evt, conf = extract_event_time("বাজারদর", body, pub)
        assert conf == "fallback", f"Unexpected match for: {body}"
        assert evt == pub

    # Period word before a Taka amount must not match _BN_CLOCK_RE as a high-confidence clock time.
    res_period_taka = extract_event_time_detailed(
        "ভাড়া বৃদ্ধি", "রাতে ১০ টাকা ভাড়া বাড়ানোয় যাত্রীদের ক্ষোভ।", pub
    )
    assert res_period_taka.confidence == "medium"
    assert res_period_taka.event_time == datetime(2026, 11, 26, 21, 30, tzinfo=BST)
    assert res_period_taka.evidence == "রাতে"

    # Taka amount alongside a real time must select the real time, not 20:00.
    res = extract_event_time_detailed(
        "পরিবহন ধর্মঘট",
        "ডিজেলের দাম ২০ টাকা কমায় সকাল ৯টায় পরিবহন ধর্মঘট প্রত্যাহার করা হয়।",
        pub,
    )
    assert res.confidence == "high"
    assert res.event_time == datetime(2026, 11, 26, 9, 0, tzinfo=BST)


def test_b1_clock_does_not_swallow_following_count_as_minutes() -> None:
    """'সকাল ১০টায় ২০ জন আহত হয়' must parse as 10:00, not 10:20."""
    pub = datetime(2026, 11, 26, 14, 0, tzinfo=BST)
    evt, conf = extract_event_time(
        "সংঘর্ষ", "সকাল ১০টায় ২০ জন আহত হয়।", pub
    )
    assert conf == "high"
    assert evt == datetime(2026, 11, 26, 10, 0, tzinfo=BST)


# --- B2: Anchor word boundaries & outlet stripping ---


def test_b2_newspaper_names_and_substrings_do_not_false_trigger() -> None:
    """'ভোরের কাগজ', 'রাতারাতি', and other outlet names must not trigger anchors."""
    pub = datetime(2026, 11, 26, 18, 0, tzinfo=BST)

    for title, body in (
        ("ভোরের কাগজ প্রতিবেদন", "ভোরের কাগজের প্রতিবেদনে এ তথ্য উঠে এসেছে।"),
        ("দ্রব্যমূল্য বৃদ্ধি", "রাতারাতি পণ্যের দাম বেড়ে যাওয়ায় ক্রেতারা বিপাকে পড়েছেন।"),
        ("সকালের সময় সংবাদ", "সকালের সময় ও বাংলাদেশ প্রতিদিন এ খবর প্রকাশ করেছে।"),
    ):
        res = extract_event_time_detailed(title, body, pub)
        assert res.confidence == "fallback", f"False trigger on {title} / {body}"
        assert res.event_time == pub
        assert res.evidence is None
        assert res.span is None


def test_b2_valid_anchors_still_match_after_outlet_stripping() -> None:
    """Stripping outlet names preserves accurate offsets for genuine anchors."""
    pub = datetime(2026, 11, 26, 18, 0, tzinfo=BST)
    title = "ভোরের কাগজ"
    body = "ভোরের দিকে সাভারে সড়ক দুর্ঘটনা ঘটে।"
    res = extract_event_time_detailed(title, body, pub)

    assert res.confidence == "medium"
    assert res.event_time == datetime(2026, 11, 26, 5, 0, tzinfo=BST)
    assert res.evidence is not None
    assert res.span is not None
    combined = f"{normalize_bangla(title)}\n{normalize_bangla(body)}"
    assert combined[res.span[0] : res.span[1]] == res.evidence


# --- §2.1: Candidate collection & scoring ---


def test_scoring_lead_clock_beats_late_special_half_hour() -> None:
    """A lead 'রাত ১১টায়' with incident verb must beat paragraph-6 'দুপুর দেড়টার দিকে'."""
    pub = datetime(2026, 11, 26, 16, 0, tzinfo=BST)
    body = (
        "গতকাল রাত ১১টায় সাভারে একটি কারখানায় ভয়াবহ আগুন লাগে। "
        "খবর পেয়ে ফায়ার সার্ভিসের পাঁচটি ইউনিট ঘটনাস্থলে পৌঁছায়। "
        "স্থানীয় বাসিন্দারা জানান, আগুনের শিখা দ্রুত ছড়িয়ে পড়ে। "
        "পুলিশ এলাকাটি ঘিরে ফেলে নিরাপত্তা নিশ্চিত করে। "
        "কারখানার ভেতরে কোনো শ্রমিক আটকা ছিল না বলে জানা গেছে। "
        "পরে দুপুর দেড়টার দিকে কর্মকর্তারা ঘটনাস্থল পরিদর্শন করেন।"
    )
    res = extract_event_time_detailed("সাভারে কারখানায় আগুন", body, pub)
    assert res.confidence == "high"
    assert res.event_time == datetime(2026, 11, 25, 23, 0, tzinfo=BST)
    assert res.evidence is not None
    assert "১১টা" in res.evidence


def test_scoring_title_and_incident_verb_boost() -> None:
    """Title time with incident verb beats later non-incident reporting time."""
    pub = datetime(2026, 11, 26, 15, 0, tzinfo=BST)
    title = "রাত ৯টায় মিরপুরে অগ্নিকাণ্ড"
    body = "সকাল ১০টায় প্রেস ব্রিফিংয়ে পুলিশ কমিশনার বিস্তারিত জানান।"
    res = extract_event_time_detailed(title, body, pub)
    assert res.confidence == "high"
    assert res.event_time == datetime(2026, 11, 25, 21, 0, tzinfo=BST)


def test_scoring_penalizes_future_and_scheduling_cues() -> None:
    """Future scheduled times lose to actual incidents, and solo future times fall back."""
    pub = datetime(2026, 11, 26, 14, 0, tzinfo=BST)

    # Compound sentence: past incident vs future investigation
    res_both = extract_event_time_detailed(
        "কারখানায় আগুন",
        "গতকাল রাত ৯টায় আগুন লাগে এবং আগামীকাল সকাল ১০টায় তদন্ত শুরু হবে।",
        pub,
    )
    assert res_both.confidence == "high"
    assert res_both.event_time == datetime(2026, 11, 25, 21, 0, tzinfo=BST)

    # Future-only Bangla announcement -> fallback (must not roll back to yesterday!)
    res_bn_fut = extract_event_time_detailed(
        "মানববন্ধন",
        "আগামীকাল সকাল ১০টায় জাতীয় প্রেস ক্লাবের সামনে মানববন্ধন অনুষ্ঠিত হবে।",
        pub,
    )
    assert res_bn_fut.confidence == "fallback"
    assert res_bn_fut.event_time == pub

    # Future-only English scheduled event -> fallback
    res_en_fut = extract_event_time_detailed(
        "Seminar scheduled",
        "The annual summit will be held at 10:00 AM tomorrow in Dhaka.",
        pub,
    )
    assert res_en_fut.confidence == "fallback"
    assert res_en_fut.event_time == pub


# --- §2.2: Date extraction ---


def test_date_bangla_weekdays() -> None:
    """Resolve Bangla weekdays like 'গত বৃহস্পতিবার' relative to published_bst."""
    # 2026-11-28 is a Saturday (weekday=5); Thursday is 2026-11-26 (weekday=3).
    pub_sat = datetime(2026, 11, 28, 10, 0, tzinfo=BST)

    res_date_only = extract_event_time_detailed(
        "হত্যাকাণ্ড",
        "গত বৃহস্পতিবার গাজীপুরে এ হত্যাকাণ্ড ঘটে।",
        pub_sat,
    )
    assert res_date_only.confidence == "medium"
    assert res_date_only.event_time.date() == datetime(2026, 11, 26).date()

    res_with_clock = extract_event_time_detailed(
        "দুর্ঘটনা",
        "গত বৃহস্পতিবার রাত ১১টায় মহাসড়কে দুর্ঘটনা ঘটে।",
        pub_sat,
    )
    assert res_with_clock.confidence == "high"
    assert res_with_clock.event_time == datetime(2026, 11, 26, 23, 0, tzinfo=BST)

    # When published on Thursday itself, "গত বৃহস্পতিবার" resolves to 7 days earlier.
    pub_thu = datetime(2026, 11, 26, 10, 0, tzinfo=BST)
    res_last_thu = extract_event_time_detailed(
        "অভিযান",
        "গত বৃহস্পতিবার এ অভিযান চালানো হয়।",
        pub_thu,
    )
    assert res_last_thu.confidence == "medium"
    assert res_last_thu.event_time.date() == datetime(2026, 11, 19).date()


def test_date_gregorian_months_bangla_and_english_digits() -> None:
    """Resolve Bangla & English month names with Bangla/ASCII digits."""
    pub = datetime(2026, 11, 28, 12, 0, tzinfo=BST)

    res_bn = extract_event_time_detailed(
        "অগ্নিকাণ্ড",
        "গত ২৬ নভেম্বর সকাল সাড়ে ৮টার দিকে কারখানায় আগুন লাগে।",
        pub,
    )
    assert res_bn.confidence == "high"
    assert res_bn.event_time == datetime(2026, 11, 26, 8, 30, tzinfo=BST)
    assert res_bn.evidence is not None
    assert "২৬ নভেম্বর" in res_bn.evidence

    res_bn_only = extract_event_time_detailed(
        "প্রতিবেদন",
        "২৪ নভেম্বরের সংঘর্ষে তিনজন আহত হন।",
        pub,
    )
    assert res_bn_only.confidence == "medium"
    assert res_bn_only.event_time.date() == datetime(2026, 11, 24).date()

    res_en = extract_event_time_detailed(
        "Factory fire",
        "The fire broke out on Nov 24 at 8:30 pm in Narayanganj.",
        pub,
    )
    assert res_en.confidence == "high"
    assert res_en.event_time == datetime(2026, 11, 24, 20, 30, tzinfo=BST)

    # Year-boundary wrap: article published Jan 2, 2026 mentioning 28 December -> Dec 28, 2025.
    pub_jan = datetime(2026, 1, 2, 9, 0, tzinfo=BST)
    res_wrap = extract_event_time_detailed(
        "দুর্ঘটনা",
        "২৮ ডিসেম্বর এ দুর্ঘটনা ঘটে।",
        pub_jan,
    )
    assert res_wrap.confidence == "medium"
    assert res_wrap.event_time.date() == datetime(2025, 12, 28).date()


def test_date_bangla_calendar_months() -> None:
    """Convert Revised Bangladesh Bangla Calendar dates (e.g. '১১ অগ্রহায়ণ')."""
    pub = datetime(2026, 11, 28, 12, 0, tzinfo=BST)

    # Ogrohayon 1 = Nov 16 -> 11 Ogrohayon = Nov 26.
    res_ogro = extract_event_time_detailed(
        "গ্রামীণ মেলা",
        "১১ অগ্রহায়ণ সকালে এ সংঘর্ষ ঘটে।",
        pub,
    )
    assert res_ogro.confidence == "medium"
    assert res_ogro.event_time == datetime(2026, 11, 26, 9, 0, tzinfo=BST)

    # Boishakh 1 = Apr 14 (পহেলা বৈশাখ)
    pub_apr = datetime(2026, 4, 16, 10, 0, tzinfo=BST)
    res_boi = extract_event_time_detailed(
        "উৎসব",
        "পহেলা বৈশাখ দুপুরে এ ঘটনা ঘটে।",
        pub_apr,
    )
    assert res_boi.confidence == "medium"
    assert res_boi.event_time == datetime(2026, 4, 14, 13, 0, tzinfo=BST)

    # Explicit Bangabda year: ১১ অগ্রহায়ণ ১৪৩৩ -> 2026-11-26
    res_yr = extract_event_time_detailed(
        "ঘটনা",
        "১১ অগ্রহায়ণ ১৪৩৩ তারিখে এ ঘটনা ঘটে।",
        pub,
    )
    assert res_yr.confidence == "medium"
    assert res_yr.event_time.date() == datetime(2026, 11, 26).date()


def test_date_relative_days_and_hours() -> None:
    """Resolve পরশু, দুই দিন আগে, ২ ঘণ্টা আগে, and English equivalents."""
    pub = datetime(2026, 11, 26, 15, 0, tzinfo=BST)

    res_porshu = extract_event_time_detailed(
        "চুরি", "পরশু রাতে চুরির ঘটনা ঘটে।", pub
    )
    assert res_porshu.confidence == "medium"
    assert res_porshu.event_time == datetime(2026, 11, 24, 21, 30, tzinfo=BST)

    res_two_days = extract_event_time_detailed(
        "হামলা", "দুই দিন আগে এ হামলা ঘটে।", pub
    )
    assert res_two_days.confidence == "medium"
    assert res_two_days.event_time.date() == datetime(2026, 11, 24).date()

    res_hours = extract_event_time_detailed(
        "উদ্ধার", "২ ঘণ্টা আগে মরদেহ উদ্ধার করা হয়।", pub
    )
    assert res_hours.confidence == "medium"
    assert res_hours.event_time == datetime(2026, 11, 26, 13, 0, tzinfo=BST)

    res_en_days = extract_event_time_detailed(
        "Robbery", "The robbery occurred 3 days ago in Gazipur.", pub
    )
    assert res_en_days.confidence == "medium"
    assert res_en_days.event_time.date() == datetime(2026, 11, 23).date()


# --- §2.3 & §2.5: Structured EventTimeResult & snippet confidence cap ---


def test_detailed_result_span_and_snippet_confidence_cap() -> None:
    """Verify EventTimeResult fields, span accuracy, and snippet confidence cap."""
    pub = datetime(2026, 11, 26, 12, 0, tzinfo=BST)
    title = "সাভারে দুর্ঘটনা"
    body = "সকাল ৮টা ৩০ মিনিটে বাস উল্টে যায়।"

    full_res = extract_event_time_detailed(title, body, pub, body_quality="full")
    assert isinstance(full_res, EventTimeResult)
    assert full_res.confidence == "high"
    assert full_res.event_time == datetime(2026, 11, 26, 8, 30, tzinfo=BST)
    assert full_res.evidence == "সকাল ৮টা ৩০ মিনিটে"
    assert full_res.span is not None
    combined = f"{normalize_bangla(title)}\n{normalize_bangla(body)}"
    assert combined[full_res.span[0] : full_res.span[1]] == full_res.evidence

    # Snippet-only articles must cap "high" at "medium".
    snip_res = extract_event_time_detailed(title, body, pub, body_quality="snippet")
    assert snip_res.confidence == "medium"
    assert snip_res.event_time == full_res.event_time
    assert snip_res.evidence == full_res.evidence
    assert snip_res.span == full_res.span

    # Snippet fallback remains "fallback".
    snip_fb = extract_event_time_detailed(
        "বিবৃতি", "এক বিবৃতিতে এ তথ্য জানানো হয়।", pub, body_quality="snippet"
    )
    assert snip_fb.confidence == "fallback"
    assert snip_fb.evidence is None
    assert snip_fb.span is None


# --- §2.4: Cluster-level consensus ---


def test_resolve_cluster_event_time_highest_confidence_wins() -> None:
    """Highest confidence beats lower confidence regardless of outlet count."""
    t_med_1 = datetime(2026, 11, 26, 9, 0, tzinfo=BST)
    t_med_2 = datetime(2026, 11, 26, 9, 0, tzinfo=BST)
    t_high = datetime(2026, 11, 26, 8, 30, tzinfo=BST)

    dt, conf, ev = resolve_cluster_event_time(
        [
            (t_med_1, "medium", "সকালে", "outlet-a"),
            (t_med_2, "medium", "সকালে", "outlet-b"),
            (t_high, "high", "সকাল সাড়ে ৮টায়", "outlet-c"),
        ]
    )
    assert dt == t_high
    assert conf == "high"
    assert ev == "সকাল সাড়ে ৮টায়"


def test_resolve_cluster_event_time_consensus_beats_single_outlier() -> None:
    """Among equal confidence, earliest agreed by >=2 distinct outlets (±30m) beats outlier."""
    t_outlier = datetime(2026, 11, 26, 4, 0, tzinfo=BST)
    t_agree_1 = datetime(2026, 11, 26, 8, 30, tzinfo=BST)
    t_agree_2 = datetime(2026, 11, 26, 8, 50, tzinfo=BST)

    # Even if outlier outlet appears twice, it is only 1 distinct outlet!
    dt, conf, ev = resolve_cluster_event_time(
        [
            (t_outlier, "high", "ভোর ৪টায়", "outlet-a"),
            (datetime(2026, 11, 26, 4, 10, tzinfo=BST), "high", "ভোর ৪টা ১০", "outlet-a"),
            (t_agree_2, "high", "সকাল ৮টা ৫০", "outlet-c"),
            (t_agree_1, "high", "সকাল সাড়ে ৮টায়", "outlet-b"),
        ]
    )
    assert dt == t_agree_1
    assert conf == "high"
    assert ev == "সকাল সাড়ে ৮টায়"


def test_resolve_cluster_event_time_no_consensus_falls_back_to_earliest() -> None:
    """Without >=2 distinct outlets within ±30 min, return earliest highest-confidence time."""
    t_early_utc = datetime(2026, 11, 26, 2, 0, tzinfo=UTC)  # 08:00 BST
    t_late_bst = datetime(2026, 11, 26, 11, 0, tzinfo=BST)

    dt, conf, ev = resolve_cluster_event_time(
        [
            (t_late_bst, "high", "সকাল ১১টায়", "outlet-b"),
            (t_early_utc, "high", "8:00 AM", "outlet-a"),
        ]
    )
    assert dt == datetime(2026, 11, 26, 8, 0, tzinfo=BST)
    assert dt.tzinfo == BST
    assert conf == "high"
    assert ev == "8:00 AM"


def test_resolve_cluster_event_time_empty_raises() -> None:
    """Empty candidate sequence raises ValueError."""
    with pytest.raises(ValueError):
        resolve_cluster_event_time([])


# --- Real-data calibration regression tests ---


def test_boilerplate_publish_header_and_footer_masked() -> None:
    """Published header & jagonews24 footer timestamps must not cause FPs."""
    pub = datetime(2026, 12, 5, 16, 0, tzinfo=BST)

    # bdnews24-en style header must not override the real 1:30 pm event time.
    res_en = extract_event_time_detailed(
        "PM inaugurates flyover",
        "Published : 05 Dec 2026, 03:49 PM\nThe flyover collapse occurred at 1:30 pm.",
        pub,
    )
    assert res_en.confidence == "high"
    assert res_en.event_time == datetime(2026, 12, 5, 13, 30, tzinfo=BST)

    # Pure policy story with Published header -> fallback (not high FP).
    res_fp = extract_event_time_detailed(
        "Policy statement",
        "Published : 05 Dec 2026, 03:12 PM\nOfficial comments on national security.",
        pub,
    )
    assert res_fp.confidence == "fallback"

    # jagonews24 footer promo + timestamp must be masked completely.
    res_jago = extract_event_time_detailed(
        "ভূমি রেকর্ড নিয়ে প্রতিমন্ত্রীর বক্তব্য",
        (
            "প্রতিমন্ত্রী বলেন, নির্ভুল ভূমি রেকর্ড প্রয়োজন।\n"
            "পাঠকপ্রিয় অনলাইন নিউজ পোর্টাল জাগোনিউজ২৪.কমে লিখতে পারেন আপনিও।\n"
            "প্রকাশিত: ৫ ডিসেম্বর ২০২৬ | ৩:২২ পিএম\n"
            "অন্য একটি ঘটনার খবর।"
        ),
        pub,
    )
    assert res_jago.confidence == "fallback"


def test_bangla_pm_and_bare_weekday_suppression_and_same_day_rollover() -> None:
    """Test Bangla পিএম, bare weekday without incident verb -> fallback, and same-day Sat 9am."""
    pub = datetime(2026, 12, 5, 16, 0, tzinfo=BST)
    res_pm = extract_event_time_detailed(
        "অগ্নিকাণ্ড", "বিকেল ৩:২২ পিএম আগুন লাগে।", pub
    )
    assert res_pm.confidence == "high"
    assert res_pm.event_time == datetime(2026, 12, 5, 15, 22, tzinfo=BST)

    # Bare weekday in speech/statement without incident verb -> fallback.
    res_speech = extract_event_time_detailed(
        "পোশাক সরবরাহে বিঘ্ন হবে না, ক্রেতাদের আশ্বস্ত করলেন বাণিজ্যমন্ত্রী",
        "শনিবার এক অনুষ্ঠানে বাণিজ্যমন্ত্রী এ কথা বলেন।",
        pub,
    )
    assert res_speech.confidence == "fallback"

    # Early morning Saturday article mentioning "শনিবার সকাল ৯টা" (future scheduled outage +8.5h):
    # hard-news no-future guard must NOT emit a future same-day weekday as confidence="high".
    pub_early_sat = datetime(2026, 12, 5, 0, 26, tzinfo=BST)
    res_sat = extract_event_time_detailed(
        "শনিবার ৪ ঘণ্টা বিদ্যুৎ থাকবে না যেসব এলাকায়",
        "শনিবার সকাল ৯টা থেকে দুপুর ১টা পর্যন্ত বিদ্যুৎ সরবরাহ বন্ধ থাকবে।",
        pub_early_sat,
    )
    assert res_sat.confidence == "fallback"
    assert res_sat.event_time <= pub_early_sat + timedelta(minutes=15)


def test_batch2_event_time_calibration_regressions() -> None:
    """Guard against bare header timestamps, 10:00ta substring, midnight rollback, & forecasts."""
    pub = datetime(2026, 12, 4, 17, 45, tzinfo=BST)

    # Bare leading English timestamp in body header must be masked.
    res_hdr = extract_event_time_detailed(
        "দ্রুত ফিরলেন তানভির",
        "05 Dec 2026, 12:55 AM\nস্পোর্টস ডেস্ক প্রতিবেদক ম্যাচের গল্প লিখেছেন।",
        datetime(2026, 12, 5, 1, 0, tzinfo=BST),
    )
    assert res_hdr.confidence == "fallback"

    # "১০:০০টা থেকে" must not match trailing "০০টা থেকে" as 00:00.
    res_zero = extract_event_time_detailed(
        "কিআ মিটিং",
        "১০:০০টা থেকে অনুষ্ঠান শুরু হবে।",
        pub,
    )
    assert res_zero.confidence == "fallback"

    # "গত রাত সাড়ে ১২টার দিকে" published at 5:45 PM Dec 4 -> 00:30 on Dec 4 (same date!).
    res_mid = extract_event_time_detailed(
        "পাবনায় জরিমানা",
        "গত রাত সাড়ে ১২টার দিকে অভিযান চালিয়ে জরিমানা করা হয়।",
        pub,
    )
    assert res_mid.confidence == "high"
    assert res_mid.event_time == datetime(2026, 12, 4, 0, 30, tzinfo=BST)

    # Bare weekday even with incident verb elsewhere -> fallback (keep for anchoring clocks only).
    res_wd = extract_event_time_detailed(
        "At least 62 killed in Indonesia's Papua riots since Tuesday, police say",
        "Violent clashes continued in the province since Tuesday according to police.",
        pub,
    )
    assert res_wd.confidence == "fallback"

    # Weather forecast bulletin timestamp -> fallback.
    res_bmd = extract_event_time_detailed(
        "BMD predicts rains across Bangladesh",
        "Met office forecast valid for 24 hours from 9:00am today predicts light rain.",
        pub,
    )
    assert res_bmd.confidence == "fallback"


def test_event_time_blocks_same_day_future_weekday_and_fixes_midnight_and_pm_clocks() -> None:
    """Enforce hard-news +15m guard, 'গতকাল রাত ১২টা' -> D 00:00, and afternoon bare clocks."""
    pub = datetime(2026, 12, 16, 9, 0, tzinfo=BST)  # Wednesday 09:00 BST
    res = extract_event_time_detailed("বুধবার রাত ৮টায় সমাবেশ", "", pub)
    assert res.confidence == "fallback"
    assert res.event_time <= pub + timedelta(minutes=15)

    res_mid = extract_event_time_detailed("গতকাল রাত ১২টায় আগুন লাগে", "", pub)
    assert res_mid.confidence == "high"
    assert res_mid.event_time == datetime(2026, 12, 16, 0, 0, tzinfo=BST)
    assert res_mid.event_time.astimezone(BST).date() == date(2026, 12, 16)

    # Unanchored bare clocks resolve to afternoon when published_bst.hour >= 13.
    pub_pm = datetime(2026, 12, 16, 16, 0, tzinfo=BST)
    res_der = extract_event_time_detailed("দুর্ঘটনা", "দেড়টার দিকে বাস উল্টে যায়।", pub_pm)
    assert res_der.confidence == "high"
    assert (res_der.event_time.hour, res_der.event_time.minute) == (13, 30)

    res_three = extract_event_time_detailed("সংঘর্ষ", "৩টার দিকে সংঘর্ষ শুরু হয়।", pub_pm)
    assert res_three.confidence == "high"
    assert (res_three.event_time.hour, res_three.event_time.minute) == (15, 0)

    # Morning publication keeps bare "দেড়টা" in AM.
    res_der_am = extract_event_time_detailed("দুর্ঘটনা", "দেড়টার দিকে বাস উল্টে যায়।", pub)
    assert res_der_am.confidence == "high"
    assert (res_der_am.event_time.hour, res_der_am.event_time.minute) == (1, 30)


def test_bullet_masking_restricted_to_top_three_body_lines() -> None:
    """Only leading '●' tickers starting at body line index <= 2 are masked."""
    pub = datetime(2026, 12, 16, 12, 0, tzinfo=BST)

    # Leading ticker at body line 0 must be masked.
    res_ticker = extract_event_time_detailed(
        "Policy note",
        "● Breaking alert at 8:00 AM\nOfficials discussed policy guidelines.",
        pub,
    )
    assert res_ticker.confidence == "fallback"

    # Bullet takeaway starting at body line 3 (index 3 > 2) must NOT be masked.
    res_deep = extract_event_time_detailed(
        "Factory fire",
        (
            "Firefighters rushed to the scene.\n"
            "Local residents helped evacuate workers.\n"
            "Police cordoned off the area.\n"
            "● Fire broke out at 8:15 AM in the warehouse."
        ),
        pub,
    )
    assert res_deep.confidence == "high"
    assert res_deep.event_time == datetime(2026, 12, 16, 8, 15, tzinfo=BST)


def test_mdy_and_bangla_publish_header_masking() -> None:
    """Mask English MDY and comma-separated/MDY Bangla publish headers without hurting prose."""
    pub = datetime(2026, 12, 5, 16, 0, tzinfo=BST)

    res_en_mdy = extract_event_time_detailed(
        "Policy statement",
        "Published: Dec 05, 2026, 03:49 PM\nOfficial comments on national security.",
        pub,
    )
    assert res_en_mdy.confidence == "fallback"

    res_bn_comma = extract_event_time_detailed(
        "নীতিমালা নিয়ে আলোচনা",
        "প্রকাশিত: ৫ ডিসেম্বর ২০২৬, ৩:২২ পিএম\nকর্মকর্তারা নতুন নির্দেশনা দেন।",
        pub,
    )
    assert res_bn_comma.confidence == "fallback"

    res_bn_mdy = extract_event_time_detailed(
        "নীতিমালা নিয়ে আলোচনা",
        "প্রকাশ: ডিসেম্বর ৫, ২০২৬, ৩:২২ পিএম\nকর্মকর্তারা নতুন নির্দেশনা দেন।",
        pub,
    )
    assert res_bn_mdy.confidence == "fallback"

    # Real event timestamp embedded in prose (not leading bare header) must survive.
    res_prose = extract_event_time_detailed(
        "Warehouse fire",
        "The attack happened on Dec 5, 2026, 10:00 AM near the port.",
        pub,
    )
    assert res_prose.confidence == "high"
    assert res_prose.event_time == datetime(2026, 12, 5, 10, 0, tzinfo=BST)


def test_falgun_leap_year_and_bangla_month_with_gregorian_year() -> None:
    """Compute Falgun 29 vs 30 dynamically and parse Bangla month + Gregorian year."""
    pub_2026 = datetime(2026, 3, 20, 12, 0, tzinfo=BST)

    # 2026 (1432 BS) is non-leap: Falgun has 29 days only.
    res_29_2026 = extract_event_time_detailed(
        "ঘটনা", "২৯ ফাল্গুন ২০২৬ সকালে আগুন লাগে।", pub_2026
    )
    assert res_29_2026.confidence == "medium"
    assert res_29_2026.event_time.date() == date(2026, 3, 14)

    res_30_1432 = extract_event_time_detailed(
        "ঘটনা", "৩০ ফাল্গুন ১৪৩২ তারিখে দুর্ঘটনা ঘটে।", pub_2026
    )
    assert res_30_1432.confidence == "fallback"

    res_30_2026 = extract_event_time_detailed(
        "ঘটনা", "৩০ ফাল্গুন ২০২৬ তারিখে দুর্ঘটনা ঘটে।", pub_2026
    )
    assert res_30_2026.confidence == "fallback"

    # 2024 (1430 BS) is leap: Falgun has 30 days (30 Falgun = 2024-03-14).
    pub_2024 = datetime(2024, 3, 20, 12, 0, tzinfo=BST)
    res_30_1430 = extract_event_time_detailed(
        "ঘটনা", "৩০ ফাল্গুন ১৪৩০ তারিখে দুর্ঘটনা ঘটে।", pub_2024
    )
    assert res_30_1430.confidence == "medium"
    assert res_30_1430.event_time.date() == date(2024, 3, 14)

    res_30_2024 = extract_event_time_detailed(
        "ঘটনা", "৩০ ফাল্গুন ২০২৪ তারিখে দুর্ঘটনা ঘটে।", pub_2024
    )
    assert res_30_2024.confidence == "medium"
    assert res_30_2024.event_time.date() == date(2024, 3, 14)

    # Bangla calendar month paired with explicit Gregorian year.
    pub_nov = datetime(2026, 11, 28, 12, 0, tzinfo=BST)
    res_greg_yr = extract_event_time_detailed(
        "ঘটনা", "১১ অগ্রহায়ণ ২০২৬ তারিখে সংঘর্ষ ঘটে।", pub_nov
    )
    assert res_greg_yr.confidence == "medium"
    assert res_greg_yr.event_time.date() == date(2026, 11, 26)


def test_resolve_cluster_event_time_modal_consensus_and_full_body_priority() -> None:
    """Largest agreeing modal cluster wins; ties and reps prefer full-body over snippet."""
    # 3 distinct outlets near 09:00 beat an earlier 2-outlet pair near 06:00.
    dt, conf, ev = resolve_cluster_event_time(
        [
            (datetime(2026, 12, 16, 6, 0, tzinfo=BST), "high", "ভোর ৬টায়", "outlet-a", "full"),
            (datetime(2026, 12, 16, 6, 10, tzinfo=BST), "high", "ভোর ৬টা ১০", "outlet-b", "full"),
            (datetime(2026, 12, 16, 9, 0, tzinfo=BST), "high", "সকাল ৯টায়", "outlet-c", "full"),
            (datetime(2026, 12, 16, 9, 15, tzinfo=BST), "high", "সকাল ৯টা ১৫", "outlet-d", "full"),
            (datetime(2026, 12, 16, 9, 20, tzinfo=BST), "high", "সকাল ৯টা ২০", "outlet-e", "snippet"),
        ]
    )
    assert dt == datetime(2026, 12, 16, 9, 0, tzinfo=BST)
    assert conf == "high"
    assert ev == "সকাল ৯টায়"

    # Tie (2 vs 2): full-body modal cluster beats snippet-only modal cluster.
    dt2, conf2, ev2 = resolve_cluster_event_time(
        [
            (datetime(2026, 12, 16, 6, 0, tzinfo=BST), "high", "ভোর ৬টায়", "outlet-a", "snippet"),
            (datetime(2026, 12, 16, 6, 5, tzinfo=BST), "high", "ভোর ৬টা ৫", "outlet-b", "snippet"),
            (datetime(2026, 12, 16, 9, 0, tzinfo=BST), "high", "সকাল ৯টায়", "outlet-c", "full"),
            (datetime(2026, 12, 16, 9, 10, tzinfo=BST), "high", "সকাল ৯টা ১০", "outlet-d", "full"),
        ]
    )
    assert dt2 == datetime(2026, 12, 16, 9, 0, tzinfo=BST)
    assert conf2 == "high"
    assert ev2 == "সকাল ৯টায়"

    # Inside one agreeing cluster, full-body representative beats earlier snippet.
    dt3, _, ev3 = resolve_cluster_event_time(
        [
            (datetime(2026, 12, 16, 8, 30, tzinfo=BST), "high", "সকাল ৮টা ৩০", "outlet-a", "snippet"),
            (datetime(2026, 12, 16, 8, 45, tzinfo=BST), "high", "সকাল ৮টা ৪৫", "outlet-b", "full"),
        ]
    )
    assert dt3 == datetime(2026, 12, 16, 8, 45, tzinfo=BST)
    assert ev3 == "সকাল ৮টা ৪৫"

