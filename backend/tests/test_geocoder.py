"""Unit tests for Bangla/English hierarchical geocoder."""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, call, patch
from uuid import UUID

import pytest
from shapely.geometry import Point

import app.pipeline.geocoder as geocoder_mod
from app.pipeline.geocoder import (
    GeoGazetteer,
    LazyTransformerLocationNer,
    NullLocationNer,
    _AhoCorasickAutomaton,
    _PurePythonAhoCorasickAutomaton,
    strip_institutional_phrases,
)


@pytest.fixture(scope="module")
def gazetteer() -> GeoGazetteer:
    """Load canonical geo_codes.json and landmarks_seed.json without DB."""
    return GeoGazetteer.from_json()


def test_decomposed_vs_precomposed_bangla_matching(gazetteer: GeoGazetteer) -> None:
    """Match Brahmanbaria and Narayanganj regardless of NFC/nukta decomposition."""
    # Decomposed য+় (\u09af\u09bc) and ড+় (\u09a1\u09bc)
    decomposed_bbaria = "ব্রাহ্মণবাড়িয়া".replace("ড়", "ড\u09bc").replace("য়", "য\u09bc")
    res_bbaria = gazetteer.geocode(
        f"{decomposed_bbaria} জেলায় সড়ক অবরোধ",
        f"{decomposed_bbaria} শহরের প্রধান সড়কে যানবাহন চলাচল বন্ধ রয়েছে।",
    )
    assert res_bbaria.location_precision == "District-wide"
    assert res_bbaria.district_id == "BD2012"
    assert res_bbaria.coordinates is not None

    # Narayanganj with decomposed য+়
    decomposed_nray = "নারায়ণগঞ্জ".replace("য়", "য\u09bc")
    res_nray = gazetteer.geocode(
        f"{decomposed_nray}ে শিল্পাঞ্চলে বিদ্যুৎ বিভ্রাট",
        f"{decomposed_nray} জেলার কারখানাগুলোয় উৎপাদন ব্যাহত।",
    )
    assert res_nray.district_id == "BD3067"
    assert res_nray.coordinates is not None


def test_bangla_suffix_stripping_and_exonym_mapping(gazetteer: GeoGazetteer) -> None:
    """Strip inflections (-গুলোর, -ের, -ে, -য়) and map English exonyms."""
    res_comp = gazetteer.geocode(
        "সিলেটের কোম্পানীগঞ্জে পাথর কোয়ারি ধস",
        "সিলেট জেলার কোম্পানীগঞ্জে আজ সকালে দুর্ঘটনা ঘটে।",
    )
    assert res_comp.location_precision == "Upazila"
    assert res_comp.district_id == "BD6091"
    assert res_comp.upazila_id == "BD60910027"

    res_ctg = gazetteer.geocode(
        "চট্টগ্রামের বাণিজ্যিক এলাকায় জলাবদ্ধতা",
        "চট্টগ্রামের বিভিন্ন সড়কে পানি জমেছে।",
    )
    assert res_ctg.location_precision == "District-wide"
    assert res_ctg.district_id == "BD2015"

    res_exonym = gazetteer.geocode(
        "Heavy rain causes waterlogging in Chittagong",
        "Low-lying areas in Chittagong went under water this morning.",
        language="en",
    )
    assert res_exonym.district_id == "BD2015"
    assert res_exonym.location_precision == "District-wide"


def test_duplicate_upazila_disambiguation_kaliganj(gazetteer: GeoGazetteer) -> None:
    """Disambiguate Kaliganj between Gazipur (BD30330034) and Satkhira (BD40870047)."""
    res_gazipur = gazetteer.geocode(
        "গাজীপুরের কালীগঞ্জে মহাসড়কে যানজট",
        "গাজীপুর জেলার কালীগঞ্জ উপজেলায় সকাল থেকে তীব্র যানজট চলছে।",
    )
    assert res_gazipur.location_precision == "Upazila"
    assert res_gazipur.district_id == "BD3033"
    assert res_gazipur.upazila_id == "BD30330034"

    res_satkhira = gazetteer.geocode(
        "সাতক্ষীরার কালিগঞ্জে বাঁধ ভাঙন",
        "সাতক্ষীরা জেলার কালিগঞ্জে নদীর পানি ঢুকে পড়েছে।",
    )
    assert res_satkhira.location_precision == "Upazila"
    assert res_satkhira.district_id == "BD4087"
    assert res_satkhira.upazila_id == "BD40870047"


def test_dateline_only_dhaka_resolves_to_national(gazetteer: GeoGazetteer) -> None:
    """National macro-policy news with leading Dhaka dateline must resolve to National."""
    res_bn = gazetteer.geocode(
        "মুদ্রানীতি ঘোষণা করলো বাংলাদেশ ব্যাংক",
        "ঢাকা: বাংলাদেশ ব্যাংক নতুন অর্থবছরের জন্য সংকোচনমূলক মুদ্রানীতি ঘোষণা করেছে।",
    )
    assert res_bn.location_precision == "National"
    assert res_bn.district_id is None
    assert res_bn.upazila_id is None
    assert res_bn.coordinates is None

    res_en = gazetteer.geocode(
        "SSC routine published for all education boards",
        "Staff Correspondent, Dhaka: The Ministry of Education announced nationwide exam dates.",
        language="en",
        ner=NullLocationNer(),
    )
    assert res_en.location_precision == "National"
    assert res_en.district_id is None
    assert res_en.coordinates is None


def test_exact_landmark_resolution(gazetteer: GeoGazetteer) -> None:
    """Known landmarks resolve to Exact precision with landmark coordinates."""
    res = gazetteer.geocode(
        "যমুনা সেতুর পূর্ব প্রান্তে যানজট",
        "সকাল সাড়ে ৮টার দিকে যমুনা সেতু এলাকায় ট্রাক বিকল হয়ে ১৪ কিলোমিটার যানজট হয়।",
    )
    assert res.location_precision == "Exact"
    assert res.district_id == "BD3093"
    assert res.upazila_id == "BD30930047"
    assert res.resolved_landmark == "Jamuna Bridge East Approach (Elenga–Bridge Highway)"
    assert res.coordinates == (89.7985, 24.3988)


def test_institutional_stop_phrase_scrubbing(gazetteer: GeoGazetteer) -> None:
    """Institutional/media/port phrases must not falsely inflate Dhaka/Chattogram counts."""
    res_en = gazetteer.geocode(
        "Dhaka Stock Exchange index rises after Bangladesh Bank policy update",
        (
            "Speaking to Dhaka Tribune and Dhaka Post, a Dhaka University economist "
            "said Chattogram Port container volume and Dhaka Metropolitan Police "
            "coordination support steady national trade."
        ),
        language="en",
    )
    assert res_en.location_precision == "National"
    assert res_en.district_id is None
    assert res_en.extracted_district_ids == []

    res_bn = gazetteer.geocode(
        "জাতীয় অর্থনীতি নিয়ে ঢাকা বিশ্ববিদ্যালয়ের সেমিনার",
        (
            "ঢাকা স্টক এক্সচেঞ্জ, বাংলাদেশ ব্যাংক, ডিএমপি এবং চট্টগ্রাম বন্দরের "
            "প্রতিবেদন উদ্ধৃত করে ঢাকা পোস্ট ও ঢাকা ট্রিবিউনে এ তথ্য প্রকাশিত হয়েছে।"
        ),
    )
    assert res_bn.location_precision == "National"
    assert res_bn.district_id is None
    assert res_bn.extracted_district_ids == []

    # Regional story quoting institutional Dhaka/Chattogram entities keeps true district
    res_sylhet = gazetteer.geocode(
        "সিলেটে বন্যার কারণ বিশ্লেষণ",
        (
            "সিলেট অঞ্চলের নদী ভাঙন নিয়ে ঢাকা বিশ্ববিদ্যালয়ের অধ্যাপক "
            "ঢাকা ট্রিবিউনকে সাক্ষাৎকার দিয়েছেন।"
        ),
    )
    assert res_sylhet.location_precision == "District-wide"
    assert res_sylhet.district_id == "BD6091"
    assert "BD3026" not in res_sylhet.extracted_district_ids

    # Direct scrubber sanity check
    scrubbed = strip_institutional_phrases("dhaka university and chattogram port authority")
    assert "dhaka" not in scrubbed
    assert "chattogram" not in scrubbed


def test_positional_and_admin_cue_weighting(gazetteer: GeoGazetteer) -> None:
    """Title x3, lead x2, and explicit admin cues x3 must outscore passing body mentions."""
    # Title (x3) beats two passing body-rest mentions (1 + 1 = 2)
    res_title = gazetteer.geocode(
        "সিলেটে ভয়াবহ বন্যা পরিস্থিতি",
        (
            "টানা বর্ষণে মানুষের ভোগান্তি চরমে পৌঁছেছে। "
            "চট্টগ্রাম থেকে ত্রাণ পাঠানো হয়েছে এবং চট্টগ্রামের স্বেচ্ছাসেবীরা যোগ দিয়েছেন।"
        ),
    )
    assert res_title.location_precision == "District-wide"
    assert res_title.district_id == "BD6091"

    # Lead sentence (x2) beats body-rest mention (x1)
    res_lead = gazetteer.geocode(
        "নদীর পানি বৃদ্ধি পেয়েছে",
        (
            "সুনামগঞ্জে নদীর পানি বিপৎসীমার ওপরে প্রবাহিত হচ্ছে। "
            "ভোলার কয়েকটি এলাকায়ও পানি কিছুটা বেড়েছে।"
        ),
    )
    assert res_lead.location_precision == "District-wide"
    assert res_lead.district_id == "BD6090"

    # Explicit Bangla admin cue (জেলায় -> x3) beats un-cued mentions in same zone
    res_cue_bn = gazetteer.geocode(
        "ভয়াবহ অগ্নিকাণ্ডে ব্যাপক ক্ষয়ক্ষতি",
        (
            "এ ঘটনায় তদন্ত কমিটি গঠন করা হয়েছে। "
            "নরসিংদী জেলায় আগুনে পুড়ে গেছে দশটি দোকান; ফেনী ও কুমিল্লা থেকে দমকল এসেছে।"
        ),
    )
    assert res_cue_bn.location_precision == "District-wide"
    assert res_cue_bn.district_id == "BD3068"

    # Explicit English admin cue (upazila / district -> x3)
    res_cue_en = gazetteer.geocode(
        "Highway accident leaves three injured",
        (
            "Police launched an inquiry into the crash. "
            "The collision happened in Savar upazila while a truck was bound for Bogura."
        ),
        language="en",
    )
    assert res_cue_en.location_precision == "Upazila"
    assert res_cue_en.district_id == "BD3026"
    assert res_cue_en.upazila_id == "BD30260072"


def test_landmark_competes_by_score_and_does_not_short_circuit(
    gazetteer: GeoGazetteer,
) -> None:
    """Passing landmark mentions in another district or locality must not hijack the pin."""
    # Passing 'Padma Bridge Mawa' mention in a Rajshahi/Paba story
    res_raj = gazetteer.geocode(
        "রাজশাহীতে বাস উল্টে নিহত ৩",
        (
            "রাজশাহী জেলার পবা উপজেলায় যাত্রীবাহী বাস খাদে পড়ে তিনজন নিহত হয়েছেন। "
            "বাসটি ঢাকা থেকে পদ্মা সেতু মাওয়া হয়ে আসছিল বলে যাত্রীরা জানান।"
        ),
    )
    assert res_raj.location_precision == "Upazila"
    assert res_raj.district_id == "BD5081"
    assert res_raj.upazila_id == "BD50810072"
    assert res_raj.landmark_id is None

    # Passing DMCH hospital mention in an Uttara fire story must keep Uttara
    res_uttara = gazetteer.geocode(
        "উত্তরায় আবাসিক ভবনে অগ্নিকাণ্ড, আহত ৪",
        (
            "রাজধানীর উত্তরা এলাকায় আজ সকালে একটি ভবনে আগুন লাগে। "
            "আহতদের ঢাকা মেডিকেল কলেজ হাসপাতালে ভর্তি করা হয়েছে।"
        ),
    )
    assert res_uttara.location_precision == "Upazila"
    assert res_uttara.district_id == "BD3026"
    assert res_uttara.upazila_id == "BD30262500"
    assert res_uttara.locality_name_en == "Uttara"
    assert res_uttara.locality_name_bn == "উত্তরা"

    # True DMCH story resolves to Exact
    res_dmch = gazetteer.geocode(
        "ঢাকা মেডিকেল কলেজ হাসপাতালে রোগীদের ভিড়",
        "ঢামেক হাসপাতালের জরুরি বিভাগে সকাল থেকে চিকিৎসা নিতে আসা রোগীদের চাপ বেড়েছে।",
    )
    assert res_dmch.location_precision == "Exact"
    assert res_dmch.district_id == "BD3026"
    assert res_dmch.resolved_landmark == "Dhaka Medical College Hospital (DMCH)"


def test_metro_thanas_resolution_and_mirpur_disambiguation(
    gazetteer: GeoGazetteer,
) -> None:
    """Metro thanas resolve to Upazila + parent city corp P-code + locality_name_en/bn."""
    # Dhaka North: Mirpur
    res_mirpur = gazetteer.geocode(
        "মিরপুর-১০ এলাকায় সড়ক অবরোধ",
        "রাজধানীর মিরপুরে সকাল থেকে যান চলাচল বন্ধ রয়েছে।",
    )
    assert res_mirpur.location_precision == "Upazila"
    assert res_mirpur.district_id == "BD3026"
    assert res_mirpur.upazila_id == "BD30262500"
    assert res_mirpur.locality_name_en == "Mirpur"
    assert res_mirpur.locality_name_bn == "মিরপুর"
    assert res_mirpur.coordinates == (90.3654, 23.8042)

    # Kushtia Mirpur upazila must still resolve to Kushtia (not Dhaka thana)
    res_kushtia_mirpur = gazetteer.geocode(
        "কুষ্টিয়ার মিরপুর উপজেলায় সড়ক দুর্ঘটনা",
        "কুষ্টিয়া জেলার মিরপুর উপজেলায় ট্রাকচাপায় একজন নিহত হয়েছেন।",
    )
    assert res_kushtia_mirpur.location_precision == "Upazila"
    assert res_kushtia_mirpur.district_id == "BD4050"
    assert res_kushtia_mirpur.upazila_id == "BD40500094"
    assert res_kushtia_mirpur.locality_name_en is None
    assert res_kushtia_mirpur.locality_name_bn is None

    # Dhaka South: Dhanmondi
    res_dhanmondi = gazetteer.geocode(
        "Fire breaks out in Dhanmondi restaurant",
        "Firefighters rushed to Dhanmondi in Dhaka to douse the flames.",
        language="en",
    )
    assert res_dhanmondi.location_precision == "Upazila"
    assert res_dhanmondi.district_id == "BD3026"
    assert res_dhanmondi.upazila_id == "BD30262000"
    assert res_dhanmondi.locality_name_en == "Dhanmondi"
    assert res_dhanmondi.locality_name_bn == "ধানমন্ডি"

    # Chattogram: Pahartali
    res_pahartali = gazetteer.geocode(
        "পাহাড়তলী এলাকায় কারখানায় আগুন",
        "চট্টগ্রামের পাহাড়তলী থানায় ফায়ার সার্ভিসের চারটি ইউনিট কাজ করছে।",
    )
    assert res_pahartali.location_precision == "Upazila"
    assert res_pahartali.district_id == "BD2015"
    assert res_pahartali.upazila_id == "BD20151600"
    assert res_pahartali.locality_name_en == "Pahartali"
    assert res_pahartali.locality_name_bn == "পাহাড়তলী"

    # Sylhet / Rajshahi / Khulna metro thanas
    res_syl = gazetteer.geocode("জিন্দাবাজারে যানজট", "সিলেটের জিন্দাবাজার এলাকায় দীর্ঘ যানজট।")
    assert res_syl.upazila_id == "BD60915000"
    assert res_syl.locality_name_en == "Zindabazar"

    res_raj = gazetteer.geocode("বোয়ালিয়া থানায় মামলা", "রাজশাহীর বোয়ালিয়া এলাকায় অভিযান।")
    assert res_raj.upazila_id == "BD50816600"
    assert res_raj.locality_name_en == "Boalia"

    res_khl = gazetteer.geocode("সোনাডাঙ্গা এলাকায় ছিনতাই", "খুলনার সোনাডাঙ্গা থানায় অভিযোগ দায়ের।")
    assert res_khl.upazila_id == "BD40473300"
    assert res_khl.locality_name_en == "Sonadanga"


def test_expanded_landmarks_and_seed_integrity(gazetteer: GeoGazetteer) -> None:
    """Expanded landmarks (HSIA, Kamalapur, Karnaphuli Tunnel) work and all seed codes match."""
    res_hsia = gazetteer.geocode(
        "Flights delayed at Hazrat Shahjalal International Airport",
        "Dense fog disrupted landings at HSIA early this morning.",
        language="en",
    )
    assert res_hsia.location_precision == "Exact"
    assert res_hsia.district_id == "BD3026"
    assert res_hsia.upazila_id == "BD30262500"
    assert res_hsia.resolved_landmark == "Hazrat Shahjalal International Airport (HSIA)"

    res_kamalapur = gazetteer.geocode(
        "কমলাপুর রেলওয়ে স্টেশনে ঈদযাত্রার ভিড়",
        "সকাল থেকেই কমলাপুর স্টেশনে ঘরমুখো মানুষের উপচে পড়া ভিড়।",
    )
    assert res_kamalapur.location_precision == "Exact"
    assert res_kamalapur.district_id == "BD3026"
    assert res_kamalapur.upazila_id == "BD30262000"
    assert res_kamalapur.resolved_landmark == "Kamalapur Railway Station"

    # Verify all 14 original UUIDs remain intact and every seed entry maps to valid P-codes
    seed_dir = Path(__file__).resolve().parents[1] / "seed"
    landmarks_raw = json.loads((seed_dir / "landmarks_seed.json").read_text(encoding="utf-8"))
    thanas_raw = json.loads((seed_dir / "thanas_seed.json").read_text(encoding="utf-8"))

    lm_ids = {lm["id"] for lm in landmarks_raw}
    for idx in range(1, 15):
        assert f"b1a7e8f0-4b2d-4c9a-9f1e-0000000000{idx:02d}" in lm_ids
    assert len(landmarks_raw) >= 40
    assert len(thanas_raw) >= 50

    for lm in landmarks_raw:
        assert UUID(lm["id"])
        assert lm["district_id"] in gazetteer.districts
        if lm.get("upazila_id"):
            assert lm["upazila_id"] in gazetteer.upazilas
            assert gazetteer.upazilas[lm["upazila_id"]].district_id == lm["district_id"]

    for thana in thanas_raw:
        assert thana["district_id"] in gazetteer.districts
        assert thana["upazila_id"] in gazetteer.upazilas
        assert gazetteer.upazilas[thana["upazila_id"]].type == "city_corporation"


def test_ambiguous_upazilas_tracked_instead_of_silently_dropped(
    gazetteer: GeoGazetteer,
) -> None:
    """Unresolved duplicate upazilas must be recorded on GeocodeResult.ambiguous_upazilas."""
    res_ambig = gazetteer.geocode(
        "কালীগঞ্জ উপজেলায় বাজারে অগ্নিকাণ্ড",
        "আজ ভোরে কালীগঞ্জ উপজেলার প্রধান বাজারে আগুন লেগে ১০টি দোকান পুড়ে গেছে।",
    )
    assert res_ambig.location_precision == "National"
    assert res_ambig.upazila_id is None
    assert "Kaliganj" in res_ambig.ambiguous_upazilas

    # When disambiguated by district, ambiguous_upazilas must remain empty
    res_clear = gazetteer.geocode(
        "গাজীপুরের কালীগঞ্জে আগুন",
        "গাজীপুর জেলার কালীগঞ্জ উপজেলায় আগুন নিয়ন্ত্রণে এসেছে।",
    )
    assert res_clear.location_precision == "Upazila"
    assert res_clear.upazila_id == "BD30330034"
    assert res_clear.ambiguous_upazilas == []


def test_aho_corasick_boundaries_and_speed(gazetteer: GeoGazetteer) -> None:
    """AC matcher enforces ASCII word boundaries, rejects non-suffix Bangla stems, and is fast."""
    # ASCII substring 'buet' inside 'tribute' and 'dhaka' inside 'adhaka' must not match
    res_ascii = gazetteer.geocode(
        "A tribute to national poets",
        "Speakers paid tribute to literary icons at a nationwide ceremony in adhaka.",
        language="en",
    )
    assert res_ascii.location_precision == "National"
    assert res_ascii.district_id is None
    assert res_ascii.landmark_id is None

    # Non-suffix Bangla compound 'ঢাকাবাসী' should not trigger a false Dhaka incident
    res_compound = gazetteer.geocode(
        "বিদ্যুতের নতুন শুল্ক ঘোষণা",
        "নতুন নীতিমালায় ঢাকাবাসীসহ সারাদেশের গ্রাহকদের জন্য অভিন্ন হার নির্ধারণ করা হয়েছে।",
    )
    assert res_compound.location_precision == "National"
    assert res_compound.district_id is None

    # Performance smoke check: 200 articles through single-pass AC in well under 1s
    sample_title = "রাজশাহীর পবা উপজেলায় বাস দুর্ঘটনা, আহত ৫"
    sample_body = (
        "রাজশাহী জেলার পবা উপজেলায় আজ সকালে যাত্রীবাহী বাস উল্টে পাঁচজন আহত হয়েছেন। "
        "ঢাকা ট্রিবিউনের প্রতিবেদনে বলা হয়, বাসটি পদ্মা সেতু হয়ে আসছিল।"
    )
    start = time.perf_counter()
    for _ in range(200):
        res = gazetteer.geocode(sample_title, sample_body)
        assert res.upazila_id == "BD50810072"
    elapsed = time.perf_counter() - start
    assert elapsed < 1.0, f"Aho-Corasick scan too slow: {elapsed:.3f}s for 200 articles"


@pytest.mark.asyncio
async def test_from_db_loads_thanas_seed_fallback() -> None:
    """GeoGazetteer.from_db loads seed/thanas_seed.json fallback for metro thana resolution."""
    fake_div = SimpleNamespace(
        id="BD30", name_en="Dhaka", name_bn="ঢাকা", name_bn_norm="ঢাকা"
    )
    fake_dist = SimpleNamespace(
        id="BD3026",
        division_id="BD30",
        name_en="Dhaka",
        name_bn="ঢাকা",
        name_bn_norm="ঢাকা",
        dc_office_geom=Point(90.411145, 23.711525),
    )
    fake_upz = SimpleNamespace(
        id="BD30262500",
        district_id="BD3026",
        division_id="BD30",
        type="city_corporation",
        name_en="Dhaka North City Corporation",
        name_bn="ঢাকা উত্তর সিটি কর্পোরেশন",
        name_bn_norm="ঢাকা উত্তর সিটি কর্পোরেশন",
        centroid=Point(90.406191, 23.820778),
    )

    with (
        patch("app.pipeline.geocoder.list_divisions", AsyncMock(return_value=[fake_div])),
        patch("app.pipeline.geocoder.list_districts", AsyncMock(return_value=[fake_dist])),
        patch("app.pipeline.geocoder.list_upazilas", AsyncMock(return_value=[fake_upz])),
        patch("app.pipeline.geocoder.list_unions", AsyncMock(return_value=[])),
        patch("app.pipeline.geocoder.list_landmarks", AsyncMock(return_value=[])),
        patch("app.pipeline.geocoder.to_shape", side_effect=lambda g: g),
    ):
        gz = await GeoGazetteer.from_db(AsyncMock())

    assert len(gz.thanas) >= 50
    res = gz.geocode("গুলশানে অগ্নিকাণ্ড", "গুলশান-২ এলাকায় ভবনে আগুন।")
    assert res.location_precision == "Upazila"
    assert res.district_id == "BD3026"
    assert res.upazila_id == "BD30262500"
    assert res.locality_name_en == "Gulshan"
    assert res.locality_name_bn == "গুলশান"


def test_real_data_geocoder_calibration(gazetteer: GeoGazetteer) -> None:
    """Verify boilerplate stripping, common-noun upazila guard, রাজধানী, and foreign-title guard."""
    # 1. New Age leading '●' ticker must be stripped so body in Iran resolves to National.
    res_iran = gazetteer.geocode(
        "US forces say struck over 80 targets in Iran",
        (
            "BGB, locals foil another BSF push-in bid in Chapainawabganj\n"
            "● Gold prices rise after 4 consecutive reductions\n"
            "US forces struck Iranian defense systems in the Strait of Hormuz."
        ),
        language="en",
    )
    assert res_iran.location_precision == "National"
    assert res_iran.district_id is None

    # 2. Common-noun upazilas ('বন্দর', 'বেড়া', 'বিরল', 'হাতিয়ার') must not false-trigger.
    res_common = gazetteer.geocode(
        "পোশাক সরবরাহে বিঘ্ন হবে না",
        "বন্দর ব্যবহার ও শেয়ারবাজারে বিনিয়োগের বিরল হাতিয়ার হিসেবে বেড়া সুরক্ষা কাজ করবে।",
    )
    assert res_common.location_precision == "National"
    assert res_common.upazila_id is None

    # With explicit admin cue or parent district, common-noun upazilas still resolve cleanly.
    res_bandar = gazetteer.geocode(
        "নারায়ণগঞ্জের বন্দর উপজেলায় অগ্নিকাণ্ড",
        "বন্দর এলাকায় একটি গুদামে আগুন লেগেছে।",
    )
    assert res_bandar.location_precision == "Upazila"
    assert res_bandar.district_id == "BD3067"
    assert res_bandar.upazila_id == "BD30670006"

    # 3. 'রাজধানীতে' maps to Dhaka (BD3026), except when preceded by a foreign country.
    res_rajdhani = gazetteer.geocode(
        "রাজধানীতে ২৪ ঘণ্টায় গ্রেফতার ৪৭৪, মামলা ৪৮",
        "রাজধানীর বিভিন্ন এলাকায় অভিযান চালিয়ে পুলিশ এদের গ্রেফতার করে।",
    )
    assert res_rajdhani.district_id == "BD3026"

    res_foreign_cap = gazetteer.geocode(
        "বিদেশি সংবাদ",
        "ভারতের রাজধানী দিল্লিতে তাপপ্রবাহ চলছে।",
    )
    assert res_foreign_cap.location_precision == "National"
    assert res_foreign_cap.district_id is None

    # 4. Campus event in title keeps district while expert affiliation in body is scrubbed.
    res_du = gazetteer.geocode(
        "Dhaka University IBA admission test for 2026-27 academic year held",
        "The Dhaka University IBA admission test was held across campus centers.",
        language="en",
    )
    assert res_du.district_id == "BD3026"


def test_batch2_geocoder_calibration_regressions(gazetteer: GeoGazetteer) -> None:
    """Verify Ctg exonym, Al-Hamra landmark, foreign inflections, & hospital guards."""
    res_ctg = gazetteer.geocode(
        "Fugitive convict arrested in Ctg", "Arrested in Ctg.", language="en"
    )
    assert res_ctg.district_id == "BD2015"

    res_bil = gazetteer.geocode(
        "Search in Bilaichhari", "Joint forces searched Bilaichhari area.", language="en"
    )
    assert res_bil.district_id == "BD2084"
    assert res_bil.upazila_id == "BD20840029"

    res_alhamra = gazetteer.geocode(
        "আল-হামরা শপিং সিটির আগুন লাগা ভবন থেকে একজনের মরদেহ উদ্ধার",
        "শপিং মলে অগ্নিকাণ্ডে হতাহতের ঘটনা ঘটেছে।",
    )
    assert res_alhamra.location_precision == "Exact"
    assert res_alhamra.district_id == "BD6091"
    assert res_alhamra.upazila_id == "BD60915000"

    res_foreign = gazetteer.geocode(
        "যুক্তরাষ্ট্রের একাধিক মসজিদে বোমা হামলার হুমকি",
        "ক্যারোলাইনা এলাকার মসজিদে সতর্কতা জারি করা হয়েছে।",
    )
    assert res_foreign.location_precision == "National"
    assert res_foreign.district_id is None

    res_multi = gazetteer.geocode(
        "BGB deploys 116 platoons across eight districts",
        "BGB personnel were deployed in Dhaka, Gazipur, Savar, and Narayanganj.",
        language="en",
    )
    assert res_multi.location_precision == "National"
    assert res_multi.district_id is None

    # Hospital transfer in body (DMCH) must not hijack an incident that occurred in Bandarban.
    res_hosp = gazetteer.geocode(
        "বান্দরবানে কেএনএফের সাথে গোলাগুলিতে নিহত ৩ বিজিবি সদস্যের লাশ ঢামেকে",
        "বান্দরবান সীমান্তে হামলার পর আহতদের ঢাকা মেডিকেল কলেজ হাসপাতালে (ঢামেক) নেওয়া হয়।",
    )
    assert res_hosp.district_id == "BD2003"


def test_adm4_union_resolution_and_precision_guards(gazetteer: GeoGazetteer) -> None:
    """ADM4 unions resolve under subadmin-cue or parent-context rules without false positives."""
    assert len(gazetteer.unions) >= 4500

    # Rule (a): explicit subadmin cue resolves unique union to parent upazila
    res_cue = gazetteer.geocode(
        "সুবিল ইউনিয়নে সড়ক ভেঙে যোগাযোগ বিচ্ছিন্ন",
        "সুবিল ইউনিয়নের প্রধান সড়কে ভারী বর্ষণে ভাঙন দেখা দিয়েছে।",
    )
    assert res_cue.location_precision == "Upazila"
    assert res_cue.district_id == "BD2019"
    assert res_cue.upazila_id == "BD20190040"
    assert res_cue.locality_name_en == "Subil"

    # Rule (a) English subadmin cue ('union')
    res_en_cue = gazetteer.geocode(
        "Flooding hits Subil union",
        "Residents of Subil union faced severe waterlogging.",
        language="en",
    )
    assert res_en_cue.location_precision == "Upazila"
    assert res_en_cue.district_id == "BD2019"
    assert res_en_cue.upazila_id == "BD20190040"

    # Rule (b): unique union + parent district co-occurring without explicit subadmin cue
    res_parent = gazetteer.geocode(
        "কুমিল্লায় সুবিল এলাকায় অভিযান",
        "কুমিল্লা জেলার সুবিলে অবৈধ দখল উচ্ছেদ করা হয়েছে।",
    )
    assert res_parent.location_precision == "Upazila"
    assert res_parent.district_id == "BD2019"
    assert res_parent.upazila_id == "BD20190040"

    # Guard 1: bare unique union without subadmin cue or parent district/upazila -> National
    res_bare = gazetteer.geocode(
        "জাতীয় বাজেট নিয়ে আলোচনা",
        "সুবিলে নতুন প্রকল্প নিয়ে কোনো উল্লেখ নেই, তবে সারাদেশে বাজেট নিয়ে আলোচনা চলছে।",
    )
    assert res_bare.location_precision == "National"
    assert res_bare.upazila_id is None

    # Guard 2: duplicate union name ('পাঁচগাছিয়া' / 'রসুলপুর') without parent district -> National
    res_dup_no_parent = gazetteer.geocode(
        "রসুলপুর ইউনিয়নে অগ্নিকাণ্ড",
        "রসুলপুর গ্রামে আগুনে কয়েকটি ঘর পুড়ে গেছে।",
    )
    assert res_dup_no_parent.location_precision == "National"
    assert res_dup_no_parent.upazila_id is None

    # Guard 3: duplicate union name with subadmin cue + parent district disambiguates cleanly
    res_dup_with_parent = gazetteer.geocode(
        "গাইবান্ধার রসুলপুর ইউনিয়নে অগ্নিকাণ্ড",
        "গাইবান্ধা জেলার রসুলপুর ইউনিয়নে আগুনে ক্ষতি হয়েছে।",
    )
    assert res_dup_with_parent.location_precision == "Upazila"
    assert res_dup_with_parent.district_id == "BD5532"


@pytest.mark.asyncio
async def test_from_db_loads_unions() -> None:
    """GeoGazetteer.from_db loads UnionArea rows from DB into AC automaton."""
    fake_div = SimpleNamespace(
        id="BD20", name_en="Chattogram", name_bn="চট্টগ্রাম", name_bn_norm="চট্টগ্রাম"
    )
    fake_dist = SimpleNamespace(
        id="BD2019",
        division_id="BD20",
        name_en="Cumilla",
        name_bn="কুমিল্লা",
        name_bn_norm="কুমিল্লা",
        dc_office_geom=Point(91.1809, 23.4607),
    )
    fake_upz = SimpleNamespace(
        id="BD20190040",
        district_id="BD2019",
        division_id="BD20",
        type="upazila",
        name_en="Debidwar",
        name_bn="দেবিদ্বার",
        name_bn_norm="দেবিদ্বার",
        centroid=Point(90.998086, 23.579748),
    )
    fake_union = SimpleNamespace(
        id="BD20194095",
        upazila_id="BD20190040",
        district_id="BD2019",
        division_id="BD20",
        name_en="Subil",
        name_bn="সুবিল",
        name_bn_norm="সুবিল",
        centroid=Point(91.01103, 23.619451),
    )

    with (
        patch("app.pipeline.geocoder.list_divisions", AsyncMock(return_value=[fake_div])),
        patch("app.pipeline.geocoder.list_districts", AsyncMock(return_value=[fake_dist])),
        patch("app.pipeline.geocoder.list_upazilas", AsyncMock(return_value=[fake_upz])),
        patch("app.pipeline.geocoder.list_unions", AsyncMock(return_value=[fake_union])),
        patch("app.pipeline.geocoder.list_landmarks", AsyncMock(return_value=[])),
        patch("app.pipeline.geocoder.to_shape", side_effect=lambda g: g),
    ):
        gz = await GeoGazetteer.from_db(AsyncMock())

    assert "BD20194095" in gz.unions
    res = gz.geocode("সুবিল ইউনিয়নে মেলা", "সুবিল ইউনিয়নে গ্রাম্য মেলা শুরু হয়েছে।")
    assert res.location_precision == "Upazila"
    assert res.upazila_id == "BD20190040"
    assert res.locality_name_en == "Subil"


def test_osm_landmarks_seed_integrity_and_resolution(gazetteer: GeoGazetteer) -> None:
    """All 60 curated UUIDs + OSM landmarks validate against geo_codes.json and resolve cleanly."""
    seed_dir = Path(__file__).resolve().parents[1] / "seed"
    landmarks_raw = json.loads((seed_dir / "landmarks_seed.json").read_text(encoding="utf-8"))
    unions_raw = json.loads((seed_dir / "unions_seed.json").read_text(encoding="utf-8"))

    lm_ids = {lm["id"] for lm in landmarks_raw}
    for idx in range(1, 61):
        assert f"b1a7e8f0-4b2d-4c9a-9f1e-0000000000{idx:02d}" in lm_ids
    assert len(landmarks_raw) > 1000
    assert len(unions_raw) >= 4500

    for lm in landmarks_raw:
        assert UUID(lm["id"])
        assert lm["district_id"] in gazetteer.districts
        if lm.get("upazila_id"):
            assert lm["upazila_id"] in gazetteer.upazilas
            assert gazetteer.upazilas[lm["upazila_id"]].district_id == lm["district_id"]
        lon, lat = lm["coordinates"]
        assert 88.0 <= lon <= 92.7
        assert 20.5 <= lat <= 26.7
        for alias in lm["aliases_norm"]:
            assert len(alias.strip()) >= 3

    for un in unions_raw:
        assert un["division_id"] in gazetteer.divisions
        assert un["district_id"] in gazetteer.districts
        assert un["upazila_id"] in gazetteer.upazilas
        upz = gazetteer.upazilas[un["upazila_id"]]
        assert upz.district_id == un["district_id"]
        assert upz.division_id == un["division_id"]
        lon, lat = un["coordinates"]
        assert 88.0 <= lon <= 92.7
        assert 20.5 <= lat <= 26.7

    # OSM landmarks resolve to Exact precision
    res_tista = gazetteer.geocode(
        "তিস্তা সেতু এলাকায় যানজট",
        "আজ সকালে তিস্তা সেতু পারাপারে ধীরগতি দেখা গেছে।",
    )
    assert res_tista.location_precision == "Exact"
    assert res_tista.district_id == "BD5552"
    assert res_tista.resolved_landmark == "Tista Bridge"

    res_aminbazar = gazetteer.geocode(
        "Traffic slows near Aminbazar Bridge",
        "Commuters faced delays near Aminbazar Bridge in Savar.",
        language="en",
    )
    assert res_aminbazar.location_precision == "Exact"
    assert res_aminbazar.district_id == "BD3026"
    assert res_aminbazar.upazila_id == "BD30260072"
    assert res_aminbazar.resolved_landmark == "Aminbazar Bridge"

    # University former-VC affiliation in body must not override Dhaka TSC event
    res_former_vc = gazetteer.geocode(
        "ঢাকায় রাজনৈতিক সমাবেশ",
        (
            "আজ বিকেলে ঢাকা বিশ্ববিদ্যালয়ের টিএসসি চত্বরে সমাবেশ অনুষ্ঠিত হয়। "
            "সমাবেশে ইসলামী বিশ্ববিদ্যালয়ের সাবেক উপাচার্য বক্তব্য দেন।"
        ),
    )
    assert res_former_vc.district_id == "BD3026"


def test_local_outlet_district_prior_fallback_only_when_no_text_place_matched(
    gazetteer: GeoGazetteer,
) -> None:
    """outlet_district_id is tie-breaker-only and never invents a District-wide pin."""
    # 1. Generic headline with zero location mentions -> stays National despite Tangail prior
    res_prior = gazetteer.geocode(
        "বাজারে নিত্যপণ্যের দাম বৃদ্ধি, ক্রেতাদের ভোগান্তি",
        "ব্যবসায়ীরা জানিয়েছেন সরবরাহ কম থাকায় দাম বেড়েছে।",
        language="bn",
        outlet_district_id="BD3093",
    )
    assert res_prior.location_precision == "National"
    assert res_prior.district_id is None
    assert res_prior.extracted_district_ids == []
    assert res_prior.coordinates is None

    # 2. Explicit different district in text MUST override local outlet prior
    res_explicit = gazetteer.geocode(
        "সিলেটে পাহাড়ি ঢলে সড়ক প্লাবিত",
        "সিলেট জেলার বিভিন্ন এলাকায় পানি উঠেছে।",
        language="bn",
        outlet_district_id="BD3093",
    )
    assert res_explicit.district_id == "BD6091"

    # 3. Foreign-title guard MUST NOT fall back to local district prior
    res_foreign = gazetteer.geocode(
        "Israeli airstrikes hit southern Gaza overnight",
        "International mediators met for talks.",
        language="en",
        outlet_district_id="BD3093",
    )
    assert res_foreign.location_precision == "National"
    assert res_foreign.district_id is None

    # 4. Unknown outlet_district_id safely falls back to National
    res_unknown = gazetteer.geocode(
        "বাজারে নিত্যপণ্যের দাম বৃদ্ধি, ক্রেতাদের ভোগান্তি",
        "ব্যবসায়ীরা জানিয়েছেন সরবরাহ কম থাকায় দাম বেড়েছে।",
        language="bn",
        outlet_district_id="BD9999",
    )
    assert res_unknown.location_precision == "National"
    assert res_unknown.district_id is None


def test_local_outlet_district_prior_disambiguates_ambiguous_localities(
    gazetteer: GeoGazetteer,
) -> None:
    """Use outlet_district_id to disambiguate Sadar/common-noun upazilas without overriding text."""
    # 1. Tangail local outlet writing 'সদর উপজেলায়' -> Tangail Sadar (BD30930095)
    res_sadar = gazetteer.geocode(
        "সদর উপজেলায় সড়ক দুর্ঘটনায় নিহত ২",
        "আজ সকালে সদর উপজেলার প্রধান সড়কে দুর্ঘটনা ঘটে।",
        language="bn",
        outlet_district_id="BD3093",
    )
    assert res_sadar.location_precision == "Upazila"
    assert res_sadar.district_id == "BD3093"
    assert res_sadar.upazila_id is not None
    assert gazetteer.upazilas[res_sadar.upazila_id].district_id == "BD3093"
    assert "sadar" in gazetteer.upazilas[res_sadar.upazila_id].name_en.lower()

    # 2. Narayanganj local outlet writing common-noun 'বন্দর' -> Bandar Upazila (BD3067)
    res_bandar = gazetteer.geocode(
        "বন্দর এলাকায় সংঘর্ষে আহত ৫",
        "স্থানীয় বাজারে দুই পক্ষের সংঘর্ষ হয়।",
        language="bn",
        outlet_district_id="BD3067",
    )
    assert res_bandar.location_precision == "Upazila"
    assert res_bandar.district_id == "BD3067"
    assert res_bandar.upazila_id is not None
    assert gazetteer.upazilas[res_bandar.upazila_id].name_en.lower() == "bandar"

    # 3. Explicit text district MUST win over local outlet prior
    res_override = gazetteer.geocode(
        "সিলেটের সদর উপজেলায় বন্যার পানি বেড়েছে",
        "সিলেট সদর উপজেলার নিচু এলাকা প্লাবিত হয়েছে।",
        language="bn",
        outlet_district_id="BD3093",
    )
    assert res_override.location_precision == "Upazila"
    assert res_override.district_id == "BD6091"
    assert res_override.upazila_id is not None
    assert gazetteer.upazilas[res_override.upazila_id].district_id == "BD6091"


def test_lazy_transformer_ner_bn_prefers_local_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bangla NER loads local tokenizer+model first without hitting online pipeline."""
    fake_tokenizer = object()
    fake_model = object()
    fake_pipe = MagicMock(
        return_value=[
            {"entity_group": "B-LOC", "word": "ঢাকা"},
            {"entity_group": "B-PER", "word": "রহিম"},
        ]
    )
    fake_transformers = SimpleNamespace(
        AutoTokenizer=SimpleNamespace(from_pretrained=MagicMock(return_value=fake_tokenizer)),
        AutoModelForTokenClassification=SimpleNamespace(
            from_pretrained=MagicMock(return_value=fake_model)
        ),
        pipeline=MagicMock(return_value=fake_pipe),
    )
    monkeypatch.setitem(sys.modules, "transformers", fake_transformers)

    ner = LazyTransformerLocationNer()
    assert ner.extract_locations("ঢাকা শহরে বৃষ্টি", "bn") == ["ঢাকা"]
    assert ner.extract_locations("দ্বিতীয় বার", "bn") == ["ঢাকা"]

    fake_transformers.AutoTokenizer.from_pretrained.assert_called_once_with(
        "sagorsarker/mbert-bengali-ner", local_files_only=True
    )
    fake_transformers.AutoModelForTokenClassification.from_pretrained.assert_called_once_with(
        "sagorsarker/mbert-bengali-ner", local_files_only=True
    )
    fake_transformers.pipeline.assert_called_once_with(
        "ner",
        model=fake_model,
        tokenizer=fake_tokenizer,
        aggregation_strategy="simple",
    )


@pytest.mark.parametrize("fail_target", ["tokenizer", "model"])
def test_lazy_transformer_ner_bn_falls_back_online_on_oserror(
    monkeypatch: pytest.MonkeyPatch, fail_target: str
) -> None:
    """Bangla NER falls back to online pipeline only when local cache raises OSError."""
    fake_pipe = MagicMock(return_value=[{"entity_group": "LOC", "word": "সিলেট"}])
    tok_mock = (
        MagicMock(side_effect=OSError("missing tokenizer"))
        if fail_target == "tokenizer"
        else MagicMock(return_value=object())
    )
    model_mock = (
        MagicMock(side_effect=OSError("missing model"))
        if fail_target == "model"
        else MagicMock(return_value=object())
    )
    fake_transformers = SimpleNamespace(
        AutoTokenizer=SimpleNamespace(from_pretrained=tok_mock),
        AutoModelForTokenClassification=SimpleNamespace(from_pretrained=model_mock),
        pipeline=MagicMock(return_value=fake_pipe),
    )
    monkeypatch.setitem(sys.modules, "transformers", fake_transformers)

    ner = LazyTransformerLocationNer()
    assert ner.extract_locations("সিলেটে বন্যা", "bn") == ["সিলেট"]

    tok_mock.assert_called_once_with("sagorsarker/mbert-bengali-ner", local_files_only=True)
    fake_transformers.pipeline.assert_called_once_with(
        "ner",
        model="sagorsarker/mbert-bengali-ner",
        aggregation_strategy="simple",
    )


def test_lazy_transformer_ner_en_prefers_local_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    """English GLiNER NER loads local cache first without online fallback."""
    fake_model = MagicMock()
    fake_model.predict_entities.return_value = [
        {"text": "Dhaka"},
        {"text": "Padma Bridge"},
    ]
    from_pretrained = MagicMock(return_value=fake_model)
    fake_gliner = SimpleNamespace(GLiNER=SimpleNamespace(from_pretrained=from_pretrained))
    monkeypatch.setitem(sys.modules, "gliner", fake_gliner)

    ner = LazyTransformerLocationNer()
    assert ner.extract_locations("Traffic near Dhaka and Padma Bridge", "en") == [
        "Dhaka",
        "Padma Bridge",
    ]
    assert ner.extract_locations("Cached reuse", "en") == ["Dhaka", "Padma Bridge"]

    from_pretrained.assert_called_once_with("urchade/gliner_small-v2.1", local_files_only=True)


def test_lazy_transformer_ner_en_falls_back_online_on_oserror(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """English GLiNER NER falls back to online Hub load only on local OSError."""
    fake_model = MagicMock()
    fake_model.predict_entities.return_value = [{"text": "Sylhet"}]
    from_pretrained = MagicMock(side_effect=[OSError("not cached"), fake_model])
    fake_gliner = SimpleNamespace(GLiNER=SimpleNamespace(from_pretrained=from_pretrained))
    monkeypatch.setitem(sys.modules, "gliner", fake_gliner)

    ner = LazyTransformerLocationNer()
    assert ner.extract_locations("Heavy rain in Sylhet", "en") == ["Sylhet"]

    assert from_pretrained.call_args_list == [
        call("urchade/gliner_small-v2.1", local_files_only=True),
        call("urchade/gliner_small-v2.1"),
    ]


def test_aho_corasick_uses_pyahocorasick_backend() -> None:
    """_AhoCorasickAutomaton uses the compiled pyahocorasick C backend when installed."""
    assert geocoder_mod._pyahocorasick is not None
    ac: _AhoCorasickAutomaton[str] = _AhoCorasickAutomaton()
    ac.add("dhaka", "district")
    ac.add("sylhet", "district")
    ac.build()
    assert ac._fallback is None
    assert isinstance(ac._auto, geocoder_mod._pyahocorasick.Automaton)


def test_aho_corasick_empty_automaton_yields_empty() -> None:
    """Empty _AhoCorasickAutomaton.iter_matches yields [] without raising."""
    ac_lazy: _AhoCorasickAutomaton[str] = _AhoCorasickAutomaton()
    assert list(ac_lazy.iter_matches("Dhaka")) == []

    ac_built: _AhoCorasickAutomaton[str] = _AhoCorasickAutomaton()
    ac_built.add("", "ignored-empty-pattern")
    ac_built.build()
    assert ac_built._auto is None
    assert list(ac_built.iter_matches("Dhaka")) == []


def test_aho_corasick_duplicate_key_multi_payload_and_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Duplicate patterns keep all payloads in insertion order and match pure-Python."""
    entries: list[tuple[str, tuple[str, int]]] = [
        ("dhaka", ("division", 1)),
        ("dhaka", ("district", 2)),
        ("dhaka", ("upazila", 3)),
        ("dhaka", ("union", 4)),
        ("sylhet", ("division", 10)),
        ("sylhet", ("district", 11)),
        ("mirpur", ("upazila", 20)),
        ("mirpur", ("thana", 21)),
        ("aka", ("suffix", 99)),
    ]

    c_ac: _AhoCorasickAutomaton[tuple[str, int]] = _AhoCorasickAutomaton()
    py_ac: _PurePythonAhoCorasickAutomaton[tuple[str, int]] = _PurePythonAhoCorasickAutomaton()
    for pat, payload in entries:
        c_ac.add(pat, payload)
        py_ac.add(pat, payload)

    sample = "🔥 dhaka 🚨 mirpur sylhet dhaka"
    c_matches = list(c_ac.iter_matches(sample))
    py_matches = list(py_ac.iter_matches(sample))
    assert c_matches == py_matches
    for start, end, pat, _payload in c_matches:
        assert sample[start:end] == pat

    # Verify fallback path when _pyahocorasick is unavailable
    monkeypatch.setattr(geocoder_mod, "_pyahocorasick", None)
    fb_ac: _AhoCorasickAutomaton[tuple[str, int]] = _AhoCorasickAutomaton()
    for pat, payload in entries:
        fb_ac.add(pat, payload)
    assert fb_ac._fallback is not None
    assert list(fb_ac.iter_matches(sample)) == py_matches


def test_gazetteer_c_vs_pure_python_full_parity(
    gazetteer: GeoGazetteer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Full GeoGazetteer.from_json() parity between C and pure-Python Aho-Corasick."""
    assert gazetteer._ac._fallback is None
    assert geocoder_mod._pyahocorasick is not None
    assert isinstance(gazetteer._ac._auto, geocoder_mod._pyahocorasick.Automaton)

    monkeypatch.setattr(geocoder_mod, "_pyahocorasick", None)
    pure_gazetteer = GeoGazetteer.from_json()
    assert pure_gazetteer._ac._fallback is not None

    cases: list[tuple[str, str, str]] = [
        (
            "ঢাকা, সিলেট, মিরপুর ও চট্টগ্রামে ভারী বর্ষণ",
            "সিলেটের কোম্পানীগঞ্জ ও ঢাকার মিরপুর এলাকায় জলাবদ্ধতা এবং চট্টগ্রামে যানজট।",
            "bn",
        ),
        (
            "Heavy traffic across Dhaka, Mirpur, Sylhet and Chattogram",
            "Commuters in Dhaka and Chattogram faced delays while rain hit Sylhet.",
            "en",
        ),
        (
            "Dhaka থেকে Sylhet ও Mirpur হয়ে Chattogram",
            "ঢাকা Dhaka সিলেট Sylhet মিরপুর Mirpur চট্টগ্রাম Chattogram অঞ্চলে সড়ক সংস্কার।",
            "bn",
        ),
        (
            "🔥 ঢাকা 🚨 🚆 Farmgate",
            "🔥 ঢাকা 🚨 🚆 Farmgate এলাকায় সকালে যানজট এবং মিরপুরে বৃষ্টি।",
            "bn",
        ),
    ]

    for title, body, language in cases:
        norm = geocoder_mod._bn_relaxed_key(
            geocoder_mod.normalize_bangla(f"{title}\n{body}").lower()
        )
        c_matches = list(gazetteer._ac.iter_matches(norm))
        py_matches = list(pure_gazetteer._ac.iter_matches(norm))

        def _sort_key(
            item: tuple[int, int, str, geocoder_mod._AcPayload],
        ) -> tuple[int, int, str, str, str]:
            return (item[0], item[1], item[2], item[3].kind, repr(item[3].value))

        assert sorted(c_matches, key=_sort_key) == sorted(py_matches, key=_sort_key)
        for start, end, pat, _payload in c_matches:
            assert norm[start:end] == pat

        res_c = gazetteer.geocode(title, body, language=language, ner=NullLocationNer())
        res_py = pure_gazetteer.geocode(title, body, language=language, ner=NullLocationNer())
        assert res_c == res_py


def test_foreign_subject_detection_prevents_local_prior_override() -> None:
    """Foreign-subject stories flagged by scope_filter do not receive local district_prior in worker."""
    from app.pipeline.scope_filter import is_foreign_subject_article

    assert (
        is_foreign_subject_article(
            "Houthi rebels launch attacks on Riyadh, Jeddah port",
            url="https://karatoa.com.bd/article/194200",
        )
        is True
    )
    assert (
        is_foreign_subject_article(
            "Bangladeshi workers in Malaysia seek consular help",
            url="https://www.thedailystar.net/news/world/asia/news/bd-workers",
        )
        is True
    )
    assert (
        is_foreign_subject_article(
            "বগুড়ায় মহাসড়কে ট্রাক দুর্ঘটনায় নিহত ২",
            url="https://karatoa.com.bd/article/194201",
        )
        is False
    )

    gaz = GeoGazetteer.from_json()
    # Passing outlet_district_id=None on a foreign headline keeps it National instead of Bogura!
    res = gaz.geocode(
        "Houthi rebels launch attacks on Riyadh, Jeddah port",
        "Coalition officials reported intercepts near Riyadh.",
        language="en",
        ner=NullLocationNer(),
        outlet_district_id=None,
    )
    assert res.location_precision == "National"
    assert res.district_id is None


def test_geocoder_campus_word_boundary_and_outlet_prior_tiebreaker_only(
    gazetteer: GeoGazetteer,
) -> None:
    """Bangla হল boundary, tie-breaker-only outlet prior, and shared landmark disambiguation."""
    # "হলে"/"হলো"/"টহল"/"মহল" must NOT disable _AFFILIATION_STOP_PHRASES on "ঢাকা শিক্ষা বোর্ড"
    for cue_word in ("হলে", "হলো", "টহল", "মহল"):
        res_stop = gazetteer.geocode(
            f"নির্বাচন {cue_word} ঢাকা শিক্ষা বোর্ড ও ঢাকা ওয়াসার নীতিমালা বদলাবে",
            "",
        )
        assert res_stop.location_precision == "National", cue_word

    # Local Bogura outlet running a macro story with ZERO place mentions must stay National
    res_macro = gazetteer.geocode(
        "স্বর্ণের দাম বেড়েছে, নতুন নীতিমালা প্রকাশ",
        "বাংলাদেশ ব্যাংকের বিজ্ঞপ্তিতে বলা হয়েছে...",
        outlet_district_id="BD5010",
    )
    assert res_macro.location_precision == "National"
    assert res_macro.district_id is None
    assert res_macro.extracted_district_ids == []

    # Shared landmark alias 'united hospital' with Dhaka context resolves to BD3026, not BD4041
    res_lm = gazetteer.geocode("Fire breaks out at United Hospital in Dhaka", "")
    assert res_lm.location_precision == "Exact"
    assert res_lm.district_id == "BD3026"


def test_bangla_additional_suffixes_match_districts(gazetteer: GeoGazetteer) -> None:
    """Additional Bangla inflections/clitics match their parent districts."""
    cases = [
        ("ঢাকাতেই আজ বৈঠক", "BD3026"),
        ("সিলেটেই বৃষ্টি শুরু", "BD6091"),
        ("সিলেটেও যানজট", "BD6091"),
        ("খুলনাই এবার শীর্ষে", "BD4047"),
        ("খুলনাও প্রস্তুত", "BD4047"),
        ("ঢাকাস্থ দূতাবাসে সভা", "BD3026"),
        ("বগুড়াবাসী বিক্ষোভে নেমেছে", "BD5010"),
        ("চট্টগ্রামবাসীর দাবি আদায়", "BD2015"),
        ("সিলেটএতে পানিবন্দি মানুষ", "BD6091"),
    ]
    for title, expected_dist in cases:
        res = gazetteer.geocode(title, "", ner=NullLocationNer())
        assert res.district_id == expected_dist, (title, res)


def test_ambiguous_sadar_records_all_matching_upazilas(gazetteer: GeoGazetteer) -> None:
    """Bare 'সদর উপজেলায়' without district context records all matching Sadar upazilas."""
    res = gazetteer.geocode("সদর উপজেলায় সড়ক দুর্ঘটনায় নিহত ২", "", ner=NullLocationNer())
    assert len(res.ambiguous_upazilas) > 1
    assert any("tangail sadar" in name.lower() for name in res.ambiguous_upazilas)
    assert any("bogura sadar" in name.lower() for name in res.ambiguous_upazilas)


def test_hospital_referral_suppressed_by_upazila_inferred_district(
    gazetteer: GeoGazetteer,
) -> None:
    """Hospital referral suppression includes districts inferred from upazila mentions."""
    res = gazetteer.geocode(
        "গোয়াইনঘাটে সড়ক দুর্ঘটনায় আহত ৩",
        "আহতদের ঢাকা মেডিকেল কলেজ হাসপাতালে পাঠানো হয়েছে।",
        ner=NullLocationNer(),
    )
    assert res.location_precision == "Upazila"
    assert res.district_id == "BD6091"
    assert res.upazila_id == "BD60910041"


def test_lazy_ner_failure_sentinel_and_isolated_rajdhani_guard(
    gazetteer: GeoGazetteer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """LazyTransformerLocationNer stops retrying after load failure and skips bare রাজধানী."""
    boom = MagicMock(side_effect=RuntimeError("no weights"))
    fake_gliner = SimpleNamespace(GLiNER=SimpleNamespace(from_pretrained=boom))
    monkeypatch.setitem(sys.modules, "gliner", fake_gliner)

    ner = LazyTransformerLocationNer()
    assert ner.extract_locations("Dhaka traffic", "en") == []
    assert ner.extract_locations("Sylhet rain", "en") == []
    assert boom.call_count == 1

    # NER returning bare 'রাজধানী' on a foreign-capital story must NOT pin Dhaka.
    fake_ner = SimpleNamespace(extract_locations=lambda _t, _l: ["রাজধানী"])
    res = gazetteer.geocode(
        "তেহরানে না, বরং বিদেশি সম্মেলনে নতুন সিদ্ধান্ত",
        "ভারতের রাজধানী দিল্লিতে পররাষ্ট্রমন্ত্রীদের বৈঠক হয়েছে।",
        language="bn",
        ner=fake_ner,
    )
    assert res.location_precision == "National"
    assert res.district_id is None


def test_worker_ner_default_and_location_consensus_helpers() -> None:
    """Worker defaults to NullLocationNer, keeps district weights, and aligns location upgrades."""
    from app import worker
    from app.pipeline.geocoder import GeocodeResult

    assert worker._ner_fallback_enabled() is False

    # Weighted mentions preserve dominant locus (>=2x) vs unweighted 1:1:1
    cluster_dw = SimpleNamespace(
        location_precision="District-wide",
        district_id="BD3026",
        upazila_id=None,
        resolved_landmark=None,
        geom="SRID=4326;POINT(90.4125 23.8103)",
        locality_name_en=None,
        locality_name_bn=None,
    )
    assert (
        worker._should_generalize_cluster_to_national(
            cluster_dw, {"BD3026": 6, "BD2015": 1, "BD6091": 1}
        )
        is False
    )
    assert (
        worker._should_generalize_cluster_to_national(
            cluster_dw, ["BD3026", "BD2015", "BD6091"]
        )
        is True
    )

    # _upgrade_cluster_location aligns with snapshot: upgrades National -> Upazila
    cluster_nat = SimpleNamespace(
        location_precision="National",
        district_id=None,
        upazila_id=None,
        resolved_landmark=None,
        geom=None,
        locality_name_en=None,
        locality_name_bn=None,
    )
    worker._upgrade_cluster_location(
        cluster_nat,
        GeocodeResult(
            location_precision="Upazila",
            district_id="BD3026",
            upazila_id="BD302601",
            landmark_id=None,
            resolved_landmark=None,
            coordinates=(90.4, 23.8),
            locality_name_en="Mirpur",
            locality_name_bn="মিরপুর",
        ),
    )
    assert cluster_nat.location_precision == "Upazila"
    assert cluster_nat.district_id == "BD3026"
    assert cluster_nat.locality_name_en == "Mirpur"

    # Locality backfill requires matching upazila_id
    cluster_upz = SimpleNamespace(
        location_precision="Upazila",
        district_id="BD3026",
        upazila_id="BD302601",
        resolved_landmark=None,
        geom="SRID=4326;POINT(90.4 23.8)",
        locality_name_en=None,
        locality_name_bn=None,
    )
    worker._upgrade_cluster_location(
        cluster_upz,
        GeocodeResult(
            location_precision="Upazila",
            district_id="BD3026",
            upazila_id="BD302699",
            landmark_id=None,
            resolved_landmark=None,
            coordinates=(90.5, 23.9),
            locality_name_en="Uttara",
            locality_name_bn="উত্তরা",
        ),
    )
    assert cluster_upz.locality_name_en is None

    # Upazila -> Exact clears stale locality when landmark has None
    cluster_upz.locality_name_en = "Mirpur"
    cluster_upz.locality_name_bn = "মিরপুর"
    worker._upgrade_cluster_location(
        cluster_upz,
        GeocodeResult(
            location_precision="Exact",
            district_id="BD3026",
            upazila_id="BD302602",
            landmark_id=None,
            resolved_landmark="TSC",
            coordinates=(90.395, 23.732),
            locality_name_en=None,
            locality_name_bn=None,
        ),
    )
    assert cluster_upz.location_precision == "Exact"
    assert cluster_upz.locality_name_en is None
    assert cluster_upz.locality_name_bn is None
