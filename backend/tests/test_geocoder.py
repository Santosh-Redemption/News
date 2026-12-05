"""Unit tests for Bangla/English hierarchical geocoder."""

from __future__ import annotations

import pytest

from app.pipeline.geocoder import GeoGazetteer, NullLocationNer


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
