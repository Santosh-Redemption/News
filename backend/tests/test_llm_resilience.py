"""Pure unit tests for LLM fallback, per-model cooldowns, templates, and alert batching."""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import litellm
import pytest

from app.pipeline import llm_utils, pair_verifier, summarizer
from app.pipeline.alerts import AdapterFetchResult, RawAlertItem
from app.pipeline.alerts import normalizer as alert_normalizer
from app.pipeline.alerts import poller as alert_poller
from app.pipeline.geocoder import GeocodeResult


@pytest.fixture(autouse=True)
def _reset_cooldowns_and_globals(monkeypatch: pytest.MonkeyPatch) -> None:
    llm_utils.reset_model_cooldowns()
    monkeypatch.setattr(summarizer.settings, "LLM_PROFILE", "paid")


def _dummy_usage_response(content: str = "{}") -> SimpleNamespace:
    return SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content=content))],
        usage=SimpleNamespace(prompt_tokens=10, completion_tokens=5),
    )


def _make_summary_articles() -> list[tuple[Any, Any]]:
    now = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)
    outlet_a = SimpleNamespace(id="outlet-a", name_en="Prothom Alo", name_bn="প্রথম আলো", tier=1)
    outlet_b = SimpleNamespace(id="outlet-b", name_en="The Daily Star", name_bn="ডেইলি স্টার", tier=1)
    art_a = SimpleNamespace(
        id=uuid4(),
        outlet_id="outlet-a",
        url="https://example.org/a",
        title="Dhaka traffic slowed near Motijheel",
        body="Traffic slowed near Motijheel after morning rain.",
        language="en",
        published_time=now,
        is_wire_duplicate=False,
        minhash_sig=None,
        update_count=0,
    )
    art_b = SimpleNamespace(
        id=uuid4(),
        outlet_id="outlet-b",
        url="https://example.org/b",
        title="Rain slows Motijheel traffic",
        body="Morning rain slowed Motijheel traffic today.",
        language="en",
        published_time=now,
        is_wire_duplicate=False,
        minhash_sig=None,
        update_count=0,
    )
    return [(art_a, outlet_a), (art_b, outlet_b)]


def _make_grey_zone_ctx() -> pair_verifier.PairContext:
    t = datetime(2026, 12, 9, 10, 0, tzinfo=UTC)
    return pair_verifier.PairContext(
        title_a="Flood relief distributed in Dhaka",
        body_a="Relief teams arrived in Dhaka neighborhoods.",
        lang_a="en",
        pub_a=t,
        district_a="BD3026",
        title_b="Emergency shelter opened in Dhaka",
        body_b="Volunteers assisted families in Dhaka.",
        lang_b="en",
        pub_b=t,
        district_b="BD3026",
        cos_title=0.72,
        cos_body=0.75,
        sem_score=0.76,
    )


def test_llm_utils_has_zero_ml_imports() -> None:
    """Importing llm_utils must not pull heavy ML packages into the process."""
    forbidden = {"torch", "transformers", "sentence_transformers", "onnxruntime", "gliner"}
    source = open(llm_utils.__file__, encoding="utf-8").read()
    for mod_name in forbidden:
        assert mod_name not in source


def test_should_omit_temperature_and_candidate_models() -> None:
    """Temperature is omitted for Gemini 3+ models and passed for non-Gemini-3 models."""
    assert llm_utils.should_omit_temperature("gemini/gemini-3.5-flash-lite") is True
    assert llm_utils.should_omit_temperature("gemini/gemini-3.1-flash-lite") is True
    assert llm_utils.should_omit_temperature("gemini/gemini-3-flash") is True
    assert llm_utils.should_omit_temperature("gemini/gemini-2.5-flash") is False
    assert llm_utils.should_omit_temperature("gpt-4o-mini") is False

    assert llm_utils.build_candidate_models("gemini/gemini-3.5-flash-lite") == [
        "gemini/gemini-3.5-flash-lite",
        "gemini/gemini-3.1-flash-lite",
    ]
    assert llm_utils.build_candidate_models("gemini/gemini-2.5-flash") == [
        "gemini/gemini-2.5-flash",
        "gemini/gemini-3.5-flash-lite",
    ]
    assert llm_utils.build_candidate_models("gpt-4o-mini") == ["gpt-4o-mini"]


def test_per_model_cooldown_independent_from_fallback_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Three primary failures cool down 3.5 even when 3.1 fallback succeeds."""
    now = [1000.0]
    monkeypatch.setattr(llm_utils.time, "monotonic", lambda: now[0])

    primary = "gemini/gemini-3.5-flash-lite"
    fallback = "gemini/gemini-3.1-flash-lite"

    for _ in range(2):
        llm_utils.record_model_failure(primary)
        llm_utils.record_model_success(fallback)
        assert llm_utils.is_model_in_cooldown(primary) is False
        assert llm_utils.is_model_in_cooldown(fallback) is False

    llm_utils.record_model_failure(primary)
    llm_utils.record_model_success(fallback)
    assert llm_utils.is_model_in_cooldown(primary) is True
    assert llm_utils.is_model_in_cooldown(fallback) is False

    now[0] += 119.0
    assert llm_utils.is_model_in_cooldown(primary) is True
    now[0] += 2.0
    assert llm_utils.is_model_in_cooldown(primary) is False


async def test_summarizer_per_model_cooldown_and_temperature_and_max_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Summarizer skips 3.5 after 3 failures, sets max_retries=0, and omits temp on Gemini 3."""
    monkeypatch.setattr(summarizer.settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(summarizer.settings, "CLOUD_LLM_MODEL", "gemini/gemini-3.5-flash-lite")
    monkeypatch.setattr(summarizer.settings, "DAILY_LLM_BUDGET_USD", 10.0)

    async def _fake_spend(_session: Any) -> float:
        return 0.0

    async def _fake_record(*_args: Any, **_kwargs: Any) -> None:
        return None

    async def _no_sleep(_sec: float) -> None:
        return None

    monkeypatch.setattr(summarizer, "get_today_llm_spend_usd", _fake_spend)
    monkeypatch.setattr(summarizer, "record_llm_usage", _fake_record)
    monkeypatch.setattr(summarizer.asyncio, "sleep", _no_sleep)
    monkeypatch.setattr(summarizer.litellm, "completion_cost", lambda **_kw: 0.0001)

    recorded_calls: list[dict[str, Any]] = []

    async def _fake_create_with_completion(**kwargs: Any) -> tuple[Any, Any]:
        recorded_calls.append(dict(kwargs))
        if kwargs["model"] == "gemini/gemini-3.5-flash-lite":
            raise TimeoutError("timed out")
        parsed = summarizer._LlmClusterSummary(
            headline_en="Dhaka rain slows traffic",
            headline_bn="ঢাকায় বৃষ্টিতে যানজট",
            summary_en="Rain slowed Motijheel traffic [Prothom Alo].",
            summary_bn="সকালের বৃষ্টিতে মতিঝিলে যানজট হয়েছে [প্রথম আলো]।",
            what_changed_en="Initial report.",
            what_changed_bn="প্রাথমিক প্রতিবেদন।",
            claims=[],
        )
        return parsed, _dummy_usage_response()

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(
            completions=SimpleNamespace(create_with_completion=_fake_create_with_completion)
        )
    )
    monkeypatch.setattr(summarizer.instructor, "from_litellm", lambda _fn: fake_client)

    articles = _make_summary_articles()

    for _ in range(3):
        res = await summarizer._call_llm_summarizer(object(), articles)  # type: ignore[arg-type]
        assert res is not None

    calls_before_4th = len(recorded_calls)
    res4 = await summarizer._call_llm_summarizer(object(), articles)  # type: ignore[arg-type]
    assert res4 is not None
    fourth_calls = recorded_calls[calls_before_4th:]
    assert [c["model"] for c in fourth_calls] == ["gemini/gemini-3.1-flash-lite"]

    assert all(c["max_retries"] == 0 for c in recorded_calls)
    assert all("temperature" not in c for c in recorded_calls)

    recorded_calls.clear()
    monkeypatch.setattr(summarizer.settings, "CLOUD_LLM_MODEL", "gpt-4o-mini")
    res_gpt = await summarizer._call_llm_summarizer(object(), articles)  # type: ignore[arg-type]
    assert res_gpt is not None
    assert recorded_calls[0]["model"] == "gpt-4o-mini"
    assert recorded_calls[0]["temperature"] == 0.1
    assert recorded_calls[0]["max_retries"] == 0

    for _ in range(3):
        llm_utils.record_model_failure("gpt-4o-mini")
    recorded_calls.clear()
    res_cooled = await summarizer._call_llm_summarizer(object(), articles)  # type: ignore[arg-type]
    assert res_cooled is None
    assert recorded_calls == []


async def test_normalizer_fallback_and_temperature_handling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """maybe_translate_alert_payload falls back 3.5 -> 3.1 on 503/timeout without Gemini-3 temp."""
    monkeypatch.setattr(alert_normalizer.settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(
        alert_normalizer.settings, "CLOUD_LLM_MODEL", "gemini/gemini-3.5-flash-lite"
    )
    monkeypatch.setattr(alert_normalizer.settings, "DAILY_LLM_BUDGET_USD", 10.0)

    async def _fake_spend(_session: Any) -> float:
        return 0.0

    async def _fake_record(*_args: Any, **_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(alert_normalizer, "get_today_llm_spend_usd", _fake_spend)
    monkeypatch.setattr(alert_normalizer, "record_llm_usage", _fake_record)

    calls: list[dict[str, Any]] = []

    async def _fake_acompletion(**kwargs: Any) -> Any:
        calls.append(dict(kwargs))
        if kwargs["model"] == "gemini/gemini-3.5-flash-lite":
            raise litellm.ServiceUnavailableError(
                message="503 unavailable",
                llm_provider="gemini",
                model=kwargs["model"],
            )
        return _dummy_usage_response(
            json.dumps(
                {
                    "headline": "ঢাকায় ভারী বৃষ্টির সতর্কতা",
                    "summary": "আগামী ১২ ঘণ্টায় ঢাকায় ভারী বৃষ্টি হতে পারে।",
                    "instruction": None,
                },
                ensure_ascii=False,
            )
        )

    monkeypatch.setattr(litellm, "acompletion", _fake_acompletion)
    monkeypatch.setattr(litellm, "completion_cost", lambda **_kw: 0.0001)

    payload = {
        "headline_en": "Heavy rain alert in Dhaka",
        "headline_bn": "Heavy rain alert in Dhaka",
        "summary_en": "Heavy rain expected in Dhaka over the next 12 hours.",
        "summary_bn": "Heavy rain expected in Dhaka over the next 12 hours.",
        "instruction_en": None,
        "instruction_bn": None,
    }
    out = await alert_normalizer.maybe_translate_alert_payload(
        object(),  # type: ignore[arg-type]
        dict(payload),
        source_language="en",
    )

    assert [c["model"] for c in calls] == [
        "gemini/gemini-3.5-flash-lite",
        "gemini/gemini-3.1-flash-lite",
    ]
    assert all("temperature" not in c for c in calls)
    assert all(c["timeout"] == 12 for c in calls)
    assert out["headline_bn"] == alert_normalizer.normalize_bangla(
        "ঢাকায় ভারী বৃষ্টির সতর্কতা"
    )
    assert out["summary_bn"] == alert_normalizer.normalize_bangla(
        "আগামী ১২ ঘণ্টায় ঢাকায় ভারী বৃষ্টি হতে পারে।"
    )

    calls.clear()
    monkeypatch.setattr(alert_normalizer.settings, "CLOUD_LLM_MODEL", "gemini/gemini-2.5-flash")

    async def _fake_acompletion_25(**kwargs: Any) -> Any:
        calls.append(dict(kwargs))
        return _dummy_usage_response(
            json.dumps(
                {"headline": "সতর্কতা", "summary": "বিবরণ", "instruction": None},
                ensure_ascii=False,
            )
        )

    monkeypatch.setattr(litellm, "acompletion", _fake_acompletion_25)
    await alert_normalizer.maybe_translate_alert_payload(
        object(),  # type: ignore[arg-type]
        dict(payload),
        source_language="en",
    )
    assert calls[0]["model"] == "gemini/gemini-2.5-flash"
    assert calls[0]["temperature"] == 0.1


async def test_pair_verifier_fallback_and_temperature_handling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """HybridLlmPairVerifier.verify falls back 3.5 -> 3.1 on timeout and omits Gemini-3 temp."""
    monkeypatch.setattr(pair_verifier.settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(pair_verifier.settings, "CLOUD_LLM_MODEL", "gemini/gemini-3.5-flash-lite")
    monkeypatch.setattr(pair_verifier.settings, "GREY_ZONE_VERIFIER", "hybrid")
    monkeypatch.setattr(pair_verifier.settings, "GREY_ZONE_LLM_ENABLED", True)

    calls: list[dict[str, Any]] = []

    async def _fake_create_with_completion(**kwargs: Any) -> tuple[Any, Any]:
        calls.append(dict(kwargs))
        if kwargs["model"] == "gemini/gemini-3.5-flash-lite":
            raise TimeoutError("request timed out")
        return pair_verifier._LlmPairDecisionOutput(decision="same_event"), _dummy_usage_response()

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(
            completions=SimpleNamespace(create_with_completion=_fake_create_with_completion)
        )
    )
    monkeypatch.setattr(pair_verifier.instructor, "from_litellm", lambda _fn: fake_client)
    monkeypatch.setattr(pair_verifier.litellm, "completion_cost", lambda **_kw: 0.0001)

    verifier = pair_verifier.HybridLlmPairVerifier()
    decision = await verifier.verify(None, _make_grey_zone_ctx())

    assert decision == "same_event"
    assert [c["model"] for c in calls] == [
        "gemini/gemini-3.5-flash-lite",
        "gemini/gemini-3.1-flash-lite",
    ]
    assert all("temperature" not in c for c in calls)
    assert all(c["timeout"] == 12 for c in calls)

    calls.clear()
    monkeypatch.setattr(pair_verifier.settings, "CLOUD_LLM_MODEL", "gpt-4o-mini")
    decision_gpt = await verifier.verify(None, _make_grey_zone_ctx())
    assert decision_gpt == "same_event"
    assert calls[0]["model"] == "gpt-4o-mini"
    assert calls[0]["temperature"] == 0.0


async def test_deterministic_bangla_templates_for_usf_bmd_and_usgs_quake(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """BMD USF and USGS alerts render deterministic Bangla via gazetteer with zero LLM calls."""
    class _FakeGazetteer:
        districts = {
            "BD3026": SimpleNamespace(
                id="BD3026",
                name_en="Dhaka",
                name_bn="ঢাকা",
                name_bn_norm="ঢাকা",
                dc_coordinates=(90.4125, 23.8103),
            ),
            "BD6091": SimpleNamespace(
                id="BD6091",
                name_en="Sylhet",
                name_bn="সিলেট",
                name_bn_norm="সিলেট",
                dc_coordinates=(91.8687, 24.8949),
            ),
        }

        def geocode(
            self,
            _title: str,
            _body: str,
            *,
            language: str = "en",
            outlet_district_id: str | None = None,
        ) -> GeocodeResult:
            del language
            if outlet_district_id and outlet_district_id in self.districts:
                dist = self.districts[outlet_district_id]
                return GeocodeResult(
                    location_precision="District-wide",
                    district_id=dist.id,
                    upazila_id=None,
                    landmark_id=None,
                    resolved_landmark=None,
                    coordinates=dist.dc_coordinates,
                    extracted_district_ids=[dist.id],
                )
            return GeocodeResult(
                location_precision="National",
                district_id=None,
                upazila_id=None,
                landmark_id=None,
                resolved_landmark=None,
                coordinates=None,
                extracted_district_ids=[],
            )

    source_bmd = SimpleNamespace(
        id="bmd-usf-weather",
        name_en="BMD Weather",
        name_bn="বিএমডি আবহাওয়া",
        source_url="https://usf.bmd.gov.bd",
        language="en",
        alert_category="weather",
        priority_tier=1,
        default_severity="moderate",
        adapter_config={},
    )
    source_usgs = SimpleNamespace(
        id="usgs-quake",
        name_en="USGS Earthquakes",
        name_bn="ইউএসজিএস ভূমিকম্প",
        source_url="https://earthquake.usgs.gov",
        language="en",
        alert_category="earthquake",
        priority_tier=1,
        default_severity="moderate",
        adapter_config={},
    )
    gazetteer = _FakeGazetteer()

    bmd_cases = [
        (1, "Moderately Heavy", "Sylhet", "BD6091", "mm", "44", 30.0, 48.2, 65.5, "বৃষ্টিপাত"),
        (9, "Moderate", "Dhaka", "BD3026", "km/h", "30", 25, 32, 41, "দমকা হাওয়া"),
        (21, "Mild", "Dhaka", "BD3026", "°C", "36", 35.1, 36.4, 37.8, "তাপপ্রবাহ"),
        (22, "Severe", "Sylhet", "BD6091", "°C", "8", 5.2, 6.8, 7.9, "শৈত্যপ্রবাহ"),
    ]
    payloads: list[dict[str, Any]] = []
    for param_id, cat, dist_name, dist_id, unit, thr, vmin, vavg, vmax, bn_kw in bmd_cases:
        raw = RawAlertItem(
            external_id=f"usf-{param_id}-{dist_id}",
            title=f"Hazard {cat} Alert — {dist_name}",
            summary=f"BMD forecast (2026-12-09 to 2026-12-10) for {dist_name}.",
            severity="moderate",
            raw_payload={
                "explicit_district_id": dist_id,
                "template_meta": {
                    "kind": "usf_bmd",
                    "param_id": param_id,
                    "category": cat,
                    "district": dist_name,
                    "explicit_district_id": dist_id,
                    "step_start": "2026-12-09",
                    "step_end": "2026-12-10",
                    "val_min": vmin,
                    "val_avg": vavg,
                    "val_max": vmax,
                    "unit": unit,
                    "threshold": thr,
                },
            },
        )
        p = alert_normalizer.normalize_and_geocode_alert(
            raw,
            source_bmd,  # type: ignore[arg-type]
            gazetteer,  # type: ignore[arg-type]
        )
        dist_bn = gazetteer.districts[dist_id].name_bn
        assert dist_bn in p["headline_bn"]
        assert alert_normalizer.normalize_bangla(bn_kw) in p["headline_bn"]
        assert p["headline_bn"] != p["headline_en"]
        assert p["summary_bn"] != p["summary_en"]
        assert "2026-12-09" in p["summary_bn"]
        assert "2026-12-10" in p["summary_bn"]
        assert str(vmax) in p["summary_bn"]
        assert str(thr) in p["summary_bn"]
        payloads.append(p)

    # USGS earthquake with district resolved + without district resolved
    raw_quake_bd = RawAlertItem(
        external_id="usgs-bd-1",
        title="M 5.2 - 10 km NE of Dhaka, Bangladesh",
        summary="Magnitude 5.2 earthquake reported 10 km NE of Dhaka, Bangladesh at 15.4 km depth.",
        coordinates=(90.45, 23.85),
        raw_payload={
            "explicit_district_id": "BD3026",
            "template_meta": {
                "kind": "usgs_quake",
                "mag": 5.2,
                "place": "10 km NE of Dhaka, Bangladesh",
                "depth_km": 15.4,
            },
        },
    )
    quake_bd = alert_normalizer.normalize_and_geocode_alert(
        raw_quake_bd,
        source_usgs,  # type: ignore[arg-type]
        gazetteer,  # type: ignore[arg-type]
    )
    assert "5.2" in quake_bd["headline_bn"]
    assert "ঢাকা" in quake_bd["headline_bn"]
    assert "15.4" in quake_bd["summary_bn"]
    assert quake_bd["headline_bn"] != quake_bd["headline_en"]
    assert quake_bd["summary_bn"] != quake_bd["summary_en"]
    payloads.append(quake_bd)

    raw_quake_regional = RawAlertItem(
        external_id="usgs-reg-1",
        title="M 4.8 - 25 km W of Agartala, India",
        summary="Magnitude 4.8 earthquake reported 25 km W of Agartala, India at 10.0 km depth.",
        coordinates=(91.0, 23.8),
        raw_payload={
            "template_meta": {
                "kind": "usgs_quake",
                "mag": 4.8,
                "place": "25 km W of Agartala, India",
                "depth_km": 10.0,
            },
        },
    )
    quake_reg = alert_normalizer.normalize_and_geocode_alert(
        raw_quake_regional,
        source_usgs,  # type: ignore[arg-type]
        gazetteer,  # type: ignore[arg-type]
    )
    assert "4.8" in quake_reg["headline_bn"]
    assert "Agartala" in quake_reg["summary_bn"]
    assert "10.0" in quake_reg["summary_bn"]
    assert quake_reg["headline_bn"] != quake_reg["headline_en"]
    assert quake_reg["summary_bn"] != quake_reg["summary_en"]
    payloads.append(quake_reg)

    # Deterministic bilingual payloads trigger zero LLM calls in maybe_translate_alert_batch.
    monkeypatch.setattr(alert_normalizer.settings, "LLM_API_KEY", "test-key")

    def _boom(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("LLM should not be called for deterministic template payloads")

    monkeypatch.setattr(litellm, "acompletion", _boom)
    await alert_normalizer.maybe_translate_alert_batch(
        object(),  # type: ignore[arg-type]
        payloads,
        source_language="en",
    )


async def test_maybe_translate_alert_batch_chunking_direction_partial_and_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Batch translator chunks by item/char caps, groups direction, tolerates partial IDs."""
    monkeypatch.setattr(alert_normalizer.settings, "LLM_API_KEY", "test-key")
    monkeypatch.setattr(
        alert_normalizer.settings, "CLOUD_LLM_MODEL", "gemini/gemini-3.5-flash-lite"
    )
    monkeypatch.setattr(alert_normalizer.settings, "DAILY_LLM_BUDGET_USD", 10.0)

    async def _fake_spend(_session: Any) -> float:
        return 0.0

    async def _fake_record(*_args: Any, **_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(alert_normalizer, "get_today_llm_spend_usd", _fake_spend)
    monkeypatch.setattr(alert_normalizer, "record_llm_usage", _fake_record)
    monkeypatch.setattr(litellm, "completion_cost", lambda **_kw: 0.0001)

    batch_calls: list[dict[str, Any]] = []

    async def _fake_create_with_completion(**kwargs: Any) -> tuple[Any, Any]:
        batch_calls.append(dict(kwargs))
        if kwargs["model"] == "gemini/gemini-3.5-flash-lite":
            raise TimeoutError("3.5 timed out")
        items_in = json.loads(kwargs["messages"][1]["content"])
        system_msg = kwargs["messages"][0]["content"]
        is_to_en = "concise English" in system_msg
        translated: list[alert_normalizer._TranslatedAlertItem] = []
        for item in items_in:
            # Simulate partial success: omit item with headline "SkipMe"
            if item["headline"] == "SkipMe":
                continue
            prefix = "EN:" if is_to_en else "BN:"
            translated.append(
                alert_normalizer._TranslatedAlertItem(
                    id=item["id"],
                    headline=f"{prefix}{item['headline']}",
                    summary=f"{prefix}{item['summary']}",
                    instruction=None,
                )
            )
        return alert_normalizer._TranslatedAlertBatch(items=translated), _dummy_usage_response()

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(
            completions=SimpleNamespace(create_with_completion=_fake_create_with_completion)
        )
    )
    import instructor

    monkeypatch.setattr(instructor, "from_litellm", lambda _fn: fake_client)

    payloads = [
        {
            "headline_en": "Alert One",
            "headline_bn": "Alert One",
            "summary_en": "Summary One",
            "summary_bn": "Summary One",
            "instruction_en": None,
            "instruction_bn": None,
        },
        {
            "headline_en": "SkipMe",
            "headline_bn": "SkipMe",
            "summary_en": "Summary Skip",
            "summary_bn": "Summary Skip",
            "instruction_en": None,
            "instruction_bn": None,
        },
        {
            "headline_en": "Alert Three",
            "headline_bn": "Alert Three",
            "summary_en": "Summary Three",
            "summary_bn": "Summary Three",
            "instruction_en": None,
            "instruction_bn": None,
        },
        {
            "headline_en": "Oversized " + ("X" * 400),
            "headline_bn": "Oversized " + ("X" * 400),
            "summary_en": "Long summary " + ("Y" * 400),
            "summary_bn": "Long summary " + ("Y" * 400),
            "instruction_en": None,
            "instruction_bn": None,
        },
        {
            "headline_en": "ঢাকায় সতর্কতা",
            "headline_bn": "ঢাকায় সতর্কতা",
            "summary_en": "ভারী বৃষ্টির সম্ভাবনা।",
            "summary_bn": "ভারী বৃষ্টির সম্ভাবনা।",
            "instruction_en": None,
            "instruction_bn": None,
        },
    ]

    await alert_normalizer.maybe_translate_alert_batch(
        object(),  # type: ignore[arg-type]
        payloads,
        source_language="en",
        max_batch_items=2,
        max_batch_chars=250,
    )

    # First batch tried 3.5 -> failed -> fell back to 3.1; remaining batches succeeded on 3.1/3.5.
    assert any(c["model"] == "gemini/gemini-3.1-flash-lite" for c in batch_calls)
    assert all(c["max_retries"] == 0 for c in batch_calls)
    assert all("temperature" not in c for c in batch_calls)

    # Partial success: SkipMe stayed untouched, others translated according to direction.
    assert payloads[0]["headline_bn"] == "BN:Alert One"
    assert payloads[1]["headline_bn"] == "SkipMe"
    assert payloads[1]["summary_bn"] == "Summary Skip"
    assert payloads[2]["headline_bn"] == "BN:Alert Three"
    # Oversized item (> max_batch_chars=250) still translated in its own singleton batch.
    assert payloads[3]["headline_bn"].startswith("BN:Oversized ")
    # Bangla-source item grouped into bn->en direction.
    assert payloads[4]["headline_en"].startswith("EN:")


async def test_poller_backfill_retries_untranslated_and_respects_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_persist_source_items retries untranslated active alerts up to cap and skips translated."""
    monkeypatch.setattr(alert_poller.settings, "LLM_API_KEY", "test-key")

    source = SimpleNamespace(
        id="bmd-test",
        name_en="BMD",
        name_bn="বিএমডি",
        source_url="https://example.org/alerts",
        language="en",
        alert_category="weather",
        priority_tier=1,
        default_severity="moderate",
        adapter_config={},
    )

    class _FakeGazetteer:
        districts: dict[str, Any] = {}

        def geocode(self, *_args: Any, **_kwargs: Any) -> GeocodeResult:
            return GeocodeResult(
                location_precision="National",
                district_id=None,
                upazila_id=None,
                landmark_id=None,
                resolved_landmark=None,
                coordinates=None,
                extracted_district_ids=[],
            )

    items = [
        RawAlertItem(external_id="translated", title="Alert 0", summary="Summary 0"),
        RawAlertItem(external_id="untranslated-1", title="Alert 1", summary="Summary 1"),
        RawAlertItem(external_id="untranslated-2", title="Alert 2", summary="Summary 2"),
        RawAlertItem(external_id="untranslated-3", title="Alert 3", summary="Summary 3"),
        RawAlertItem(external_id="brand-new", title="Alert 4", summary="Summary 4"),
    ]

    existing_rows_by_ext_id: dict[str, tuple[bool, str, str, str, str]] = {
        "translated": (True, "Alert 0", "সতর্কতা ০", "Summary 0", "বিবরণ ০"),
        "untranslated-1": (True, "Alert 1", "Alert 1", "Summary 1", "Summary 1"),
        "untranslated-2": (True, "Alert 2", "Alert 2", "Summary 2", "Summary 2"),
        "untranslated-3": (True, "Alert 3", "Alert 3", "Summary 3", "Summary 3"),
    }

    class _FakeResult:
        def __init__(self, row: tuple[bool, str, str, str, str] | None) -> None:
            self._row = row

        def first(self) -> tuple[bool, str, str, str, str] | None:
            return self._row

    class _FakeSession:
        def __init__(self) -> None:
            self._idx = 0

        async def execute(self, _stmt: Any) -> _FakeResult:
            ext_id = items[self._idx].external_id
            self._idx += 1
            return _FakeResult(existing_rows_by_ext_id.get(ext_id))

    translated_ids: list[str] = []

    async def _fake_translate_batch(
        _session: Any,
        payloads: list[dict[str, Any]],
        *,
        source_language: str = "en",
    ) -> list[dict[str, Any]]:
        del source_language
        for payload in payloads:
            translated_ids.append(payload["external_id"])
            payload["headline_bn"] = f"অনুবাদ {payload['external_id']}"
            payload["summary_bn"] = f"বিবরণ {payload['external_id']}"
        return payloads

    async def _fake_upsert(_session: Any, payload: dict[str, Any]) -> tuple[Any, bool]:
        return (
            SimpleNamespace(
                is_active=payload["is_active"],
                primary_district_id=None,
                issued_at=payload["issued_at"],
                expires_at=payload["expires_at"],
            ),
            False,
        )

    monkeypatch.setattr(alert_poller, "maybe_translate_alert_batch", _fake_translate_batch)
    monkeypatch.setattr(alert_poller, "upsert_alert", _fake_upsert)

    stats = {"upserted_alerts": 0, "changed_alerts": 0, "expired_alerts": 0}
    await alert_poller._persist_source_items(
        _FakeSession(),  # type: ignore[arg-type]
        source,  # type: ignore[arg-type]
        items,
        _FakeGazetteer(),  # type: ignore[arg-type]
        stats=stats,
        max_backfill_translations=2,
    )

    assert "translated" not in translated_ids
    assert translated_ids == ["untranslated-1", "untranslated-2", "brand-new"]
    assert stats["upserted_alerts"] == 5


async def test_poller_existing_mirrored_row_upgrades_to_deterministic_bangla_outside_savepoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Existing mirrored-English DB rows upgrade to deterministic Bangla; batch runs outside txn."""
    monkeypatch.setattr(alert_poller.settings, "LLM_API_KEY", "test-key")

    now = datetime(2026, 12, 9, 10, 0, tzinfo=UTC)
    source = SimpleNamespace(
        id="bmd-usf-weather",
        name_en="BMD Weather",
        name_bn="বিএমডি আবহাওয়া",
        source_url="https://usf.bmd.gov.bd",
        language="en",
        alert_category="weather",
        priority_tier=1,
        default_severity="moderate",
        adapter_type="json_api",
        poll_interval_seconds=600,
        last_polled_at=now - timedelta(hours=1),
        consecutive_failures=0,
        last_etag=None,
        last_modified=None,
        adapter_config={},
    )

    class _FakeGazetteer:
        districts = {
            "BD3026": SimpleNamespace(
                id="BD3026",
                name_en="Dhaka",
                name_bn="ঢাকা",
                name_bn_norm="ঢাকা",
                dc_coordinates=(90.4125, 23.8103),
            ),
        }

        def geocode(
            self,
            _title: str,
            _body: str,
            *,
            language: str = "en",
            outlet_district_id: str | None = None,
        ) -> GeocodeResult:
            del language, outlet_district_id
            dist = self.districts["BD3026"]
            return GeocodeResult(
                location_precision="District-wide",
                district_id="BD3026",
                upazila_id=None,
                landmark_id=None,
                resolved_landmark=None,
                coordinates=dist.dc_coordinates,
                extracted_district_ids=["BD3026"],
            )

    raw_bmd = RawAlertItem(
        external_id="usf-21-2026-12-09-BD3026",
        title="Heatwave Mild Alert — Dhaka",
        summary="BMD forecast (2026-12-09 to 2026-12-10) for Dhaka.",
        raw_payload={
            "explicit_district_id": "BD3026",
            "template_meta": {
                "kind": "usf_bmd",
                "param_id": 21,
                "category": "Mild",
                "district": "Dhaka",
                "explicit_district_id": "BD3026",
                "step_start": "2026-12-09",
                "step_end": "2026-12-10",
                "val_min": 35.0,
                "val_avg": 36.2,
                "val_max": 37.5,
                "unit": "°C",
                "threshold": "36",
            },
        },
    )
    raw_llm = RawAlertItem(
        external_id="generic-1",
        title="River erosion warning",
        summary="River bank erosion reported.",
    )
    raw_llm_untranslated = RawAlertItem(
        external_id="generic-2",
        title="Landslide alert",
        summary="Heavy rain triggered landslide risk.",
    )

    existing_rows = {
        "usf-21-2026-12-09-BD3026": (
            True,
            "Heatwave Mild Alert — Dhaka",
            "Heatwave Mild Alert — Dhaka",  # mirrored English in DB!
            "BMD forecast (2026-12-09 to 2026-12-10) for Dhaka.",
            "BMD forecast (2026-12-09 to 2026-12-10) for Dhaka.",  # mirrored English in DB!
        ),
        "generic-1": (
            True,
            "River erosion warning",
            "নদী ভাঙন সতর্কতা",  # already translated in DB!
            "River bank erosion reported.",
            "নদী ভাঙনের খবর পাওয়া গেছে।",
        ),
        "generic-2": (
            True,
            "Landslide alert",
            "Landslide alert",  # mirrored English in DB -> needs backfill!
            "Heavy rain triggered landslide risk.",
            "Heavy rain triggered landslide risk.",
        ),
    }

    events: list[str] = []

    class _FakeSession:
        def __init__(self) -> None:
            self._in_nested = False
            self._idx = 0
            self._ext_ids = ["usf-21-2026-12-09-BD3026", "generic-1", "generic-2"]

        @asynccontextmanager
        async def begin_nested(self):
            events.append("enter_nested")
            self._in_nested = True
            try:
                yield self
            finally:
                self._in_nested = False
                events.append("exit_nested")

        async def execute(self, _stmt: Any) -> Any:
            events.append(f"execute_in_nested={self._in_nested}")
            ext_id = self._ext_ids[self._idx]
            self._idx += 1
            row = existing_rows.get(ext_id)
            return SimpleNamespace(first=lambda: row)

        async def flush(self) -> None:
            return None

    upserted_payloads: list[dict[str, Any]] = []

    async def _fake_upsert(_session: Any, payload: dict[str, Any]) -> tuple[Any, bool]:
        events.append(f"upsert_in_nested={_session._in_nested}")
        upserted_payloads.append(dict(payload))
        return (
            SimpleNamespace(
                id=uuid4(),
                source_id=payload["source_id"],
                alert_category=payload["alert_category"],
                severity=payload["severity"],
                is_high_priority=payload["is_high_priority"],
                is_active=payload["is_active"],
                primary_district_id=payload["primary_district_id"],
                issued_at=payload["issued_at"],
                expires_at=payload["expires_at"],
            ),
            False,
        )

    batch_calls: list[list[str]] = []

    async def _fake_translate_batch(
        session: Any,
        payloads: list[dict[str, Any]],
        *,
        source_language: str = "en",
    ) -> list[dict[str, Any]]:
        del source_language
        events.append(f"translate_in_nested={session._in_nested}")
        batch_calls.append([p["external_id"] for p in payloads])
        return payloads

    async def _fake_list_sources(_session: Any) -> list[Any]:
        return [source]

    async def _fake_fetch(_client: Any, _source: Any) -> AdapterFetchResult:
        return AdapterFetchResult(items=[raw_bmd, raw_llm, raw_llm_untranslated])

    async def _fake_expire(_session: Any, _now: Any) -> list[Any]:
        return []

    @asynccontextmanager
    async def _fake_client_factory(**_kwargs: Any):
        yield object()

    monkeypatch.setattr(alert_poller, "list_active_alert_sources", _fake_list_sources)
    monkeypatch.setattr(alert_poller, "_fetch_source_items", _fake_fetch)
    monkeypatch.setattr(alert_poller, "maybe_translate_alert_batch", _fake_translate_batch)
    monkeypatch.setattr(alert_poller, "upsert_alert", _fake_upsert)
    monkeypatch.setattr(alert_poller, "expire_stale_alerts", _fake_expire)

    await alert_poller.poll_due_alert_sources(
        _FakeSession(),  # type: ignore[arg-type]
        gazetteer=_FakeGazetteer(),  # type: ignore[arg-type]
        force_all=True,
        client_factory=_fake_client_factory,  # type: ignore[arg-type]
    )

    # Only generic-2 needed LLM translation; deterministic BMD and generic-1 were skipped.
    assert batch_calls == [["generic-2"]]
    # DB lookup & LLM batch translation executed outside begin_nested; upserts inside begin_nested.
    assert "execute_in_nested=False" in events
    assert "translate_in_nested=False" in events
    assert "upsert_in_nested=True" in events
    assert events.index("translate_in_nested=False") < events.index("enter_nested")

    bmd_upserted = next(p for p in upserted_payloads if p["external_id"] == raw_bmd.external_id)
    assert "তাপপ্রবাহ" in bmd_upserted["headline_bn"]
    assert "ঢাকা" in bmd_upserted["headline_bn"]
    assert bmd_upserted["headline_bn"] != bmd_upserted["headline_en"]
    assert bmd_upserted["summary_bn"] != bmd_upserted["summary_en"]

    llm_upserted = next(p for p in upserted_payloads if p["external_id"] == "generic-1")
    assert llm_upserted["headline_bn"] == "নদী ভাঙন সতর্কতা"
    assert llm_upserted["summary_bn"] == "নদী ভাঙনের খবর পাওয়া গেছে।"


def test_llm_pair_decision_output_coerces_single_item_list_and_whitespace() -> None:
    """_LlmPairDecisionOutput unwraps single-element lists and rejects invalid values."""
    from pydantic import ValidationError

    assert pair_verifier._LlmPairDecisionOutput(decision=["different"]).decision == "different"
    assert pair_verifier._LlmPairDecisionOutput(decision=["same_event"]).decision == "same_event"
    assert pair_verifier._LlmPairDecisionOutput(decision=("followup",)).decision == "followup"
    assert pair_verifier._LlmPairDecisionOutput(decision="  Different ").decision == "different"

    for bad in ([], ["different", "followup"], "unknown", 123):
        with pytest.raises(ValidationError):
            pair_verifier._LlmPairDecisionOutput(decision=bad)


def _make_batch_cluster_input() -> summarizer.ClusterSummaryInput:
    now = datetime(2026, 12, 18, 10, 0, tzinfo=UTC)
    cid = uuid4()
    s1 = summarizer.SummarySourceSnapshot(
        id=uuid4(),
        outlet_id="outlet-a",
        outlet_name_en="Prothom Alo",
        outlet_name_bn="প্রথম আলো",
        outlet_scope="national",
        language="en",
        title="Headline A",
        body="Body text A.",
        url="https://example.org/a",
        published_time=now,
    )
    s2 = summarizer.SummarySourceSnapshot(
        id=uuid4(),
        outlet_id="outlet-b",
        outlet_name_en="The Daily Star",
        outlet_name_bn="ডেইলি স্টার",
        outlet_scope="national",
        language="en",
        title="Headline B",
        body="Body text B.",
        url="https://example.org/b",
        published_time=now,
    )
    return summarizer.ClusterSummaryInput(cluster_id=cid, sources=[s1, s2])


@pytest.mark.asyncio
async def test_summarizer_does_not_bisect_on_rate_limit_transient_or_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Batch summarizer must not cascade 2N-1 calls on 429, 503, or Timeout errors."""
    monkeypatch.setattr(summarizer.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(summarizer.settings, "CLOUD_LLM_MODEL", "auto:bangla")
    monkeypatch.setattr(summarizer.settings, "LLM_API_KEY", "proxy-test-key")
    monkeypatch.setattr(summarizer.litellm, "completion_cost", lambda **_kw: 0.0)

    clusters = [_make_batch_cluster_input() for _ in range(4)]

    for err in (
        litellm.RateLimitError(
            message="429 too many requests",
            llm_provider="openai",
            model="openai/auto:bangla",
        ),
        litellm.ServiceUnavailableError(
            message="503 unavailable",
            llm_provider="openai",
            model="openai/auto:bangla",
        ),
        TimeoutError("request timed out"),
    ):
        llm_utils.reset_model_cooldowns()
        call_count = [0]

        async def _fail_create(
            _cnt: list[int] = call_count,
            _err: Exception = err,
            **_kwargs: Any,
        ) -> Any:
            _cnt[0] += 1
            raise _err

        fake_client = SimpleNamespace(
            chat=SimpleNamespace(completions=SimpleNamespace(create_with_completion=_fail_create))
        )
        monkeypatch.setattr(
            summarizer.instructor,
            "from_litellm",
            lambda _fn, _c=fake_client, **_kw: _c,
        )

        res, usage, _exh = await summarizer.synthesize_cluster_batch_llm(clusters)
        assert res == {}
        assert usage == []
        assert call_count[0] == 1


@pytest.mark.asyncio
async def test_summarizer_persists_not_found_404_parks_alongside_daily_quota(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both batch and single summarizers persist 404 not_found parks when daily parking enabled."""
    monkeypatch.setattr(summarizer.settings, "LLM_PROFILE", "free")
    monkeypatch.setattr(summarizer.settings, "CLOUD_LLM_MODEL", "gemini/gemini-3.5-flash-lite")
    monkeypatch.setattr(summarizer.settings, "LLM_API_KEY", "free-test-key")
    monkeypatch.setattr(summarizer.litellm, "completion_cost", lambda **_kw: 0.0)

    async def _fail_404(**kwargs: Any) -> Any:
        raise litellm.NotFoundError(
            message="404 model not found",
            llm_provider="gemini",
            model=kwargs["model"],
        )

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create_with_completion=_fail_404))
    )
    monkeypatch.setattr(summarizer.instructor, "from_litellm", lambda _fn, **_kw: fake_client)

    # 1. Batch path returns exhausted_models entries for 404 parks
    batch_items = [_make_batch_cluster_input()]
    _res, _usage, exh = await summarizer.synthesize_cluster_batch_llm(batch_items)
    assert any(m == "gemini/gemini-3.5-flash-lite" for m, _until in exh)

    # 2. Single path persists 404 parks via persist_model_exhausted_safe
    llm_utils.reset_model_cooldowns()
    persisted: list[str] = []

    async def _fake_persist(_sess: Any, *, model: str, **_kw: Any) -> None:
        persisted.append(model)

    monkeypatch.setattr(summarizer, "persist_model_exhausted_safe", _fake_persist)
    single_res = await summarizer._call_llm_summarizer(
        object(),  # type: ignore[arg-type]
        _make_summary_articles(),
    )
    assert single_res is None
    assert "gemini/gemini-3.5-flash-lite" in persisted


@pytest.mark.asyncio
async def test_worker_commits_llm_ledger_isolated_from_cluster_rollback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """LLM usage & exhaustion ledger commits survive a subsequent cluster commit rollback."""
    from app import worker

    monkeypatch.setattr(worker.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(worker.settings, "CLOUD_LLM_MODEL", "auto:bangla")
    monkeypatch.setattr(worker.settings, "LLM_API_KEY", "proxy-test-key")
    monkeypatch.setattr(worker.settings, "LLM_SUMMARY_CONCURRENCY", 1)
    monkeypatch.setattr(worker.settings, "LLM_SUMMARY_BATCH_ITEMS", 2)
    monkeypatch.setattr(worker.settings, "LLM_SUMMARY_BATCH_CHARS", 24_000)

    cid = uuid4()
    now = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    cluster = SimpleNamespace(
        id=cid,
        event_time=now,
        location_precision="District-wide",
        district_id="BD3026",
        content_type="news",
        summary_en="",
        current_revision_no=1,
        cluster_languages=["en"],
    )
    articles = _make_summary_articles()

    class _TransactionalFakeSession:
        def __init__(self) -> None:
            self.pending_ledger: list[str] = []
            self.committed_ledger: list[str] = []
            self.pending_clusters: list[str] = []
            self.committed_clusters: list[str] = []
            self.rollbacks = 0
            self.is_active = True

        async def get(self, _model: Any, pk: Any) -> Any:
            return cluster if pk == cid else None

        @asynccontextmanager
        async def begin_nested(self):
            yield self

        async def commit(self) -> None:
            if self.pending_clusters:
                raise RuntimeError("simulated cluster commit failure")
            self.committed_ledger.extend(self.pending_ledger)
            self.pending_ledger.clear()

        async def rollback(self) -> None:
            self.rollbacks += 1
            self.pending_ledger.clear()
            self.pending_clusters.clear()
            self.is_active = True

    sess = _TransactionalFakeSession()

    async def _fake_list_articles(_s: Any, _cid: Any, **_kw: Any) -> Any:
        return articles

    async def _fake_list_revs(_s: Any, _cid: Any) -> list[Any]:
        return []

    async def _fake_batch_llm(
        batch: list[summarizer.ClusterSummaryInput], **_kw: Any
    ) -> tuple[dict[Any, summarizer.SummarySynthesisResult], list[Any], list[Any]]:
        out = {
            item.cluster_id: summarizer.SummarySynthesisResult(
                headline_en="H",
                headline_bn="শ",
                summary_en="Summary [Prothom Alo].",
                summary_bn="সারাংশ [প্রথম আলো]।",
                what_changed_en="Initial",
                what_changed_bn="প্রাথমিক",
                fact_attributions=[],
                used_llm=True,
            )
            for item in batch
        }
        usage = [
            summarizer.LlmUsageRecord(
                model="openai/auto:bangla",
                prompt_tokens=200,
                completion_tokens=80,
                cost_usd=0.01,
                items=len(batch),
            )
        ]
        exh = [("gemini/gemini-3.5-flash-lite", now + timedelta(hours=4))]
        return out, usage, exh

    async def _fake_persist_usage(s: Any, *, model: str, **_kw: Any) -> None:
        s.pending_ledger.append(f"usage:{model}")

    async def _fake_record_llm(s: Any, **_kw: Any) -> None:
        s.pending_ledger.append("cost:0.01")

    async def _fake_persist_exh(s: Any, *, model: str, **_kw: Any) -> None:
        s.pending_ledger.append(f"exh:{model}")

    async def _fake_apply(s: Any, _cluster: Any, **_kw: Any) -> bool:
        s.pending_clusters.append(str(cid))
        return True

    monkeypatch.setattr(worker, "list_cluster_articles", _fake_list_articles)
    monkeypatch.setattr(worker, "list_cluster_revisions", _fake_list_revs)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _fake_batch_llm)
    monkeypatch.setattr(worker, "persist_model_usage_safe", _fake_persist_usage)
    monkeypatch.setattr(worker, "record_llm_usage", _fake_record_llm)
    monkeypatch.setattr(worker, "persist_model_exhausted_safe", _fake_persist_exh)
    monkeypatch.setattr(worker, "apply_cluster_summary_and_emit", _fake_apply)
    monkeypatch.setattr(worker, "_DEFAULT_APPLY_CLUSTER_SUMMARY", _fake_apply)

    summarized = await worker._run_coalesced_llm_summaries(
        sess,  # type: ignore[arg-type]
        {cid: {"trigger_article_ids": [uuid4()]}},
        {},
        SimpleNamespace(),  # type: ignore[arg-type]
    )
    assert summarized == 0
    assert sess.rollbacks == 1
    assert "usage:openai/auto:bangla" in sess.committed_ledger
    assert "cost:0.01" in sess.committed_ledger
    assert "exh:gemini/gemini-3.5-flash-lite" in sess.committed_ledger


@pytest.mark.asyncio
async def test_worker_clears_bulk_caches_and_rolls_back_when_ledger_commit_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When isolated ledger commit fails, caller rolls back and clears bulk caches."""
    from sqlalchemy.ext.asyncio import AsyncSession

    from app import worker

    monkeypatch.setattr(worker.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(worker.settings, "CLOUD_LLM_MODEL", "auto:bangla")
    monkeypatch.setattr(worker.settings, "LLM_API_KEY", "proxy-test-key")
    monkeypatch.setattr(worker.settings, "LLM_SUMMARY_CONCURRENCY", 1)
    monkeypatch.setattr(worker.settings, "LLM_SUMMARY_BATCH_ITEMS", 2)
    monkeypatch.setattr(worker.settings, "LLM_SUMMARY_BATCH_CHARS", 24_000)

    cid = uuid4()
    now = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    cluster = SimpleNamespace(
        id=cid,
        event_time=now,
        location_precision="National",
        district_id=None,
        content_type="news",
        summary_en="",
        summary_attempts=0,
        updated_at=now,
        current_revision_no=1,
        cluster_languages=["en"],
    )
    articles = _make_summary_articles()

    class _FakeScalarResult:
        def __init__(self, rows: list[Any]) -> None:
            self._rows = rows

        def scalars(self) -> _FakeScalarResult:
            return self

        def all(self) -> list[Any]:
            return list(self._rows)

        def first(self) -> Any:
            return self._rows[0] if self._rows else None

    class _BulkFakeAsyncSession(AsyncSession):
        def __init__(self) -> None:
            self._active = True
            self.rollbacks = 0
            self.ledger_commit_failed = False
            self.cluster_commits = 0
            self.get_calls: list[Any] = []
            self.pending_ledger: list[str] = []
            self.pending_clusters: list[str] = []

        @property
        def is_active(self) -> bool:  # type: ignore[override]
            return self._active

        def in_transaction(self) -> bool:
            return False

        def expunge_all(self) -> None:
            return None

        def __contains__(self, _instance: object) -> bool:
            return False

        async def merge(self, obj: Any, load: bool = True) -> Any:
            del load
            return obj

        async def execute(self, stmt: Any, *_args: Any, **_kwargs: Any) -> _FakeScalarResult:
            text = str(stmt)
            if text.startswith("SELECT news_clusters.summary_status,"):
                return _FakeScalarResult([("in_progress", now)])
            return _FakeScalarResult([cluster])

        async def get(self, _model: Any, pk: Any, **_kwargs: Any) -> Any:
            self.get_calls.append(pk)
            return cluster if pk == cid else None

        @asynccontextmanager
        async def begin_nested(self):
            yield self

        async def flush(self, *_args: Any, **_kwargs: Any) -> None:
            return None

        async def commit(self) -> None:
            if self.pending_ledger and not self.ledger_commit_failed:
                self.ledger_commit_failed = True
                self._active = False
                raise RuntimeError("simulated ledger commit failure")
            if self.pending_clusters:
                self.cluster_commits += 1
                self.pending_clusters.clear()

        async def rollback(self) -> None:
            self.rollbacks += 1
            self.pending_ledger.clear()
            self.pending_clusters.clear()
            self._active = True

    sess = _BulkFakeAsyncSession()

    async def _fake_claim(*_args: Any, **_kwargs: Any) -> list[UUID]:
        return []

    async def _fake_bulk_articles(*_args: Any, **_kwargs: Any) -> dict[UUID, list[Any]]:
        return {cid: articles}

    async def _fake_bulk_revs(*_args: Any, **_kwargs: Any) -> dict[UUID, list[Any]]:
        return {cid: []}

    async def _fake_batch_llm(
        batch: list[summarizer.ClusterSummaryInput], **_kw: Any
    ) -> tuple[dict[Any, summarizer.SummarySynthesisResult], list[Any], list[Any]]:
        out = {
            item.cluster_id: summarizer.SummarySynthesisResult(
                headline_en="H",
                headline_bn="শ",
                summary_en="Summary [Prothom Alo].",
                summary_bn="সারাংশ [প্রথম আলো]।",
                what_changed_en="Initial",
                what_changed_bn="প্রাথমিক",
                fact_attributions=[],
                used_llm=True,
            )
            for item in batch
        }
        usage = [
            summarizer.LlmUsageRecord(
                model="openai/auto:bangla",
                prompt_tokens=100,
                completion_tokens=40,
                cost_usd=0.01,
                items=len(batch),
            )
        ]
        return out, usage, []

    async def _fake_persist_usage(s: Any, *, model: str, **_kw: Any) -> None:
        s.pending_ledger.append(f"usage:{model}")

    async def _fake_record_llm(s: Any, **_kw: Any) -> None:
        s.pending_ledger.append("cost:0.01")

    async def _fake_apply(s: Any, _cluster: Any, **_kw: Any) -> bool:
        s.pending_clusters.append(str(cid))
        return True

    async def _fake_mark_outcome(*_args: Any, **_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(worker, "claim_pending_summary_clusters", _fake_claim)
    monkeypatch.setattr(worker, "list_clusters_articles_bulk", _fake_bulk_articles)
    monkeypatch.setattr(worker, "list_clusters_revisions_bulk", _fake_bulk_revs)
    monkeypatch.setattr(worker, "synthesize_cluster_batch_llm", _fake_batch_llm)
    monkeypatch.setattr(worker, "persist_model_usage_safe", _fake_persist_usage)
    monkeypatch.setattr(worker, "record_llm_usage", _fake_record_llm)
    monkeypatch.setattr(worker, "apply_cluster_summary_and_emit", _fake_apply)
    monkeypatch.setattr(worker, "_DEFAULT_APPLY_CLUSTER_SUMMARY", _fake_apply)
    monkeypatch.setattr(worker, "_mark_summary_outcome_db", _fake_mark_outcome)

    summarized = await worker._run_coalesced_llm_summaries(
        sess,
        {cid: {"trigger_article_ids": [uuid4()]}},
        {},
        SimpleNamespace(),  # type: ignore[arg-type]
    )

    assert sess.ledger_commit_failed is True
    assert sess.rollbacks == 1
    assert sess.is_active is True
    # Because can_bulk_db was reset to False and clusters_by_id was cleared after failed ledger
    # commit, the subsequent cluster write must re-fetch via session.get() instead of stale cache.
    assert sess.get_calls == [cid]
    assert sess.cluster_commits == 1
    assert summarized == 1


@pytest.mark.asyncio
async def test_summarizer_batch_logs_exception_type_on_empty_timeout_error(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Empty TimeoutError() logs its exception type instead of a blank trailing message."""
    import logging

    from app.pipeline import llm_profiles

    llm_utils.reset_model_cooldowns()
    proxy_profile = llm_profiles.get_llm_profile("proxy", "auto:bangla-high-tpm")
    item = _make_batch_cluster_input()

    async def _select_one(*_a: Any, **_kw: Any) -> list[str]:
        return ["openai/auto:bangla-high-tpm"]

    async def _acquire_one(*_a: Any, **_kw: Any) -> str:
        return "slot-1"

    async def _timeout_create(**_kw: Any) -> Any:
        raise TimeoutError()

    fake_client = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create_with_completion=_timeout_create))
    )
    monkeypatch.setattr(summarizer, "select_or_wait_candidates_for_task", _select_one)
    monkeypatch.setattr(summarizer, "acquire_model_slot", _acquire_one)
    monkeypatch.setattr(summarizer.instructor, "from_litellm", lambda _fn, **_kw: fake_client)

    with caplog.at_level(logging.WARNING, logger="app.pipeline.summarizer"):
        res, usage, _exh = await summarizer.synthesize_cluster_batch_llm(
            [item], profile=proxy_profile, api_key="test-key"
        )

    assert res == {}
    assert usage == []
    assert any(
        "falling back offline: TimeoutError" in rec.message for rec in caplog.records
    )


@pytest.mark.asyncio
async def test_summarizer_batch_tracks_deferred_ids_only_on_cooldown_skip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cooldown skips and provider failures defer; schema/bad-request/other errors do not."""
    from pydantic import BaseModel
    from pydantic import ValidationError as PydanticValidationError

    from app.pipeline import llm_profiles
    from app.pipeline.summarizer import (
        begin_batch_deferred_tracking,
        end_batch_deferred_tracking,
    )

    llm_utils.reset_model_cooldowns()
    proxy_profile = llm_profiles.get_llm_profile("proxy", "auto:bangla-high-tpm")

    # Case A: no healthy candidates returned (all in cooldown)
    item_a = _make_batch_cluster_input()

    async def _no_candidates(*_a: Any, **_kw: Any) -> list[str]:
        return []

    monkeypatch.setattr(summarizer, "select_or_wait_candidates_for_task", _no_candidates)
    deferred_a: set[UUID] = set()
    tok_a = begin_batch_deferred_tracking(deferred_a)
    try:
        res_a, _, _ = await summarizer.synthesize_cluster_batch_llm(
            [item_a], profile=proxy_profile, api_key="test-key"
        )
    finally:
        end_batch_deferred_tracking(tok_a)
    assert res_a == {}
    assert deferred_a == {item_a.cluster_id}

    # Case B: candidate selected but acquire_model_slot returns None for all candidates
    item_b = _make_batch_cluster_input()

    async def _one_candidate(*_a: Any, **_kw: Any) -> list[str]:
        return ["openai/auto:bangla-high-tpm"]

    async def _no_slot(*_a: Any, **_kw: Any) -> None:
        return None

    monkeypatch.setattr(summarizer, "select_or_wait_candidates_for_task", _one_candidate)
    monkeypatch.setattr(summarizer, "acquire_model_slot", _no_slot)
    deferred_b: set[UUID] = set()
    tok_b = begin_batch_deferred_tracking(deferred_b)
    try:
        res_b, _, _ = await summarizer.synthesize_cluster_batch_llm(
            [item_b], profile=proxy_profile, api_key="test-key"
        )
    finally:
        end_batch_deferred_tracking(tok_b)
    assert res_b == {}
    assert deferred_b == {item_b.cluster_id}

    async def _got_slot(*_a: Any, **_kw: Any) -> str:
        return "slot-1"

    monkeypatch.setattr(summarizer, "acquire_model_slot", _got_slot)

    # Case C: provider transient/rate-limit errors -> deferred (preserve attempt budget)
    case_c_errors: list[Exception] = [
        TimeoutError(),
        litellm.BadGatewayError(
            message="502 upstream_error",
            llm_provider="openai",
            model="openai/auto:bangla-high-tpm",
        ),
        litellm.RateLimitError(
            message="429 rate limited",
            llm_provider="openai",
            model="openai/auto:bangla-high-tpm",
        ),
    ]
    for exc_c in case_c_errors:
        llm_utils.reset_model_cooldowns()
        item_c = _make_batch_cluster_input()

        async def _raise_c(*_a: Any, _exc: Exception = exc_c, **_kw: Any) -> Any:
            raise _exc

        fake_client_c = SimpleNamespace(
            chat=SimpleNamespace(completions=SimpleNamespace(create_with_completion=_raise_c))
        )
        monkeypatch.setattr(
            summarizer.instructor, "from_litellm", lambda _fn, _c=fake_client_c, **_kw: _c
        )
        deferred_c: set[UUID] = set()
        tok_c = begin_batch_deferred_tracking(deferred_c)
        try:
            res_c, _, _ = await summarizer.synthesize_cluster_batch_llm(
                [item_c], profile=proxy_profile, api_key="test-key"
            )
        finally:
            end_batch_deferred_tracking(tok_c)
        assert res_c == {}
        assert deferred_c == {item_c.cluster_id}, f"Expected defer for {type(exc_c).__name__}"

    # Case D: schema/bad-request/unexpected errors -> NOT deferred
    class _StrictModel(BaseModel):
        required_field: int

    try:
        _StrictModel.model_validate({})
    except PydanticValidationError as exc:
        pydantic_err = exc
    else:  # pragma: no cover
        raise AssertionError("Expected PydanticValidationError")

    case_d_errors: list[Exception] = [
        pydantic_err,
        litellm.BadRequestError(
            message="400 invalid request",
            llm_provider="openai",
            model="openai/auto:bangla-high-tpm",
        ),
        RuntimeError("unexpected"),
    ]
    for exc_d in case_d_errors:
        llm_utils.reset_model_cooldowns()
        item_d = _make_batch_cluster_input()

        async def _raise_d(*_a: Any, _exc: Exception = exc_d, **_kw: Any) -> Any:
            raise _exc

        fake_client_d = SimpleNamespace(
            chat=SimpleNamespace(completions=SimpleNamespace(create_with_completion=_raise_d))
        )
        monkeypatch.setattr(
            summarizer.instructor, "from_litellm", lambda _fn, _c=fake_client_d, **_kw: _c
        )
        deferred_d: set[UUID] = set()
        tok_d = begin_batch_deferred_tracking(deferred_d)
        try:
            res_d, _, _ = await summarizer.synthesize_cluster_batch_llm(
                [item_d], profile=proxy_profile, api_key="test-key"
            )
        finally:
            end_batch_deferred_tracking(tok_d)
        assert res_d == {}
        assert deferred_d == set(), f"Expected no defer for {type(exc_d).__name__}"


def test_classify_llm_error_unwraps_instructor_v2_without_v1_module(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Instructor v2 InstructorRetryException unwraps provider errors even without v1 module."""
    import json
    import sys

    from instructor.v2.core.errors import (
        IncompleteOutputException,
        InstructorRetryException,
        ResponseParsingError,
    )

    monkeypatch.delitem(sys.modules, "instructor.core.exceptions", raising=False)
    assert "instructor.core.exceptions" not in sys.modules

    def _wrap(cause: Exception) -> InstructorRetryException:
        try:
            try:
                raise cause
            except Exception as inner:
                raise InstructorRetryException(
                    str(inner),
                    n_attempts=1,
                    total_usage=0,
                    messages=[],
                    create_kwargs={},
                ) from inner
        except InstructorRetryException as wrapped:
            return wrapped

    to_exc = _wrap(
        litellm.Timeout(
            message="Request timed out",
            llm_provider="openai",
            model="openai/auto:bangla-high-tpm",
        )
    )
    bg_exc = _wrap(
        litellm.BadGatewayError(
            message="502 upstream",
            llm_provider="openai",
            model="openai/auto:bangla-high-tpm",
        )
    )
    rl_exc = _wrap(
        litellm.RateLimitError(
            message="429 rate limited",
            llm_provider="openai",
            model="openai/auto:bangla-high-tpm",
        )
    )
    su_exc = _wrap(
        litellm.ServiceUnavailableError(
            message="503 unavailable",
            llm_provider="openai",
            model="openai/auto:bangla-high-tpm",
        )
    )

    assert llm_utils.classify_llm_error(to_exc).kind == "transient"
    assert llm_utils.classify_llm_error(bg_exc).kind == "transient"
    assert llm_utils.classify_llm_error(su_exc).kind == "transient"
    assert llm_utils.classify_llm_error(rl_exc).kind == "rate_limit"

    assert llm_utils.classify_llm_error(IncompleteOutputException("cut")).kind == "schema"
    assert llm_utils.classify_llm_error(ResponseParsingError("bad json")).kind == "schema"
    assert llm_utils.classify_llm_error(json.JSONDecodeError("bad", "{", 1)).kind == "schema"
    assert llm_utils.classify_llm_error(ValueError("unexpected parse error")).kind == "other"


def test_classify_llm_error_duck_typed_retry_and_cycle_guard() -> None:
    """Duck-typed InstructorRetryException unwraps __cause__ and tolerates exception cycles."""

    class InstructorRetryException(Exception):
        pass

    try:
        try:
            raise litellm.BadGatewayError(
                message="502 gateway",
                llm_provider="openai",
                model="openai/auto:bangla-high-tpm",
            )
        except Exception as inner:
            raise InstructorRetryException("wrapped") from inner
    except InstructorRetryException as wrapped:
        assert llm_utils.classify_llm_error(wrapped).kind == "transient"

    e1 = InstructorRetryException("a")
    e2 = InstructorRetryException("b")
    e1.__context__ = e2
    e2.__context__ = e1
    res = llm_utils.classify_llm_error(e1)
    assert res.kind == "schema"


def test_classify_freellmapi_payloads_and_should_bisect_batch_error() -> None:
    """FreeLLMAPI 502/429 payloads do not bisect; direct ContextWindowExceededError does."""
    from app.pipeline.llm_utils import should_bisect_batch_error

    bg_502 = litellm.BadGatewayError(
        message=(
            "All 2 routed attempt(s) failed with upstream provider errors "
            "(upstream_error x1, format_ignored x1). Attempt trail: "
            "google/gemini-3.5-flash key2: format_ignored. "
            "Last error: truncated JSON from Gemini 3.5 Flash (finish_reason=length)"
        ),
        llm_provider="openai",
        model="openai/auto:bangla-high-tpm",
    )
    bg_cls = llm_utils.classify_llm_error(bg_502)
    assert bg_cls.kind == "transient"
    assert should_bisect_batch_error(bg_cls, bg_502) is False

    rl_429 = litellm.RateLimitError(
        message=(
            "13 keys are paused by provider free limits, and the first comes back in "
            "about 1 minute (retry time budget 45s exceeded)."
        ),
        llm_provider="openai",
        model="openai/auto:bangla-high-tpm",
    )
    rl_cls = llm_utils.classify_llm_error(rl_429)
    assert rl_cls.kind == "rate_limit"
    assert rl_cls.retry_after_s == pytest.approx(60.0)
    assert should_bisect_batch_error(rl_cls, rl_429) is False

    ctx_err = litellm.ContextWindowExceededError(
        message="context_too_large: request exceeds context window",
        llm_provider="openai",
        model="openai/auto:bangla-high-tpm",
    )
    ctx_cls = llm_utils.classify_llm_error(ctx_err)
    assert should_bisect_batch_error(ctx_cls, ctx_err) is True


@pytest.mark.asyncio
async def test_summarizer_batch_no_bisect_on_instructor_v2_provider_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real Instructor v2 wrapped 502/Timeout/429 never bisect and trigger cooldowns."""
    import sys

    monkeypatch.delitem(sys.modules, "instructor.core.exceptions", raising=False)
    monkeypatch.setattr(summarizer.settings, "LLM_PROFILE", "proxy")
    monkeypatch.setattr(summarizer.settings, "CLOUD_LLM_MODEL", "auto:bangla-high-tpm")
    monkeypatch.setattr(summarizer.settings, "LLM_API_KEY", "freellmapi-test")
    monkeypatch.setattr(summarizer.settings, "LLM_SUMMARY_BATCH_ITEMS", 0)
    monkeypatch.setattr(summarizer.settings, "LLM_SUMMARY_BATCH_CHARS", 0)
    monkeypatch.setattr(summarizer.litellm, "completion_cost", lambda **_kw: 0.0)

    clusters = [_make_batch_cluster_input() for _ in range(4)]
    model_name = "openai/auto:bangla-high-tpm"

    orig_from_litellm = summarizer.instructor.from_litellm
    for err in (
        litellm.BadGatewayError(
            message="502 upstream",
            llm_provider="openai",
            model=model_name,
        ),
        litellm.Timeout(
            message="timed out",
            llm_provider="openai",
            model=model_name,
        ),
        litellm.RateLimitError(
            message="429 rate limit",
            llm_provider="openai",
            model=model_name,
        ),
    ):
        llm_utils.reset_model_cooldowns()
        calls = [0]

        async def _fail_raw(
            _c: list[int] = calls,
            _e: Exception = err,
            **_kw: Any,
        ) -> Any:
            _c[0] += 1
            raise _e

        real_v2_client = orig_from_litellm(
            _fail_raw, mode=summarizer.instructor.Mode.JSON
        )
        monkeypatch.setattr(
            summarizer.instructor,
            "from_litellm",
            lambda _fn, _cl=real_v2_client, **_kw: _cl,
        )

        res, usage, _exh = await summarizer.synthesize_cluster_batch_llm(clusters)
        assert res == {}
        assert usage == []
        assert calls[0] == 1, f"unexpected bisection on {type(err).__name__}"
        if isinstance(err, litellm.RateLimitError):
            assert llm_utils.is_model_in_cooldown(model_name) is True

    # Two BadGatewayError calls must trigger transient cooldown
    llm_utils.reset_model_cooldowns()
    bg_err = litellm.BadGatewayError(
        message="502 upstream",
        llm_provider="openai",
        model=model_name,
    )

    async def _fail_bg(**_kw: Any) -> Any:
        raise bg_err

    bg_client = orig_from_litellm(
        _fail_bg, mode=summarizer.instructor.Mode.JSON
    )
    monkeypatch.setattr(
        summarizer.instructor, "from_litellm", lambda _fn, **_kw: bg_client
    )
    await summarizer.synthesize_cluster_batch_llm(clusters)
    await summarizer.synthesize_cluster_batch_llm(clusters)
    assert llm_utils.is_model_in_cooldown(model_name) is True


def test_record_model_error_stale_wave_guard_prevents_double_escalation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concurrent failures from the same wave do not escalate cooldown 45s -> 90s -> 120s."""
    llm_utils.reset_model_cooldowns()
    model = "openai/auto:bangla-high-tpm"
    clock = iter([145.0, 145.1, 145.2, 145.3, 145.3, 145.3])
    monkeypatch.setattr(llm_utils.time, "monotonic", lambda: next(clock, 145.3))

    err = litellm.BadGatewayError(
        message="502 upstream",
        llm_provider="openai",
        model=model,
    )
    for _ in range(4):
        llm_utils.record_model_error(
            model,
            err,
            allow_daily_parking=False,
            request_started_at=100.0,
        )

    snap = llm_utils.get_cooldown_snapshot()
    assert model in snap
    assert snap[model] <= 46.0


def test_rolling_transient_window_triggers_cooldown_despite_interleaved_successes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    llm_utils.reset_model_cooldowns()
    model = "openai/auto:bangla-high-tpm"
    t = [100.0]
    monkeypatch.setattr(llm_utils.time, "monotonic", lambda: t[0])
    err = litellm.BadGatewayError(message="502 upstream", llm_provider="openai", model=model)

    # fail -> ok -> fail -> ok -> fail within 120s must cool down 30s
    llm_utils.record_model_error(model, err, allow_daily_parking=False, request_started_at=99.0)
    assert llm_utils.is_model_in_cooldown(model) is False
    t[0] = 110.0
    llm_utils.record_model_success(model, request_started_at=105.0)
    t[0] = 120.0
    llm_utils.record_model_error(model, err, allow_daily_parking=False, request_started_at=115.0)
    assert llm_utils.is_model_in_cooldown(model) is False
    t[0] = 130.0
    llm_utils.record_model_success(model, request_started_at=125.0)
    t[0] = 140.0
    llm_utils.record_model_error(model, err, allow_daily_parking=False, request_started_at=135.0)
    assert llm_utils.is_model_in_cooldown(model) is True
    snap = llm_utils.get_cooldown_snapshot()
    assert 29.0 <= snap[model] <= 30.5


def test_rolling_transient_window_ignores_stale_wave_and_expires_old_entries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    llm_utils.reset_model_cooldowns()
    model = "openai/auto:bangla-high-tpm"
    t = [100.0]
    monkeypatch.setattr(llm_utils.time, "monotonic", lambda: t[0])
    err = litellm.BadGatewayError(message="502 upstream", llm_provider="openai", model=model)

    # Two consecutive failures trigger 45s cooldown at t=100;
    # stale failures at t=101 must not append.
    llm_utils.record_model_error(model, err, allow_daily_parking=False, request_started_at=90.0)
    llm_utils.record_model_error(model, err, allow_daily_parking=False, request_started_at=91.0)
    assert llm_utils.is_model_in_cooldown(model) is True
    t[0] = 101.0
    for _ in range(3):
        llm_utils.record_model_error(model, err, allow_daily_parking=False, request_started_at=90.0)
    assert len(llm_utils._model_transient_window[model]) == 2
    # Advance past 120s window: old failures expire; 1 new failure must NOT trigger cooldown
    t[0] = 250.0
    assert llm_utils.is_model_in_cooldown(model) is False
    llm_utils.record_model_error(model, err, allow_daily_parking=False, request_started_at=245.0)
    assert llm_utils.is_model_in_cooldown(model) is False


def test_should_bisect_pure_truncation_or_context_502_but_not_mixed_outage_502() -> None:
    from app.pipeline.llm_utils import should_bisect_batch_error

    pure_fmt = litellm.BadGatewayError(
        message=(
            "All 2 routed attempt(s) failed with upstream provider errors "
            "(format_ignored x2). Last error: truncated JSON (finish_reason=length)"
        ),
        llm_provider="openai",
        model="openai/auto:bangla-high-tpm",
    )
    pure_ctx = litellm.BadGatewayError(
        message=(
            "All 4 routed attempt(s) failed with upstream provider errors "
            "(context_too_large x4)"
        ),
        llm_provider="openai",
        model="openai/auto:bangla-high-tpm",
    )
    mixed = litellm.BadGatewayError(
        message=(
            "All 2 routed attempt(s) failed with upstream provider errors "
            "(upstream_error x1, format_ignored x1)"
        ),
        llm_provider="openai",
        model="openai/auto:bangla-high-tpm",
    )
    assert should_bisect_batch_error(llm_utils.classify_llm_error(pure_fmt), pure_fmt) is True
    assert should_bisect_batch_error(llm_utils.classify_llm_error(pure_ctx), pure_ctx) is True
    assert should_bisect_batch_error(llm_utils.classify_llm_error(mixed), mixed) is False


def test_should_bisect_unwraps_instructor_retry_and_handles_cycles() -> None:
    from instructor.v2.core.errors import InstructorRetryException

    from app.pipeline.llm_utils import should_bisect_batch_error

    model = "openai/auto:bangla-high-tpm"

    def _wrap(
        cause: Exception,
        *,
        outer_message: str = "retry failed",
        failed_attempts: list[Any] | None = None,
    ) -> InstructorRetryException:
        try:
            try:
                raise cause
            except Exception as inner:
                wrapped = InstructorRetryException(
                    outer_message,
                    n_attempts=len(failed_attempts) if failed_attempts else 1,
                    total_usage=0,
                    messages=[],
                    create_kwargs={},
                )
                if failed_attempts is not None:
                    wrapped.failed_attempts = failed_attempts  # type: ignore[attr-defined]
                raise wrapped from inner
        except InstructorRetryException as exc:
            return exc

    pure_inner = litellm.BadGatewayError(
        message="All 2 routed attempt(s) failed (format_ignored x2; finish_reason=length)",
        llm_provider="openai",
        model=model,
    )
    # (a) Outer wrapper message omits inner text; unwrapping __cause__ must still return True.
    wrapped_pure = _wrap(pure_inner, outer_message="retries exhausted")
    assert (
        should_bisect_batch_error(llm_utils.classify_llm_error(wrapped_pure), wrapped_pure) is True
    )

    # (b) Earlier attempt hit upstream_error/503, final attempt hit format_ignored -> False.
    outage_attempt = SimpleNamespace(
        exception=litellm.ServiceUnavailableError(
            message="503 upstream_error from provider",
            llm_provider="openai",
            model=model,
        )
    )
    fmt_attempt = SimpleNamespace(exception=pure_inner)
    wrapped_mixed = _wrap(
        pure_inner,
        outer_message="format_ignored (finish_reason=length)",
        failed_attempts=[outage_attempt, fmt_attempt],
    )
    assert (
        should_bisect_batch_error(llm_utils.classify_llm_error(wrapped_mixed), wrapped_mixed)
        is False
    )

    # (c) Cyclic exception wrappers must terminate without infinite recursion.
    e1 = _wrap(pure_inner, outer_message="retries exhausted")
    e2 = _wrap(pure_inner, outer_message="retries exhausted")
    e1.__context__ = e2
    e2.__context__ = e1
    assert should_bisect_batch_error(llm_utils.classify_llm_error(e1), e1) is True

