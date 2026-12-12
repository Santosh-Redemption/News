"""Contract v2.5 parity tests for Developing Events schemas and mock fixtures."""

import json
from datetime import datetime

from app.config import settings
from app.schemas.map_contract import (
    DevelopingEventDetail,
    DevelopingEventListResponse,
    DevelopingEventRetiredPayload,
)
from app.schemas.portal_api import ClusterTraceResponse, RelatedDevelopingEventSummary


def test_developing_events_mocks_match_contract_and_geo_codes() -> None:
    """Validate v2.5 mock fixtures against Pydantic v2 schemas and HDX COD-AB geo_codes."""
    mocks_dir = settings.CONTRACT_DIR / "mocks"
    geo = json.loads((settings.CONTRACT_DIR / "geo_codes.json").read_text(encoding="utf-8"))
    valid_districts = {d["id"] for d in geo["districts"]}
    valid_upazilas = {u["id"] for u in geo["upazilas"]}

    list_payload = json.loads(
        (mocks_dir / "developing_events_list.json").read_text(encoding="utf-8")
    )
    detail_payload = json.loads(
        (mocks_dir / "developing_event_detail.json").read_text(encoding="utf-8")
    )

    parsed_list = DevelopingEventListResponse.model_validate(list_payload)
    parsed_detail = DevelopingEventDetail.model_validate(detail_payload)

    assert parsed_list.timezone == "Asia/Dhaka"
    assert parsed_list.spotlight_event is not None
    assert parsed_list.spotlight_event.id == parsed_detail.id
    assert parsed_list.spotlight_event.sensitivity_tier == "crisis"
    assert len(parsed_list.other_active_events) >= 1
    assert parsed_detail.started_at_epoch == int(
        datetime.fromisoformat(parsed_detail.started_at).timestamp()
    )
    assert parsed_detail.last_development_at_epoch == int(
        datetime.fromisoformat(parsed_detail.last_development_at).timestamp()
    )

    for ev in [
        parsed_list.spotlight_event,
        *parsed_list.other_active_events,
        *parsed_list.recent_events,
        parsed_detail,
    ]:
        if ev.primary_district_id is not None:
            assert ev.primary_district_id in valid_districts
        assert set(ev.affected_district_ids).issubset(valid_districts)
        assert ev.started_at_epoch == int(datetime.fromisoformat(ev.started_at).timestamp())
        assert ev.last_development_at_epoch == int(
            datetime.fromisoformat(ev.last_development_at).timestamp()
        )

    has_national_step = False
    for step in parsed_detail.developments:
        if step.cluster.district_id is not None:
            assert step.cluster.district_id in valid_districts
        if step.cluster.upazila_id is not None:
            assert step.cluster.upazila_id in valid_upazilas
        if step.cluster.location_precision == "National":
            has_national_step = True
            assert step.cluster.coordinates is None
        assert step.cluster.event_time_epoch == int(
            datetime.fromisoformat(step.cluster.event_time).timestamp()
        )

    assert has_national_step

    assert "developing_event" in ClusterTraceResponse.model_fields
    assert RelatedDevelopingEventSummary.model_validate(
        {
            "id": parsed_detail.id,
            "status": parsed_detail.status,
            "sensitivity_tier": parsed_detail.sensitivity_tier,
            "title_en": parsed_detail.title_en,
            "title_bn": parsed_detail.title_bn,
            "cluster_count": parsed_detail.cluster_count,
            "distinct_bst_days": parsed_detail.distinct_bst_days,
        }
    )
    assert DevelopingEventRetiredPayload.model_validate(
        {"id": parsed_detail.id, "status": "resolved"}
    )
