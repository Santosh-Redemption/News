"""Deterministic offline tests for alert adapters, normalizer, and poller."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import select, update

from app.db.models import Alert, AlertSource, RealtimeOutbox
from app.db.session import AsyncSessionLocal, engine
from app.pipeline.alerts import (
    AlertAdapterProtocol,
    RawAlertItem,
    get_adapter,
)
from app.pipeline.alerts.json_api import (
    _parse_usf_bmd_records,
    _parse_usgs_features,
)
from app.pipeline.alerts.normalizer import (
    compute_is_high_priority,
    normalize_and_geocode_alert,
)
from app.pipeline.alerts.poller import poll_due_alert_sources
from app.pipeline.geocoder import GeoGazetteer
from app.pipeline.normalize import normalize_bangla


def _make_source(
    *,
    source_id: str = "test-source",
    adapter_type: str = "cap_xml",
    alert_category: str = "weather_cyclone",
    priority_tier: int = 1,
    default_severity: str = "severe",
    language: str = "en",
    source_url: str = "https://example.gov.bd/feed",
    adapter_config: dict[str, Any] | None = None,
    last_etag: str | None = None,
    last_modified: str | None = None,
    consecutive_failures: int = 0,
    last_polled_at: datetime | None = None,
) -> AlertSource:
    return AlertSource(
        id=source_id,
        name_en="Test Alert Source",
        name_bn="টেস্ট সতর্কতা উৎস",
        agency_en="Test Agency",
        agency_bn="টেস্ট সংস্থা",
        domain="example.gov.bd",
        source_url=source_url,
        adapter_type=adapter_type,
        alert_category=alert_category,
        priority_tier=priority_tier,
        default_severity=default_severity,
        language=language,
        poll_interval_minutes=10,
        rate_limit_rpm=12,
        adapter_config=adapter_config or {},
        last_etag=last_etag,
        last_modified=last_modified,
        consecutive_failures=consecutive_failures,
        last_polled_at=last_polled_at,
        is_active=True,
    )


@pytest.mark.asyncio
async def test_cap_xml_adapter_parses_wmo_cap_alert() -> None:
    """CAP XML adapter parses direct WMO CAP 1.2 XML and rss_cap_links feeds safely."""
    cap_xml = """<?xml version="1.0" encoding="UTF-8"?>
<alert xmlns="urn:oasis:names:tc:emergency:cap:1.2">
  <identifier>BMD-CAP-20261208-001</identifier>
  <sender>bmd@bmd.gov.bd</sender>
  <sent>2026-12-08T06:00:00+06:00</sent>
  <status>Actual</status>
  <msgType>Alert</msgType>
  <scope>Public</scope>
  <info>
    <language>en-US</language>
    <category>Met</category>
    <event>Cyclone Warning</event>
    <urgency>Immediate</urgency>
    <severity>Extreme</severity>
    <certainty>Observed</certainty>
    <effective>2026-12-08T06:00:00+06:00</effective>
    <expires>2026-12-09T06:00:00+06:00</expires>
    <headline>Great Danger Signal 10 for Maritime Ports</headline>
    <description>Severe cyclonic storm approaching Chattogram and Cox's Bazar coast.</description>
    <instruction>Evacuate low-lying coastal areas to cyclone shelters immediately.</instruction>
    <web>https://cap.bmd.gov.bd/alert/BMD-CAP-20261208-001</web>
    <area>
      <areaDesc>Chattogram, Cox's Bazar</areaDesc>
      <circle>22.3569,91.7832 80.0</circle>
    </area>
  </info>
</alert>
"""
    rss_index = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>BMD CAP Feed</title>
    <item>
      <title>Great Danger Signal 10</title>
      <link>https://cap.bmd.gov.bd/api/cap/item-1.xml</link>
      <pubDate>Tue, 08 Dec 2026 00:00:00 GMT</pubDate>
    </item>
  </channel>
</rss>
"""

    def handler(req: httpx.Request) -> httpx.Response:
        if str(req.url) == "https://cap.bmd.gov.bd/api/cap/direct.xml":
            return httpx.Response(200, text=cap_xml, request=req)
        if str(req.url) == "https://cap.bmd.gov.bd/api/cap/rss.xml":
            return httpx.Response(200, text=rss_index, request=req)
        if str(req.url) == "https://cap.bmd.gov.bd/api/cap/item-1.xml":
            return httpx.Response(200, text=cap_xml, request=req)
        return httpx.Response(404, request=req)

    adapter: AlertAdapterProtocol = get_adapter("cap_xml")
    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        direct_source = _make_source(
            source_id="bmd-cap-direct",
            adapter_type="cap_xml",
            source_url="https://cap.bmd.gov.bd/api/cap/direct.xml",
        )
        items = await adapter.fetch(client, direct_source)
        assert len(items) == 1
        item = items[0]
        assert isinstance(item, RawAlertItem)
        assert item.external_id == "BMD-CAP-20261208-001"
        assert item.severity == "extreme"
        assert item.urgency == "immediate"
        assert item.certainty == "observed"
        assert item.title == "Great Danger Signal 10 for Maritime Ports"
        assert "Chattogram" in item.summary
        assert (
            item.instruction
            == "Evacuate low-lying coastal areas to cyclone shelters immediately."
        )
        assert item.source_url == "https://cap.bmd.gov.bd/alert/BMD-CAP-20261208-001"
        assert item.area_names == ["Chattogram", "Cox's Bazar"]
        assert item.coordinates == pytest.approx((91.7832, 22.3569), abs=1e-4)
        assert item.issued_at == datetime(2026, 12, 8, 0, 0, tzinfo=UTC)
        assert item.expires_at == datetime(2026, 12, 9, 0, 0, tzinfo=UTC)

        rss_cap_source = _make_source(
            source_id="bmd-cap",
            adapter_type="cap_xml",
            source_url="https://cap.bmd.gov.bd/api/cap/rss.xml",
            adapter_config={"feed_mode": "rss_cap_links", "max_items": 10},
        )
        linked_items = await adapter.fetch(client, rss_cap_source)
        assert len(linked_items) == 1
        assert linked_items[0].external_id == "BMD-CAP-20261208-001"


@pytest.mark.asyncio
async def test_json_api_adapter_parses_usgs_geojson() -> None:
    """JSON API adapter parses USGS GeoJSON features, severity thresholds, and (lon, lat)."""
    usgs_payload = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "id": "us7000eq48",
                "properties": {
                    "mag": 4.8,
                    "place": "12 km NE of Sylhet, Bangladesh",
                    "time": 1733638800000,
                    "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us7000eq48/executive",
                    "title": "M 4.8 - 12 km NE of Sylhet, Bangladesh",
                },
                "geometry": {"type": "Point", "coordinates": [91.9512, 24.9804, 10.0]},
            },
            {
                "type": "Feature",
                "id": "us7000eq37",
                "properties": {
                    "mag": 3.7,
                    "place": "8 km S of Rangamati, Bangladesh",
                    "time": 1733635200000,
                    "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us7000eq37/executive",
                    "title": "M 3.7 - 8 km S of Rangamati, Bangladesh",
                },
                "geometry": {"type": "Point", "coordinates": [92.18, 22.59, 12.0]},
            },
        ],
    }

    generic_payload = {
        "data": {
            "alerts": [
                {
                    "id": "gen-1",
                    "title": "Grid Advisory",
                    "summary": "Substations under scheduled load maintenance in Cumilla.",
                    "severity": "moderate",
                    "issued_at": "2026-12-08T04:00:00Z",
                    "area": "Cumilla",
                }
            ]
        }
    }

    def handler(req: httpx.Request) -> httpx.Response:
        if "earthquake.usgs.gov" in str(req.url):
            return httpx.Response(200, json=usgs_payload, request=req)
        return httpx.Response(200, json=generic_payload, request=req)

    adapter = get_adapter("json_api")
    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        usgs_source = _make_source(
            source_id="usgs-bd-quakes",
            adapter_type="json_api",
            alert_category="earthquake",
            source_url="https://earthquake.usgs.gov/fdsnws/event/1/query?format=geojson",
            adapter_config={"preset": "usgs_geojson"},
        )
        items = await adapter.fetch(client, usgs_source)
        assert len(items) == 2
        major, minor = items[0], items[1]
        assert major.external_id == "us7000eq48"
        assert major.severity == "severe"
        assert major.coordinates == pytest.approx((91.9512, 24.9804), abs=1e-4)
        assert "12 km NE of Sylhet, Bangladesh" in major.area_names
        assert minor.severity == "moderate"
        assert minor.coordinates == pytest.approx((92.18, 22.59), abs=1e-4)

        generic_source = _make_source(
            source_id="generic-grid",
            adapter_type="json_api",
            alert_category="power",
            source_url="https://grid.example.gov.bd/api/alerts",
            adapter_config={
                "items_path": "data.alerts",
                "id_path": "id",
                "title_path": "title",
                "summary_path": "summary",
                "severity_path": "severity",
                "issued_at_path": "issued_at",
                "area_path": "area",
            },
        )
        gen_items = await adapter.fetch(client, generic_source)
        assert len(gen_items) == 1
        assert gen_items[0].external_id == "gen-1"
        assert gen_items[0].area_names == ["Cumilla"]


@pytest.mark.asyncio
async def test_json_api_adapter_usf_bmd_preset() -> None:
    """JSON API adapter usf_bmd preset filters No Alert rows and maps district P-codes."""
    usf_by_param = {
        "1": {
            "status": True,
            "result": [
                {
                    "forecast_date": "2026-12-08",
                    "step_start": "2026-12-08",
                    "step_end": "2026-12-12",
                    "val_min": "0.0",
                    "val_avg": "0.1",
                    "val_max": "0.3",
                    "ADM2_PCODE": "1004",
                    "district": "Barguna",
                    "alert": 1,
                    "category": "No Alert",
                    "threshold": "0",
                    "unit": "mm",
                }
            ],
        },
        "22": {
            "status": True,
            "result": [
                {
                    "forecast_date": "2026-12-08",
                    "step_start": "2026-12-08",
                    "step_end": "2026-12-12",
                    "val_min": "8.51",
                    "val_avg": "16.78",
                    "val_max": "25.98",
                    "ADM2_PCODE": "6058",
                    "district": "Maulvibazar",
                    "alert": 3,
                    "category": "Moderate",
                    "threshold": "6.1-8",
                    "unit": "°C",
                },
                {
                    "forecast_date": "2026-12-08",
                    "step_start": "2026-12-08",
                    "step_end": "2026-12-12",
                    "val_min": "9.72",
                    "val_avg": "17.37",
                    "val_max": "25.91",
                    "ADM2_PCODE": "6091",
                    "district": "Sylhet",
                    "alert": 2,
                    "category": "Mild",
                    "threshold": "8.1-10",
                    "unit": "°C",
                },
            ],
        },
        "9": {
            "status": True,
            "result": [
                {
                    "forecast_date": "2026-12-08",
                    "step_start": "2026-12-08",
                    "step_end": "2026-12-12",
                    "val_min": "2.88",
                    "val_avg": "15.74",
                    "val_max": "41.45",
                    "ADM2_PCODE": "2022",
                    "district": "Cox's Bazar",
                    "alert": 2,
                    "category": "Moderate",
                    "threshold": "41-60",
                    "unit": "km/h",
                }
            ],
        },
    }

    def handler(req: httpx.Request) -> httpx.Response:
        parts = str(req.url).rstrip("/").split("/")
        param_id = parts[-2]
        return httpx.Response(200, json=usf_by_param.get(param_id, {"result": []}), request=req)

    adapter = get_adapter("json_api")
    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        usf_source = _make_source(
            source_id="bmd-usf-weather",
            adapter_type="json_api",
            alert_category="weather_cyclone",
            priority_tier=1,
            source_url="https://usf.bmd.gov.bd/api/common/instantalert/weatheralert",
            adapter_config={"preset": "usf_bmd", "params": [1, 22, 9], "min_alert_level": 2},
        )
        items = await adapter.fetch(client, usf_source)
        assert len(items) == 3
        by_id = {item.external_id: item for item in items}
        assert "usf-22-2026-12-08-BD6058" in by_id
        assert "usf-22-2026-12-08-BD6091" in by_id
        assert "usf-9-2026-12-08-BD2022" in by_id
        assert by_id["usf-22-2026-12-08-BD6058"].severity == "moderate"
        assert by_id["usf-22-2026-12-08-BD6091"].severity == "minor"
        assert by_id["usf-9-2026-12-08-BD2022"].severity == "moderate"

        try:
            async with AsyncSessionLocal() as session:
                gazetteer = await GeoGazetteer.from_db(session)
        finally:
            await engine.dispose()
        norm_mod = normalize_and_geocode_alert(
            by_id["usf-22-2026-12-08-BD6058"], usf_source, gazetteer
        )
        assert norm_mod["primary_district_id"] == "BD6058"
        assert norm_mod["is_high_priority"] is True
        norm_mild = normalize_and_geocode_alert(
            by_id["usf-22-2026-12-08-BD6091"], usf_source, gazetteer
        )
        assert norm_mild["primary_district_id"] == "BD6091"
        assert norm_mild["is_high_priority"] is False


@pytest.mark.asyncio
async def test_rss_alert_adapter_filters_by_keywords_and_parses_dates() -> None:
    """RSS adapter filters entries by include_keywords/keywords_any and parses pubDates."""
    decomposed_road = "স\u09a1\u09bcক"  # স + ড + ় + ক (decomposed nukta)
    rss_xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>DMP News</title>
    <item>
      <guid>dmp-notice-101</guid>
      <title>Shahbagh {decomposed_road} traffic diversion notice</title>
      <link>https://dmpnews.org/notices/101</link>
      <description>
        &lt;p&gt;Traffic diversion around Shahbagh intersection today.&lt;/p&gt;
      </description>
      <pubDate>Tue, 08 Dec 2026 04:30:00 +0600</pubDate>
    </item>
    <item>
      <guid>dmp-sports-102</guid>
      <title>Police annual football tournament final</title>
      <link>https://dmpnews.org/sports/102</link>
      <description>Friendly match held at Rajarbagh ground.</description>
      <pubDate>Tue, 08 Dec 2026 03:00:00 +0600</pubDate>
    </item>
    <item>
      <guid>dmp-notice-103</guid>
      <title>Emergency road diversion at Farmgate</title>
      <link>https://dmpnews.org/notices/103</link>
      <description>Public notice for commuters.</description>
      <pubDate>Tue, 08 Dec 2026 05:00:00 +0600</pubDate>
    </item>
  </channel>
</rss>
"""
    transport = httpx.MockTransport(
        lambda req: httpx.Response(200, text=rss_xml, request=req)
    )
    adapter = get_adapter("rss_alert")
    async with httpx.AsyncClient(transport=transport) as client:
        source_inc = _make_source(
            source_id="dmp-inc",
            adapter_type="rss_alert",
            alert_category="transport",
            priority_tier=2,
            default_severity="moderate",
            language="bn",
            source_url="https://dmpnews.org/feed/",
            adapter_config={
                "include_keywords": ["traffic", "diversion"],
                "max_items": 10,
            },
        )
        items = await adapter.fetch(client, source_inc)
        assert [i.external_id for i in items] == ["dmp-notice-101", "dmp-notice-103"]
        assert items[0].issued_at == datetime(2026, 12, 7, 22, 30, tzinfo=UTC)
        assert "স\u09dcক" in items[0].title  # precomposed nukta preserved
        assert "\u09a1\u09bc" not in items[0].title

        # Also verify keywords_any alias matching normalized Bangla
        source_any = _make_source(
            source_id="dmp-traffic-alerts",
            adapter_type="rss_alert",
            alert_category="transport",
            priority_tier=2,
            default_severity="moderate",
            language="bn",
            source_url="https://dmpnews.org/feed/",
            adapter_config={
                "keywords_any": ["স\u09dcক"],
                "default_district_id": "BD3026",
            },
        )
        bn_items = await adapter.fetch(client, source_any)
        assert [i.external_id for i in bn_items] == ["dmp-notice-101"]


@pytest.mark.asyncio
async def test_html_bulletin_adapter_extracts_lxml_entries_with_bangla_norm() -> None:
    """HTML bulletin adapter parses .gov.bd XPath/CSS entries, normalizes Bangla, hashes ID."""
    decomposed_title = "রংপু\u09a1\u09bc ও সিলে\u099f\u09c7 ভারী বৃষ\u09cdটির পূর্বাভাস (08.12.2026)"
    bamis_html = f"""<!doctype html>
<html lang="bn">
<body>
  <table class="table table-bordered">
    <tbody>
      <tr>
        <td>{decomposed_title}</td>
        <td><a href="/en/page/bulletin-42">View</a></td>
      </tr>
      <tr>
        <td>হাওরাঞ্চলে আগাম বন্যার সতর্কতা (07.12.2026)</td>
        <td><a href="/en/page/bulletin-41">View</a></td>
      </tr>
    </tbody>
  </table>
</body>
</html>
"""
    bmd_index_html = """<!doctype html>
<html><body>
  <div class="resource-card">
    <ul class="link-list">
      <li><a href="/warning/Marine-Warning">Marine Warning</a></li>
    </ul>
  </div>
</body></html>
"""
    bmd_detail_html = """<!doctype html>
<html><body>
  <h1 id="page_head">Marine Warning Signal No 3</h1>
  <div id="the_main_page">Squally weather may affect Chattogram and Cox's Bazar ports.</div>
</body></html>
"""

    def handler(req: httpx.Request) -> httpx.Response:
        url = str(req.url)
        if url.endswith("/en/page/alert/"):
            return httpx.Response(200, text=bamis_html, request=req)
        if url.endswith("/warning"):
            return httpx.Response(200, text=bmd_index_html, request=req)
        if url.endswith("/warning/Marine-Warning"):
            return httpx.Response(200, text=bmd_detail_html, request=req)
        return httpx.Response(404, request=req)

    adapter = get_adapter("html_bulletin")
    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        bamis_source = _make_source(
            source_id="bamis-ag-alerts",
            adapter_type="html_bulletin",
            alert_category="agriculture",
            priority_tier=1,
            default_severity="moderate",
            language="bn",
            source_url="https://www.bamis.gov.bd/en/page/alert/",
            adapter_config={
                "item_xpath": "//table[contains(@class,'table')]//tbody//tr",
                "title_xpath": "./td[1]",
                "link_xpath": "./td[2]//a/@href",
                "date_regex": r"(\d{2}\.\d{2}\.\d{4})",
                "date_format": "%d.%m.%Y",
                "max_items": 15,
            },
        )
        items = await adapter.fetch(client, bamis_source)
        items_repeat = await adapter.fetch(client, bamis_source)
        assert len(items) == 2
        first = items[0]
        assert first.title == normalize_bangla(decomposed_title)
        assert "রংপু\u09dc" in first.title
        assert "\u09a1\u09bc" not in first.title
        assert first.source_url == "https://www.bamis.gov.bd/en/page/bulletin-42"
        assert re.fullmatch(r"[0-9a-f]{64}", first.external_id)
        assert first.external_id == items_repeat[0].external_id
        # 08.12.2026 midnight BST (+06:00) == 2026-12-07 18:00:00 UTC
        assert first.issued_at == datetime(2026, 12, 7, 18, 0, tzinfo=UTC)

        # Also test detail page fetching (bmd-weather-warning pattern) and CSS selector support
        bmd_source = _make_source(
            source_id="bmd-weather-warning",
            adapter_type="html_bulletin",
            alert_category="weather_cyclone",
            priority_tier=1,
            default_severity="severe",
            language="en",
            source_url="https://live6.bmd.gov.bd/warning",
            adapter_config={
                "item_selector": "div.resource-card ul.link-list > li",
                "title_selector": "a",
                "link_selector": "a",
                "detail_title_xpath": "//h1[@id='page_head']",
                "detail_body_xpath": "//div[@id='the_main_page']",
            },
        )
        bmd_items = await adapter.fetch(client, bmd_source)
        assert len(bmd_items) == 1
        assert bmd_items[0].title == "Marine Warning Signal No 3"
        assert "Chattogram" in bmd_items[0].summary


@pytest.mark.asyncio
async def test_cirt_html_and_bilingual_cap_and_xxe_safety() -> None:
    """Verify CIRT HTML post-item config, bilingual CAP <info> merge, and XXE safety."""
    cirt_html = """<!doctype html>
<html><body>
  <div class="post-item">
    <a class="post-title" href="/alerts/advisory-99">Critical OpenSSL Patch Advisory</a>
    <div class="post-subtitle">Government portals advised to upgrade immediately.</div>
    <div class="post-time">08-Dec-2026 10:15:00</div>
  </div>
</body></html>
"""
    bilingual_cap = """<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE alert [<!ENTITY xxe "SHOULD_NOT_EXPAND">]>
<alert xmlns="urn:oasis:names:tc:emergency:cap:1.2">
  <identifier>BMD-BILINGUAL-01</identifier>
  <sent>2026-12-08T06:00:00+06:00</sent>
  <info>
    <language>en</language>
    <urgency>Expected</urgency>
    <severity>Severe</severity>
    <certainty>Likely</certainty>
    <headline>Heavy Rainfall Warning &xxe;</headline>
    <description>Heavy rain expected in Sylhet.</description>
    <area><areaDesc>Sylhet</areaDesc></area>
  </info>
  <info>
    <language>bn</language>
    <urgency>Expected</urgency>
    <severity>Severe</severity>
    <certainty>Likely</certainty>
    <headline>ভারী বর্ষণের সতর্কবার্তা</headline>
    <description>সিলেট অঞ্চলে ভারী বৃষ্টির সম্ভাবনা।</description>
    <area><areaDesc>সিলেট</areaDesc></area>
  </info>
</alert>
"""

    def handler(req: httpx.Request) -> httpx.Response:
        if "cirt.gov.bd" in str(req.url):
            return httpx.Response(200, text=cirt_html, request=req)
        return httpx.Response(200, text=bilingual_cap, request=req)

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        cirt_source = _make_source(
            source_id="cirt-cyber-alerts",
            adapter_type="html_bulletin",
            alert_category="cyber",
            priority_tier=2,
            default_severity="moderate",
            source_url="https://www.cirt.gov.bd/alerts",
            adapter_config={
                "item_xpath": "//div[contains(@class,'post-item')]",
                "title_xpath": ".//a[contains(@class,'post-title')]",
                "summary_xpath": ".//div[contains(@class,'post-subtitle')]",
                "date_xpath": ".//div[contains(@class,'post-time')]",
                "link_xpath": ".//a[contains(@class,'post-title')]/@href",
                "date_format": "%d-%b-%Y %H:%M:%S",
                "max_items": 10,
            },
        )
        cirt_items = await get_adapter("html_bulletin").fetch(client, cirt_source)
        assert len(cirt_items) == 1
        assert cirt_items[0].title == "Critical OpenSSL Patch Advisory"
        assert cirt_items[0].summary == "Government portals advised to upgrade immediately."
        assert cirt_items[0].issued_at == datetime(2026, 12, 8, 4, 15, tzinfo=UTC)

        cap_source = _make_source(
            source_id="bmd-cap-bilingual",
            adapter_type="cap_xml",
            source_url="https://cap.bmd.gov.bd/bilingual.xml",
        )
        cap_items = await get_adapter("cap_xml").fetch(client, cap_source)
        assert len(cap_items) == 1
        assert "SHOULD_NOT_EXPAND" not in cap_items[0].title
        assert cap_items[0].raw_payload["headline_en"].startswith("Heavy Rainfall Warning")
        assert cap_items[0].raw_payload["headline_bn"] == "ভারী বর্ষণের সতর্কবার্তা"


def test_normalizer_high_priority_and_multidistrict_geocoding() -> None:
    """Normalizer computes high priority, extracts multi-district P-codes, and maps precision."""
    assert compute_is_high_priority("extreme", "unknown", 3) is True
    assert compute_is_high_priority("severe", "past", 2) is True
    assert compute_is_high_priority("moderate", "immediate", 1) is True
    assert compute_is_high_priority("moderate", "expected", 1) is True
    assert compute_is_high_priority("moderate", "future", 1) is False
    assert compute_is_high_priority("moderate", "immediate", 2) is False
    assert compute_is_high_priority("minor", "unknown", 2) is False
    assert compute_is_high_priority("minor", "immediate", 1) is False

    gazetteer = GeoGazetteer.from_json()
    source = _make_source(
        source_id="bmd-cap",
        adapter_type="cap_xml",
        alert_category="weather_cyclone",
        priority_tier=1,
        default_severity="severe",
        language="en",
    )
    raw = RawAlertItem(
        external_id="cap-multi-01",
        title="Severe Cyclonic Storm Warning",
        summary="Heavy rain and storm surge expected across Chattogram and Cox's Bazar.",
        instruction="Move to safe shelters.",
        source_url="https://cap.bmd.gov.bd/api/cap/multi.xml",
        issued_at=datetime(2026, 12, 8, 1, 0, tzinfo=UTC),
        expires_at=datetime.now(UTC) + timedelta(hours=12),
        severity="severe",
        urgency="immediate",
        certainty="observed",
        area_names=["Chattogram", "Cox's Bazar"],
        coordinates=None,
        raw_payload={"identifier": "cap-multi-01"},
    )
    payload = normalize_and_geocode_alert(raw, source, gazetteer)
    assert payload["is_high_priority"] is True
    assert set(payload["affected_district_ids"]) >= {"BD2015", "BD2022"}
    assert payload["primary_district_id"] in ("BD2015", "BD2022")
    assert payload["location_precision"] in ("Exact", "District-wide")
    assert payload["geom"] is not None and payload["geom"].startswith("SRID=4326;POINT(")
    assert payload["headline_en"] and payload["headline_bn"]
    assert payload["summary_en"] and payload["summary_bn"]

    # Upazila match maps to District-wide (Alert DB constraint) and uses default_district_id prior
    dmp_source = _make_source(
        source_id="dmp-traffic-alerts",
        adapter_type="rss_alert",
        alert_category="transport",
        priority_tier=2,
        default_severity="moderate",
        language="bn",
        adapter_config={"default_district_id": "BD3026"},
    )
    upz_raw = RawAlertItem(
        external_id="dmp-1",
        title="মিরপুর এলাকায় ট্রাফিক ডাইভারশন",
        summary="মিরপুর প্রধান সড়কে যানবাহন চলাচল সীমিত।",
        issued_at=datetime(2026, 12, 8, 2, 0, tzinfo=UTC),
        severity="moderate",
        urgency="expected",
        certainty="observed",
    )
    dmp_payload = normalize_and_geocode_alert(upz_raw, dmp_source, gazetteer)
    assert dmp_payload["is_high_priority"] is False
    assert dmp_payload["primary_district_id"] == "BD3026"
    assert dmp_payload["location_precision"] in ("Exact", "District-wide")
    assert dmp_payload["location_precision"] != "Upazila"

    fact_check_source = _make_source(
        source_id="rumor-scanner",
        adapter_type="rss_alert",
        alert_category="fact_check",
        priority_tier=2,
        default_severity="minor",
        language="bn",
    )
    fc_raw = RawAlertItem(
        external_id="fc-1",
        title="ভুয়া সাইক্লোন ভিডিও যাচাই",
        summary="ভাইরাল ভিডিওটি পুরনো।",
        issued_at=datetime(2026, 12, 8, 2, 0, tzinfo=UTC),
        severity="minor",
        urgency="past",
        certainty="observed",
    )
    fc_payload = normalize_and_geocode_alert(fc_raw, fact_check_source, gazetteer)
    assert fc_payload["is_high_priority"] is False

    # Coordinates override keeps Exact precision and epicenter Point WKT
    usgs_source = _make_source(
        source_id="usgs-bd-quakes",
        adapter_type="json_api",
        alert_category="earthquake",
        priority_tier=1,
        default_severity="severe",
        language="en",
    )
    eq_raw = RawAlertItem(
        external_id="us7000eq48",
        title="M 4.8 - 12 km NE of Sylhet, Bangladesh",
        summary="Magnitude 4.8 earthquake reported 12 km NE of Sylhet, Bangladesh.",
        issued_at=datetime(2026, 12, 8, 5, 0, tzinfo=UTC),
        severity="severe",
        urgency="immediate",
        certainty="observed",
        area_names=["12 km NE of Sylhet, Bangladesh"],
        coordinates=(91.9512, 24.9804),
    )
    eq_payload = normalize_and_geocode_alert(eq_raw, usgs_source, gazetteer)
    assert eq_payload["is_high_priority"] is True
    assert eq_payload["location_precision"] == "Exact"
    assert eq_payload["primary_district_id"] == "BD6091"
    assert eq_payload["geom"] == "SRID=4326;POINT(91.9512 24.9804)"

    # Multi-district CAP alert (5 districts + polygon coords) keeps primary_district_id != None
    five_dist_raw = RawAlertItem(
        external_id="cap-five-dist",
        title=(
            "Heavy Rainfall Warning for Cox's Bazar, Bandarban, "
            "Rangamati, Khagrachhari and Chattogram"
        ),
        summary="Heavy rainfall warning over five southeastern districts.",
        issued_at=datetime(2026, 12, 8, 5, 0, tzinfo=UTC),
        severity="severe",
        urgency="immediate",
        certainty="observed",
        area_names=["Cox's Bazar, Bandarban, Rangamati, Khagrachhari, Chattogram"],
        coordinates=(92.0720, 21.4446),
    )
    five_payload = normalize_and_geocode_alert(five_dist_raw, source, gazetteer)
    assert five_payload["location_precision"] == "Exact"
    assert len(five_payload["affected_district_ids"]) >= 4
    assert five_payload["primary_district_id"] == five_payload["affected_district_ids"][0]

    # Haor flash-flood alert without explicit district names maps to 7 Haor districts + geom
    bamis_source = _make_source(
        source_id="bamis-ag-alerts",
        adapter_type="html_bulletin",
        alert_category="agriculture",
        priority_tier=1,
        default_severity="moderate",
        language="en",
    )
    haor_raw = RawAlertItem(
        external_id="bamis-haor-1",
        title="Special Bulletin for Haor Flash Flood updated 30.04.2026",
        summary="হাওরাঞ্চলে আগাম বন্যার ঝুঁকি মোকাবেলায় বিশেষ কৃষি আবহাওয়া পরামর্শ।",
        issued_at=datetime(2026, 12, 8, 5, 0, tzinfo=UTC),
        severity="moderate",
        urgency="expected",
        certainty="observed",
    )
    haor_payload = normalize_and_geocode_alert(haor_raw, bamis_source, gazetteer)
    assert haor_payload["location_precision"] == "District-wide"
    assert set(haor_payload["affected_district_ids"]) >= {
        "BD6090", "BD6091", "BD6036", "BD6058", "BD3048", "BD4572", "BD2012"
    }
    assert haor_payload["primary_district_id"] == haor_payload["affected_district_ids"][0]
    assert haor_payload["geom"] is not None and haor_payload["geom"].startswith("SRID=4326;POINT(")


@pytest.mark.asyncio
async def test_poller_error_isolation_idempotency_and_expiry() -> None:
    """Poller isolates source errors, handles 304/idempotency, emits outbox, and expires alerts."""
    now = datetime.now(UTC)
    future_exp = (now + timedelta(hours=6)).strftime("%Y-%m-%dT%H:%M:%SZ")
    cap_1 = f"""<?xml version="1.0" encoding="UTF-8"?>
<alert xmlns="urn:oasis:names:tc:emergency:cap:1.2">
  <identifier>CAP-POLL-001</identifier>
  <sent>2026-12-08T05:00:00Z</sent>
  <info>
    <urgency>Immediate</urgency>
    <severity>Extreme</severity>
    <certainty>Observed</certainty>
    <expires>{future_exp}</expires>
    <headline>Flood Warning for Sylhet</headline>
    <description>Surma river water rising above danger level in Sylhet.</description>
    <area><areaDesc>Sylhet</areaDesc></area>
  </info>
</alert>
"""
    cap_2 = f"""<?xml version="1.0" encoding="UTF-8"?>
<alert xmlns="urn:oasis:names:tc:emergency:cap:1.2">
  <identifier>CAP-POLL-002</identifier>
  <sent>2026-12-08T05:10:00Z</sent>
  <info>
    <urgency>Expected</urgency>
    <severity>Moderate</severity>
    <certainty>Likely</certainty>
    <expires>{future_exp}</expires>
    <headline>Heavy Rain Advisory for Chattogram</headline>
    <description>Heavy monsoon rain expected across Chattogram.</description>
    <area><areaDesc>Chattogram</areaDesc></area>
  </info>
</alert>
"""
    rss_b = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>Feed B</title>
  <item><title>Alert 1</title><link>https://b.gov.bd/cap/1.xml</link></item>
  <item><title>Alert 2</title><link>https://b.gov.bd/cap/2.xml</link></item>
</channel></rss>
"""

    src_a_id = f"fail-src-{uuid4().hex[:8]}"
    src_b_id = f"cap-src-{uuid4().hex[:8]}"
    stale_ext_id = f"stale-{uuid4().hex[:8]}"

    seen_verify_flags: list[bool] = []
    seen_if_none_match: list[str | None] = []
    seen_if_modified_since: list[str | None] = []
    poll_round = {"count": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        url = str(req.url)
        if url.startswith("https://a.gov.bd/"):
            raise httpx.ConnectError("TLS/network failure", request=req)
        if url == "https://b.gov.bd/rss.xml":
            seen_if_none_match.append(req.headers.get("if-none-match"))
            seen_if_modified_since.append(req.headers.get("if-modified-since"))
            if poll_round["count"] >= 2 and req.headers.get("if-none-match") == '"b-etag-1"':
                return httpx.Response(
                    304,
                    headers={
                        "ETag": '"b-etag-1"',
                        "Last-Modified": "Tue, 08 Dec 2026 05:00:00 GMT",
                    },
                    request=req,
                )
            return httpx.Response(
                200,
                text=rss_b,
                headers={
                    "ETag": '"b-etag-1"',
                    "Last-Modified": "Tue, 08 Dec 2026 05:00:00 GMT",
                },
                request=req,
            )
        if url == "https://b.gov.bd/cap/1.xml":
            return httpx.Response(200, text=cap_1, request=req)
        if url == "https://b.gov.bd/cap/2.xml":
            return httpx.Response(200, text=cap_2, request=req)
        return httpx.Response(404, request=req)

    transport = httpx.MockTransport(handler)

    def client_factory(*, verify: bool = True, **_kwargs: Any) -> httpx.AsyncClient:
        seen_verify_flags.append(verify)
        return httpx.AsyncClient(transport=transport, verify=verify)

    gazetteer = GeoGazetteer.from_json()

    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                # Isolate test inside rolled-back transaction so seeded DB rows stay untouched
                await session.execute(update(AlertSource).values(is_active=False))
                await session.execute(update(Alert).values(is_active=False))

                src_a = _make_source(
                    source_id=src_a_id,
                    adapter_type="html_bulletin",
                    alert_category="health",
                    priority_tier=1,
                    default_severity="moderate",
                    source_url="https://a.gov.bd/alerts",
                    adapter_config={"verify_ssl": False},
                    consecutive_failures=0,
                )
                src_b = _make_source(
                    source_id=src_b_id,
                    adapter_type="cap_xml",
                    alert_category="weather_cyclone",
                    priority_tier=1,
                    default_severity="severe",
                    source_url="https://b.gov.bd/rss.xml",
                    adapter_config={"feed_mode": "rss_cap_links", "max_items": 10},
                    consecutive_failures=2,
                )
                session.add_all([src_a, src_b])
                await session.flush()

                stale_alert = Alert(
                    id=uuid4(),
                    source_id=src_b_id,
                    external_id=stale_ext_id,
                    alert_category="weather_cyclone",
                    severity="severe",
                    urgency="immediate",
                    certainty="observed",
                    is_high_priority=True,
                    headline_en="Old Stale Cyclone Alert",
                    headline_bn="পুরনো ঘূর্ণিঝড় সতর্কতা",
                    summary_en="Expired alert",
                    summary_bn="মেয়াদোত্তীর্ণ সতর্কতা",
                    affected_district_ids=["BD2015"],
                    primary_district_id="BD2015",
                    location_precision="District-wide",
                    geom="SRID=4326;POINT(91.7832 22.3569)",
                    issued_at=now - timedelta(hours=12),
                    expires_at=now - timedelta(minutes=10),
                    is_active=True,
                    raw_payload={},
                )
                session.add(stale_alert)
                await session.flush()

                before_seq = int(
                    (
                        await session.execute(
                            select(RealtimeOutbox.seq).order_by(RealtimeOutbox.seq.desc()).limit(1)
                        )
                    ).scalar_one_or_none()
                    or 0
                )

                # Pass 1: Source A fails, Source B inserts 2 alerts + 2 outbox, stale alert expires
                poll_round["count"] = 1
                stats_1 = await poll_due_alert_sources(
                    session,
                    gazetteer=gazetteer,
                    force_all=True,
                    client_factory=client_factory,
                )
                assert stats_1["failed_sources"] == 1
                assert stats_1["succeeded_sources"] == 1
                assert stats_1["changed_alerts"] == 2
                assert stats_1["expired_alerts"] == 1
                assert False in seen_verify_flags and True in seen_verify_flags

                await session.refresh(src_a)
                await session.refresh(src_b)
                await session.refresh(stale_alert)
                assert src_a.consecutive_failures == 1
                assert src_b.consecutive_failures == 0
                assert src_b.last_etag == '"b-etag-1"'
                assert stale_alert.is_active is False

                b_alerts = (
                    await session.execute(
                        select(Alert).where(
                            Alert.source_id == src_b_id,
                            Alert.is_active.is_(True),
                        )
                    )
                ).scalars().all()
                assert len(b_alerts) == 2

                outbox_pass_1 = (
                    await session.execute(
                        select(RealtimeOutbox)
                        .where(RealtimeOutbox.seq > before_seq)
                        .order_by(RealtimeOutbox.seq.asc())
                    )
                ).scalars().all()
                upserts_1 = [row for row in outbox_pass_1 if row.event_type == "alert_upserted"]
                expires_1 = [row for row in outbox_pass_1 if row.event_type == "alert_expired"]
                assert len(upserts_1) == 2
                assert len(expires_1) == 1
                for row in upserts_1:
                    assert {
                        "id",
                        "is_high_priority",
                        "severity",
                        "alert_category",
                        "district_id",
                    }.issubset(row.payload.keys())
                assert expires_1[0].payload["id"] == str(stale_alert.id)
                assert {"id", "is_high_priority", "district_id"}.issubset(
                    expires_1[0].payload.keys()
                )

                # Pass 2: identical 200 payload (when ETag ignored) -> 0 new outbox rows
                mid_seq = outbox_pass_1[-1].seq
                poll_round["count"] = 1  # force 200 identical content
                stats_2 = await poll_due_alert_sources(
                    session,
                    gazetteer=gazetteer,
                    force_all=True,
                    client_factory=client_factory,
                )
                assert stats_2["changed_alerts"] == 0
                assert stats_2["expired_alerts"] == 0
                assert seen_if_none_match[-1] == '"b-etag-1"'
                assert seen_if_modified_since[-1] == "Tue, 08 Dec 2026 05:00:00 GMT"
                outbox_pass_2 = (
                    await session.execute(
                        select(RealtimeOutbox).where(RealtimeOutbox.seq > mid_seq)
                    )
                ).scalars().all()
                assert outbox_pass_2 == []

                # Pass 3: 304 Not Modified -> succeeds cleanly, 0 new outbox rows
                poll_round["count"] = 2
                stats_3 = await poll_due_alert_sources(
                    session,
                    gazetteer=gazetteer,
                    force_all=True,
                    client_factory=client_factory,
                )
                assert stats_3["not_modified_sources"] == 1
                assert stats_3["changed_alerts"] == 0
                outbox_pass_3 = (
                    await session.execute(
                        select(RealtimeOutbox).where(RealtimeOutbox.seq > mid_seq)
                    )
                ).scalars().all()
                assert outbox_pass_3 == []

                await session.rollback()
    finally:
        await engine.dispose()


def test_parse_usf_bmd_records_emits_template_meta_without_mutating_input() -> None:
    """_parse_usf_bmd_records attaches complete template_meta for BMD hazard params."""
    source = _make_source(
        source_id="bmd-usf-weather",
        adapter_type="json_api",
        alert_category="weather_cyclone",
        source_url="https://usf.bmd.gov.bd/api/common/instantalert/weatheralert",
    )

    cases = [
        (
            1,
            {
                "forecast_date": "2026-12-09",
                "step_start": "2026-12-09",
                "step_end": "2026-12-13",
                "val_min": "45.0",
                "val_avg": "72.5",
                "val_max": "110.2",
                "ADM2_PCODE": "2015",
                "district": "Chattogram",
                "alert": 4,
                "category": "Heavy",
                "threshold": "44-88",
                "unit": "mm",
            },
            "BD2015",
        ),
        (
            9,
            {
                "forecast_date": "2026-12-09",
                "step_start": "2026-12-09",
                "step_end": "2026-12-11",
                "val_min": "12.0",
                "val_avg": "28.4",
                "val_max": "52.1",
                "ADM2_PCODE": "2022",
                "district": "Cox's Bazar",
                "alert": 3,
                "category": "Moderate",
                "threshold": "41-60",
                "unit": "km/h",
            },
            "BD2022",
        ),
        (
            21,
            {
                "forecast_date": "2026-12-09",
                "step_start": "2026-12-09",
                "step_end": "2026-12-12",
                "val_min": "27.1",
                "val_avg": "34.5",
                "val_max": "39.8",
                "ADM2_PCODE": "5081",
                "district": "Rajshahi",
                "alert": 3,
                "category": "Moderate",
                "threshold": "38-39.9",
                "unit": "°C",
            },
            "BD5081",
        ),
        (
            22,
            {
                "forecast_date": "2026-12-09",
                "step_start": "2026-12-09",
                "step_end": "2026-12-12",
                "val_min": "7.8",
                "val_avg": "14.2",
                "val_max": "24.0",
                "ADM2_PCODE": "6091",
                "district": "Sylhet",
                "alert": 2,
                "category": "Mild",
                "threshold": "8.1-10",
                "unit": "°C",
            },
            "BD6091",
        ),
    ]

    for param_id, rec, expected_district_id in cases:
        rec_snapshot = dict(rec)
        items = _parse_usf_bmd_records(
            param_id,
            {"result": [rec]},
            source,
            min_alert_level=2,
            max_items=50,
        )
        assert len(items) == 1
        assert rec == rec_snapshot  # input dict is not mutated
        meta = items[0].raw_payload["template_meta"]
        assert meta == {
            "kind": "usf_bmd",
            "param_id": param_id,
            "category": rec["category"],
            "district": rec["district"],
            "explicit_district_id": expected_district_id,
            "step_start": rec["step_start"],
            "step_end": rec["step_end"],
            "val_min": rec["val_min"],
            "val_avg": rec["val_avg"],
            "val_max": rec["val_max"],
            "unit": rec["unit"],
            "threshold": rec["threshold"],
        }


def test_parse_usgs_features_emits_template_meta_without_mutating_input() -> None:
    """_parse_usgs_features copies feature and sets template_meta without mutating input."""
    feature = {
        "type": "Feature",
        "id": "us7000eq99",
        "properties": {
            "mag": 4.6,
            "place": "15 km NW of Sylhet, Bangladesh",
            "time": 1733700000000,
            "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us7000eq99/executive",
            "title": "M 4.6 - 15 km NW of Sylhet, Bangladesh",
        },
        "geometry": {"type": "Point", "coordinates": [91.75, 24.98, 10.5]},
    }
    feature_before = dict(feature)
    source = _make_source(
        source_id="usgs-bd-quakes",
        adapter_type="json_api",
        alert_category="earthquake",
        source_url="https://earthquake.usgs.gov/fdsnws/event/1/query?format=geojson",
    )

    items = _parse_usgs_features({"type": "FeatureCollection", "features": [feature]}, source)
    assert len(items) == 1
    assert "template_meta" not in feature
    assert feature == feature_before
    assert items[0].raw_payload is not feature
    assert items[0].raw_payload["template_meta"] == {
        "kind": "usgs_quake",
        "mag": 4.6,
        "place": "15 km NW of Sylhet, Bangladesh",
        "depth_km": 10.5,
    }


@pytest.mark.asyncio
async def test_fetch_source_response_retries_read_timeout_and_honors_timeout_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """fetch_source_response retries once on TransportError and forwards timeout_seconds."""
    import asyncio

    from app.pipeline.alerts import fetch_source_response

    sleeps: list[float] = []

    async def _fast_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(asyncio, "sleep", _fast_sleep)

    attempts = 0
    seen_timeouts: list[float | None] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        timeout_ext = request.extensions.get("timeout", {})
        seen_timeouts.append(timeout_ext.get("read") if isinstance(timeout_ext, dict) else None)
        if attempts == 1:
            raise httpx.ReadTimeout("", request=request)
        return httpx.Response(200, text="ok", headers={"etag": '"v2"'})

    source = _make_source(
        source_id="dmp-traffic-alerts",
        adapter_type="rss_alert",
        source_url="https://dmpnews.org/feed/",
        adapter_config={"timeout_seconds": 32.0},
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        resp, new_etag, _, not_mod = await fetch_source_response(client, source)

    assert attempts == 2
    assert sleeps == [1.0]
    assert seen_timeouts == [32.0, 32.0]
    assert not_mod is False
    assert new_etag == '"v2"'
    assert resp is not None and resp.text == "ok"

    # Exhausting both attempts re-raises ReadTimeout
    always_fail_attempts = 0

    def _always_timeout(request: httpx.Request) -> httpx.Response:
        nonlocal always_fail_attempts
        always_fail_attempts += 1
        raise httpx.ReadTimeout("", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(_always_timeout)) as client:
        with pytest.raises(httpx.ReadTimeout):
            await fetch_source_response(client, source)
    assert always_fail_attempts == 2


@pytest.mark.asyncio
async def test_json_api_adapter_parses_payload_cms_lexical_and_url_template() -> None:
    """JsonApiAdapter extracts Payload CMS Lexical text and formats slug URLs via url_template."""
    from app.pipeline.alerts import strip_html_and_normalize
    from app.pipeline.alerts.json_api import JsonApiAdapter

    payload = {
        "docs": [
            {
                "id": 15732,
                "title": "চাচা-ভাতিজাকে দুই ভাই দাবি নিয়ে অপপ্রচার",
                "slug": "gias-hummam-quader-chowdhury-claim",
                "publishedAt": "2026-12-15T11:40:27.000Z",
                "content": {
                    "root": {
                        "type": "root",
                        "children": [
                            {
                                "type": "paragraph",
                                "children": [
                                    {"text": "সম্প্রতি সামাজিক মাধ্যমে একটি ভুয়া দাবি ছড়িয়েছে।"}
                                ],
                            },
                            {
                                "type": "paragraph",
                                "children": [
                                    {"text": "অনুসন্ধানে দেখা গেছে দাবিটি সঠিক নয়।"}
                                ],
                            },
                        ],
                    }
                },
            }
        ]
    }

    def _handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=payload)

    source = _make_source(
        source_id="rumor-scanner",
        adapter_type="json_api",
        alert_category="fact_check",
        source_url="https://rumorscanner.com/api/posts?limit=10&sort=-publishedAt",
        adapter_config={
            "items_path": "docs",
            "id_path": "id",
            "title_path": "title",
            "summary_path": "content",
            "url_path": "slug",
            "url_template": "https://rumorscanner.com/{value}",
            "issued_at_path": "publishedAt",
            "max_items": 10,
        },
    )

    adapter = JsonApiAdapter()
    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        res = await adapter.fetch_result(client, source)

    assert res.not_modified is False
    assert len(res.items) == 1
    item = res.items[0]
    assert item.external_id == "15732"
    assert item.title == strip_html_and_normalize("চাচা-ভাতিজাকে দুই ভাই দাবি নিয়ে অপপ্রচার")
    assert item.summary == strip_html_and_normalize(
        "সম্প্রতি সামাজিক মাধ্যমে একটি ভুয়া দাবি ছড়িয়েছে। অনুসন্ধানে দেখা গেছে দাবিটি সঠিক নয়।"
    )
    assert item.source_url == "https://rumorscanner.com/gias-hummam-quader-chowdhury-claim"
    assert item.issued_at == datetime(2026, 12, 15, 11, 40, 27, tzinfo=UTC)
