"""Tests for BAMIS PDF extraction, /YYYY/MM/DD/ date parsing, and 14-day bulletin expiry."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import httpx
import pytest

from app.db.models import AlertSource
from app.pipeline.alerts import BST
from app.pipeline.alerts.html_bulletin import HtmlBulletinAdapter, _extract_pdf_url_date
from app.pipeline.alerts.normalizer import normalize_and_geocode_alert
from app.pipeline.geocoder import GeoGazetteer


def _make_bamis_source() -> AlertSource:
    return AlertSource(
        id="bamis-ag-alerts",
        name_en="BAMIS Agromet Special Bulletins",
        name_bn="বামিস কৃষি-আবহাওয়া বিশেষ বুলেটিন",
        agency_en="Department of Agricultural Extension (BAMIS)",
        agency_bn="কৃষি সম্প্রসারণ অধিদপ্তর (বামিস)",
        domain="www.bamis.gov.bd",
        source_url="https://www.bamis.gov.bd/en/page/alert/",
        adapter_type="html_bulletin",
        alert_category="agriculture",
        priority_tier=1,
        default_severity="moderate",
        language="en",
        poll_interval_minutes=30,
        rate_limit_rpm=8,
        is_active=True,
        adapter_config={
            "item_xpath": "//table[contains(@class,'table')]//tbody//tr",
            "title_xpath": "./td[1]",
            "link_xpath": "./td[2]//a/@href",
            "pdf_link_xpath": (
                "//a[contains(@href,'.pdf')]/@href | "
                "//iframe[contains(@src,'.pdf')]/@src | "
                "//embed[contains(@src,'.pdf')]/@src"
            ),
            "date_regex": r"(\d{2}\.\d{2}\.\d{4})",
            "date_format": "%d.%m.%Y",
            "ttl_days": 14,
            "max_age_days": 14,
            "require_date": True,
            "max_items": 15,
        },
    )


def _minimal_pdf_bytes(text: str) -> bytes:
    """Construct a valid single-page PDF containing readable ASCII text."""
    escaped = text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
    stream = f"BT /F1 12 Tf 72 720 Td ({escaped}) Tj ET".encode("latin-1")
    objs = [
        b"1 0 obj << /Type /Catalog /Pages 2 0 R >> endobj\n",
        b"2 0 obj << /Type /Pages /Kids [3 0 R] /Count 1 >> endobj\n",
        b"3 0 obj << /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
        b"/Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >> endobj\n",
        f"4 0 obj << /Length {len(stream)} >> stream\n".encode("latin-1")
        + stream
        + b"\nendstream endobj\n",
        b"5 0 obj << /Type /Font /Subtype /Type1 /BaseFont /Helvetica >> endobj\n",
    ]
    out = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for obj in objs:
        offsets.append(len(out))
        out.extend(obj)
    xref_pos = len(out)
    out.extend(f"xref\n0 {len(offsets)}\n0000000000 65535 f \n".encode("latin-1"))
    for off in offsets[1:]:
        out.extend(f"{off:010d} 00000 n \n".encode("latin-1"))
    out.extend(
        f"trailer << /Size {len(offsets)} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n".encode(
            "latin-1"
        )
    )
    return bytes(out)


def test_extract_pdf_url_date() -> None:
    """Parses /YYYY/MM/DD/ segments as midnight BST converted to UTC."""
    parsed = _extract_pdf_url_date("https://www.bamis.gov.bd/res/public/pages/2026/06/24/999.pdf")
    assert parsed is not None
    assert parsed.astimezone(BST).strftime("%Y-%m-%d %H:%M") == "2026-06-24 00:00"
    assert _extract_pdf_url_date("https://www.bamis.gov.bd/invalid/path.pdf") is None


@pytest.mark.asyncio
async def test_bamis_fresh_pdf_extracted_and_stale_rows_expire() -> None:
    """Fresh BAMIS rows extract PDF summary; stale & undated old PDFs expire immediately."""
    now_bst = datetime.now(BST)
    fresh_date_str = (now_bst - timedelta(days=2)).strftime("%d.%m.%Y")
    stale_date_str = (now_bst - timedelta(days=25)).strftime("%d.%m.%Y")
    old_pdf_path_date = (now_bst - timedelta(days=100)).strftime("%Y/%m/%d")
    fresh_pdf_path_date = (now_bst - timedelta(days=2)).strftime("%Y/%m/%d")

    index_html = f"""
    <html><body>
      <table class="table"><tbody>
        <tr>
          <td>Special Bulletin for Coldwave {fresh_date_str}</td>
          <td><a href="/page/400">View</a></td>
        </tr>
        <tr>
          <td>Special Bulletin {stale_date_str}</td>
          <td><a href="/page/338">View</a></td>
        </tr>
        <tr>
          <td>Special Bulletin for flood</td>
          <td><a href="/page/324">View</a></td>
        </tr>
      </tbody></table>
    </body></html>
    """
    fresh_detail_html = f"""
    <html><body>
      <iframe src="/res/public/pages/{fresh_pdf_path_date}/fresh.pdf"></iframe>
    </body></html>
    """
    old_undated_detail_html = f"""
    <html><body>
      <iframe src="/res/public/pages/{old_pdf_path_date}/old.pdf"></iframe>
    </body></html>
    """
    fresh_pdf = _minimal_pdf_bytes(
        "Farmers in Sylhet and Sunamganj are advised to harvest mature paddy before heavy rain."
    )

    requested_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        requested_urls.append(url)
        if url.endswith("/en/page/alert/"):
            return httpx.Response(200, text=index_html)
        if url.endswith("/page/400"):
            return httpx.Response(200, text=fresh_detail_html)
        if url.endswith("/page/324"):
            return httpx.Response(200, text=old_undated_detail_html)
        if url.endswith("/fresh.pdf"):
            return httpx.Response(
                200, content=fresh_pdf, headers={"content-type": "application/pdf"}
            )
        raise AssertionError(f"Unexpected HTTP request for stale row: {url}")

    source = _make_bamis_source()
    gazetteer = GeoGazetteer.from_json()

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        items = await HtmlBulletinAdapter().fetch(client, source)

    assert len(items) == 3
    # Stale row /page/338 must be skipped from detail/PDF downloads
    assert not any(u.endswith("/page/338") for u in requested_urls)
    assert not any(u.endswith("/old.pdf") for u in requested_urls)

    fresh_item, stale_item, undated_old_item = items

    assert "harvest mature paddy" in fresh_item.summary
    assert fresh_item.expires_at is not None
    assert fresh_item.expires_at > datetime.now(UTC)
    fresh_norm = normalize_and_geocode_alert(fresh_item, source, gazetteer)
    assert fresh_norm["is_active"] is True
    assert "BD6091" in fresh_norm["affected_district_ids"]

    assert stale_item.expires_at is not None
    assert stale_item.expires_at <= datetime.now(UTC)
    stale_norm = normalize_and_geocode_alert(stale_item, source, gazetteer)
    assert stale_norm["is_active"] is False

    # Undated row recovered real date from /YYYY/MM/DD/ PDF path and expired
    assert undated_old_item.expires_at is not None
    assert undated_old_item.expires_at <= datetime.now(UTC)
    undated_norm = normalize_and_geocode_alert(undated_old_item, source, gazetteer)
    assert undated_norm["is_active"] is False
