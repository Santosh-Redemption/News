import assert from "node:assert/strict";
import test from "node:test";
import {
  buildAlertMapDeepLink,
  buildEventMapDeepLink,
  buildMapDeepLink,
} from "../src/lib/mapLink.ts";

test("buildMapDeepLink builds localized news deep link in Asia/Dhaka", () => {
  const url = buildMapDeepLink({
    id: "c1a7e8f0-4b2d-4c9a-9f1e-000000000001",
    district_id: "BD3093",
    // 2026-11-25 18:30Z == 2026-11-26 00:30 BST
    event_time: "2026-11-25T18:30:00Z",
  });
  const parsed = new URL(url);
  assert.equal(parsed.searchParams.get("overlay"), "news");
  assert.equal(parsed.searchParams.get("date"), "2026-11-26");
  assert.equal(parsed.searchParams.get("time"), "00:30");
  assert.equal(parsed.searchParams.get("district"), "BD3093");
  assert.equal(
    parsed.searchParams.get("pin"),
    "c1a7e8f0-4b2d-4c9a-9f1e-000000000001",
  );
});

test("buildMapDeepLink omits district and pin for National clusters", () => {
  const url = buildMapDeepLink({
    id: "c1a7e8f0-4b2d-4c9a-9f1e-000000000006",
    district_id: null,
    event_time: "2026-11-26T14:15:00+06:00",
  });
  const parsed = new URL(url);
  assert.equal(parsed.searchParams.get("overlay"), "news");
  assert.equal(parsed.searchParams.get("date"), "2026-11-26");
  assert.equal(parsed.searchParams.get("time"), "14:15");
  assert.equal(parsed.searchParams.get("district"), null);
  assert.equal(parsed.searchParams.get("pin"), null);
});

test("buildAlertMapDeepLink includes district for localized alerts and omits pin", () => {
  const url = buildAlertMapDeepLink({
    id: "a1b2c3d4-0001-4000-8000-000000000001",
    primary_district_id: "BD2022",
    location_precision: "District-wide",
  });
  const parsed = new URL(url);
  assert.equal(parsed.searchParams.get("overlay"), "alerts");
  assert.equal(parsed.searchParams.get("district"), "BD2022");
  assert.equal(parsed.searchParams.get("pin"), null);
});

test("buildAlertMapDeepLink omits district and pin for National alerts", () => {
  const url = buildAlertMapDeepLink({
    id: "a1b2c3d4-0003-4000-8000-000000000003",
    primary_district_id: null,
    location_precision: "National",
  });
  const parsed = new URL(url);
  assert.equal(parsed.searchParams.get("overlay"), "alerts");
  assert.equal(parsed.searchParams.get("district"), null);
  assert.equal(parsed.searchParams.get("pin"), null);
});

test("buildEventMapDeepLink builds event deep link with optional bstDate", () => {
  const eventId = "e1a7e8f0-4b2d-4c9a-9f1e-000000000001";
  const url = buildEventMapDeepLink(eventId);
  const parsed = new URL(url);
  assert.equal(parsed.searchParams.get("overlay"), "news");
  assert.equal(parsed.searchParams.get("event"), eventId);
  assert.equal(parsed.searchParams.get("date"), null);
  assert.equal(parsed.searchParams.get("pin"), null);

  const datedUrl = buildEventMapDeepLink(eventId, "2026-04-02");
  const parsedDated = new URL(datedUrl);
  assert.equal(parsedDated.searchParams.get("overlay"), "news");
  assert.equal(parsedDated.searchParams.get("event"), eventId);
  assert.equal(parsedDated.searchParams.get("date"), "2026-04-02");
  assert.equal(parsedDated.searchParams.get("pin"), null);
});
