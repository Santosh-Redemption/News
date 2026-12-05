const DHAKA_TZ = "Asia/Dhaka";

const dhakaDatePartsFormatter = new Intl.DateTimeFormat("en-CA", {
  timeZone: DHAKA_TZ,
  year: "numeric",
  month: "2-digit",
  day: "2-digit",
  hour: "2-digit",
  minute: "2-digit",
  hourCycle: "h23",
});

function extractDhakaParts(isoString: string): { date: string; time: string } {
  const parsed = new Date(isoString);
  const safeDate = Number.isNaN(parsed.getTime()) ? new Date() : parsed;
  const parts = dhakaDatePartsFormatter.formatToParts(safeDate);
  const map: Record<string, string> = {};
  for (const part of parts) {
    if (part.type !== "literal") {
      map[part.type] = part.value;
    }
  }
  const year = map.year ?? "1970";
  const month = map.month ?? "01";
  const day = map.day ?? "01";
  const hour = map.hour === "24" ? "00" : (map.hour ?? "00");
  const minute = map.minute ?? "00";
  return {
    date: `${year}-${month}-${day}`,
    time: `${hour}:${minute}`,
  };
}

export function getMapBaseUrl(): string {
  const raw = process.env.NEXT_PUBLIC_MAP_BASE_URL || "http://localhost:3000";
  return raw.replace(/\/+$/, "");
}

export interface MapDeepLinkTarget {
  id: string;
  district_id: string | null;
  event_time: string;
}

/**
 * Builds deep links into Product B (Interactive Map) using strict Asia/Dhaka formatting.
 * Localized clusters include district & pin; National clusters (district_id === null) omit both.
 */
export function buildMapDeepLink(cluster: MapDeepLinkTarget): string {
  const baseUrl = getMapBaseUrl();
  const { date, time } = extractDhakaParts(cluster.event_time);
  const params = new URLSearchParams();
  params.set("overlay", "news");
  params.set("date", date);
  params.set("time", time);

  if (cluster.district_id !== null) {
    params.set("district", cluster.district_id);
    params.set("pin", cluster.id);
  }

  return `${baseUrl}/?${params.toString()}`;
}

export function formatDhakaDateTime(
  isoString: string,
  locale: "bn" | "en",
): string {
  const parsed = new Date(isoString);
  if (Number.isNaN(parsed.getTime())) {
    return isoString;
  }
  const fmt = new Intl.DateTimeFormat(locale === "bn" ? "bn-BD" : "en-GB", {
    timeZone: DHAKA_TZ,
    year: "numeric",
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
    hour12: true,
  });
  return `${fmt.format(parsed)} BST`;
}

export function formatDhakaDateOnly(
  isoString: string,
  locale: "bn" | "en",
): string {
  const parsed = new Date(isoString);
  if (Number.isNaN(parsed.getTime())) {
    return isoString;
  }
  return new Intl.DateTimeFormat(locale === "bn" ? "bn-BD" : "en-GB", {
    timeZone: DHAKA_TZ,
    year: "numeric",
    month: "short",
    day: "numeric",
  }).format(parsed);
}
