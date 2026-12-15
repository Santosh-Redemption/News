/**
 * Pure presentation helpers for cleaning scraped boilerplate, splitting summaries
 * into scannable takeaways, and deduplicating redundant claim/quote text.
 * Never mutates verbatim source quotes displayed in provenance drawers.
 */

const BOILERPLATE_PATTERNS: RegExp[] = [
  // Wire slug prefixes like "BSS-95 " or "ZC ZC BFF-34 " at start of line
  /^\s*(?:[A-Z]{2}\s+)*(?:BSS|BFF|UNB)-\d+\s+/gm,
  // Inline or multi-line English datestamps (e.g. "Published : 05 Dec 2026, 03:49 PM")
  /(?:^|\s)(?:Published|Updated)\s*:\s*\d{1,2}\s+[A-Za-z]{3,9}\s+\d{4}(?:,\s*\d{1,2}:\d{2}\s*(?:AM|PM))?(?:\s*(?:BST|UTC|GMT))?/gi,
  // Line-anchored English or Bangla publish/update metadata lines
  /^\s*(?:Published|Updated|প্রকাশ|আপডেট)\s*[:ঃ]\s*[^\n]*$/gim,
  // Redundant masthead suffix sometimes appended in RSS headlines
  /:\s*Daily Naya Diganta\s*\([^)]+\)/gi,
];

const HTML_ENTITY_MAP: Record<string, string> = {
  "&nbsp;": " ",
  "&#160;": " ",
  "&amp;": "&",
  "&quot;": '"',
  "&#39;": "'",
  "&apos;": "'",
  "&lt;": "<",
  "&gt;": ">",
  "&ndash;": "–",
  "&#8211;": "–",
  "&mdash;": "—",
  "&#8212;": "—",
  "&lsquo;": "'",
  "&rsquo;": "'",
  "&ldquo;": '"',
  "&rdquo;": '"',
};

const HTML_ENTITY_RE =
  /&(?:nbsp|#160|amp|quot|#39|apos|lt|gt|ndash|#8211|mdash|#8212|lsquo|rsquo|ldquo|rdquo);/gi;

export function cleanDisplayText(raw: string): string {
  if (!raw) return "";
  let text = raw
    .replace(/\u00a0/g, " ")
    .replace(HTML_ENTITY_RE, (entity) => HTML_ENTITY_MAP[entity.toLowerCase()] ?? entity);
  for (const pattern of BOILERPLATE_PATTERNS) {
    text = text.replace(pattern, " ");
  }
  // Preserve line breaks for bullet splitting while collapsing horizontal whitespace
  text = text
    .split("\n")
    .map((line) =>
      line
        .replace(/[ \t]+/g, " ")
        .replace(/\s+([.।?!,;:])/g, "$1")
        .trim(),
    )
    .filter((line) => line.length > 0)
    .join("\n");

  return text.trim();
}

export function splitSummaryIntoTakeaways(summary: string): string[] {
  const cleaned = cleanDisplayText(summary);
  if (!cleaned) return [];

  const rawSegments = cleaned.split(
    /(?:\n+|(?<=\][.।?!])\s+(?!\[)|(?<=\])\s+(?=[^\s\[.।?!,;:]))/,
  );
  const segments = rawSegments
    .map((seg) =>
      seg
        .replace(/^[-•–*]+\s*/, "")
        .replace(/\s+([.।?!,;:])/g, "$1")
        .trim(),
    )
    .filter((seg) => seg.length > 0);

  const takeaways: string[] = [];
  for (const seg of segments) {
    const isCitationOnly = /^(?:\[[^\[\]]+\]\s*[.।?!,;:\-–]*\s*)+$/.test(seg);
    if (isCitationOnly && takeaways.length > 0) {
      takeaways[takeaways.length - 1] = `${takeaways[takeaways.length - 1]} ${seg}`;
    } else {
      takeaways.push(seg);
    }
  }

  if (takeaways.length === 0) {
    return [cleaned];
  }
  return takeaways.slice(0, 6);
}

function normalizeForComparison(input: string): string {
  return cleanDisplayText(input)
    .replace(/\[[^\[\]]+\]/g, " ")
    .toLowerCase()
    .replace(/[^\p{L}\p{M}\p{N}]+/gu, "");
}

export function isNearDuplicateText(a: string, b: string): boolean {
  const normA = normalizeForComparison(a);
  const normB = normalizeForComparison(b);
  if (!normA || !normB) return false;
  if (normA === normB) return true;

  const shorter = normA.length <= normB.length ? normA : normB;
  const longer = normA.length > normB.length ? normA : normB;

  if (shorter.length < 16) return false;
  return longer.includes(shorter) && shorter.length / longer.length >= 0.8;
}

export function detectTextScript(text: string): "bn" | "en" | "mixed" {
  const bnMatches = text.match(/[\u0980-\u09FF]/g)?.length ?? 0;
  const enMatches = text.match(/[A-Za-z]/g)?.length ?? 0;
  const total = bnMatches + enMatches;
  if (total === 0) return "en";
  if (bnMatches > 0 && enMatches > 0 && Math.min(bnMatches, enMatches) / total >= 0.2) {
    return "mixed";
  }
  return bnMatches >= enMatches ? "bn" : "en";
}
