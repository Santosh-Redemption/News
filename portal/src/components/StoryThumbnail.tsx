import { CATEGORY_LABELS } from "@/lib/i18n";
import type {
  LanguageCode,
  LocationPrecision,
  NewsCategory,
} from "@/types/contract";

interface StoryThumbnailProps {
  id: string;
  category: NewsCategory;
  locationPrecision: LocationPrecision;
  districtId?: string | null;
  districtName?: string | null;
  leadOutlet?: string | null;
  isTravelAlert?: boolean;
  locale: LanguageCode;
  variant: "hero" | "briefing" | "card" | "row";
  className?: string;
}

function hashSeed(input: string): number {
  let h = 2166136261;
  for (let i = 0; i < input.length; i += 1) {
    h ^= input.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return h >>> 0;
}

const CATEGORY_ACCENT: Record<
  NewsCategory,
  { primary: string; secondary: string; glow: string; tag: string }
> = {
  transport: {
    primary: "#2f8be6",
    secondary: "#e2573c",
    glow: "rgba(47, 139, 230, 0.22)",
    tag: "TRANSIT",
  },
  weather_disaster: {
    primary: "#2f8be6",
    secondary: "#5e6470",
    glow: "rgba(47, 139, 230, 0.26)",
    tag: "METEO",
  },
  civic: {
    primary: "#2f8be6",
    secondary: "#9aa0aa",
    glow: "rgba(47, 139, 230, 0.18)",
    tag: "CIVIC",
  },
  crime: {
    primary: "#e2573c",
    secondary: "#5e6470",
    glow: "rgba(226, 87, 60, 0.24)",
    tag: "DISPATCH",
  },
  politics: {
    primary: "#e2573c",
    secondary: "#2f8be6",
    glow: "rgba(226, 87, 60, 0.2)",
    tag: "DESK",
  },
  economy: {
    primary: "#2f8be6",
    secondary: "#5e6470",
    glow: "rgba(47, 139, 230, 0.2)",
    tag: "MARKETS",
  },
  health: {
    primary: "#2f8be6",
    secondary: "#e2573c",
    glow: "rgba(47, 139, 230, 0.18)",
    tag: "HEALTH",
  },
  education: {
    primary: "#9aa0aa",
    secondary: "#2f8be6",
    glow: "rgba(154, 160, 170, 0.18)",
    tag: "ACADEMIA",
  },
  other: {
    primary: "#5e6470",
    secondary: "#2f8be6",
    glow: "rgba(94, 100, 112, 0.22)",
    tag: "BRIEF",
  },
};

export function StoryThumbnail({
  id,
  category,
  locationPrecision,
  districtId,
  districtName,
  leadOutlet,
  isTravelAlert = false,
  locale,
  variant,
  className = "",
}: StoryThumbnailProps) {
  const seed = hashSeed(`${id}-${category}-${districtId ?? "nat"}`);
  const accent = CATEGORY_ACCENT[category];
  const isLocalizedTopo =
    locationPrecision !== "National" &&
    (category === "transport" ||
      category === "weather_disaster" ||
      category === "civic" ||
      category === "crime" ||
      isTravelAlert);

  const rotateDeg = ((seed % 9) - 4) * 1.1;
  const cx = 32 + (seed % 36);
  const cy = 28 + ((seed >> 4) % 44);

  const catLabel = CATEGORY_LABELS[category][locale];
  const geoChip =
    districtName || (locationPrecision === "National" ? (locale === "bn" ? "বাংলাদেশ" : "BANGLADESH") : districtId || "BD");

  const isCompact = variant === "row";

  return (
    <div
      className={`relative overflow-hidden bg-[#16181d] select-none ${className}`}
      aria-hidden="true"
    >
      {/* Ambient radial wash */}
      <div
        className="absolute inset-0"
        style={{
          background: `radial-gradient(circle at ${cx}% ${cy}%, ${
            isTravelAlert ? "rgba(226,87,60,0.28)" : accent.glow
          }, rgba(17,18,20,0.96) 76%)`,
        }}
      />

      {isLocalizedTopo ? (
        /* Dark Topographic Coordinate & Crosshair Reticle Visual */
        <div className="absolute inset-0 topo-grid">
          <svg
            viewBox="0 0 320 200"
            preserveAspectRatio="xMidYMid slice"
            className="h-full w-full opacity-80"
          >
            {/* Contour arcs */}
            <path
              d={`M -20 ${130 + (seed % 25)} Q 90 ${55 + (seed % 20)} 180 ${110 - (seed % 18)} T 350 ${85 + (seed % 22)}`}
              fill="none"
              stroke={accent.primary}
              strokeOpacity="0.35"
              strokeWidth="1.2"
            />
            <path
              d={`M -10 ${158 - (seed % 20)} Q 110 ${82 + (seed % 16)} 205 ${132 - (seed % 14)} T 340 ${115 + (seed % 18)}`}
              fill="none"
              stroke={accent.primary}
              strokeOpacity="0.2"
              strokeWidth="1"
            />
            <path
              d={`M 0 ${78 + (seed % 20)} Q 120 ${28 + (seed % 15)} 230 ${70 + (seed % 20)} T 335 ${45 + (seed % 15)}`}
              fill="none"
              stroke="#5e6470"
              strokeOpacity="0.3"
              strokeWidth="1"
              strokeDasharray="4 4"
            />

            {/* Coordinate reticle */}
            <g transform={`translate(${120 + (seed % 90)}, ${68 + ((seed >> 3) % 52)})`}>
              <circle
                r="28"
                fill="none"
                stroke={isTravelAlert ? "#e2573c" : accent.primary}
                strokeOpacity="0.35"
                strokeWidth="1"
              />
              <circle
                r="14"
                fill="none"
                stroke={isTravelAlert ? "#e2573c" : accent.primary}
                strokeOpacity="0.6"
                strokeWidth="1.2"
                strokeDasharray="3 3"
              />
              <line x1="-38" y1="0" x2="38" y2="0" stroke="#9aa0aa" strokeOpacity="0.28" strokeWidth="0.8" />
              <line x1="0" y1="-38" x2="0" y2="38" stroke="#9aa0aa" strokeOpacity="0.28" strokeWidth="0.8" />
              <circle
                r="4"
                fill={isTravelAlert ? "#e2573c" : accent.primary}
              />
            </g>
          </svg>
        </div>
      ) : (
        /* Signature Ground News Torn-Newsprint Halftone Collage Visual */
        <div className="absolute inset-0 halftone-grid">
          <svg
            viewBox="0 0 320 200"
            preserveAspectRatio="xMidYMid slice"
            className="h-full w-full"
          >
            {/* Background paper layer */}
            <g transform={`rotate(${rotateDeg - 4} 160 100)`}>
              <rect
                x="26"
                y="22"
                width="268"
                height="156"
                rx="3"
                fill="#1e2026"
                stroke="#30343e"
                strokeWidth="1"
              />
              <line x1="42" y1="44" x2="184" y2="44" stroke="#454a56" strokeWidth="4" />
              <line x1="42" y1="56" x2="250" y2="56" stroke="#2d313b" strokeWidth="2.5" />
              <line x1="42" y1="65" x2="232" y2="65" stroke="#2d313b" strokeWidth="2.5" />
            </g>

            {/* Torn newsprint front masthead strip */}
            <g transform={`rotate(${rotateDeg + 2.5} 160 100)`}>
              <path
                d="M 48 52 L 278 48 L 284 148 L 258 152 L 236 146 L 210 154 L 182 147 L 154 155 L 122 148 L 92 154 L 54 147 Z"
                fill="#252830"
                stroke="#3a3f4b"
                strokeWidth="1"
              />
              {/* Newsprint header bar */}
              <rect x="66" y="64" width="194" height="16" fill="#17191e" />
              <text
                x="72"
                y="76"
                fill="#e5e7eb"
                fontSize="9.5"
                fontWeight="800"
                letterSpacing="2.4"
                fontFamily="Georgia, serif"
              >
                APARAJEYO EDITION
              </text>
              {/* Simulated column blocks */}
              <rect x="66" y="90" width="88" height="44" fill="#1b1d23" stroke="#323642" strokeWidth="0.8" />
              <line x1="74" y1="100" x2="146" y2="100" stroke={accent.primary} strokeWidth="2.5" strokeOpacity="0.85" />
              <line x1="74" y1="110" x2="142" y2="110" stroke="#5e6470" strokeWidth="2" />
              <line x1="74" y1="118" x2="136" y2="118" stroke="#454a56" strokeWidth="2" />
              <line x1="74" y1="126" x2="122" y2="126" stroke="#454a56" strokeWidth="2" />

              <rect x="164" y="90" width="96" height="44" fill="#1c1f26" />
              <circle cx="212" cy="112" r="14" fill="none" stroke={accent.secondary} strokeWidth="1.5" strokeOpacity="0.7" />
              <circle cx="212" cy="112" r="5" fill={accent.primary} fillOpacity="0.85" />
            </g>
          </svg>
        </div>
      )}

      {/* Subtle editorial metadata stamp (hidden on tiny row or kept crisp) */}
      {!isCompact && (
        <div className="absolute top-3 left-3 flex flex-wrap items-center gap-1.5">
          <span className="rounded bg-[#111214]/85 px-2 py-0.5 text-[10px] font-bold uppercase tracking-wider text-[#f5f6f8] ring-1 ring-[#2e313a] backdrop-blur-xs">
            {accent.tag} · {catLabel}
          </span>
          {geoChip && (
            <span className="rounded bg-[#111214]/80 px-2 py-0.5 text-[10px] font-medium text-[#9aa0aa] ring-1 ring-[#26282e]">
              {geoChip}
            </span>
          )}
        </div>
      )}

      {!isCompact && leadOutlet && variant !== "hero" && (
        <div className="absolute bottom-2.5 right-3 rounded bg-[#111214]/85 px-2 py-0.5 text-[10px] font-medium text-[#9aa0aa] ring-1 ring-[#26282e] max-w-[60%] truncate">
          {leadOutlet}
        </div>
      )}

      {isCompact && (
        <div className="absolute bottom-1.5 left-1.5 right-1.5 flex items-center justify-between">
          <span className="rounded bg-[#111214]/85 px-1.5 py-0.5 text-[9px] font-bold uppercase tracking-wider text-[#d1d5db] ring-1 ring-[#2e313a] truncate">
            {districtId || accent.tag}
          </span>
        </div>
      )}
    </div>
  );
}
