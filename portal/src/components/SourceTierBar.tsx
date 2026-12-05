import { Copy, FileCheck2 } from "lucide-react";
import { getDictionary } from "@/lib/i18n";
import type { LanguageCode, SourceTierBreakdown } from "@/types/contract";

interface SourceTierBarProps {
  breakdown: SourceTierBreakdown;
  locale: LanguageCode;
  variant?: "mini" | "hero" | "detailed";
  /** Backward-compatible compact toggle for detailed mode */
  compact?: boolean;
  /** Optional inline metadata shown beside the mini bar */
  trustScore?: number;
  sourceCount?: number;
}

export function SourceTierBar({
  breakdown,
  locale,
  variant = "detailed",
  compact = false,
  trustScore,
  sourceCount,
}: SourceTierBarProps) {
  const dict = getDictionary(locale);
  const t1 = Math.max(0, breakdown.tier1_count);
  const t2 = Math.max(0, breakdown.tier2_count);
  const t3 = Math.max(0, breakdown.tier3_count);
  const totalTiers = t1 + t2 + t3;

  const pct3 = totalTiers > 0 ? Math.round((t3 / totalTiers) * 100) : 0;
  const pct2 = totalTiers > 0 ? Math.round((t2 / totalTiers) * 100) : 0;
  const pct1 = totalTiers > 0 ? Math.max(0, 100 - pct3 - pct2) : 0;

  const w3 = totalTiers > 0 ? (t3 / totalTiers) * 100 : 0;
  const w2 = totalTiers > 0 ? (t2 / totalTiers) * 100 : 0;
  const w1 = totalTiers > 0 ? (t1 / totalTiers) * 100 : 0;

  if (variant === "mini") {
    const resolvedSources = sourceCount ?? totalTiers;
    const wireCount = Math.max(0, breakdown.syndicated_duplicate_count);

    return (
      <div className="flex flex-wrap items-center gap-2 text-xs text-[#9aa0aa]">
        <div
          className="flex h-1.5 w-[72px] shrink-0 overflow-hidden rounded-full bg-[#2a2d35]"
          role="img"
          aria-label={`Tier 3: ${t3}, Tier 2: ${t2}, Tier 1: ${t1}`}
          title={`${dict.tier3Short}: ${t3} · ${dict.tier2Short}: ${t2} · ${dict.tier1Short}: ${t1}`}
        >
          {w3 > 0 && (
            <div style={{ width: `${w3}%` }} className="bg-[#e2573c]" />
          )}
          {w2 > 0 && (
            <div style={{ width: `${w2}%` }} className="bg-[#5e6470]" />
          )}
          {w1 > 0 && (
            <div style={{ width: `${w1}%` }} className="bg-[#2f8be6]" />
          )}
        </div>

        <span className="tabular-nums text-[11.5px] font-medium text-[#9aa0aa]">
          {typeof trustScore === "number" && (
            <>
              <span className="font-semibold text-[#d5d8df]">
                {Math.round(trustScore)}% {dict.trustWord}
              </span>
              <span className="mx-1.5 text-[#4a4f5c]">·</span>
            </>
          )}
          <span>
            {resolvedSources} {dict.sourcesWord}
          </span>
          {wireCount > 0 && (
            <>
              <span className="mx-1.5 text-[#4a4f5c]">·</span>
              <span>
                {wireCount} {dict.wireShort}
              </span>
            </>
          )}
        </span>
      </div>
    );
  }

  if (variant === "hero") {
    return (
      <div className="w-full space-y-1.5">
        <div
          className="flex h-6 sm:h-7 w-full overflow-hidden rounded-full bg-[#2a2d35] ring-1 ring-inset ring-white/10 text-[11px] font-bold tracking-tight"
          role="img"
          aria-label={`Tier 3: ${pct3}%, Tier 2: ${pct2}%, Tier 1: ${pct1}%`}
        >
          {w3 > 0 && (
            <div
              style={{ width: `${w3}%` }}
              className="flex items-center justify-center bg-[#e2573c] px-1.5 text-[#111214] whitespace-nowrap overflow-hidden"
              title={`${dict.tier3Short}: ${t3} (${pct3}%)`}
            >
              {w3 >= 16 ? `T3 ${pct3}%` : w3 >= 9 ? `${pct3}%` : null}
            </div>
          )}
          {w2 > 0 && (
            <div
              style={{ width: `${w2}%` }}
              className="flex items-center justify-center bg-[#5e6470] px-1.5 text-[#f5f6f8] whitespace-nowrap overflow-hidden"
              title={`${dict.tier2Short}: ${t2} (${pct2}%)`}
            >
              {w2 >= 16 ? `T2 ${pct2}%` : w2 >= 9 ? `${pct2}%` : null}
            </div>
          )}
          {w1 > 0 && (
            <div
              style={{ width: `${w1}%` }}
              className="flex items-center justify-center bg-[#2f8be6] px-1.5 text-[#f5f6f8] whitespace-nowrap overflow-hidden"
              title={`${dict.tier1Short}: ${t1} (${pct1}%)`}
            >
              {w1 >= 16 ? `T1 ${pct1}%` : w1 >= 9 ? `${pct1}%` : null}
            </div>
          )}
        </div>
      </div>
    );
  }

  /* "detailed" variant */
  return (
    <div className={compact ? "space-y-2" : "space-y-3"}>
      <div
        className="flex h-2.5 w-full overflow-hidden rounded-full bg-[#2a2d35] ring-1 ring-inset ring-[#323642]"
        role="img"
        aria-label={`Tier 3: ${t3}, Tier 2: ${t2}, Tier 1: ${t1}`}
      >
        {w3 > 0 && (
          <div
            style={{ width: `${w3}%` }}
            className="bg-[#e2573c] transition-all"
            title={`${dict.tier3Short}: ${t3}`}
          />
        )}
        {w2 > 0 && (
          <div
            style={{ width: `${w2}%` }}
            className="bg-[#5e6470] transition-all"
            title={`${dict.tier2Short}: ${t2}`}
          />
        )}
        {w1 > 0 && (
          <div
            style={{ width: `${w1}%` }}
            className="bg-[#2f8be6] transition-all"
            title={`${dict.tier1Short}: ${t1}`}
          />
        )}
      </div>

      <div className="flex flex-wrap items-center justify-between gap-x-4 gap-y-1.5 text-xs text-[#9aa0aa]">
        <div className="flex flex-wrap items-center gap-3.5">
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2 w-2 rounded-full bg-[#e2573c]" />
            <span>
              {dict.tier3Short}:{" "}
              <strong className="tabular-nums text-[#f5f6f8]">{t3}</strong>
            </span>
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2 w-2 rounded-full bg-[#5e6470]" />
            <span>
              {dict.tier2Short}:{" "}
              <strong className="tabular-nums text-[#f5f6f8]">{t2}</strong>
            </span>
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2 w-2 rounded-full bg-[#2f8be6]" />
            <span>
              {dict.tier1Short}:{" "}
              <strong className="tabular-nums text-[#f5f6f8]">{t1}</strong>
            </span>
          </span>
        </div>

        <div className="flex flex-wrap items-center gap-3">
          <span className="inline-flex items-center gap-1 text-emerald-400 font-medium">
            <FileCheck2 className="h-3.5 w-3.5" />
            <span className="tabular-nums">
              {breakdown.unique_original_count}
            </span>{" "}
            <span>{dict.originalSources}</span>
          </span>
          <span className="inline-flex items-center gap-1 text-[#9aa0aa]">
            <Copy className="h-3.5 w-3.5" />
            <span className="tabular-nums">
              {breakdown.syndicated_duplicate_count}
            </span>{" "}
            <span>{dict.syndicatedDuplicates}</span>
          </span>
        </div>
      </div>
    </div>
  );
}
