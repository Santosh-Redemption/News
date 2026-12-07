import { Copy, FileCheck2 } from "lucide-react";
import { getDictionary } from "@/lib/i18n";
import type { LanguageCode, SourceTierBreakdown } from "@/types/contract";

interface SourceTierBarProps {
  breakdown: SourceTierBreakdown;
  locale: LanguageCode;
  variant?: "mini" | "hero" | "detailed";
  compact?: boolean;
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
      <div className="flex flex-wrap items-center gap-2.5 text-xs text-[var(--ink-secondary)]">
        <div
          className="flex h-2 w-[80px] shrink-0 overflow-hidden rounded-[var(--radius-xs)] bg-[var(--tier-track)] ring-1 ring-inset ring-[var(--border-rule)]"
          role="img"
          aria-label={`${dict.tier3Short}: ${t3}, ${dict.tier2Short}: ${t2}, ${dict.tier1Short}: ${t1}`}
          title={`${dict.tier3Short}: ${t3} · ${dict.tier2Short}: ${t2} · ${dict.tier1Short}: ${t1}`}
        >
          {w3 > 0 && (
            <div style={{ width: `${w3}%` }} className="bg-[var(--tier-3)]" />
          )}
          {w2 > 0 && (
            <div style={{ width: `${w2}%` }} className="bg-[var(--tier-2)]" />
          )}
          {w1 > 0 && (
            <div style={{ width: `${w1}%` }} className="bg-[var(--tier-1)]" />
          )}
        </div>

        <span className="tabular-nums text-[12px] font-medium text-[var(--ink-secondary)]">
          {typeof trustScore === "number" && (
            <>
              <span className="font-semibold text-[var(--ink-primary)]">
                {Math.round(trustScore)}% {dict.trustWord}
              </span>
              <span className="mx-1.5 text-[var(--border-rule)]" aria-hidden="true">
                ·
              </span>
            </>
          )}
          <span>
            {resolvedSources} {dict.sourcesWord}
          </span>
          {wireCount > 0 && (
            <>
              <span className="mx-1.5 text-[var(--border-rule)]" aria-hidden="true">
                ·
              </span>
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
      <div className="w-full space-y-2">
        <div
          className="flex h-7 w-full overflow-hidden rounded-[var(--radius-xs)] bg-[var(--tier-track)] ring-1 ring-inset ring-[var(--border-rule)] font-mono text-[11px] font-semibold tracking-tight"
          role="img"
          aria-label={`${dict.tier3Short}: ${pct3}%, ${dict.tier2Short}: ${pct2}%, ${dict.tier1Short}: ${pct1}%`}
        >
          {w3 > 0 && (
            <div
              style={{ width: `${w3}%` }}
              className="flex items-center justify-center bg-[var(--tier-3)] px-2 text-white whitespace-nowrap overflow-hidden"
              title={`${dict.tier3Short}: ${t3} (${pct3}%)`}
            >
              {w3 >= 16 ? `T3 ${pct3}%` : w3 >= 9 ? `${pct3}%` : null}
            </div>
          )}
          {w2 > 0 && (
            <div
              style={{ width: `${w2}%` }}
              className="flex items-center justify-center bg-[var(--tier-2)] px-2 text-white whitespace-nowrap overflow-hidden"
              title={`${dict.tier2Short}: ${t2} (${pct2}%)`}
            >
              {w2 >= 16 ? `T2 ${pct2}%` : w2 >= 9 ? `${pct2}%` : null}
            </div>
          )}
          {w1 > 0 && (
            <div
              style={{ width: `${w1}%` }}
              className="flex items-center justify-center bg-[var(--tier-1)] px-2 text-white whitespace-nowrap overflow-hidden"
              title={`${dict.tier1Short}: ${t1} (${pct1}%)`}
            >
              {w1 >= 16 ? `T1 ${pct1}%` : w1 >= 9 ? `${pct1}%` : null}
            </div>
          )}
        </div>

        <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-[11.5px] text-[var(--ink-secondary)]">
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2.5 w-2.5 rounded-[1px] bg-[var(--tier-1)]" aria-hidden="true" />
            <span>
              {dict.tier1Short}:{" "}
              <strong className="tabular-nums text-[var(--ink-primary)]">{t1}</strong>
            </span>
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2.5 w-2.5 rounded-[1px] bg-[var(--tier-2)]" aria-hidden="true" />
            <span>
              {dict.tier2Short}:{" "}
              <strong className="tabular-nums text-[var(--ink-primary)]">{t2}</strong>
            </span>
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2.5 w-2.5 rounded-[1px] bg-[var(--tier-3)]" aria-hidden="true" />
            <span>
              {dict.tier3Short}:{" "}
              <strong className="tabular-nums text-[var(--ink-primary)]">{t3}</strong>
            </span>
          </span>
          <span className="inline-flex items-center gap-1 font-semibold text-[var(--status-verified-ink)] sm:ml-auto">
            <FileCheck2 className="h-3.5 w-3.5" aria-hidden="true" />
            <span className="tabular-nums">{breakdown.unique_original_count}</span>
            <span>{dict.originalSources}</span>
          </span>
        </div>
      </div>
    );
  }

  /* "detailed" variant */
  return (
    <div className={compact ? "space-y-2" : "space-y-3"}>
      <div
        className="flex h-2.5 w-full overflow-hidden rounded-[var(--radius-xs)] bg-[var(--tier-track)] ring-1 ring-inset ring-[var(--border-rule)]"
        role="img"
        aria-label={`${dict.tier3Short}: ${t3}, ${dict.tier2Short}: ${t2}, ${dict.tier1Short}: ${t1}`}
      >
        {w3 > 0 && (
          <div
            style={{ width: `${w3}%` }}
            className="bg-[var(--tier-3)] transition-all"
            title={`${dict.tier3Short}: ${t3}`}
          />
        )}
        {w2 > 0 && (
          <div
            style={{ width: `${w2}%` }}
            className="bg-[var(--tier-2)] transition-all"
            title={`${dict.tier2Short}: ${t2}`}
          />
        )}
        {w1 > 0 && (
          <div
            style={{ width: `${w1}%` }}
            className="bg-[var(--tier-1)] transition-all"
            title={`${dict.tier1Short}: ${t1}`}
          />
        )}
      </div>

      <div className="flex flex-wrap items-center justify-between gap-x-4 gap-y-1.5 text-xs text-[var(--ink-secondary)]">
        <div className="flex flex-wrap items-center gap-3.5">
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2.5 w-2.5 rounded-[1px] bg-[var(--tier-3)]" aria-hidden="true" />
            <span>
              {dict.tier3Short}:{" "}
              <strong className="tabular-nums text-[var(--ink-primary)]">{t3}</strong>
            </span>
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2.5 w-2.5 rounded-[1px] bg-[var(--tier-2)]" aria-hidden="true" />
            <span>
              {dict.tier2Short}:{" "}
              <strong className="tabular-nums text-[var(--ink-primary)]">{t2}</strong>
            </span>
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2.5 w-2.5 rounded-[1px] bg-[var(--tier-1)]" aria-hidden="true" />
            <span>
              {dict.tier1Short}:{" "}
              <strong className="tabular-nums text-[var(--ink-primary)]">{t1}</strong>
            </span>
          </span>
        </div>

        <div className="flex flex-wrap items-center gap-3">
          <span className="inline-flex items-center gap-1 font-semibold text-[var(--status-verified-ink)]">
            <FileCheck2 className="h-3.5 w-3.5" aria-hidden="true" />
            <span className="tabular-nums">
              {breakdown.unique_original_count}
            </span>{" "}
            <span>{dict.originalSources}</span>
          </span>
          <span className="inline-flex items-center gap-1 text-[var(--ink-secondary)]">
            <Copy className="h-3.5 w-3.5" aria-hidden="true" />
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
