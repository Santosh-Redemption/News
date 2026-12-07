import Link from "next/link";
import { getDictionary } from "@/lib/i18n";
import { SourceTierBar } from "./SourceTierBar";
import type {
  LanguageCode,
  NewsPinDetail,
  OutletTier,
  SourceTierBreakdown,
} from "@/types/contract";

interface MediaCoveragePulseProps {
  items: NewsPinDetail[];
  locale: LanguageCode;
}

function tierStampClass(tier: OutletTier): string {
  if (tier === 1) {
    return "bg-[var(--tier-1-tint)] text-[var(--tier-1-ink)] border-[var(--tier-1)]/35";
  }
  if (tier === 2) {
    return "bg-[var(--tier-2-tint)] text-[var(--tier-2-ink)] border-[var(--tier-2)]/35";
  }
  return "bg-[var(--tier-3-tint)] text-[var(--tier-3-ink)] border-[var(--tier-3)]/35";
}

export function MediaCoveragePulse({ items, locale }: MediaCoveragePulseProps) {
  const dict = getDictionary(locale);
  const fmtNum = (n: number) =>
    locale === "bn" ? new Intl.NumberFormat("bn-BD").format(n) : String(n);

  const breakdown: SourceTierBreakdown = {
    tier1_count: 0,
    tier2_count: 0,
    tier3_count: 0,
    unique_original_count: 0,
    syndicated_duplicate_count: 0,
  };

  const outletCounts = new Map<
    string,
    { id: string; name: string; tier: OutletTier; count: number }
  >();

  for (const it of items) {
    breakdown.tier1_count += Math.max(0, it.source_tier_breakdown.tier1_count);
    breakdown.tier2_count += Math.max(0, it.source_tier_breakdown.tier2_count);
    breakdown.tier3_count += Math.max(0, it.source_tier_breakdown.tier3_count);
    breakdown.unique_original_count += Math.max(
      0,
      it.source_tier_breakdown.unique_original_count,
    );
    breakdown.syndicated_duplicate_count += Math.max(
      0,
      it.source_tier_breakdown.syndicated_duplicate_count,
    );

    const seenInCluster = new Set<string>();
    for (const src of it.sources) {
      if (seenInCluster.has(src.outlet_id)) continue;
      seenInCluster.add(src.outlet_id);
      const name = locale === "bn" ? src.outlet_name_bn : src.outlet_name_en;
      const existing = outletCounts.get(src.outlet_id);
      if (existing) {
        existing.count += 1;
      } else {
        outletCounts.set(src.outlet_id, {
          id: src.outlet_id,
          name,
          tier: src.tier,
          count: 1,
        });
      }
    }
  }

  const topOutlets = [...outletCounts.values()]
    .sort((a, b) => b.count - a.count || a.tier - b.tier)
    .slice(0, 5);

  return (
    <section className="border border-[var(--border-rule)] border-t-2 border-t-[var(--border-strong)] bg-[var(--bg-surface)] p-4 space-y-3.5">
      <h2 className="font-editorial text-base font-bold text-[var(--ink-primary)]">
        {dict.mediaPulseTitle}
      </h2>

      <SourceTierBar
        breakdown={breakdown}
        locale={locale}
        variant="detailed"
        compact
      />

      {topOutlets.length > 0 && (
        <div className="space-y-2 border-t border-[var(--border-subtle)] pt-3">
          <h3 className="text-[11px] font-bold uppercase tracking-wider text-[var(--ink-secondary)]">
            {dict.topActiveOutlets}
          </h3>
          <ul className="divide-y divide-[var(--border-subtle)]">
            {topOutlets.map((outlet) => (
              <li key={outlet.id}>
                <Link
                  href={`/${locale}?q=${encodeURIComponent(outlet.name)}`}
                  className="flex items-center justify-between gap-2 py-1.5 text-xs group"
                >
                  <span className="truncate font-semibold text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline">
                    {outlet.name}
                  </span>
                  <span className="flex shrink-0 items-center gap-1.5">
                    <span
                      className={`rounded-[var(--radius-xs)] border px-1.5 py-0.5 font-mono text-[10px] font-bold ${tierStampClass(outlet.tier)}`}
                    >
                      T{outlet.tier}
                    </span>
                    <span className="font-mono text-[11px] font-semibold text-[var(--ink-secondary)] tabular-nums">
                      {fmtNum(outlet.count)}
                    </span>
                  </span>
                </Link>
              </li>
            ))}
          </ul>
        </div>
      )}
    </section>
  );
}
