import Link from "next/link";
import { getDictionary, SCOPE_SHORT_LABELS } from "@/lib/i18n";
import { scopeBadgeToneClass } from "@/lib/scopeUi";
import { CoverageScopeBar } from "./CoverageScopeBar";
import type {
  CoverageBreakdown,
  LanguageCode,
  NewsPinDetail,
  OutletScope,
} from "@/types/contract";

interface MediaCoveragePulseProps {
  items: NewsPinDetail[];
  locale: LanguageCode;
}

export function MediaCoveragePulse({ items, locale }: MediaCoveragePulseProps) {
  const dict = getDictionary(locale);
  const fmtNum = (n: number) =>
    locale === "bn" ? new Intl.NumberFormat("bn-BD").format(n) : String(n);

  const breakdown: CoverageBreakdown = {
    international_count: 0,
    national_count: 0,
    local_count: 0,
    unique_original_count: 0,
    syndicated_duplicate_count: 0,
  };

  const outletCounts = new Map<
    string,
    { id: string; name: string; scope: OutletScope; count: number }
  >();

  for (const it of items) {
    breakdown.international_count += Math.max(
      0,
      it.coverage_breakdown.international_count,
    );
    breakdown.national_count += Math.max(
      0,
      it.coverage_breakdown.national_count,
    );
    breakdown.local_count += Math.max(0, it.coverage_breakdown.local_count);
    breakdown.unique_original_count += Math.max(
      0,
      it.coverage_breakdown.unique_original_count,
    );
    breakdown.syndicated_duplicate_count += Math.max(
      0,
      it.coverage_breakdown.syndicated_duplicate_count,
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
          scope: src.outlet_scope,
          count: 1,
        });
      }
    }
  }

  const topOutlets = [...outletCounts.values()]
    .sort((a, b) => b.count - a.count || a.id.localeCompare(b.id))
    .slice(0, 5);

  return (
    <section className="border border-[var(--border-rule)] border-t-2 border-t-[var(--border-strong)] bg-[var(--bg-surface)] p-4 space-y-3.5">
      <h2 className="font-editorial text-base font-bold text-[var(--ink-primary)]">
        {dict.mediaPulseTitle}
      </h2>

      <CoverageScopeBar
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
                      className={`rounded-[var(--radius-xs)] border px-1.5 py-0.5 font-mono text-[10px] font-bold ${scopeBadgeToneClass(outlet.scope)}`}
                    >
                      {SCOPE_SHORT_LABELS[outlet.scope][locale]}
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
