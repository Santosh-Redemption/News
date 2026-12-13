import Link from "next/link";
import { getDictionary } from "@/lib/i18n";
import type { LanguageCode } from "@/types/contract";

export interface DivisionPulseRow {
  id: string;
  name_en: string;
  name_bn: string;
  count: number;
}

interface DivisionActivityPulseProps {
  divisions: DivisionPulseRow[];
  locale: LanguageCode;
}

export function DivisionActivityPulse({
  divisions,
  locale,
}: DivisionActivityPulseProps) {
  const dict = getDictionary(locale);
  const sorted = [...divisions].sort((a, b) => b.count - a.count);
  const maxCount = Math.max(1, sorted[0]?.count ?? 1);
  const fmtNum = (n: number) =>
    locale === "bn" ? new Intl.NumberFormat("bn-BD").format(n) : String(n);

  return (
    <section className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-4 space-y-3">
      <h2 className="font-editorial text-base font-bold text-[var(--ink-primary)] border-b border-[var(--border-subtle)] pb-2">
        {dict.divisionActivityTitle}
      </h2>

      <ul className="space-y-2.5">
        {sorted.map((div) => {
          const pct = Math.max(6, Math.round((div.count / maxCount) * 100));
          const label = locale === "bn" ? div.name_bn : div.name_en;
          return (
            <li key={div.id}>
              <Link
                href={`/${locale}?division_id=${div.id}`}
                className="block space-y-1 group"
              >
                <div className="flex items-center justify-between gap-2 text-xs">
                  <span className="font-semibold text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline truncate">
                    {label}
                  </span>
                  <span className="font-mono text-[11px] font-semibold text-[var(--ink-secondary)] tabular-nums shrink-0">
                    {fmtNum(div.count)}
                  </span>
                </div>
                <div
                  className="h-1.5 w-full overflow-hidden rounded-[var(--radius-xs)] bg-[var(--scope-track)]"
                  aria-hidden="true"
                >
                  <div
                    style={{ width: `${pct}%` }}
                    className="h-full bg-[var(--brand-forest)] group-hover:bg-[var(--brand-forest-accent)] transition-colors"
                  />
                </div>
              </Link>
            </li>
          );
        })}
      </ul>
    </section>
  );
}
