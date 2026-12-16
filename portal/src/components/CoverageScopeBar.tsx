import { Copy, FileCheck2 } from "lucide-react";
import { getDictionary } from "@/lib/i18n";
import type { CoverageBreakdown, LanguageCode } from "@/types/contract";

interface CoverageScopeBarProps {
  breakdown: CoverageBreakdown;
  locale: LanguageCode;
  variant?: "mini" | "hero" | "detailed";
  compact?: boolean;
  corroborationIndex?: number;
  sourceCount?: number;
}

/**
 * Visualizes factual outlet scope distribution (International & Wire, National, Local / District)
 * alongside original vs. syndicated duplicate counts.
 */
export function CoverageScopeBar({
  breakdown,
  locale,
  variant = "detailed",
  compact = false,
  corroborationIndex,
  sourceCount,
}: CoverageScopeBarProps) {
  const dict = getDictionary(locale);
  const intl = Math.max(0, breakdown.international_count);
  const nat = Math.max(0, breakdown.national_count);
  const loc = Math.max(0, breakdown.local_count);
  const totalScopes = intl + nat + loc;

  const pctLoc = totalScopes > 0 ? Math.round((loc / totalScopes) * 100) : 0;
  const pctNat = totalScopes > 0 ? Math.round((nat / totalScopes) * 100) : 0;
  const pctIntl = totalScopes > 0 ? Math.max(0, 100 - pctLoc - pctNat) : 0;

  const wLoc = totalScopes > 0 ? (loc / totalScopes) * 100 : 0;
  const wNat = totalScopes > 0 ? (nat / totalScopes) * 100 : 0;
  const wIntl = totalScopes > 0 ? (intl / totalScopes) * 100 : 0;
  const fmtNum = (n: number) =>
    locale === "bn" ? new Intl.NumberFormat("bn-BD").format(n) : String(n);

  if (variant === "mini") {
    const resolvedSources = sourceCount ?? totalScopes;
    const wireCount = Math.max(0, breakdown.syndicated_duplicate_count);

    return (
      <div className="flex flex-wrap items-center gap-2.5 text-xs text-[var(--ink-secondary)]">
        <div
          className="flex h-2 w-[80px] shrink-0 overflow-hidden rounded-[var(--radius-xs)] bg-[var(--scope-track)] ring-1 ring-inset ring-[var(--border-rule)]"
          role="img"
          aria-label={`${dict.scopeLocalShort}: ${fmtNum(loc)}, ${dict.scopeNationalShort}: ${fmtNum(nat)}, ${dict.scopeIntlShort}: ${fmtNum(intl)}`}
          title={`${dict.scopeLocalShort}: ${fmtNum(loc)} · ${dict.scopeNationalShort}: ${fmtNum(nat)} · ${dict.scopeIntlShort}: ${fmtNum(intl)}`}
        >
          {wLoc > 0 && (
            <div style={{ width: `${wLoc}%` }} className="bg-[var(--scope-local)]" />
          )}
          {wNat > 0 && (
            <div style={{ width: `${wNat}%` }} className="bg-[var(--scope-national)]" />
          )}
          {wIntl > 0 && (
            <div style={{ width: `${wIntl}%` }} className="bg-[var(--scope-intl)]" />
          )}
        </div>

        <span className="tabular-nums text-[12px] font-medium text-[var(--ink-secondary)]">
          {typeof corroborationIndex === "number" && (
            <>
              <span className="font-semibold text-[var(--ink-primary)]">
                {fmtNum(Math.round(corroborationIndex))} {dict.corroborationWord}
              </span>
              <span className="mx-1.5 text-[var(--border-rule)]" aria-hidden="true">
                ·
              </span>
            </>
          )}
          <span>
            {fmtNum(resolvedSources)} {dict.sourcesWord}
          </span>
          {wireCount > 0 && (
            <>
              <span className="mx-1.5 text-[var(--border-rule)]" aria-hidden="true">
                ·
              </span>
              <span>
                {fmtNum(wireCount)} {dict.wireShort}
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
          className="flex h-7 w-full overflow-hidden rounded-[var(--radius-xs)] bg-[var(--scope-track)] ring-1 ring-inset ring-[var(--border-rule)] font-mono text-[11px] font-semibold tracking-tight"
          role="img"
          aria-label={`${dict.scopeLocalShort}: ${fmtNum(pctLoc)}%, ${dict.scopeNationalShort}: ${fmtNum(pctNat)}%, ${dict.scopeIntlShort}: ${fmtNum(pctIntl)}%`}
        >
          {wLoc > 0 && (
            <div
              style={{ width: `${wLoc}%` }}
              className="flex items-center justify-center bg-[var(--scope-local)] px-2 text-white whitespace-nowrap overflow-hidden"
              title={`${dict.scopeLocalShort}: ${fmtNum(loc)} (${fmtNum(pctLoc)}%)`}
            >
              {wLoc >= 18
                ? `${dict.scopeLocalShort} ${fmtNum(pctLoc)}%`
                : wLoc >= 9
                  ? `${fmtNum(pctLoc)}%`
                  : null}
            </div>
          )}
          {wNat > 0 && (
            <div
              style={{ width: `${wNat}%` }}
              className="flex items-center justify-center bg-[var(--scope-national)] px-2 text-white whitespace-nowrap overflow-hidden"
              title={`${dict.scopeNationalShort}: ${fmtNum(nat)} (${fmtNum(pctNat)}%)`}
            >
              {wNat >= 18
                ? `${dict.scopeNationalShort} ${fmtNum(pctNat)}%`
                : wNat >= 9
                  ? `${fmtNum(pctNat)}%`
                  : null}
            </div>
          )}
          {wIntl > 0 && (
            <div
              style={{ width: `${wIntl}%` }}
              className="flex items-center justify-center bg-[var(--scope-intl)] px-2 text-white whitespace-nowrap overflow-hidden"
              title={`${dict.scopeIntlShort}: ${fmtNum(intl)} (${fmtNum(pctIntl)}%)`}
            >
              {wIntl >= 18
                ? `${dict.scopeIntlShort} ${fmtNum(pctIntl)}%`
                : wIntl >= 9
                  ? `${fmtNum(pctIntl)}%`
                  : null}
            </div>
          )}
        </div>

        <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-[11.5px] text-[var(--ink-secondary)]">
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2.5 w-2.5 rounded-[1px] bg-[var(--scope-intl)]" aria-hidden="true" />
            <span>
              {dict.scopeIntlShort}:{" "}
              <strong className="tabular-nums text-[var(--ink-primary)]">{fmtNum(intl)}</strong>
            </span>
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2.5 w-2.5 rounded-[1px] bg-[var(--scope-national)]" aria-hidden="true" />
            <span>
              {dict.scopeNationalShort}:{" "}
              <strong className="tabular-nums text-[var(--ink-primary)]">{fmtNum(nat)}</strong>
            </span>
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2.5 w-2.5 rounded-[1px] bg-[var(--scope-local)]" aria-hidden="true" />
            <span>
              {dict.scopeLocalShort}:{" "}
              <strong className="tabular-nums text-[var(--ink-primary)]">{fmtNum(loc)}</strong>
            </span>
          </span>
          <span className="inline-flex items-center gap-1 font-semibold text-[var(--status-verified-ink)] sm:ml-auto">
            <FileCheck2 className="h-3.5 w-3.5" aria-hidden="true" />
            <span className="tabular-nums">{fmtNum(breakdown.unique_original_count)}</span>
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
        className="flex h-2.5 w-full overflow-hidden rounded-[var(--radius-xs)] bg-[var(--scope-track)] ring-1 ring-inset ring-[var(--border-rule)]"
        role="img"
        aria-label={`${dict.scopeLocalShort}: ${fmtNum(loc)}, ${dict.scopeNationalShort}: ${fmtNum(nat)}, ${dict.scopeIntlShort}: ${fmtNum(intl)}`}
      >
        {wLoc > 0 && (
          <div
            style={{ width: `${wLoc}%` }}
            className="bg-[var(--scope-local)] transition-all"
            title={`${dict.scopeLocalShort}: ${fmtNum(loc)}`}
          />
        )}
        {wNat > 0 && (
          <div
            style={{ width: `${wNat}%` }}
            className="bg-[var(--scope-national)] transition-all"
            title={`${dict.scopeNationalShort}: ${fmtNum(nat)}`}
          />
        )}
        {wIntl > 0 && (
          <div
            style={{ width: `${wIntl}%` }}
            className="bg-[var(--scope-intl)] transition-all"
            title={`${dict.scopeIntlShort}: ${fmtNum(intl)}`}
          />
        )}
      </div>

      <div className="flex flex-wrap items-center justify-between gap-x-4 gap-y-1.5 text-xs text-[var(--ink-secondary)]">
        <div className="flex flex-wrap items-center gap-3.5">
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2.5 w-2.5 rounded-[1px] bg-[var(--scope-local)]" aria-hidden="true" />
            <span>
              {dict.scopeLocalShort}:{" "}
              <strong className="tabular-nums text-[var(--ink-primary)]">{fmtNum(loc)}</strong>
            </span>
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2.5 w-2.5 rounded-[1px] bg-[var(--scope-national)]" aria-hidden="true" />
            <span>
              {dict.scopeNationalShort}:{" "}
              <strong className="tabular-nums text-[var(--ink-primary)]">{fmtNum(nat)}</strong>
            </span>
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="h-2.5 w-2.5 rounded-[1px] bg-[var(--scope-intl)]" aria-hidden="true" />
            <span>
              {dict.scopeIntlShort}:{" "}
              <strong className="tabular-nums text-[var(--ink-primary)]">{fmtNum(intl)}</strong>
            </span>
          </span>
        </div>

        <div className="flex flex-wrap items-center gap-3">
          <span className="inline-flex items-center gap-1 font-semibold text-[var(--status-verified-ink)]">
            <FileCheck2 className="h-3.5 w-3.5" aria-hidden="true" />
            <span className="tabular-nums">
              {fmtNum(breakdown.unique_original_count)}
            </span>{" "}
            <span>{dict.originalSources}</span>
          </span>
          <span className="inline-flex items-center gap-1 text-[var(--ink-secondary)]">
            <Copy className="h-3.5 w-3.5" aria-hidden="true" />
            <span className="tabular-nums">
              {fmtNum(breakdown.syndicated_duplicate_count)}
            </span>{" "}
            <span>{dict.syndicatedDuplicates}</span>
          </span>
        </div>
      </div>
    </div>
  );
}
