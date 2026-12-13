import Link from "next/link";
import { notFound } from "next/navigation";
import { ArrowLeft, ExternalLink, ServerOff, ShieldAlert } from "lucide-react";
import { AlertsLedgerClient } from "@/components/AlertsLedgerClient";
import { PortalShell } from "@/components/PortalShell";
import { fetchAlerts } from "@/lib/api";
import {
  ALL_ALERT_CATEGORIES,
  ALL_ALERT_SEVERITIES,
  getDictionary,
  isSupportedLocale,
} from "@/lib/i18n";
import { getMapBaseUrl } from "@/lib/mapLink";
import type { AlertCategory, AlertSeverity } from "@/types/alerts";
import type { LanguageCode } from "@/types/contract";

export const dynamic = "force-dynamic";

type RawSearchParams = Record<string, string | string[] | undefined>;

interface AlertsPageProps {
  params: Promise<{ locale: string }>;
  searchParams: Promise<RawSearchParams>;
}

function firstParam(val: string | string[] | undefined): string | undefined {
  if (Array.isArray(val)) return val[0];
  return val;
}

function buildLocaleAlertsHref(
  targetLocale: LanguageCode,
  rawParams: RawSearchParams,
): string {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(rawParams)) {
    const val = firstParam(v);
    if (val) qs.set(k, val);
  }
  const str = qs.toString();
  return str ? `/${targetLocale}/alerts?${str}` : `/${targetLocale}/alerts`;
}

export default async function AlertsPage({
  params,
  searchParams,
}: AlertsPageProps) {
  const { locale: rawLocale } = await params;
  if (!isSupportedLocale(rawLocale)) {
    notFound();
  }
  const locale: LanguageCode = rawLocale;
  const dict = getDictionary(locale);
  const rawQuery = await searchParams;

  const rawCategory = firstParam(rawQuery.category);
  const initialCategory = ALL_ALERT_CATEGORIES.includes(
    rawCategory as AlertCategory,
  )
    ? (rawCategory as AlertCategory)
    : undefined;

  const rawSeverity = firstParam(rawQuery.severity);
  const initialSeverity = ALL_ALERT_SEVERITIES.includes(
    rawSeverity as AlertSeverity,
  )
    ? (rawSeverity as AlertSeverity)
    : undefined;

  const initialDistrictId = firstParam(rawQuery.district_id)?.trim() || undefined;
  const initialHighPriorityOnly =
    firstParam(rawQuery.high_priority_only) === "true";

  const switchHrefBn = buildLocaleAlertsHref("bn", rawQuery);
  const switchHrefEn = buildLocaleAlertsHref("en", rawQuery);
  const mapAlertsUrl = initialDistrictId
    ? `${getMapBaseUrl()}/?overlay=alerts&district=${encodeURIComponent(initialDistrictId)}`
    : `${getMapBaseUrl()}/?overlay=alerts`;

  const result = await fetchAlerts({ limit: 100 });
  const referenceNowMs = Date.now();

  const fmtNum = (n: number) =>
    locale === "bn" ? new Intl.NumberFormat("bn-BD").format(n) : String(n);

  return (
    <PortalShell
      locale={locale}
      switchHrefBn={switchHrefBn}
      switchHrefEn={switchHrefEn}
    >
      <div className="space-y-6">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <Link
            href={`/${locale}`}
            className="inline-flex items-center gap-1.5 text-xs font-bold text-[var(--brand-forest-accent)] hover:text-[var(--brand-forest)] hover:underline"
          >
            <ArrowLeft className="h-3.5 w-3.5" aria-hidden="true" />
            <span>{dict.backToFeed}</span>
          </Link>

          <a
            href={mapAlertsUrl}
            target="_blank"
            rel="noopener noreferrer"
            className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-3.5 py-1.5 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] transition-colors"
          >
            <span>{dict.viewAlertsOnMap}</span>
            <ExternalLink className="h-3.5 w-3.5" aria-hidden="true" />
          </a>
        </div>

        <header className="broadsheet-section-rule space-y-2">
          <div className="flex items-center gap-2.5">
            <ShieldAlert
              className="h-5 w-5 shrink-0 text-[var(--alert-hazard)]"
              aria-hidden="true"
            />
            <h1 className="font-editorial text-2xl sm:text-3xl font-bold tracking-tight text-[var(--ink-primary)]">
              {dict.officialAlertsTitle}
            </h1>
          </div>
          <p className="max-w-[68ch] text-sm leading-relaxed text-[var(--ink-secondary)]">
            {dict.officialAlertsSubtitle}
          </p>
        </header>

        {!result.ok ? (
          <div
            role="alert"
            className="rounded-[var(--radius-sm)] border border-[var(--alert-hazard)]/40 bg-[var(--alert-hazard-tint)] p-6 text-[var(--alert-hazard-ink)]"
          >
            <div className="flex items-start gap-3">
              <ServerOff className="mt-0.5 h-5 w-5 shrink-0" aria-hidden="true" />
              <div className="space-y-1.5">
                <h2 className="font-editorial text-lg font-bold">
                  {result.offline
                    ? dict.apiOfflineTitle
                    : dict.officialAlertsTitle}
                </h2>
                <p className="text-sm text-[var(--ink-primary)]">
                  {result.offline
                    ? dict.apiOfflineBody
                    : dict.alertsApiUnavailableBody}
                </p>
                <p className="font-mono text-xs pt-1">{result.message}</p>
              </div>
            </div>
          </div>
        ) : (
          <>
            {/* Summary Metrics Strip */}
            <div className="grid grid-cols-1 gap-3 sm:grid-cols-3">
              <div className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-4 py-3">
                <div className="text-[11px] font-bold uppercase tracking-wider text-[var(--ink-secondary)]">
                  {dict.activeAlertsStatLabel}
                </div>
                <div className="mt-1 font-mono text-2xl font-bold tabular-nums text-[var(--ink-primary)]">
                  {fmtNum(result.data.total_count)}
                </div>
              </div>

              <div className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-4 py-3">
                <div className="text-[11px] font-bold uppercase tracking-wider text-[var(--alert-hazard-ink)]">
                  {dict.highPriorityStatLabel}
                </div>
                <div className="mt-1 font-mono text-2xl font-bold tabular-nums text-[var(--alert-hazard-ink)]">
                  {fmtNum(
                    result.data.items.filter((a) => a.is_high_priority).length,
                  )}
                </div>
              </div>

              <div className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-4 py-3">
                <div className="text-[11px] font-bold uppercase tracking-wider text-[var(--brand-forest-accent)]">
                  {dict.activeAgenciesStatLabel}
                </div>
                <div className="mt-1 font-mono text-2xl font-bold tabular-nums text-[var(--brand-forest)]">
                  {fmtNum(
                    new Set(result.data.items.map((a) => a.source_id)).size,
                  )}
                </div>
              </div>
            </div>

            <AlertsLedgerClient
              alerts={result.data.items}
              locale={locale}
              referenceNowMs={referenceNowMs}
              initialCategory={initialCategory}
              initialSeverity={initialSeverity}
              initialDistrictId={initialDistrictId}
              initialHighPriorityOnly={initialHighPriorityOnly}
            />
          </>
        )}
      </div>
    </PortalShell>
  );
}
