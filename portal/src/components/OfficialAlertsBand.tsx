import Link from "next/link";
import { ArrowRight, ExternalLink, MapPin, ShieldAlert } from "lucide-react";
import { cleanDisplayText } from "@/lib/editorialText";
import { getDistrictById } from "@/lib/geo";
import {
  ALERT_CATEGORY_LABELS,
  ALERT_SEVERITY_LABELS,
  getDictionary,
} from "@/lib/i18n";
import {
  buildAlertMapDeepLink,
  formatDhakaDateTime,
  formatRelativeDhakaTime,
  getMapBaseUrl,
} from "@/lib/mapLink";
import type { AlertDetail, AlertSeverity } from "@/types/alerts";
import type { LanguageCode } from "@/types/contract";

interface OfficialAlertsBandProps {
  alerts: AlertDetail[];
  totalCount: number;
  locale: LanguageCode;
  referenceNowMs: number;
}

function severityBadgeClass(severity: AlertSeverity): string {
  if (severity === "extreme" || severity === "severe") {
    return "border-[var(--alert-hazard)]/40 bg-[var(--alert-hazard-tint)] text-[var(--alert-hazard-ink)]";
  }
  if (severity === "moderate") {
    return "border-[var(--scope-national)]/35 bg-[var(--scope-national-tint)] text-[var(--scope-national-ink)]";
  }
  return "border-[var(--corr-single)]/35 bg-[var(--corr-single-tint)] text-[var(--corr-single-ink)]";
}

function formatAlertAreaLabel(
  alert: AlertDetail,
  locale: LanguageCode,
  nationalLabel: string,
): string {
  if (alert.location_precision === "National") {
    return nationalLabel;
  }
  const ids =
    alert.affected_district_ids.length > 0
      ? alert.affected_district_ids
      : alert.primary_district_id
        ? [alert.primary_district_id]
        : [];
  if (ids.length === 0) {
    return nationalLabel;
  }
  const names = ids
    .slice(0, 2)
    .map((id) => {
      const dist = getDistrictById(id);
      if (!dist) return id;
      return locale === "bn" ? dist.name_bn : dist.name_en;
    });
  if (ids.length > 2) {
    const extra =
      locale === "bn"
        ? new Intl.NumberFormat("bn-BD").format(ids.length - 2)
        : String(ids.length - 2);
    return `${names.join(", ")} +${extra}`;
  }
  return names.join(", ");
}

export function OfficialAlertsBand({
  alerts,
  totalCount,
  locale,
  referenceNowMs,
}: OfficialAlertsBandProps) {
  if (alerts.length === 0) return null;

  const dict = getDictionary(locale);
  const mapAlertsUrl = `${getMapBaseUrl()}/?overlay=alerts`;
  const formattedTotal =
    locale === "bn"
      ? new Intl.NumberFormat("bn-BD").format(totalCount)
      : String(totalCount);

  return (
    <section
      aria-labelledby="official-alerts-band-heading"
      className="space-y-4"
    >
      <div className="broadsheet-section-rule flex flex-wrap items-center justify-between gap-3">
        <div className="space-y-1">
          <div className="flex flex-wrap items-center gap-2.5">
            <ShieldAlert
              className="h-4.5 w-4.5 shrink-0 text-[var(--alert-hazard)]"
              aria-hidden="true"
            />
            <h2
              id="official-alerts-band-heading"
              className="font-editorial text-2xl font-bold text-[var(--ink-primary)]"
            >
              {dict.officialAlertsTitle}
            </h2>
            <span className="rounded-[var(--radius-xs)] border border-[var(--alert-hazard)]/35 bg-[var(--alert-hazard-tint)] px-2 py-0.5 font-mono text-[11px] font-bold tabular-nums text-[var(--alert-hazard-ink)]">
              {formattedTotal}
            </span>
          </div>
          <p className="text-xs text-[var(--ink-secondary)]">
            {dict.officialAlertsSubtitle}
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-3">
          <a
            href={mapAlertsUrl}
            target="_blank"
            rel="noopener noreferrer"
            className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-3 py-1.5 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest)] hover:text-[var(--rail-ink-primary)] transition-colors"
          >
            <span>{dict.viewAlertsOnMap}</span>
            <ExternalLink className="h-3.5 w-3.5" aria-hidden="true" />
          </a>

          <Link
            href={`/${locale}/alerts`}
            className="inline-flex items-center gap-1 text-xs font-bold text-[var(--alert-hazard-ink)] hover:underline"
          >
            <span>{dict.viewAllOfficialAlerts}</span>
            <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
          </Link>
        </div>
      </div>

      <div className="grid grid-cols-1 gap-4 md:grid-cols-2 xl:grid-cols-3">
        {alerts.map((alert) => {
          const headline = cleanDisplayText(
            locale === "bn" ? alert.headline_bn : alert.headline_en,
          );
          const summary = cleanDisplayText(
            locale === "bn" ? alert.summary_bn : alert.summary_en,
          );
          const agency = locale === "bn" ? alert.agency_bn : alert.agency_en;
          const areaLabel = formatAlertAreaLabel(
            alert,
            locale,
            dict.nationalScope,
          );
          const categoryLabel =
            ALERT_CATEGORY_LABELS[alert.alert_category]?.[locale] ??
            alert.alert_category;
          const severityLabel =
            ALERT_SEVERITY_LABELS[alert.severity]?.[locale] ?? alert.severity;
          const exactTime = formatDhakaDateTime(alert.issued_at, locale);
          const relTime = formatRelativeDhakaTime(
            alert.issued_at,
            locale,
            referenceNowMs,
          );

          const cardShapeClass = alert.is_high_priority
            ? "rounded-none border border-[var(--border-rule)] border-t-2 border-t-[var(--alert-hazard)]"
            : "rounded-[var(--radius-sm)] border border-[var(--border-rule)]";

          return (
            <article
              key={`official-alert-${alert.id}`}
              className={`flex flex-col justify-between bg-[var(--bg-surface)] p-4 space-y-3 ${cardShapeClass}`}
            >
              <div className="space-y-2">
                <h3 className="font-editorial text-[16px] font-bold leading-snug text-[var(--ink-primary)] line-clamp-2">
                  <Link
                    href={`/${locale}/alerts`}
                    className="hover:text-[var(--brand-forest-accent)] hover:underline"
                  >
                    {headline}
                  </Link>
                </h3>

                {summary && (
                  <p className="text-xs leading-relaxed text-[var(--ink-secondary)] line-clamp-2">
                    {summary}
                  </p>
                )}
              </div>

              <div className="space-y-2.5 border-t border-[var(--border-subtle)] pt-2.5">
                <div className="flex flex-wrap items-center gap-1.5 text-[10.5px] font-bold">
                  <span
                    className={`rounded-[var(--radius-xs)] border px-2 py-0.5 uppercase tracking-wider ${severityBadgeClass(alert.severity)}`}
                  >
                    {severityLabel}
                  </span>
                  <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] px-2 py-0.5 text-[var(--ink-primary)]">
                    {categoryLabel}
                  </span>
                  {alert.is_high_priority && (
                    <span className="rounded-[var(--radius-xs)] bg-[var(--alert-hazard)] px-2 py-0.5 text-white">
                      {dict.highPriorityBadge}
                    </span>
                  )}
                </div>

                <div className="flex flex-wrap items-center justify-between gap-2 text-[11px] text-[var(--ink-secondary)]">
                  <span className="inline-flex items-center gap-1 font-medium text-[var(--ink-primary)] min-w-0 truncate">
                    <MapPin
                      className="h-3 w-3 shrink-0 text-[var(--alert-hazard)]"
                      aria-hidden="true"
                    />
                    <span className="truncate">{areaLabel}</span>
                  </span>

                  <time
                    dateTime={alert.issued_at}
                    title={exactTime}
                    className="font-mono shrink-0 tabular-nums"
                  >
                    {relTime}
                  </time>
                </div>

                <div className="flex items-center justify-between gap-2 text-[11px]">
                  <span className="truncate font-semibold text-[var(--brand-forest-accent)]">
                    {agency}
                  </span>

                  <div className="flex items-center gap-2.5 shrink-0">
                    {alert.location_precision !== "National" &&
                      alert.primary_district_id && (
                        <a
                          href={buildAlertMapDeepLink(alert)}
                          target="_blank"
                          rel="noopener noreferrer"
                          className="font-bold text-[var(--brand-forest)] hover:underline"
                        >
                          {dict.viewOnMap}
                        </a>
                      )}
                    {alert.source_url && (
                      <a
                        href={alert.source_url}
                        target="_blank"
                        rel="noopener noreferrer"
                        className="inline-flex items-center gap-1 font-bold text-[var(--scope-national-ink)] hover:underline"
                      >
                        <span>{dict.openOfficialSource}</span>
                        <ExternalLink className="h-3 w-3" aria-hidden="true" />
                      </a>
                    )}
                  </div>
                </div>
              </div>
            </article>
          );
        })}
      </div>
    </section>
  );
}
