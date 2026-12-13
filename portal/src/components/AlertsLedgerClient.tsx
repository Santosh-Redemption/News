"use client";

import { useMemo, useState } from "react";
import {
  AlertTriangle,
  ChevronRight,
  ExternalLink,
  MapPin,
  RotateCcw,
  ShieldAlert,
} from "lucide-react";
import { cleanDisplayText } from "@/lib/editorialText";
import { DISTRICTS, getDistrictById } from "@/lib/geo";
import {
  ALERT_CATEGORY_LABELS,
  ALERT_SEVERITY_LABELS,
  ALERT_URGENCY_LABELS,
  ALL_ALERT_CATEGORIES,
  ALL_ALERT_SEVERITIES,
  getDictionary,
} from "@/lib/i18n";
import {
  buildAlertMapDeepLink,
  formatDhakaDateTime,
  formatRelativeDhakaTime,
} from "@/lib/mapLink";
import type { AlertCategory, AlertDetail, AlertSeverity } from "@/types/alerts";
import type { LanguageCode } from "@/types/contract";

interface AlertsLedgerClientProps {
  alerts: AlertDetail[];
  locale: LanguageCode;
  referenceNowMs: number;
  initialCategory?: AlertCategory;
  initialSeverity?: AlertSeverity;
  initialDistrictId?: string;
  initialHighPriorityOnly?: boolean;
}

function severityTone(severity: AlertSeverity): string {
  if (severity === "extreme" || severity === "severe") {
    return "border-[var(--alert-hazard)]/40 bg-[var(--alert-hazard-tint)] text-[var(--alert-hazard-ink)]";
  }
  if (severity === "moderate") {
    return "border-[var(--scope-national)]/35 bg-[var(--scope-national-tint)] text-[var(--scope-national-ink)]";
  }
  return "border-[var(--corr-single)]/35 bg-[var(--corr-single-tint)] text-[var(--corr-single-ink)]";
}

export function AlertsLedgerClient({
  alerts,
  locale,
  referenceNowMs,
  initialCategory,
  initialSeverity,
  initialDistrictId,
  initialHighPriorityOnly = false,
}: AlertsLedgerClientProps) {
  const dict = getDictionary(locale);

  const [category, setCategory] = useState<string>(initialCategory ?? "");
  const [severity, setSeverity] = useState<string>(initialSeverity ?? "");
  const [districtId, setDistrictId] = useState<string>(initialDistrictId ?? "");
  const [highPriorityOnly, setHighPriorityOnly] = useState<boolean>(
    initialHighPriorityOnly,
  );

  const filteredAlerts = useMemo(() => {
    return alerts.filter((item) => {
      if (highPriorityOnly && !item.is_high_priority) return false;
      if (category && item.alert_category !== category) return false;
      if (severity && item.severity !== severity) return false;
      if (districtId) {
        const matchesPrimary = item.primary_district_id === districtId;
        const matchesAffected = item.affected_district_ids.includes(districtId);
        if (!matchesPrimary && !matchesAffected) return false;
      }
      return true;
    });
  }, [alerts, category, severity, districtId, highPriorityOnly]);

  const hasFilters = Boolean(
    category || severity || districtId || highPriorityOnly,
  );

  const handleReset = () => {
    setCategory("");
    setSeverity("");
    setDistrictId("");
    setHighPriorityOnly(false);
  };

  const fmtNum = (n: number) =>
    locale === "bn" ? new Intl.NumberFormat("bn-BD").format(n) : String(n);

  const selectClass =
    "w-full rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2.5 py-2 text-xs font-medium text-[var(--ink-primary)] focus:border-[var(--brand-forest-accent)] focus:outline-none";

  return (
    <div className="space-y-6">
      {/* Filter Toolbar */}
      <section
        aria-label={locale === "bn" ? "সতর্কতা ফিল্টার" : "Alert filters"}
        className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-4 sm:p-5 space-y-4"
      >
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-4 items-end">
          <div>
            <label
              htmlFor="alert-filter-category"
              className="mb-1 block text-[11px] font-bold uppercase tracking-wider text-[var(--ink-secondary)]"
            >
              {dict.categoryLabel}
            </label>
            <select
              id="alert-filter-category"
              value={category}
              onChange={(e) => setCategory(e.target.value)}
              className={selectClass}
            >
              <option value="">{dict.allAlertCategories}</option>
              {ALL_ALERT_CATEGORIES.map((cat) => (
                <option key={cat} value={cat}>
                  {ALERT_CATEGORY_LABELS[cat][locale]}
                </option>
              ))}
            </select>
          </div>

          <div>
            <label
              htmlFor="alert-filter-severity"
              className="mb-1 block text-[11px] font-bold uppercase tracking-wider text-[var(--ink-secondary)]"
            >
              {locale === "bn" ? "তীব্রতা" : "Severity"}
            </label>
            <select
              id="alert-filter-severity"
              value={severity}
              onChange={(e) => setSeverity(e.target.value)}
              className={selectClass}
            >
              <option value="">{dict.allAlertSeverities}</option>
              {ALL_ALERT_SEVERITIES.map((sev) => (
                <option key={sev} value={sev}>
                  {ALERT_SEVERITY_LABELS[sev][locale]}
                </option>
              ))}
            </select>
          </div>

          <div>
            <label
              htmlFor="alert-filter-district"
              className="mb-1 block text-[11px] font-bold uppercase tracking-wider text-[var(--ink-secondary)]"
            >
              {dict.districtLabel}
            </label>
            <select
              id="alert-filter-district"
              value={districtId}
              onChange={(e) => setDistrictId(e.target.value)}
              className={selectClass}
            >
              <option value="">{dict.allDistricts}</option>
              {DISTRICTS.map((dist) => (
                <option key={dist.id} value={dist.id}>
                  {locale === "bn"
                    ? `${dist.name_bn} (${dist.name_en})`
                    : dist.name_en}
                </option>
              ))}
            </select>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <button
              type="button"
              aria-pressed={highPriorityOnly}
              onClick={() => setHighPriorityOnly((prev) => !prev)}
              className={`inline-flex flex-1 items-center justify-center gap-1.5 rounded-[var(--radius-sm)] border px-3 py-2 text-xs font-bold transition-colors cursor-pointer whitespace-nowrap ${
                highPriorityOnly
                  ? "border-[var(--alert-hazard)] bg-[var(--alert-hazard)] text-white"
                  : "border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--alert-hazard)] hover:text-[var(--alert-hazard-ink)]"
              }`}
            >
              <AlertTriangle className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
              <span>{dict.highPriorityOnlyLabel}</span>
            </button>

            {hasFilters && (
              <button
                type="button"
                onClick={handleReset}
                className="inline-flex items-center gap-1 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-3 py-2 text-xs font-bold text-[var(--ink-secondary)] hover:border-[var(--brand-forest)] hover:text-[var(--ink-primary)] cursor-pointer"
              >
                <RotateCcw className="h-3.5 w-3.5" aria-hidden="true" />
                <span>{dict.resetFilters}</span>
              </button>
            )}
          </div>
        </div>

        <div className="flex items-center justify-between border-t border-[var(--border-subtle)] pt-3 text-xs text-[var(--ink-secondary)]">
          <span>
            {dict.activeAlertsStatLabel}:{" "}
            <strong className="font-mono tabular-nums text-[var(--ink-primary)]">
              {fmtNum(filteredAlerts.length)}
            </strong>
            {filteredAlerts.length !== alerts.length && (
              <span className="font-mono tabular-nums">
                {" "}
                / {fmtNum(alerts.length)}
              </span>
            )}
          </span>
        </div>
      </section>

      {/* Alert List */}
      {filteredAlerts.length === 0 ? (
        <div className="rounded-[var(--radius-sm)] border border-dashed border-[var(--border-rule)] bg-[var(--bg-surface)] p-10 text-center space-y-2.5">
          <h2 className="font-editorial text-lg font-bold text-[var(--ink-primary)]">
            {dict.noActiveAlertsTitle}
          </h2>
          <p className="text-sm text-[var(--ink-secondary)] max-w-md mx-auto">
            {dict.noActiveAlertsBody}
          </p>
          {hasFilters && (
            <div className="pt-2">
              <button
                type="button"
                onClick={handleReset}
                className="inline-flex items-center rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-4 py-2 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] cursor-pointer"
              >
                {dict.resetFilters}
              </button>
            </div>
          )}
        </div>
      ) : (
        <div className="space-y-4">
          {filteredAlerts.map((alert) => {
            const headline = cleanDisplayText(
              locale === "bn" ? alert.headline_bn : alert.headline_en,
            );
            const summary = cleanDisplayText(
              locale === "bn" ? alert.summary_bn : alert.summary_en,
            );
            const instruction = cleanDisplayText(
              locale === "bn"
                ? (alert.instruction_bn ?? "")
                : (alert.instruction_en ?? ""),
            );
            const agency = locale === "bn" ? alert.agency_bn : alert.agency_en;
            const sourceName =
              locale === "bn" ? alert.source_name_bn : alert.source_name_en;
            const categoryLabel =
              ALERT_CATEGORY_LABELS[alert.alert_category]?.[locale] ??
              alert.alert_category;
            const severityLabel =
              ALERT_SEVERITY_LABELS[alert.severity]?.[locale] ?? alert.severity;
            const urgencyLabel =
              ALERT_URGENCY_LABELS[alert.urgency]?.[locale] ?? alert.urgency;

            const districtIds =
              alert.affected_district_ids.length > 0
                ? alert.affected_district_ids
                : alert.primary_district_id
                  ? [alert.primary_district_id]
                  : [];

            const containerClass = alert.is_high_priority
              ? "rounded-none border border-[var(--border-rule)] border-t-2 border-t-[var(--alert-hazard)]"
              : "rounded-[var(--radius-sm)] border border-[var(--border-rule)]";

            return (
              <article
                key={alert.id}
                className={`bg-[var(--bg-surface)] p-5 space-y-3.5 ${containerClass}`}
              >
                {/* Heading-first rule */}
                <div className="flex flex-col gap-2 sm:flex-row sm:items-start sm:justify-between">
                  <h3 className="font-editorial text-lg sm:text-xl font-bold leading-snug text-[var(--ink-primary)] text-balance">
                    {headline}
                  </h3>

                  <div className="flex flex-wrap items-center gap-1.5 shrink-0 text-[11px] font-bold">
                    <span
                      className={`rounded-[var(--radius-xs)] border px-2 py-0.5 uppercase tracking-wider ${severityTone(alert.severity)}`}
                    >
                      {severityLabel}
                    </span>
                    {alert.is_high_priority && (
                      <span className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] bg-[var(--alert-hazard)] px-2 py-0.5 text-white">
                        <ShieldAlert className="h-3 w-3" aria-hidden="true" />
                        <span>{dict.highPriorityBadge}</span>
                      </span>
                    )}
                  </div>
                </div>

                {/* Metadata row */}
                <div className="flex flex-wrap items-center gap-x-4 gap-y-1.5 text-xs text-[var(--ink-secondary)]">
                  <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] px-2 py-0.5 font-semibold text-[var(--ink-primary)]">
                    {categoryLabel}
                  </span>
                  <span className="font-semibold text-[var(--brand-forest-accent)]">
                    {agency}
                    {sourceName && sourceName !== agency
                      ? ` · ${sourceName}`
                      : ""}
                  </span>
                  <span className="font-mono text-[11px] uppercase tracking-wider text-[var(--ink-muted)]">
                    {urgencyLabel}
                  </span>
                </div>

                {/* Affected Districts / Location */}
                <div className="flex flex-wrap items-center gap-1.5 text-xs">
                  <span className="inline-flex items-center gap-1 font-semibold text-[var(--ink-secondary)] mr-1">
                    <MapPin
                      className="h-3.5 w-3.5 text-[var(--alert-hazard)]"
                      aria-hidden="true"
                    />
                    <span>{dict.affectedDistrictsLabel}:</span>
                  </span>

                  {alert.location_precision === "National" ||
                  districtIds.length === 0 ? (
                    <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2 py-0.5 text-[11px] font-medium text-[var(--ink-primary)]">
                      {dict.nationalScope}
                    </span>
                  ) : (
                    <>
                      {districtIds.slice(0, 5).map((id) => {
                        const d = getDistrictById(id);
                        const label = d
                          ? locale === "bn"
                            ? d.name_bn
                            : d.name_en
                          : id;
                        return (
                          <span
                            key={`${alert.id}-${id}`}
                            className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2 py-0.5 text-[11px] font-medium text-[var(--ink-primary)]"
                          >
                            {label}
                          </span>
                        );
                      })}
                      {districtIds.length > 5 && (
                        <span className="font-mono text-[11px] text-[var(--ink-secondary)]">
                          +{fmtNum(districtIds.length - 5)}{" "}
                          {dict.moreDistrictsSuffix}
                        </span>
                      )}
                    </>
                  )}
                </div>

                {/* Timestamps & Links */}
                <div className="flex flex-wrap items-center justify-between gap-3 border-t border-[var(--border-subtle)] pt-3 text-xs">
                  <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-[var(--ink-secondary)]">
                    <span>
                      {dict.issuedAtLabel}:{" "}
                      <time
                        dateTime={alert.issued_at}
                        title={formatDhakaDateTime(alert.issued_at, locale)}
                        className="font-mono font-semibold text-[var(--ink-primary)] tabular-nums"
                      >
                        {formatDhakaDateTime(alert.issued_at, locale)}
                      </time>{" "}
                      <span className="font-mono text-[11px]">
                        ({formatRelativeDhakaTime(
                          alert.issued_at,
                          locale,
                          referenceNowMs,
                        )})
                      </span>
                    </span>
                    {alert.expires_at && (
                      <span>
                        {dict.expiresAtLabel}:{" "}
                        <time
                          dateTime={alert.expires_at}
                          className="font-mono tabular-nums"
                        >
                          {formatDhakaDateTime(alert.expires_at, locale)}
                        </time>
                      </span>
                    )}
                  </div>

                  <div className="flex flex-wrap items-center gap-3">
                    {alert.location_precision !== "National" &&
                      alert.primary_district_id && (
                        <a
                          href={buildAlertMapDeepLink(alert)}
                          target="_blank"
                          rel="noopener noreferrer"
                          className="inline-flex items-center gap-1 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2.5 py-1 text-xs font-bold text-[var(--brand-forest)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest)] hover:text-[var(--rail-ink-primary)] transition-colors"
                        >
                          <span>{dict.viewOnMap}</span>
                          <ExternalLink className="h-3 w-3" aria-hidden="true" />
                        </a>
                      )}
                    {alert.source_url && (
                      <a
                        href={alert.source_url}
                        target="_blank"
                        rel="noopener noreferrer"
                        className="inline-flex items-center gap-1 rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-3 py-1 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] transition-colors"
                      >
                        <span>{dict.openOfficialSource}</span>
                        <ExternalLink className="h-3 w-3" aria-hidden="true" />
                      </a>
                    )}
                  </div>
                </div>

                {/* Accessible native disclosure below heading */}
                {(summary || instruction) && (
                  <details className="alert-details border-t border-[var(--border-subtle)] pt-3">
                    <summary className="inline-flex items-center gap-1.5 text-xs font-bold text-[var(--brand-forest-accent)] hover:text-[var(--brand-forest)] cursor-pointer select-none">
                      <ChevronRight
                        className="alert-details-chevron h-3.5 w-3.5 shrink-0"
                        aria-hidden="true"
                      />
                      <span>{dict.showAlertDetails}</span>
                    </summary>

                    <div className="mt-3 space-y-3">
                      {summary && (
                        <p className="max-w-[68ch] text-sm leading-[1.75] text-[var(--ink-primary)]">
                          {summary}
                        </p>
                      )}
                      {instruction && (
                        <div className="rounded-[var(--radius-xs)] border border-[var(--alert-hazard)]/35 bg-[var(--alert-hazard-tint)]/60 p-3.5 space-y-1">
                          <div className="text-[11px] font-bold uppercase tracking-wider text-[var(--alert-hazard-ink)]">
                            {dict.safetyInstructionsLabel}
                          </div>
                          <p className="max-w-[68ch] text-sm leading-[1.7] text-[var(--ink-primary)]">
                            {instruction}
                          </p>
                        </div>
                      )}
                    </div>
                  </details>
                )}
              </article>
            );
          })}
        </div>
      )}
    </div>
  );
}
