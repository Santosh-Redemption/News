import Link from "next/link";
import { Activity, AlertTriangle, MapPin } from "lucide-react";
import { cleanDisplayText, detectTextScript } from "@/lib/editorialText";
import { CATEGORY_LABELS, getDictionary, PRECISION_LABELS } from "@/lib/i18n";
import {
  buildMapDeepLink,
  formatDhakaDateTime,
  formatRelativeDhakaTime,
} from "@/lib/mapLink";
import { CorroborationBadge } from "./CorroborationBadge";
import { CoverageScopeBar } from "./CoverageScopeBar";
import type { LanguageCode, NewsPinDetail } from "@/types/contract";

interface StoryRowProps {
  item: NewsPinDetail;
  locale: LanguageCode;
  compact?: boolean;
  referenceNowMs?: number;
}

export function StoryRow({
  item,
  locale,
  compact = false,
  referenceNowMs,
}: StoryRowProps) {
  const dict = getDictionary(locale);
  const headline = cleanDisplayText(
    locale === "bn" ? item.headline_bn : item.headline_en,
  );
  const script = detectTextScript(headline);
  const showCrossScriptTag =
    (locale === "bn" && script === "en") ||
    (locale === "en" && script === "bn");

  const districtName =
    item.location_precision === "National"
      ? dict.nationalScope
      : (locale === "bn" ? item.district_name_bn : item.district_name_en) ||
        PRECISION_LABELS[item.location_precision][locale];
  const upazilaName =
    locale === "bn" ? item.upazila_name_bn : item.upazila_name_en;
  const localityName =
    locale === "bn" ? item.locality_name_bn : item.locality_name_en;

  const locationParts = [localityName, upazilaName, districtName].filter(
    (v, i, arr): v is string => Boolean(v) && arr.indexOf(v) === i,
  );
  const locationLabel = locationParts.join(", ");

  const mapHref = buildMapDeepLink(item);
  const sourceCount =
    item.sources.length ||
    item.coverage_breakdown.international_count +
      item.coverage_breakdown.national_count +
      item.coverage_breakdown.local_count;

  const leadOutlet = item.sources[0]
    ? locale === "bn"
      ? item.sources[0].outlet_name_bn
      : item.sources[0].outlet_name_en
    : null;
  const extraOutlets = Math.max(0, sourceCount - 1);
  const extraOutletsFormatted =
    locale === "bn"
      ? new Intl.NumberFormat("bn-BD").format(extraOutlets)
      : String(extraOutlets);

  const mapLabel =
    item.district_id !== null ? dict.viewOnMap : dict.viewNationalOnMap;

  const exactBstTime = formatDhakaDateTime(item.event_time, locale);
  const relTime = formatRelativeDhakaTime(
    item.event_time,
    locale,
    referenceNowMs,
  );

  return (
    <article
      className={`border-b border-[var(--border-rule)] ${
        compact ? "py-3" : "py-4"
      } transition-colors hover:bg-[var(--bg-surface-hover)]/60 -mx-2 px-2 rounded-[var(--radius-xs)]`}
    >
      <div className="flex items-start justify-between gap-4">
        <div className="min-w-0 flex-1 space-y-2">
          <Link href={`/${locale}/cluster/${item.id}`} className="block group">
            <h3
              className={`font-editorial ${
                compact
                  ? "text-[15px] leading-snug"
                  : "text-[17px] sm:text-[18.5px] leading-snug"
              } font-bold text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline transition-colors line-clamp-2`}
            >
              {headline}
            </h3>
          </Link>

          <div className="flex flex-wrap items-center gap-x-2 gap-y-1 text-xs text-[var(--ink-secondary)]">
            <span className="font-semibold text-[var(--ink-primary)]">
              {CATEGORY_LABELS[item.category][locale]}
            </span>
            <span className="text-[var(--border-rule)]" aria-hidden="true">
              ·
            </span>
            <span className="truncate">{locationLabel}</span>
            {leadOutlet && (
              <>
                <span className="text-[var(--border-rule)]" aria-hidden="true">
                  ·
                </span>
                <span className="font-semibold text-[var(--ink-primary)]">
                  {leadOutlet}
                  {extraOutlets > 0 && (
                    <span className="font-normal text-[var(--ink-secondary)]">
                      {" "}
                      +{extraOutletsFormatted} {dict.moreOutletsSuffix}
                    </span>
                  )}
                </span>
              </>
            )}
            <span className="text-[var(--border-rule)]" aria-hidden="true">
              ·
            </span>
            <time
              dateTime={item.event_time}
              title={exactBstTime}
              className="font-mono text-[11px] tabular-nums text-[var(--ink-secondary)]"
            >
              {relTime}
            </time>
            {showCrossScriptTag && (
              <span className="rounded-[var(--radius-xs)] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-1.5 py-0.5 font-mono text-[10px] font-bold uppercase text-[var(--ink-secondary)]">
                {script}
              </span>
            )}
            {item.is_travel_alert && (
              <span className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--alert-hazard)]/35 bg-[var(--alert-hazard-tint)] px-2 py-0.5 text-[10.5px] font-bold text-[var(--alert-hazard-ink)]">
                <AlertTriangle className="h-3 w-3 shrink-0" aria-hidden="true" />
                <span>{dict.travelAlertBadge}</span>
              </span>
            )}
            {item.developing_event_id && (
              <Link
                href={`/${locale}/events/${item.developing_event_id}`}
                className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--scope-national)]/35 bg-[var(--scope-national-tint)] px-2 py-0.5 text-[10.5px] font-semibold text-[var(--scope-national-ink)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest-tint)] hover:text-[var(--brand-forest)] transition-colors max-w-full"
              >
                <Activity className="h-3 w-3 shrink-0" aria-hidden="true" />
                <span className="truncate max-w-[24ch] sm:max-w-[36ch]">
                  {cleanDisplayText(
                    (locale === "bn"
                      ? item.developing_event_title_bn
                      : item.developing_event_title_en) ||
                      (locale === "bn" ? "চলমান ঘটনা" : "Developing Event"),
                  )}
                </span>
              </Link>
            )}
          </div>

          <div className="flex flex-wrap items-center justify-between gap-2 pt-0.5">
            <CoverageScopeBar
              breakdown={item.coverage_breakdown}
              locale={locale}
              variant="mini"
              corroborationIndex={item.corroboration_index}
              sourceCount={sourceCount}
            />

            <a
              href={mapHref}
              target="_blank"
              rel="noopener noreferrer"
              title={mapLabel}
              aria-label={mapLabel}
              className="inline-flex min-h-[34px] items-center gap-1 rounded-[var(--radius-xs)] border border-transparent px-2.5 py-1.5 text-[11.5px] font-semibold text-[var(--ink-secondary)] hover:border-[var(--border-rule)] hover:bg-[var(--bg-surface)] hover:text-[var(--brand-forest)] transition-colors"
            >
              <MapPin
                className="h-3 w-3 text-[var(--scope-local)] shrink-0"
                aria-hidden="true"
              />
              {!compact && (
                <span className="hidden sm:inline">{dict.viewOnMap}</span>
              )}
            </a>
          </div>
        </div>

        {!compact && (
          <div className="hidden sm:flex shrink-0 flex-col items-end gap-1.5 pt-0.5">
            <CorroborationBadge
              score={item.corroboration_index}
              locale={locale}
              size="sm"
              showLabel={false}
            />
            <span className="rounded-[var(--radius-xs)] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-1.5 py-0.5 font-mono text-[10px] font-medium text-[var(--ink-secondary)]">
              {PRECISION_LABELS[item.location_precision][locale]}
            </span>
          </div>
        )}
      </div>
    </article>
  );
}
