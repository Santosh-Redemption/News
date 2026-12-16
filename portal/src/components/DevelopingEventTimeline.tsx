"use client";

import { useMemo, useState } from "react";
import Link from "next/link";
import {
  ArrowRight,
  ArrowUpDown,
  Clock,
  ExternalLink,
  MapPin,
} from "lucide-react";
import { cleanDisplayText } from "@/lib/editorialText";
import {
  CATEGORY_LABELS,
  getDictionary,
  PRECISION_LABELS,
  SCOPE_LABELS,
} from "@/lib/i18n";
import {
  buildEventMapDeepLink,
  buildMapDeepLink,
  formatDhakaDateTime,
  formatRelativeDhakaTime,
} from "@/lib/mapLink";
import { AttributedSummary } from "./AttributedSummary";
import { CorroborationBadge } from "./CorroborationBadge";
import type {
  ArticleSource,
  DevelopingEventDevelopmentItem,
  FactAttribution,
  LanguageCode,
} from "@/types/contract";

interface DevelopingEventSituationPlateProps {
  situationSummary: string;
  sources: ArticleSource[];
  factAttributions: FactAttribution[];
  locale: LanguageCode;
}

export function DevelopingEventSituationPlate({
  situationSummary,
  sources,
  factAttributions,
  locale,
}: DevelopingEventSituationPlateProps) {
  const dict = getDictionary(locale);
  const [activeOutletId, setActiveOutletId] = useState<string | null>(null);

  const activeSource = activeOutletId
    ? sources.find((s) => s.outlet_id === activeOutletId) ?? null
    : null;

  const outletLookup = useMemo(() => {
    const map = new Map<string, ArticleSource>();
    for (const s of sources) {
      map.set(s.outlet_id, s);
    }
    return map;
  }, [sources]);

  const filteredClaims = activeOutletId
    ? factAttributions.filter((c) => c.outlet_ids.includes(activeOutletId))
    : factAttributions;

  return (
    <section
      aria-labelledby="event-situation-so-far-heading"
      className="border border-[var(--border-rule)] bg-[var(--bg-surface)] p-5 sm:p-6 space-y-5"
    >
      <div className="flex flex-wrap items-baseline justify-between gap-2 border-b border-[var(--border-rule)] pb-3">
        <h2
          id="event-situation-so-far-heading"
          className="font-editorial text-xl font-bold text-[var(--ink-primary)]"
        >
          {dict.situationSoFarTitle}
        </h2>
        {activeOutletId && (
          <button
            type="button"
            onClick={() => setActiveOutletId(null)}
            className="text-xs font-bold text-[var(--brand-forest-accent)] hover:underline cursor-pointer"
          >
            {dict.allClaimsFilter}
          </button>
        )}
      </div>

      <AttributedSummary
        summary={cleanDisplayText(situationSummary)}
        sources={sources}
        locale={locale}
        activeOutletId={activeOutletId}
        onSelectOutlet={(outletId) =>
          setActiveOutletId((prev) => (prev === outletId ? null : outletId))
        }
      />

      {activeSource && (
        <div className="flex flex-wrap items-center justify-between gap-2 border-t border-[var(--border-subtle)] pt-3 text-xs">
          <div className="flex flex-wrap items-center gap-2 min-w-0">
            <span className="font-bold text-[var(--brand-forest-accent)]">
              {locale === "bn"
                ? activeSource.outlet_name_bn
                : activeSource.outlet_name_en}
            </span>
            <span className="font-mono text-[11px] text-[var(--ink-secondary)]">
              ({SCOPE_LABELS[activeSource.outlet_scope][locale]})
            </span>
            <span className="truncate text-[var(--ink-primary)]">
              — {cleanDisplayText(activeSource.title)}
            </span>
          </div>
          <a
            href={activeSource.url}
            target="_blank"
            rel="noopener noreferrer"
            className="inline-flex items-center gap-1 font-bold text-[var(--brand-forest-accent)] hover:underline shrink-0"
          >
            <span>{dict.openOriginalArticle}</span>
            <ExternalLink className="h-3 w-3" aria-hidden="true" />
          </a>
        </div>
      )}

      {filteredClaims.length > 0 && (
        <div className="border-t border-[var(--border-rule)] pt-4 space-y-3">
          <h3 className="font-editorial text-base font-bold text-[var(--ink-primary)]">
            {dict.claimsTitle}
          </h3>
          <ul className="divide-y divide-[var(--border-subtle)] border-t border-[var(--border-subtle)]">
            {filteredClaims.map((claim, idx) => {
              const claimText = cleanDisplayText(
                locale === "bn" ? claim.claim_bn : claim.claim_en,
              );
              return (
                <li key={idx} className="py-3 space-y-1.5">
                  <p className="max-w-[68ch] text-[15px] leading-[1.7] text-[var(--ink-primary)]">
                    {claimText}
                  </p>
                  {claim.outlet_ids.length > 0 && (
                    <div className="flex flex-wrap items-center gap-1.5">
                      {claim.outlet_ids.map((oid) => {
                        const src = outletLookup.get(oid);
                        const label = src
                          ? locale === "bn"
                            ? src.outlet_name_bn
                            : src.outlet_name_en
                          : oid;
                        return (
                          <button
                            key={oid}
                            type="button"
                            onClick={() =>
                              setActiveOutletId((prev) =>
                                prev === oid ? null : oid,
                              )
                            }
                            className={`rounded-[var(--radius-xs)] border px-2 py-0.5 text-[11px] font-semibold transition-colors cursor-pointer ${
                              activeOutletId === oid
                                ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                                : "border-[var(--scope-national)]/35 bg-[var(--scope-national-tint)] text-[var(--scope-national-ink)] hover:border-[var(--brand-forest)]"
                            }`}
                          >
                            {label}
                          </button>
                        );
                      })}
                    </div>
                  )}
                </li>
              );
            })}
          </ul>
        </div>
      )}
    </section>
  );
}

interface DevelopingEventTimelineProps {
  eventId: string;
  developments: DevelopingEventDevelopmentItem[];
  locale: LanguageCode;
  referenceNowMs: number;
}

interface DayGroup {
  day_number: number;
  bst_date: string;
  items: DevelopingEventDevelopmentItem[];
}

export function DevelopingEventTimeline({
  eventId,
  developments,
  locale,
  referenceNowMs,
}: DevelopingEventTimelineProps) {
  const dict = getDictionary(locale);
  const [sortOrder, setSortOrder] = useState<"asc" | "desc">("asc");
  const [activeStepOutlet, setActiveStepOutlet] = useState<{
    clusterId: string;
    outletId: string;
  } | null>(null);

  const fmtNum = (n: number) =>
    locale === "bn" ? new Intl.NumberFormat("bn-BD").format(n) : String(n);

  const dayGroups = useMemo<DayGroup[]>(() => {
    const ordered =
      sortOrder === "asc"
        ? [...developments].sort((a, b) => a.step_no - b.step_no)
        : [...developments].sort((a, b) => b.step_no - a.step_no);

    const groups: DayGroup[] = [];
    for (const item of ordered) {
      const last = groups[groups.length - 1];
      if (last && last.bst_date === item.bst_date) {
        last.items.push(item);
      } else {
        groups.push({
          day_number: item.day_number,
          bst_date: item.bst_date,
          items: [item],
        });
      }
    }
    return groups;
  }, [developments, sortOrder]);

  return (
    <section
      aria-labelledby="chronological-progression-heading"
      className="space-y-5"
    >
      <div className="broadsheet-section-rule flex flex-wrap items-center justify-between gap-3">
        <h2
          id="chronological-progression-heading"
          className="font-editorial text-xl font-bold text-[var(--ink-primary)]"
        >
          {dict.chronologicalTimelineTitle}
        </h2>

        {developments.length > 0 && (
          <div className="inline-flex items-center rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-0.5 text-xs font-bold">
            <button
              type="button"
              aria-pressed={sortOrder === "asc"}
              onClick={() => setSortOrder("asc")}
              className={`inline-flex items-center gap-1 rounded-[var(--radius-xs)] px-2.5 py-1 transition-colors cursor-pointer ${
                sortOrder === "asc"
                  ? "bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                  : "text-[var(--ink-secondary)] hover:text-[var(--ink-primary)]"
              }`}
            >
              <ArrowUpDown className="h-3 w-3" aria-hidden="true" />
              <span>{dict.oldestFirstLabel}</span>
            </button>
            <button
              type="button"
              aria-pressed={sortOrder === "desc"}
              onClick={() => setSortOrder("desc")}
              className={`rounded-[var(--radius-xs)] px-2.5 py-1 transition-colors cursor-pointer ${
                sortOrder === "desc"
                  ? "bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                  : "text-[var(--ink-secondary)] hover:text-[var(--ink-primary)]"
              }`}
            >
              {dict.latestFirstLabel}
            </button>
          </div>
        )}
      </div>

      {developments.length === 0 ? (
        <div
          role="status"
          className="rounded-[var(--radius-sm)] border border-dashed border-[var(--border-rule)] bg-[var(--bg-surface)] p-8 text-center space-y-1.5"
        >
          <p className="font-editorial text-base font-bold text-[var(--ink-primary)]">
            {locale === "bn"
              ? "এখনও কোনো কালানুক্রমিক ধাপ নথিভুক্ত হয়নি"
              : "No chronological developments recorded yet"}
          </p>
          <p className="text-xs text-[var(--ink-secondary)]">
            {locale === "bn"
              ? "সম্পর্কিত সংবাদ ক্লাস্টার যুক্ত হলে এই ঘটনার দিনভিত্তিক অগ্রগতি এখানে দেখা যাবে।"
              : "Day-by-day developments will appear here as related story clusters are linked to this event."}
          </p>
        </div>
      ) : (
        <div className="space-y-8">
          {dayGroups.map((group) => (
          <div key={group.bst_date} className="space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[var(--border-rule)] pb-2">
              <div className="flex items-baseline gap-2.5">
                <span className="font-editorial text-base font-bold text-[var(--ink-primary)]">
                  {dict.dayPrefix} {fmtNum(group.day_number)}
                </span>
                <span className="font-mono text-xs tabular-nums text-[var(--ink-secondary)]">
                  {group.bst_date} (BST)
                </span>
              </div>

              <a
                href={buildEventMapDeepLink(eventId, group.bst_date)}
                target="_blank"
                rel="noopener noreferrer"
                className="inline-flex items-center gap-1 text-xs font-bold text-[var(--brand-forest-accent)] hover:underline"
              >
                <MapPin className="h-3 w-3 text-[var(--scope-local)]" aria-hidden="true" />
                <span>{dict.trackOnMap}</span>
                <ExternalLink className="h-3 w-3" aria-hidden="true" />
              </a>
            </div>

            <div className="space-y-4">
              {group.items.map(({ step_no, cluster }) => {
                const headline = cleanDisplayText(
                  locale === "bn" ? cluster.headline_bn : cluster.headline_en,
                );
                const summary = cleanDisplayText(
                  locale === "bn" ? cluster.summary_bn : cluster.summary_en,
                );
                const isNational = cluster.location_precision === "National";
                const locParts = isNational
                  ? [dict.nationalScope]
                  : [
                      locale === "bn"
                        ? cluster.upazila_name_bn
                        : cluster.upazila_name_en,
                      locale === "bn"
                        ? cluster.district_name_bn
                        : cluster.district_name_en,
                    ].filter((v): v is string => Boolean(v));
                const locLabel =
                  locParts.join(", ") ||
                  PRECISION_LABELS[cluster.location_precision][locale];

                const selectedOutletId =
                  activeStepOutlet?.clusterId === cluster.id
                    ? activeStepOutlet.outletId
                    : null;
                const matchedSource = selectedOutletId
                  ? cluster.sources.find((s) => s.outlet_id === selectedOutletId) ??
                    null
                  : null;

                return (
                  <article
                    key={cluster.id}
                    className="border border-[var(--border-rule)] bg-[var(--bg-surface)] p-4 sm:p-5 space-y-3"
                  >
                    {/* Heading-First inside each step plate */}
                    <h3 className="font-editorial text-lg font-bold leading-snug text-[var(--ink-primary)]">
                      <Link
                        href={`/${locale}/cluster/${cluster.id}`}
                        className="hover:text-[var(--brand-forest-accent)] hover:underline transition-colors"
                      >
                        {headline}
                      </Link>
                    </h3>

                    <div className="flex flex-wrap items-center gap-2 text-xs text-[var(--ink-secondary)]">
                      <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] px-2 py-0.5 font-mono text-[11px] font-bold tabular-nums text-[var(--ink-primary)]">
                        {dict.stepLabel} #{fmtNum(step_no)}
                      </span>

                      <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2 py-0.5 font-semibold text-[var(--ink-primary)]">
                        {CATEGORY_LABELS[cluster.category][locale]}
                      </span>

                      <span
                        className={`inline-flex items-center gap-1 rounded-[var(--radius-xs)] border px-2 py-0.5 text-[11px] font-semibold ${
                          isNational
                            ? "border-[var(--scope-national)]/35 bg-[var(--scope-national-tint)] text-[var(--scope-national-ink)]"
                            : "border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)]"
                        }`}
                      >
                        <MapPin
                          className="h-3 w-3 shrink-0 text-[var(--scope-local)]"
                          aria-hidden="true"
                        />
                        <span>
                          {locLabel} ·{" "}
                          {PRECISION_LABELS[cluster.location_precision][locale]}
                        </span>
                      </span>

                      <CorroborationBadge
                        score={cluster.corroboration_index}
                        locale={locale}
                        size="sm"
                        showLabel={false}
                      />

                      <time
                        dateTime={cluster.event_time}
                        title={formatDhakaDateTime(cluster.event_time, locale)}
                        className="inline-flex items-center gap-1 font-mono text-[11px] tabular-nums"
                      >
                        <Clock className="h-3 w-3" aria-hidden="true" />
                        <span>
                          {formatDhakaDateTime(cluster.event_time, locale)} (
                          {formatRelativeDhakaTime(
                            cluster.event_time,
                            locale,
                            referenceNowMs,
                          )}
                          )
                        </span>
                      </time>
                    </div>

                    <AttributedSummary
                      summary={summary}
                      sources={cluster.sources}
                      locale={locale}
                      activeOutletId={selectedOutletId}
                      onSelectOutlet={(outletId) =>
                        setActiveStepOutlet((prev) =>
                          prev?.clusterId === cluster.id &&
                          prev.outletId === outletId
                            ? null
                            : { clusterId: cluster.id, outletId },
                        )
                      }
                    />

                    {matchedSource && (
                      <div className="flex flex-wrap items-center justify-between gap-2 border-t border-[var(--border-subtle)] pt-2.5 text-xs">
                        <div className="flex flex-wrap items-center gap-2 min-w-0">
                          <span className="font-bold text-[var(--brand-forest-accent)]">
                            {locale === "bn"
                              ? matchedSource.outlet_name_bn
                              : matchedSource.outlet_name_en}
                          </span>
                          <span className="truncate text-[var(--ink-primary)]">
                            — {cleanDisplayText(matchedSource.title)}
                          </span>
                        </div>
                        <a
                          href={matchedSource.url}
                          target="_blank"
                          rel="noopener noreferrer"
                          className="inline-flex items-center gap-1 font-bold text-[var(--brand-forest-accent)] hover:underline shrink-0"
                        >
                          <span>{dict.openOriginalArticle}</span>
                          <ExternalLink className="h-3 w-3" aria-hidden="true" />
                        </a>
                      </div>
                    )}

                    <div className="flex flex-wrap items-center justify-between gap-3 border-t border-[var(--border-subtle)] pt-3 text-xs">
                      <Link
                        href={`/${locale}/cluster/${cluster.id}`}
                        className="inline-flex items-center gap-1 font-bold text-[var(--brand-forest-accent)] hover:text-[var(--brand-forest)] hover:underline"
                      >
                        <span>{dict.inspectClusterTraceback}</span>
                        <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
                      </Link>

                      <a
                        href={buildMapDeepLink(cluster)}
                        target="_blank"
                        rel="noopener noreferrer"
                        className="inline-flex items-center gap-1 font-bold text-[var(--ink-primary)] hover:text-[var(--brand-forest-accent)] hover:underline"
                      >
                        <span>{dict.viewStepOnMap}</span>
                        <ExternalLink className="h-3 w-3" aria-hidden="true" />
                      </a>
                    </div>
                  </article>
                );
              })}
            </div>
          </div>
        ))}
        </div>
      )}
    </section>
  );
}
