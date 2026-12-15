"use client";

import { useEffect, useId, useRef, useState } from "react";
import Link from "next/link";
import {
  Activity,
  ArrowRight,
  ChevronDown,
  ExternalLink,
  MapPin,
  Pin,
} from "lucide-react";
import { cleanDisplayText } from "@/lib/editorialText";
import { getDistrictById } from "@/lib/geo";
import {
  CATEGORY_LABELS,
  EVENT_STATUS_LABELS,
  EVENT_TIER_LABELS,
  getDictionary,
  PRECISION_LABELS,
  SCOPE_LABELS,
} from "@/lib/i18n";
import {
  buildEventMapDeepLink,
  formatDhakaDateTime,
  formatRelativeDhakaTime,
} from "@/lib/mapLink";
import { AttributedSummary } from "./AttributedSummary";
import { CorroborationBadge } from "./CorroborationBadge";
import { CoverageScopeBar } from "./CoverageScopeBar";
import type {
  DevelopingEventSummary,
  LanguageCode,
} from "@/types/contract";

interface DevelopingEventSpotlightBandProps {
  spotlight: DevelopingEventSummary;
  otherEvents: DevelopingEventSummary[];
  locale: LanguageCode;
  referenceNowMs: number;
}

function formatDistrictSummary(
  ev: DevelopingEventSummary,
  locale: LanguageCode,
  nationalLabel: string,
): string {
  const primary =
    locale === "bn" ? ev.primary_district_name_bn : ev.primary_district_name_en;
  const affected = ev.affected_district_ids;
  if (!primary && affected.length === 0) {
    return nationalLabel;
  }
  const primaryLabel =
    primary ||
    (() => {
      const first = affected[0] ? getDistrictById(affected[0]) : undefined;
      return first ? (locale === "bn" ? first.name_bn : first.name_en) : nationalLabel;
    })();
  const extraCount = Math.max(
    0,
    affected.filter((id) => id !== ev.primary_district_id).length,
  );
  if (extraCount === 0) {
    return primaryLabel;
  }
  const fmtExtra =
    locale === "bn"
      ? new Intl.NumberFormat("bn-BD").format(extraCount)
      : String(extraCount);
  return `${primaryLabel} +${fmtExtra}`;
}

export function DevelopingEventSpotlightBand({
  spotlight,
  otherEvents,
  locale,
  referenceNowMs,
}: DevelopingEventSpotlightBandProps) {
  const dict = getDictionary(locale);
  const allEvents = [spotlight, ...otherEvents];
  const [selectedId, setSelectedId] = useState<string>(spotlight.id);
  const [switcherOpen, setSwitcherOpen] = useState(false);
  const [activeOutletId, setActiveOutletId] = useState<string | null>(null);
  const switcherRef = useRef<HTMLDivElement>(null);
  const switcherPanelId = useId();

  useEffect(() => {
    setSelectedId(spotlight.id);
    setActiveOutletId(null);
  }, [spotlight.id]);

  useEffect(() => {
    if (!switcherOpen) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        setSwitcherOpen(false);
      }
    };
    const onPointerDown = (e: MouseEvent) => {
      if (
        switcherRef.current &&
        e.target instanceof Node &&
        !switcherRef.current.contains(e.target)
      ) {
        setSwitcherOpen(false);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    document.addEventListener("mousedown", onPointerDown);
    return () => {
      window.removeEventListener("keydown", onKeyDown);
      document.removeEventListener("mousedown", onPointerDown);
    };
  }, [switcherOpen]);

  const activeEvent =
    allEvents.find((ev) => ev.id === selectedId) ?? spotlight;

  const isCrisis = activeEvent.sensitivity_tier === "crisis";
  const topBorderClass = isCrisis
    ? "border-t-[var(--alert-hazard)]"
    : "border-t-[var(--scope-national)]";
  const tierPillClass = isCrisis
    ? "border-[var(--alert-hazard)]/40 bg-[var(--alert-hazard-tint)] text-[var(--alert-hazard-ink)]"
    : "border-[var(--scope-national)]/40 bg-[var(--scope-national-tint)] text-[var(--scope-national-ink)]";

  const title = cleanDisplayText(
    locale === "bn" ? activeEvent.title_bn : activeEvent.title_en,
  );
  const situationSummary = cleanDisplayText(
    locale === "bn"
      ? activeEvent.situation_summary_bn
      : activeEvent.situation_summary_en,
  );

  const fmtNum = (n: number) =>
    locale === "bn" ? new Intl.NumberFormat("bn-BD").format(n) : String(n);

  const districtSummary = formatDistrictSummary(
    activeEvent,
    locale,
    dict.nationalScope,
  );

  const activeSource = activeOutletId
    ? activeEvent.sources.find((s) => s.outlet_id === activeOutletId) ?? null
    : null;

  const switcherCandidates = allEvents.filter(
    (ev) => ev.id !== activeEvent.id,
  );

  return (
    <section
      aria-labelledby={`developing-spotlight-heading-${activeEvent.id}`}
      className={`rounded-none border border-[var(--border-rule)] border-t-2 ${topBorderClass} bg-[var(--bg-surface)] p-5 sm:p-7 space-y-5`}
    >
      {/* 1) Heading-First: Title is the very first visual element (zero kickers above) */}
      <div className="space-y-3">
        <h2
          id={`developing-spotlight-heading-${activeEvent.id}`}
          className="font-editorial text-2xl sm:text-[28px] font-bold leading-[1.2] tracking-[-0.015em] text-[var(--ink-primary)] text-balance"
        >
          <Link
            href={`/${locale}/events/${activeEvent.id}`}
            className="hover:text-[var(--brand-forest-accent)] hover:underline transition-colors"
          >
            {title}
          </Link>
        </h2>

        {/* 2) Metadata Row Directly Below Heading */}
        <div className="flex flex-wrap items-center gap-2 text-xs text-[var(--ink-secondary)]">
          <span
            className={`inline-flex items-center gap-1 rounded-[var(--radius-xs)] border px-2 py-0.5 font-bold ${tierPillClass}`}
          >
            <Activity className="h-3 w-3 shrink-0" aria-hidden="true" />
            <span>
              {EVENT_TIER_LABELS[activeEvent.sensitivity_tier][locale]} ·{" "}
              {EVENT_STATUS_LABELS[activeEvent.status][locale]}
            </span>
          </span>

          {activeEvent.is_pinned_spotlight && (
            <span className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--brand-forest)]/30 bg-[var(--brand-forest-tint)] px-2 py-0.5 font-bold text-[var(--brand-forest)]">
              <Pin className="h-3 w-3 shrink-0" aria-hidden="true" />
              <span>{dict.eventPinnedLabel}</span>
            </span>
          )}

          <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] px-2 py-0.5 font-semibold text-[var(--ink-primary)]">
            {CATEGORY_LABELS[activeEvent.primary_category][locale]}
          </span>

          <span className="font-mono text-[11.5px] font-bold tabular-nums text-[var(--ink-primary)]">
            {dict.dayPrefix} {fmtNum(activeEvent.distinct_bst_days)} ·{" "}
            {fmtNum(activeEvent.cluster_count)} {dict.updatesCountSuffix}
          </span>

          <CoverageScopeBar
            breakdown={activeEvent.coverage_breakdown}
            locale={locale}
            variant="mini"
            sourceCount={activeEvent.unique_original_sources_count}
          />

          <CorroborationBadge
            score={activeEvent.max_corroboration_index}
            locale={locale}
            size="sm"
            showLabel={false}
          />

          <span className="inline-flex items-center gap-1 font-medium text-[var(--ink-primary)]">
            <MapPin
              className="h-3 w-3 shrink-0 text-[var(--scope-local)]"
              aria-hidden="true"
            />
            <span>{districtSummary}</span>
          </span>

          <time
            dateTime={activeEvent.last_development_at}
            title={formatDhakaDateTime(activeEvent.last_development_at, locale)}
            className="font-mono text-[11px] tabular-nums"
          >
            {formatRelativeDhakaTime(
              activeEvent.last_development_at,
              locale,
              referenceNowMs,
            )}
          </time>
        </div>
      </div>

      {/* 3) 2-Column Broadsheet Body: Situation So Far (Left) + Vertical Timeline Rail (Right) */}
      <div className="border-t border-[var(--border-subtle)] pt-4">
        <div
          className={
            activeEvent.recent_steps.length > 0
              ? "grid grid-cols-1 lg:grid-cols-[minmax(0,1fr)_minmax(300px,380px)] gap-5 lg:gap-0"
              : ""
          }
        >
          <div
            className={`space-y-2 ${
              activeEvent.recent_steps.length > 0 ? "lg:pr-6" : ""
            }`}
          >
            <div className="font-mono text-[11px] font-semibold uppercase tracking-[0.04em] text-[var(--ink-secondary)]">
              {dict.situationSoFarTitle}
            </div>
            <AttributedSummary
              summary={situationSummary}
              sources={activeEvent.sources}
              locale={locale}
              activeOutletId={activeOutletId}
              onSelectOutlet={(outletId) =>
                setActiveOutletId((prev) => (prev === outletId ? null : outletId))
              }
            />

            {activeSource && (
              <div className="mt-2 flex flex-wrap items-center justify-between gap-2 border-t border-[var(--border-subtle)] pt-2.5 text-xs">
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
          </div>

          {activeEvent.recent_steps.length > 0 && (
            <div className="border-t border-[var(--border-rule)] pt-4 lg:border-t-0 lg:border-l lg:pt-0 lg:pl-6">
              <div className="font-mono text-[11px] font-semibold uppercase tracking-[0.04em] text-[var(--ink-secondary)] mb-2.5">
                {dict.chronologicalTimelineTitle}
              </div>
              <div className="divide-y divide-[var(--border-rule)]">
                {activeEvent.recent_steps.slice(0, 3).map((step) => {
                  const stepHeadline = cleanDisplayText(
                    locale === "bn" ? step.headline_bn : step.headline_en,
                  );
                  const stepLoc =
                    step.location_precision === "National"
                      ? dict.nationalScope
                      : (locale === "bn"
                          ? step.district_name_bn
                          : step.district_name_en) ||
                        PRECISION_LABELS[step.location_precision][locale];

                  return (
                    <Link
                      key={`${activeEvent.id}-step-${step.cluster_id}`}
                      href={`/${locale}/cluster/${step.cluster_id}`}
                      className="block py-3 first:pt-0 last:pb-0 -mx-2 px-2 group hover:bg-[var(--bg-surface-hover)]/45 transition-colors"
                    >
                      <h3 className="font-editorial text-[14.5px] font-bold leading-snug text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline line-clamp-2">
                        {stepHeadline}
                      </h3>
                      <div className="mt-1.5 flex flex-wrap items-center justify-between gap-x-2 gap-y-0.5 text-[11px] text-[var(--ink-secondary)]">
                        <span className="font-mono tabular-nums font-semibold text-[var(--ink-primary)]">
                          {dict.dayPrefix} {fmtNum(step.day_number)} · {step.bst_date}
                        </span>
                        <span className="truncate">
                          {stepLoc} · {fmtNum(step.original_sources_count)}{" "}
                          {dict.sourcesWord} ·{" "}
                          <strong className="font-mono tabular-nums text-[var(--ink-primary)]">
                            {Math.round(step.corroboration_index)}
                          </strong>
                        </span>
                      </div>
                    </Link>
                  );
                })}
              </div>
            </div>
          )}
        </div>
      </div>

      {/* 4) Action Bar & Accessible Other Developing Events Switcher */}
      <div className="flex flex-wrap items-center justify-between gap-3 border-t border-[var(--border-rule)] pt-4">
        <div className="flex flex-wrap items-center gap-2.5">
          <Link
            href={`/${locale}/events/${activeEvent.id}`}
            className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-4 py-2 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] transition-colors"
          >
            <span>{dict.openFullEventDossier}</span>
            <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
          </Link>

          <a
            href={buildEventMapDeepLink(activeEvent.id)}
            target="_blank"
            rel="noopener noreferrer"
            className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-3.5 py-2 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:text-[var(--brand-forest)] transition-colors"
          >
            <MapPin
              className="h-3.5 w-3.5 text-[var(--scope-local)]"
              aria-hidden="true"
            />
            <span>{dict.trackOnMap}</span>
            <ExternalLink className="h-3 w-3 opacity-75" aria-hidden="true" />
          </a>
        </div>

        <div className="flex flex-wrap items-center gap-3">
          {otherEvents.length > 0 && (
            <div ref={switcherRef} className="relative">
              <button
                type="button"
                aria-expanded={switcherOpen}
                aria-controls={switcherPanelId}
                onClick={() => setSwitcherOpen((prev) => !prev)}
                className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-3 py-1.5 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] transition-colors cursor-pointer"
              >
                <span>
                  {dict.otherDevelopingEventsLabel} ({fmtNum(otherEvents.length)})
                </span>
                <ChevronDown
                  className={`h-3.5 w-3.5 transition-transform ${switcherOpen ? "rotate-180" : ""}`}
                  aria-hidden="true"
                />
              </button>

              {switcherOpen && (
                <div
                  id={switcherPanelId}
                  role="region"
                  aria-label={dict.otherDevelopingEventsLabel}
                  className="absolute right-0 z-30 mt-2 w-[320px] sm:w-[380px] border border-[var(--border-rule)] bg-[var(--bg-surface)] divide-y divide-[var(--border-subtle)]"
                >
                  {switcherCandidates.map((cand) => {
                    const candTitle = cleanDisplayText(
                      locale === "bn" ? cand.title_bn : cand.title_en,
                    );
                    const candCrisis = cand.sensitivity_tier === "crisis";
                    return (
                      <button
                        key={cand.id}
                        type="button"
                        onClick={() => {
                          setSelectedId(cand.id);
                          setActiveOutletId(null);
                          setSwitcherOpen(false);
                        }}
                        className="w-full text-left px-3.5 py-2.5 hover:bg-[var(--bg-surface-hover)] transition-colors space-y-1 cursor-pointer"
                      >
                        <div className="font-editorial text-sm font-bold text-[var(--ink-primary)] line-clamp-2">
                          {candTitle}
                        </div>
                        <div className="flex flex-wrap items-center gap-2 text-[11px] text-[var(--ink-secondary)]">
                          <span
                            className={`font-bold ${
                              candCrisis
                                ? "text-[var(--alert-hazard-ink)]"
                                : "text-[var(--scope-national-ink)]"
                            }`}
                          >
                            {EVENT_TIER_LABELS[cand.sensitivity_tier][locale]}
                          </span>
                          <span aria-hidden="true">·</span>
                          <span className="font-mono tabular-nums">
                            {dict.dayPrefix} {fmtNum(cand.distinct_bst_days)} ·{" "}
                            {fmtNum(cand.cluster_count)} {dict.updatesCountSuffix}
                          </span>
                        </div>
                      </button>
                    );
                  })}
                  <div className="px-3.5 py-2 bg-[var(--bg-canvas)]">
                    <Link
                      href={`/${locale}/events`}
                      onClick={() => setSwitcherOpen(false)}
                      className="inline-flex items-center gap-1 text-xs font-bold text-[var(--brand-forest-accent)] hover:underline"
                    >
                      <span>{dict.allDevelopingEventsLink}</span>
                      <ArrowRight className="h-3 w-3" aria-hidden="true" />
                    </Link>
                  </div>
                </div>
              )}
            </div>
          )}

          <Link
            href={`/${locale}/events`}
            className="inline-flex items-center gap-1 text-xs font-bold text-[var(--brand-forest-accent)] hover:text-[var(--brand-forest)] hover:underline"
          >
            <span>{dict.allDevelopingEventsLink}</span>
            <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
          </Link>
        </div>
      </div>
    </section>
  );
}
