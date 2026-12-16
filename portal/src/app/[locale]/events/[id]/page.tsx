import Link from "next/link";
import { notFound } from "next/navigation";
import {
  Activity,
  ArrowLeft,
  Clock,
  ExternalLink,
  MapPin,
  Pin,
  ServerOff,
} from "lucide-react";
import { CorroborationBadge } from "@/components/CorroborationBadge";
import { CoverageScopeBar } from "@/components/CoverageScopeBar";
import {
  DevelopingEventSituationPlate,
  DevelopingEventTimeline,
} from "@/components/DevelopingEventTimeline";
import { PortalShell } from "@/components/PortalShell";
import { fetchDevelopingEventDetail, fetchDevelopingEvents } from "@/lib/api";
import { cleanDisplayText } from "@/lib/editorialText";
import { getDistrictById } from "@/lib/geo";
import {
  CATEGORY_LABELS,
  EVENT_STATUS_LABELS,
  EVENT_TIER_LABELS,
  getDictionary,
  isSupportedLocale,
  SCOPE_LABELS,
} from "@/lib/i18n";
import {
  buildEventMapDeepLink,
  formatDhakaDateTime,
  formatRelativeDhakaTime,
} from "@/lib/mapLink";
import type { ArticleSource, LanguageCode } from "@/types/contract";

export const dynamic = "force-dynamic";

interface EventDetailPageProps {
  params: Promise<{ locale: string; id: string }>;
}

export default async function DevelopingEventDetailPage({
  params,
}: EventDetailPageProps) {
  const { locale: rawLocale, id } = await params;
  if (!isSupportedLocale(rawLocale)) {
    notFound();
  }
  const locale: LanguageCode = rawLocale;
  const dict = getDictionary(locale);

  const [detailResult, listResult] = await Promise.all([
    fetchDevelopingEventDetail(id),
    fetchDevelopingEvents({ limit: 10 }),
  ]);
  const referenceNowMs = Date.now();

  const activeEvents = listResult.ok
    ? [
        ...(listResult.data.spotlight_event
          ? [listResult.data.spotlight_event]
          : []),
        ...listResult.data.other_active_events,
      ].filter((ev) => ev.id !== id)
    : [];

  return (
    <PortalShell
      locale={locale}
      switchHrefBn={`/bn/events/${id}`}
      switchHrefEn={`/en/events/${id}`}
    >
      <div className="mx-auto max-w-[1280px] space-y-6">
        {!detailResult.ok ? (
          <>
            <div className="flex flex-wrap items-center gap-4">
              <Link
                href={`/${locale}/events`}
                className="inline-flex items-center gap-1.5 text-xs font-bold text-[var(--brand-forest-accent)] hover:text-[var(--brand-forest)] hover:underline"
              >
                <ArrowLeft className="h-3.5 w-3.5" aria-hidden="true" />
                <span>{dict.backToAllEvents}</span>
              </Link>
              <Link
                href={`/${locale}`}
                className="text-xs font-bold text-[var(--ink-secondary)] hover:text-[var(--brand-forest)] hover:underline"
              >
                {dict.backToFeed}
              </Link>
            </div>

            {detailResult.notFound ? (
              <div className="border border-[var(--border-rule)] bg-[var(--bg-surface)] p-8 text-center space-y-3">
                <h1 className="font-editorial text-xl font-bold text-[var(--ink-primary)]">
                  {dict.eventNotFoundTitle}
                </h1>
                <p className="mx-auto max-w-[68ch] text-sm leading-[1.75] text-[var(--ink-secondary)]">
                  {dict.eventNotFoundBody}
                </p>
                <div className="pt-2">
                  <Link
                    href={`/${locale}/events`}
                    className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-4 py-2 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] transition-colors"
                  >
                    <ArrowLeft className="h-3.5 w-3.5" aria-hidden="true" />
                    <span>{dict.backToAllEvents}</span>
                  </Link>
                </div>
              </div>
            ) : (
              <div
                role="alert"
                className="rounded-none border border-[var(--alert-hazard)]/40 border-t-2 border-t-[var(--alert-hazard)] bg-[var(--alert-hazard-tint)] p-6 text-[var(--alert-hazard-ink)]"
              >
                <div className="flex items-start gap-3">
                  <ServerOff className="mt-0.5 h-5 w-5 shrink-0" aria-hidden="true" />
                  <div className="space-y-1.5">
                    <h1 className="font-editorial text-lg font-bold">
                      {detailResult.offline
                        ? dict.apiOfflineTitle
                        : dict.developingEventsTitle}
                    </h1>
                    <p className="max-w-[68ch] text-sm leading-[1.75] text-[var(--ink-primary)]">
                      {detailResult.offline
                        ? dict.apiOfflineBody
                        : dict.eventsApiUnavailableBody}
                    </p>
                    <p className="font-mono text-xs pt-1">
                      {detailResult.message}
                    </p>
                  </div>
                </div>
              </div>
            )}
          </>
        ) : (
          (() => {
            const event = detailResult.data;
            const isCrisis = event.sensitivity_tier === "crisis";
            const topBorderClass = isCrisis
              ? "border-t-[var(--alert-hazard)]"
              : "border-t-[var(--scope-national)]";
            const tierPillClass = isCrisis
              ? "border-[var(--alert-hazard)]/40 bg-[var(--alert-hazard-tint)] text-[var(--alert-hazard-ink)]"
              : "border-[var(--scope-national)]/40 bg-[var(--scope-national-tint)] text-[var(--scope-national-ink)]";

            const title = cleanDisplayText(
              locale === "bn" ? event.title_bn : event.title_en,
            );
            const situationSummary =
              locale === "bn"
                ? event.situation_summary_bn
                : event.situation_summary_en;

            const fmtNum = (n: number) =>
              locale === "bn"
                ? new Intl.NumberFormat("bn-BD").format(n)
                : String(n);

            const resolvedDistricts = event.affected_district_ids.map((distId) => {
              const found = getDistrictById(distId);
              return {
                id: distId,
                name: found
                  ? locale === "bn"
                    ? found.name_bn
                    : found.name_en
                  : distId,
              };
            });

            const seenOutletIds = new Set<string>();
            const allEventSources: ArticleSource[] = [];
            for (const src of [
              ...event.sources,
              ...event.developments.flatMap((dev) => dev.cluster.sources),
            ]) {
              if (!seenOutletIds.has(src.outlet_id)) {
                seenOutletIds.add(src.outlet_id);
                allEventSources.push(src);
              }
            }

            return (
              <div className="space-y-6">
                {/* Top Breadcrumb + Map Action Bar */}
                <div className="flex flex-wrap items-center justify-between gap-3">
                  <div className="flex flex-wrap items-center gap-3 text-xs font-bold">
                    <Link
                      href={`/${locale}`}
                      className="inline-flex items-center gap-1.5 text-[var(--brand-forest-accent)] hover:text-[var(--brand-forest)] hover:underline"
                    >
                      <ArrowLeft className="h-3.5 w-3.5" aria-hidden="true" />
                      <span>{dict.backToFeed}</span>
                    </Link>
                    <span className="text-[var(--border-rule)]" aria-hidden="true">
                      /
                    </span>
                    <Link
                      href={`/${locale}/events`}
                      className="text-[var(--ink-secondary)] hover:text-[var(--brand-forest)] hover:underline"
                    >
                      {dict.navDevelopingEvents}
                    </Link>
                  </div>

                  <a
                    href={buildEventMapDeepLink(event.id)}
                    target="_blank"
                    rel="noopener noreferrer"
                    className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-3.5 py-1.5 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] transition-colors"
                  >
                    <MapPin className="h-3.5 w-3.5" aria-hidden="true" />
                    <span>{dict.trackOnMap}</span>
                    <ExternalLink className="h-3 w-3" aria-hidden="true" />
                  </a>
                </div>

                {/* Active Event Switcher Strip when multiple events are tracked */}
                {activeEvents.length > 0 && (
                  <nav
                    aria-label={dict.otherDevelopingEventsLabel}
                    className="flex flex-wrap items-center gap-2 border-y border-[var(--border-rule)] bg-[var(--bg-surface)] px-4 py-2.5 text-xs"
                  >
                    <span className="font-bold text-[var(--ink-secondary)] shrink-0">
                      {dict.otherDevelopingEventsLabel}:
                    </span>
                    {activeEvents.slice(0, 4).map((other) => (
                      <Link
                        key={other.id}
                        href={`/${locale}/events/${other.id}`}
                        className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2.5 py-1 font-semibold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:text-[var(--brand-forest)] truncate max-w-[260px]"
                      >
                        {cleanDisplayText(
                          locale === "bn" ? other.title_bn : other.title_en,
                        )}
                      </Link>
                    ))}
                  </nav>
                )}

                <div className="grid grid-cols-1 xl:grid-cols-12 gap-8 items-start">
                  {/* Main Reading & Timeline Column (8 cols) */}
                  <div className="xl:col-span-8 space-y-8">
                    {/* Event Masthead (Heading-First, sharp 0px border-t-2) */}
                    <header
                      className={`rounded-none border border-[var(--border-rule)] border-t-2 ${topBorderClass} bg-[var(--bg-surface)] p-5 sm:p-7 space-y-4`}
                    >
                      <h1 className="font-editorial text-2xl sm:text-[34px] font-bold leading-[1.2] tracking-[-0.015em] text-[var(--ink-primary)] text-balance">
                        {title}
                      </h1>

                      <div className="flex flex-wrap items-center gap-2 text-xs text-[var(--ink-secondary)]">
                        <span
                          className={`inline-flex items-center gap-1 rounded-[var(--radius-xs)] border px-2.5 py-0.5 font-bold ${tierPillClass}`}
                        >
                          <Activity className="h-3 w-3 shrink-0" aria-hidden="true" />
                          <span>
                            {EVENT_TIER_LABELS[event.sensitivity_tier][locale]} ·{" "}
                            {EVENT_STATUS_LABELS[event.status][locale]}
                          </span>
                        </span>

                        {event.is_pinned_spotlight && (
                          <span className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--brand-forest)]/30 bg-[var(--brand-forest-tint)] px-2 py-0.5 font-bold text-[var(--brand-forest)]">
                            <Pin className="h-3 w-3 shrink-0" aria-hidden="true" />
                            <span>{dict.eventPinnedLabel}</span>
                          </span>
                        )}

                        <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] px-2 py-0.5 font-semibold text-[var(--ink-primary)]">
                          {CATEGORY_LABELS[event.primary_category][locale]}
                        </span>

                        <span className="font-mono text-[11.5px] font-bold tabular-nums text-[var(--ink-primary)]">
                          {fmtNum(event.distinct_bst_days)} {dict.daysSpanSuffix} ·{" "}
                          {fmtNum(event.cluster_count)} {dict.updatesCountSuffix}
                        </span>

                        <CorroborationBadge
                          score={event.max_corroboration_index}
                          locale={locale}
                          size="sm"
                        />
                      </div>

                      <div className="flex flex-wrap items-center gap-x-4 gap-y-1 border-t border-[var(--border-subtle)] pt-3 text-xs text-[var(--ink-secondary)] font-mono tabular-nums">
                        <span className="inline-flex items-center gap-1">
                          <Clock className="h-3.5 w-3.5" aria-hidden="true" />
                          <span>
                            {formatDhakaDateTime(event.started_at, locale)} →{" "}
                            {formatDhakaDateTime(event.last_development_at, locale)}
                          </span>
                        </span>
                        <span>
                          (
                          {formatRelativeDhakaTime(
                            event.last_development_at,
                            locale,
                            referenceNowMs,
                          )}
                          )
                        </span>
                      </div>
                    </header>

                    {/* Situation So Far + Verified Claims */}
                    <DevelopingEventSituationPlate
                      situationSummary={situationSummary}
                      sources={allEventSources}
                      factAttributions={event.fact_attributions}
                      locale={locale}
                    />

                    {/* Day-by-Day Chronological Progression Ledger */}
                    <DevelopingEventTimeline
                      eventId={event.id}
                      developments={event.developments}
                      locale={locale}
                      referenceNowMs={referenceNowMs}
                    />
                  </div>

                  {/* Right Rail (4 cols) */}
                  <aside
                    aria-label={
                      locale === "bn"
                        ? "উৎস ভারসাম্য ও সংশ্লিষ্ট জেলা"
                        : "Source balance and affected districts"
                    }
                    className="xl:col-span-4 space-y-5"
                  >
                    {/* Credibility & Source Balance */}
                    <section className="rounded-none border border-[var(--border-rule)] border-t-2 border-t-[var(--border-strong)] bg-[var(--bg-surface)] p-5 space-y-4">
                      <h2 className="font-editorial text-base font-bold text-[var(--ink-primary)]">
                        {dict.credibilityTitle}
                      </h2>

                      <CorroborationBadge
                        score={event.max_corroboration_index}
                        locale={locale}
                        size="md"
                      />

                      <CoverageScopeBar
                        breakdown={event.coverage_breakdown}
                        locale={locale}
                        variant="detailed"
                        compact
                      />

                      <div className="pt-1">
                        <a
                          href={buildEventMapDeepLink(event.id)}
                          target="_blank"
                          rel="noopener noreferrer"
                          className="inline-flex w-full items-center justify-center gap-1.5 rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-3.5 py-2 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] transition-colors"
                        >
                          <MapPin className="h-3.5 w-3.5" aria-hidden="true" />
                          <span>{dict.trackOnMap}</span>
                          <ExternalLink className="h-3 w-3" aria-hidden="true" />
                        </a>
                      </div>
                    </section>

                    {/* Affected Districts */}
                    <section className="border border-[var(--border-rule)] bg-[var(--bg-surface)] p-5 space-y-3">
                      <h2 className="font-editorial text-base font-bold text-[var(--ink-primary)] border-b border-[var(--border-rule)] pb-2.5">
                        {dict.affectedDistrictsHeading}
                      </h2>

                      {resolvedDistricts.length === 0 ? (
                        <p className="text-xs text-[var(--ink-secondary)]">
                          {dict.nationalScope}
                        </p>
                      ) : (
                        <ul className="divide-y divide-[var(--border-subtle)] text-xs">
                          {resolvedDistricts.map((dist) => (
                            <li
                              key={dist.id}
                              className="flex items-center justify-between gap-2 py-2 first:pt-0 last:pb-0"
                            >
                              <Link
                                href={`/${locale}?district_id=${dist.id}`}
                                className="font-semibold text-[var(--ink-primary)] hover:text-[var(--brand-forest-accent)] hover:underline"
                              >
                                {dist.name}
                              </Link>
                              <span className="font-mono text-[11px] text-[var(--ink-secondary)]">
                                {dist.id}
                              </span>
                            </li>
                          ))}
                        </ul>
                      )}
                    </section>

                    {/* Key Cited Sources */}
                    {event.sources.length > 0 && (
                      <section className="border border-[var(--border-rule)] bg-[var(--bg-surface)] p-5 space-y-3">
                        <h2 className="font-editorial text-base font-bold text-[var(--ink-primary)] border-b border-[var(--border-rule)] pb-2.5">
                          {dict.originalSources} ({fmtNum(event.sources.length)})
                        </h2>

                        <ul className="divide-y divide-[var(--border-subtle)] text-xs">
                          {event.sources.map((src) => (
                            <li
                              key={src.outlet_id}
                              className="py-2.5 first:pt-0 last:pb-0 space-y-1"
                            >
                              <div className="flex items-center justify-between gap-2">
                                <span className="font-bold text-[var(--ink-primary)]">
                                  {locale === "bn"
                                    ? src.outlet_name_bn
                                    : src.outlet_name_en}
                                </span>
                                <span className="font-mono text-[10.5px] text-[var(--ink-secondary)]">
                                  {SCOPE_LABELS[src.outlet_scope][locale]}
                                </span>
                              </div>
                              <a
                                href={src.url}
                                target="_blank"
                                rel="noopener noreferrer"
                                className="inline-flex items-center gap-1 text-[var(--brand-forest-accent)] hover:underline line-clamp-1"
                              >
                                <span className="truncate">
                                  {cleanDisplayText(src.title)}
                                </span>
                                <ExternalLink className="h-3 w-3 shrink-0" aria-hidden="true" />
                              </a>
                            </li>
                          ))}
                        </ul>
                      </section>
                    )}
                  </aside>
                </div>
              </div>
            );
          })()
        )}
      </div>
    </PortalShell>
  );
}
