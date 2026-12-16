import Link from "next/link";
import { notFound } from "next/navigation";
import {
  Activity,
  ArrowLeft,
  ArrowRight,
  ExternalLink,
  MapPin,
  Pin,
  ServerOff,
} from "lucide-react";
import { AttributedSummary } from "@/components/AttributedSummary";
import { CorroborationBadge } from "@/components/CorroborationBadge";
import { PortalShell } from "@/components/PortalShell";
import { fetchDevelopingEvents } from "@/lib/api";
import { cleanDisplayText } from "@/lib/editorialText";
import { getDistrictById } from "@/lib/geo";
import {
  CATEGORY_LABELS,
  EVENT_STATUS_LABELS,
  EVENT_TIER_LABELS,
  getDictionary,
  isSupportedLocale,
} from "@/lib/i18n";
import {
  buildEventMapDeepLink,
  formatDhakaDateTime,
  formatRelativeDhakaTime,
  getMapBaseUrl,
} from "@/lib/mapLink";
import type {
  DevelopingEventSummary,
  DevelopingEventTier,
  LanguageCode,
} from "@/types/contract";

export const dynamic = "force-dynamic";

type RawSearchParams = Record<string, string | string[] | undefined>;

interface EventsLedgerPageProps {
  params: Promise<{ locale: string }>;
  searchParams: Promise<RawSearchParams>;
}

function firstParam(val: string | string[] | undefined): string | undefined {
  if (Array.isArray(val)) return val[0];
  return val;
}

function buildLocaleEventsHref(
  targetLocale: LanguageCode,
  tier?: DevelopingEventTier,
): string {
  return tier ? `/${targetLocale}/events?tier=${tier}` : `/${targetLocale}/events`;
}

function formatEventDistricts(
  ev: DevelopingEventSummary,
  locale: LanguageCode,
  nationalLabel: string,
): string {
  const primary =
    locale === "bn" ? ev.primary_district_name_bn : ev.primary_district_name_en;
  const affected = ev.affected_district_ids;
  if (!primary && affected.length === 0) return nationalLabel;
  const primaryLabel =
    primary ||
    (() => {
      const first = affected[0] ? getDistrictById(affected[0]) : undefined;
      return first ? (locale === "bn" ? first.name_bn : first.name_en) : nationalLabel;
    })();
  const extra = Math.max(
    0,
    affected.filter((id) => id !== ev.primary_district_id).length,
  );
  if (extra === 0) return primaryLabel;
  const fmtExtra =
    locale === "bn"
      ? new Intl.NumberFormat("bn-BD").format(extra)
      : String(extra);
  return `${primaryLabel} +${fmtExtra}`;
}

function EventLedgerCard({
  event,
  locale,
  referenceNowMs,
  isSpotlight = false,
}: {
  event: DevelopingEventSummary;
  locale: LanguageCode;
  referenceNowMs: number;
  isSpotlight?: boolean;
}) {
  const dict = getDictionary(locale);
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
  const summary = cleanDisplayText(
    locale === "bn"
      ? event.situation_summary_bn
      : event.situation_summary_en,
  );
  const fmtNum = (n: number) =>
    locale === "bn" ? new Intl.NumberFormat("bn-BD").format(n) : String(n);
  const districts = formatEventDistricts(event, locale, dict.nationalScope);

  return (
    <article
      className={`rounded-none border border-[var(--border-rule)] border-t-2 ${topBorderClass} bg-[var(--bg-surface)] p-5 space-y-3.5`}
    >
      {/* Heading-First: title before any badges or metadata */}
      <h3 className="font-editorial text-xl font-bold leading-snug text-[var(--ink-primary)]">
        <Link
          href={`/${locale}/events/${event.id}`}
          className="hover:text-[var(--brand-forest-accent)] hover:underline transition-colors"
        >
          {title}
        </Link>
      </h3>

      <div className="flex flex-wrap items-center gap-2 text-xs text-[var(--ink-secondary)]">
        {isSpotlight && (
          <span className="rounded-[var(--radius-xs)] bg-[var(--brand-forest)] px-2 py-0.5 font-bold text-[var(--rail-ink-primary)]">
            {dict.spotlightBadgeLabel}
          </span>
        )}

        <span
          className={`inline-flex items-center gap-1 rounded-[var(--radius-xs)] border px-2 py-0.5 font-bold ${tierPillClass}`}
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
          {dict.dayPrefix} {fmtNum(event.distinct_bst_days)} ·{" "}
          {fmtNum(event.cluster_count)} {dict.updatesCountSuffix}
        </span>

        <CorroborationBadge
          score={event.max_corroboration_index}
          locale={locale}
          size="sm"
          showLabel={false}
        />

        <span className="inline-flex items-center gap-1 font-medium text-[var(--ink-primary)]">
          <MapPin className="h-3 w-3 shrink-0 text-[var(--scope-local)]" aria-hidden="true" />
          <span>{districts}</span>
        </span>

        <time
          dateTime={event.last_development_at}
          title={formatDhakaDateTime(event.last_development_at, locale)}
          className="font-mono text-[11px] tabular-nums"
        >
          {formatRelativeDhakaTime(
            event.last_development_at,
            locale,
            referenceNowMs,
          )}
        </time>
      </div>

      {summary && (
        <AttributedSummary
          summary={summary}
          sources={event.sources}
          locale={locale}
          className="max-w-[68ch] text-[15px] leading-[1.75] text-[var(--ink-secondary)]"
        />
      )}

      <div className="flex flex-wrap items-center justify-between gap-3 border-t border-[var(--border-subtle)] pt-3 text-xs">
        <Link
          href={`/${locale}/events/${event.id}`}
          className="inline-flex items-center gap-1.5 font-bold text-[var(--brand-forest-accent)] hover:text-[var(--brand-forest)] hover:underline"
        >
          <span>{dict.openFullEventDossier}</span>
          <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
        </Link>

        <a
          href={buildEventMapDeepLink(event.id)}
          target="_blank"
          rel="noopener noreferrer"
          className="inline-flex items-center gap-1.5 font-bold text-[var(--ink-primary)] hover:text-[var(--brand-forest-accent)] hover:underline"
        >
          <span>{dict.trackOnMap}</span>
          <ExternalLink className="h-3 w-3" aria-hidden="true" />
        </a>
      </div>
    </article>
  );
}

export default async function DevelopingEventsLedgerPage({
  params,
  searchParams,
}: EventsLedgerPageProps) {
  const { locale: rawLocale } = await params;
  if (!isSupportedLocale(rawLocale)) {
    notFound();
  }
  const locale: LanguageCode = rawLocale;
  const dict = getDictionary(locale);
  const rawQuery = await searchParams;
  const rawTier = firstParam(rawQuery.tier);
  const tierFilter: DevelopingEventTier | undefined =
    rawTier === "crisis" || rawTier === "trending" ? rawTier : undefined;

  const switchHrefBn = buildLocaleEventsHref("bn", tierFilter);
  const switchHrefEn = buildLocaleEventsHref("en", tierFilter);

  const result = await fetchDevelopingEvents({
    includeRecent: true,
    limit: 50,
    tier: tierFilter,
  });
  const referenceNowMs = Date.now();
  const mapEventsUrl = `${getMapBaseUrl()}/?overlay=news`;

  const matchesTier = (ev: DevelopingEventSummary) =>
    !tierFilter || ev.sensitivity_tier === tierFilter;

  const spotlight =
    result.ok && result.data.spotlight_event && matchesTier(result.data.spotlight_event)
      ? result.data.spotlight_event
      : null;
  const activeOthers = result.ok
    ? result.data.other_active_events.filter(matchesTier)
    : [];
  const recentEvents = result.ok
    ? result.data.recent_events.filter(matchesTier)
    : [];
  const hasAnyEvents =
    Boolean(spotlight) || activeOthers.length > 0 || recentEvents.length > 0;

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
            href={mapEventsUrl}
            target="_blank"
            rel="noopener noreferrer"
            className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-3.5 py-1.5 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] transition-colors"
          >
            <span>{dict.openLiveMap}</span>
            <ExternalLink className="h-3.5 w-3.5" aria-hidden="true" />
          </a>
        </div>

        <header className="broadsheet-section-rule space-y-2">
          <h1 className="font-editorial text-2xl sm:text-3xl font-bold tracking-tight text-[var(--ink-primary)]">
            {dict.developingEventsTitle}
          </h1>
          <p className="max-w-[68ch] text-sm leading-[1.75] text-[var(--ink-secondary)]">
            {dict.developingEventsSubtitle}
          </p>
        </header>

        {/* Tier Filter Bar */}
        <nav
          aria-label={locale === "bn" ? "ঘটনার ধরন ফিল্টার" : "Event tier filter"}
          className="flex flex-wrap items-center gap-2"
        >
          <Link
            href={buildLocaleEventsHref(locale)}
            className={`rounded-[var(--radius-sm)] border px-3 py-1.5 text-xs font-bold transition-colors ${
              !tierFilter
                ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                : "border-[var(--border-rule)] bg-[var(--bg-surface)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
            }`}
          >
            {dict.filterTierAll}
          </Link>
          <Link
            href={buildLocaleEventsHref(locale, "crisis")}
            className={`rounded-[var(--radius-sm)] border px-3 py-1.5 text-xs font-bold transition-colors ${
              tierFilter === "crisis"
                ? "border-[var(--alert-hazard)] bg-[var(--alert-hazard)] text-white"
                : "border-[var(--border-rule)] bg-[var(--bg-surface)] text-[var(--alert-hazard-ink)] hover:border-[var(--alert-hazard)]"
            }`}
          >
            {dict.eventTierCrisis}
          </Link>
          <Link
            href={buildLocaleEventsHref(locale, "trending")}
            className={`rounded-[var(--radius-sm)] border px-3 py-1.5 text-xs font-bold transition-colors ${
              tierFilter === "trending"
                ? "border-[var(--scope-national)] bg-[var(--scope-national)] text-white"
                : "border-[var(--border-rule)] bg-[var(--bg-surface)] text-[var(--scope-national-ink)] hover:border-[var(--scope-national)]"
            }`}
          >
            {dict.eventTierTrending}
          </Link>
        </nav>

        {!result.ok ? (
          <div
            role="alert"
            className="rounded-none border border-[var(--alert-hazard)]/40 border-t-2 border-t-[var(--alert-hazard)] bg-[var(--alert-hazard-tint)] p-6 text-[var(--alert-hazard-ink)]"
          >
            <div className="flex items-start gap-3">
              <ServerOff className="mt-0.5 h-5 w-5 shrink-0" aria-hidden="true" />
              <div className="space-y-1.5">
                <h2 className="font-editorial text-lg font-bold">
                  {result.offline
                    ? dict.apiOfflineTitle
                    : dict.developingEventsTitle}
                </h2>
                <p className="max-w-[68ch] text-sm leading-[1.75] text-[var(--ink-primary)]">
                  {result.offline
                    ? dict.apiOfflineBody
                    : dict.eventsApiUnavailableBody}
                </p>
                <p className="font-mono text-xs pt-1">{result.message}</p>
              </div>
            </div>
          </div>
        ) : !hasAnyEvents ? (
          <div className="border border-dashed border-[var(--border-rule)] bg-[var(--bg-surface)] p-10 text-center space-y-2">
            <h2 className="font-editorial text-xl font-bold text-[var(--ink-primary)]">
              {dict.noDevelopingEventsTitle}
            </h2>
            <p className="mx-auto max-w-[68ch] text-sm leading-[1.75] text-[var(--ink-secondary)]">
              {dict.noDevelopingEventsBody}
            </p>
          </div>
        ) : (
          <div className="space-y-8">
            {spotlight && (
              <section className="space-y-3">
                <div className="broadsheet-section-rule">
                  <h2 className="font-editorial text-lg font-bold text-[var(--ink-primary)]">
                    {dict.spotlightBadgeLabel}
                  </h2>
                </div>
                <EventLedgerCard
                  event={spotlight}
                  locale={locale}
                  referenceNowMs={referenceNowMs}
                  isSpotlight
                />
              </section>
            )}

            {activeOthers.length > 0 && (
              <section className="space-y-3">
                <div className="broadsheet-section-rule">
                  <h2 className="font-editorial text-lg font-bold text-[var(--ink-primary)]">
                    {dict.activeTrackedSectionTitle}
                  </h2>
                </div>
                <div className="space-y-4">
                  {activeOthers.map((ev) => (
                    <EventLedgerCard
                      key={ev.id}
                      event={ev}
                      locale={locale}
                      referenceNowMs={referenceNowMs}
                    />
                  ))}
                </div>
              </section>
            )}

            {recentEvents.length > 0 && (
              <section className="space-y-3">
                <div className="broadsheet-section-rule">
                  <h2 className="font-editorial text-lg font-bold text-[var(--ink-primary)]">
                    {dict.recentArchivedSectionTitle}
                  </h2>
                </div>
                <div className="space-y-4">
                  {recentEvents.map((ev) => (
                    <EventLedgerCard
                      key={ev.id}
                      event={ev}
                      locale={locale}
                      referenceNowMs={referenceNowMs}
                    />
                  ))}
                </div>
              </section>
            )}
          </div>
        )}
      </div>
    </PortalShell>
  );
}
