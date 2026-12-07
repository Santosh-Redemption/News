import Link from "next/link";
import { notFound } from "next/navigation";
import {
  AlertTriangle,
  ChevronRight,
  ExternalLink,
  Map as MapIcon,
  MapPin,
  Plus,
  ServerOff,
  X,
} from "lucide-react";
import { FeedFilterBar } from "@/components/FeedFilterBar";
import { LocalNewsWidget } from "@/components/LocalNewsWidget";
import { PortalShell } from "@/components/PortalShell";
import { SourceTierBar } from "@/components/SourceTierBar";
import { StoryRow } from "@/components/StoryRow";
import { TrustScoreBadge } from "@/components/TrustScoreBadge";
import { ViewOnMapButton } from "@/components/ViewOnMapButton";
import { fetchClusters } from "@/lib/api";
import { cleanDisplayText } from "@/lib/editorialText";
import { DIVISIONS, getDistrictById, getDivisionById } from "@/lib/geo";
import {
  ALL_CATEGORIES,
  ALL_PRECISIONS,
  CATEGORY_LABELS,
  getDictionary,
  isSupportedLocale,
  PRECISION_LABELS,
} from "@/lib/i18n";
import { formatDhakaDateTime, getMapBaseUrl } from "@/lib/mapLink";
import type {
  LanguageCode,
  LocationPrecision,
  NewsCategory,
  NewsPinDetail,
} from "@/types/contract";
import type { ClusterSearchFilters } from "@/types/trace";

export const dynamic = "force-dynamic";

type RawSearchParams = Record<string, string | string[] | undefined>;

interface LocaleFeedPageProps {
  params: Promise<{ locale: string }>;
  searchParams: Promise<RawSearchParams>;
}

function firstParam(val: string | string[] | undefined): string | undefined {
  if (Array.isArray(val)) return val[0];
  return val;
}

function buildLocaleHref(
  targetLocale: LanguageCode,
  rawParams: RawSearchParams,
): string {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(rawParams)) {
    const val = firstParam(v);
    if (val) qs.set(k, val);
  }
  const str = qs.toString();
  return str ? `/${targetLocale}?${str}` : `/${targetLocale}`;
}

function buildWithoutParamHref(
  locale: LanguageCode,
  rawParams: RawSearchParams,
  keysToOmit: string[],
): string {
  const qs = new URLSearchParams();
  const omit = new Set(keysToOmit);
  for (const [k, v] of Object.entries(rawParams)) {
    const val = firstParam(v);
    if (val && !omit.has(k) && k !== "cursor") qs.set(k, val);
  }
  const str = qs.toString();
  return str ? `/${locale}?${str}` : `/${locale}`;
}

function buildNextCursorHref(
  locale: LanguageCode,
  rawParams: RawSearchParams,
  nextCursor: string,
): string {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(rawParams)) {
    const val = firstParam(v);
    if (val && k !== "cursor") qs.set(k, val);
  }
  qs.set("cursor", nextCursor);
  return `/${locale}?${qs.toString()}`;
}

function getSourceCount(item: NewsPinDetail): number {
  return (
    item.sources.length ||
    item.source_tier_breakdown.tier1_count +
      item.source_tier_breakdown.tier2_count +
      item.source_tier_breakdown.tier3_count
  );
}

function getLocationLabel(
  item: NewsPinDetail,
  locale: LanguageCode,
  nationalLabel: string,
): string {
  if (item.location_precision === "National") {
    return nationalLabel;
  }
  const locality =
    locale === "bn" ? item.locality_name_bn : item.locality_name_en;
  const upazila =
    locale === "bn" ? item.upazila_name_bn : item.upazila_name_en;
  const district =
    (locale === "bn" ? item.district_name_bn : item.district_name_en) ||
    PRECISION_LABELS[item.location_precision][locale];

  const parts = [locality, upazila, district].filter(
    (v, i, arr): v is string => Boolean(v) && arr.indexOf(v) === i,
  );
  return parts.join(", ");
}

function isBlindspotCandidate(item: NewsPinDetail): boolean {
  return (
    item.trust_score < 65 ||
    item.source_tier_breakdown.tier1_count === 0 ||
    item.source_tier_breakdown.unique_original_count <= 1
  );
}

function sortBlindspotFirst(items: NewsPinDetail[]): NewsPinDetail[] {
  return [...items].sort((a, b) => {
    const aBlind = isBlindspotCandidate(a) ? 0 : 1;
    const bBlind = isBlindspotCandidate(b) ? 0 : 1;
    if (aBlind !== bBlind) return aBlind - bBlind;
    if (
      a.source_tier_breakdown.tier1_count !== b.source_tier_breakdown.tier1_count
    ) {
      return (
        a.source_tier_breakdown.tier1_count - b.source_tier_breakdown.tier1_count
      );
    }
    return a.trust_score - b.trust_score;
  });
}

function BlindspotDoubleCircleIcon() {
  return (
    <svg
      width="24"
      height="16"
      viewBox="0 0 24 16"
      fill="none"
      aria-hidden="true"
      className="shrink-0"
    >
      <circle cx="8" cy="8" r="5.5" stroke="#b93224" strokeWidth="2.2" />
      <circle cx="16" cy="8" r="5.5" stroke="#165b9e" strokeWidth="2.2" />
    </svg>
  );
}

function ExploreTopicsRail({ locale }: { locale: LanguageCode }) {
  const dict = getDictionary(locale);

  return (
    <section className="space-y-3">
      <div className="broadsheet-section-rule">
        <h3 className="font-editorial text-base font-bold text-[var(--ink-primary)]">
          {dict.exploreTopicsDivisions}
        </h3>
      </div>

      <ul className="divide-y divide-[var(--border-subtle)] border-y border-[var(--border-rule)]">
        {ALL_CATEGORIES.slice(0, 6).map((cat) => {
          const label = CATEGORY_LABELS[cat][locale];
          const abbr = CATEGORY_LABELS[cat].en.slice(0, 2).toUpperCase();
          return (
            <li key={cat}>
              <Link
                href={`/${locale}?category=${cat}`}
                className="flex items-center justify-between gap-3 py-2.5 group"
              >
                <div className="flex items-center gap-3 min-w-0">
                  <span className="flex h-7 w-7 shrink-0 items-center justify-center rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface)] font-mono text-[10px] font-semibold tracking-wider text-[var(--tier-1-ink)] group-hover:border-[var(--brand-forest)]">
                    {abbr}
                  </span>
                  <span className="truncate text-sm font-medium text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline">
                    {label}
                  </span>
                </div>
                <span className="flex h-6 w-6 shrink-0 items-center justify-center rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface)] text-[var(--ink-secondary)] group-hover:border-[var(--brand-forest)] group-hover:bg-[var(--brand-forest)] group-hover:text-[var(--rail-ink-primary)] transition-colors">
                  <Plus className="h-3.5 w-3.5" aria-hidden="true" />
                </span>
              </Link>
            </li>
          );
        })}

        {DIVISIONS.slice(0, 4).map((div) => {
          const label = locale === "bn" ? div.name_bn : div.name_en;
          return (
            <li key={div.id}>
              <Link
                href={`/${locale}?division_id=${div.id}`}
                className="flex items-center justify-between gap-3 py-2.5 group"
              >
                <div className="flex items-center gap-3 min-w-0">
                  <span className="flex h-7 w-7 shrink-0 items-center justify-center rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface)] text-[var(--tier-3)] group-hover:border-[var(--brand-forest)]">
                    <MapPin className="h-3.5 w-3.5" aria-hidden="true" />
                  </span>
                  <span className="truncate text-sm font-medium text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline">
                    {label}
                  </span>
                </div>
                <span className="flex h-6 w-6 shrink-0 items-center justify-center rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface)] text-[var(--ink-secondary)] group-hover:border-[var(--brand-forest)] group-hover:bg-[var(--brand-forest)] group-hover:text-[var(--rail-ink-primary)] transition-colors">
                  <Plus className="h-3.5 w-3.5" aria-hidden="true" />
                </span>
              </Link>
            </li>
          );
        })}
      </ul>
    </section>
  );
}

export default async function LocaleFeedPage({
  params,
  searchParams,
}: LocaleFeedPageProps) {
  const { locale: rawLocale } = await params;
  if (!isSupportedLocale(rawLocale)) {
    notFound();
  }
  const locale: LanguageCode = rawLocale;
  const dict = getDictionary(locale);
  const rawQuery = await searchParams;

  const rawPrecision = firstParam(rawQuery.precision);
  const precision = ALL_PRECISIONS.includes(rawPrecision as LocationPrecision)
    ? (rawPrecision as LocationPrecision)
    : undefined;

  const rawCategory = firstParam(rawQuery.category);
  const category = ALL_CATEGORIES.includes(rawCategory as NewsCategory)
    ? (rawCategory as NewsCategory)
    : undefined;

  const rawMinTrust = firstParam(rawQuery.min_trust_score);
  const parsedMinTrust = rawMinTrust ? Number(rawMinTrust) : undefined;
  const minTrustScore =
    parsedMinTrust !== undefined && Number.isFinite(parsedMinTrust)
      ? parsedMinTrust
      : undefined;

  const rawView = firstParam(rawQuery.view);
  const activeView: "blindspot" | "local" | undefined =
    rawView === "blindspot" || rawView === "local" ? rawView : undefined;

  const filters: ClusterSearchFilters = {
    precision,
    date: firstParam(rawQuery.date),
    division_id: firstParam(rawQuery.division_id),
    district_id: firstParam(rawQuery.district_id),
    upazila_id: firstParam(rawQuery.upazila_id),
    category,
    min_trust_score: minTrustScore,
    travel_alerts_only: firstParam(rawQuery.travel_alerts_only) === "true",
    q: firstParam(rawQuery.q),
    cursor: firstParam(rawQuery.cursor),
    limit: 30,
  };

  const isDefaultBriefing =
    !activeView &&
    !filters.precision &&
    !filters.date &&
    !filters.division_id &&
    !filters.district_id &&
    !filters.upazila_id &&
    !filters.category &&
    filters.min_trust_score === undefined &&
    !filters.travel_alerts_only &&
    !filters.q &&
    !filters.cursor;

  const result = await fetchClusters(filters);

  const selectedDivision = getDivisionById(filters.division_id);
  const selectedDistrict = getDistrictById(filters.district_id);
  const switchHrefBn = buildLocaleHref("bn", rawQuery);
  const switchHrefEn = buildLocaleHref("en", rawQuery);
  const mapBaseUrl = getMapBaseUrl();

  /* Error / Offline state */
  if (!result.ok) {
    return (
      <PortalShell
        locale={locale}
        switchHrefBn={switchHrefBn}
        switchHrefEn={switchHrefEn}
      >
        <div className="space-y-6">
          {!isDefaultBriefing && (
            <FeedFilterBar
              locale={locale}
              initialFilters={filters}
              activeView={activeView}
            />
          )}
          <div
            role="alert"
            className="rounded-[var(--radius-sm)] border border-[var(--tier-3)]/40 bg-[var(--tier-3-tint)] p-6 text-[var(--tier-3-ink)]"
          >
            <div className="flex items-start gap-3">
              <ServerOff className="mt-0.5 h-5 w-5 shrink-0" aria-hidden="true" />
              <div className="space-y-1.5">
                <h1 className="font-editorial text-lg font-bold">
                  {dict.apiOfflineTitle}
                </h1>
                <p className="text-sm text-[var(--ink-primary)]">
                  {dict.apiOfflineBody}
                </p>
                <p className="font-mono text-xs pt-1">{result.message}</p>
              </div>
            </div>
          </div>
        </div>
      </PortalShell>
    );
  }

  /* Empty state */
  if (result.data.items.length === 0) {
    return (
      <PortalShell
        locale={locale}
        switchHrefBn={switchHrefBn}
        switchHrefEn={switchHrefEn}
      >
        <div className="space-y-6">
          {!isDefaultBriefing && (
            <FeedFilterBar
              locale={locale}
              initialFilters={filters}
              activeView={activeView}
            />
          )}
          <div className="rounded-[var(--radius-sm)] border border-dashed border-[var(--border-rule)] bg-[var(--bg-surface)] p-12 text-center space-y-3">
            <h1 className="font-editorial text-xl font-bold text-[var(--ink-primary)]">
              {dict.noResultsTitle}
            </h1>
            <p className="text-sm text-[var(--ink-secondary)] max-w-md mx-auto">
              {dict.noResultsBody}
            </p>
            {!isDefaultBriefing && (
              <div className="pt-2">
                <Link
                  href={`/${locale}`}
                  className="inline-flex items-center rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-4 py-2 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] transition-colors"
                >
                  {dict.resetFilters}
                </Link>
              </div>
            )}
          </div>
        </div>
      </PortalShell>
    );
  }

  /* ======================================================================== */
  /* FILTERED / SEARCH / BLINDSPOT / LOCAL VIEW                               */
  /* ======================================================================== */
  if (!isDefaultBriefing) {
    let displayItems = result.data.items;
    if (activeView === "blindspot") {
      const strict = displayItems.filter(isBlindspotCandidate);
      displayItems =
        strict.length > 0
          ? sortBlindspotFirst(strict)
          : sortBlindspotFirst(displayItems);
    } else if (activeView === "local") {
      const localized = displayItems.filter(
        (item) => item.location_precision !== "National",
      );
      if (localized.length > 0) {
        displayItems = localized;
      }
    }

    const viewHeading =
      activeView === "blindspot"
        ? dict.blindspotFeedHeading
        : activeView === "local"
          ? dict.localFeedHeading
          : filters.category
            ? CATEGORY_LABELS[filters.category][locale]
            : filters.precision
              ? PRECISION_LABELS[filters.precision][locale]
              : filters.travel_alerts_only
                ? dict.navTravelAlerts
                : dict.filteredFeedHeading;

    return (
      <PortalShell
        locale={locale}
        switchHrefBn={switchHrefBn}
        switchHrefEn={switchHrefEn}
      >
        <div className="space-y-6">
          <div className="broadsheet-section-rule flex flex-wrap items-baseline justify-between gap-2">
            <h1 className="font-editorial text-2xl sm:text-3xl font-bold tracking-tight text-[var(--ink-primary)]">
              {viewHeading}
            </h1>
            <span className="font-mono text-xs tabular-nums text-[var(--ink-secondary)]">
              {result.data.date} · {result.data.timezone}
            </span>
          </div>

          <FeedFilterBar
            locale={locale}
            initialFilters={filters}
            activeView={activeView}
          />

          {/* Active filter chips + Result count */}
          <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-[var(--ink-secondary)]">
            <div className="flex flex-wrap items-center gap-2">
              <span className="font-semibold text-[var(--ink-primary)]">
                {dict.resultsCount}:{" "}
                <span className="tabular-nums font-mono">{displayItems.length}</span>
                {result.data.total_count > displayItems.length && (
                  <span className="font-mono font-normal text-[var(--ink-secondary)]">
                    {" "}
                    / {result.data.total_count}
                  </span>
                )}
              </span>

              {activeView && (
                <Link
                  href={buildWithoutParamHref(locale, rawQuery, ["view"])}
                  className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-2.5 py-0.5 font-medium text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
                >
                  <span>
                    {activeView === "blindspot"
                      ? dict.navBlindspot
                      : dict.navLocal}
                  </span>
                  <X className="h-3 w-3" aria-hidden="true" />
                </Link>
              )}
              {selectedDivision && (
                <Link
                  href={buildWithoutParamHref(locale, rawQuery, [
                    "division_id",
                    "district_id",
                  ])}
                  className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--tier-1)]/35 bg-[var(--tier-1-tint)] px-2.5 py-0.5 font-medium text-[var(--tier-1-ink)] hover:border-[var(--tier-1)]"
                >
                  <span>
                    {locale === "bn"
                      ? selectedDivision.name_bn
                      : selectedDivision.name_en}
                  </span>
                  <X className="h-3 w-3" aria-hidden="true" />
                </Link>
              )}
              {selectedDistrict && (
                <Link
                  href={buildWithoutParamHref(locale, rawQuery, ["district_id"])}
                  className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--tier-1)]/35 bg-[var(--tier-1-tint)] px-2.5 py-0.5 font-medium text-[var(--tier-1-ink)] hover:border-[var(--tier-1)]"
                >
                  <span>
                    {locale === "bn"
                      ? selectedDistrict.name_bn
                      : selectedDistrict.name_en}
                  </span>
                  <X className="h-3 w-3" aria-hidden="true" />
                </Link>
              )}
              {filters.category && (
                <Link
                  href={buildWithoutParamHref(locale, rawQuery, ["category"])}
                  className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-2.5 py-0.5 font-medium text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
                >
                  <span>{CATEGORY_LABELS[filters.category][locale]}</span>
                  <X className="h-3 w-3" aria-hidden="true" />
                </Link>
              )}
              {filters.q && (
                <Link
                  href={buildWithoutParamHref(locale, rawQuery, ["q"])}
                  className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-2.5 py-0.5 font-medium text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
                >
                  <span>“{filters.q}”</span>
                  <X className="h-3 w-3" aria-hidden="true" />
                </Link>
              )}
            </div>
          </div>

          <div className="grid grid-cols-1 lg:grid-cols-12 gap-8">
            <div className="lg:col-span-8">
              <div className="border-t border-[var(--border-rule)]">
                {displayItems.map((item) => (
                  <StoryRow key={item.id} item={item} locale={locale} />
                ))}
              </div>

              {result.data.next_cursor && (
                <div className="pt-6 flex justify-center">
                  <Link
                    href={buildNextCursorHref(
                      locale,
                      rawQuery,
                      result.data.next_cursor,
                    )}
                    className="inline-flex items-center gap-2 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-5 py-2.5 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest)] hover:text-[var(--rail-ink-primary)] transition-colors"
                  >
                    <span>{dict.loadMoreStories}</span>
                    <ChevronRight className="h-4 w-4" aria-hidden="true" />
                  </Link>
                </div>
              )}
            </div>

            <aside className="lg:col-span-4 lg:border-l lg:border-[var(--border-rule)] lg:pl-6 space-y-6">
              <LocalNewsWidget
                locale={locale}
                selectedDistrictId={filters.district_id}
              />
              <ExploreTopicsRail locale={locale} />
            </aside>
          </div>
        </div>
      </PortalShell>
    );
  }

  /* ======================================================================== */
  /* DEFAULT BROADSHEET BRIEFING VIEW                                         */
  /* ======================================================================== */
  const items = result.data.items;
  const leadHero = items[0];
  const briefingLead = items[1] ?? items[0];
  const briefingLink2 = items[2];
  const briefingLink3 = items[3];
  const centerRows = items.slice(1, 5);
  const topNewsStack =
    items.length > 6 ? items.slice(5, 10) : items.slice(0, 4);

  const totalSourcesAgg = items.reduce(
    (sum, it) => sum + getSourceCount(it),
    0,
  );

  // Pick 2 Blindspot cards (prioritize low trust / zero Tier-1, distinct from leadHero and briefingLead when possible)
  const blindspotCandidates = items.filter(
    (i) => i.id !== leadHero.id && i.id !== briefingLead.id,
  );
  const blindspotPool = sortBlindspotFirst(
    blindspotCandidates.length >= 2
      ? blindspotCandidates
      : items.filter((i) => i.id !== leadHero.id),
  );
  const blindspotCard1 = blindspotPool[0] ?? leadHero;
  const blindspotCard2 = blindspotPool[1] ?? blindspotPool[0] ?? leadHero;
  const blindspotCards = [blindspotCard1, blindspotCard2].filter(Boolean);

  // Pick top 2 categories present in fetched clusters
  const catCounts = new Map<NewsCategory, number>();
  for (const it of items) {
    catCounts.set(it.category, (catCounts.get(it.category) ?? 0) + 1);
  }
  const topCategories = [...catCounts.entries()]
    .sort((a, b) => b[1] - a[1])
    .slice(0, 2)
    .map(([cat]) => cat);

  // Remaining stories for Latest News Stories feed
  const featuredIds = new Set<string>([
    leadHero.id,
    ...centerRows.map((i) => i.id),
  ]);
  const latestFeedItems =
    items.filter((i) => !featuredIds.has(i.id)).length > 0
      ? items.filter((i) => !featuredIds.has(i.id))
      : items;

  const leadHeadline = cleanDisplayText(
    locale === "bn" ? leadHero.headline_bn : leadHero.headline_en,
  );
  const leadSummary = cleanDisplayText(
    locale === "bn" ? leadHero.summary_bn : leadHero.summary_en,
  );
  const leadLocation = getLocationLabel(
    leadHero,
    locale,
    dict.nationalScope,
  );
  const briefingHeadline = cleanDisplayText(
    locale === "bn" ? briefingLead.headline_bn : briefingLead.headline_en,
  );
  const briefingSummary = cleanDisplayText(
    locale === "bn" ? briefingLead.summary_bn : briefingLead.summary_en,
  );

  return (
    <PortalShell
      locale={locale}
      switchHrefBn={switchHrefBn}
      switchHrefEn={switchHrefEn}
    >
      <div className="space-y-12">
        {/* 1) Above-the-Fold 12-Column Broadsheet Grid */}
        <section className="grid grid-cols-1 xl:grid-cols-12 gap-8 items-start">
          {/* Left/Center Main Column (xl:col-span-8): Lead Dispatch Plate + 4 Follow-on Rows */}
          <div className="xl:col-span-8">
            <article className="border border-[var(--border-rule)] border-t-2 border-t-[var(--border-strong)] bg-[var(--bg-surface)] p-5 sm:p-7 space-y-4">
              <Link
                href={`/${locale}/cluster/${leadHero.id}`}
                className="block group"
              >
                <h1 className="font-editorial text-2xl sm:text-[32px] font-bold leading-[1.2] tracking-[-0.015em] text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline transition-colors text-balance">
                  {leadHeadline}
                </h1>
              </Link>

              <p className="max-w-[68ch] text-[15px] leading-relaxed text-[var(--ink-secondary)] line-clamp-3">
                {leadSummary}
              </p>

              <SourceTierBar
                breakdown={leadHero.source_tier_breakdown}
                locale={locale}
                variant="hero"
              />

              <div className="flex flex-wrap items-center justify-between gap-3 border-t border-[var(--border-subtle)] pt-3.5 text-xs">
                <div className="flex flex-wrap items-center gap-2 text-[var(--ink-secondary)]">
                  <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] px-2 py-0.5 font-semibold text-[var(--ink-primary)]">
                    {CATEGORY_LABELS[leadHero.category][locale]}
                  </span>
                  <span className="font-medium text-[var(--ink-primary)]">
                    {leadLocation}
                  </span>
                  <TrustScoreBadge
                    score={leadHero.trust_score}
                    locale={locale}
                    size="sm"
                    showLabel={false}
                  />
                  {leadHero.is_travel_alert && (
                    <span className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--tier-3)]/35 bg-[var(--tier-3-tint)] px-2 py-0.5 font-bold text-[var(--tier-3-ink)]">
                      <AlertTriangle className="h-3 w-3" aria-hidden="true" />
                      <span>{dict.travelAlertBadge}</span>
                    </span>
                  )}
                  <span className="font-mono text-[11px] tabular-nums">
                    {formatDhakaDateTime(leadHero.event_time, locale)}
                  </span>
                </div>

                <ViewOnMapButton
                  cluster={leadHero}
                  locale={locale}
                  variant="outline"
                />
              </div>
            </article>

            {/* 4 Follow-on Broadsheet Rows */}
            <div className="mt-6 border-t border-[var(--border-rule)]">
              {centerRows.map((item) => (
                <StoryRow key={`center-${item.id}`} item={item} locale={locale} />
              ))}
            </div>
          </div>

          {/* Right Dossier Rail (xl:col-span-4): Daily Briefing + Blindspot Watch + Local News */}
          <aside className="xl:col-span-4 xl:border-l xl:border-[var(--border-rule)] xl:pl-7 space-y-7">
            {/* Daily Briefing Digest */}
            <section className="space-y-3">
              <div className="broadsheet-section-rule flex items-baseline justify-between gap-2">
                <h2 className="font-editorial text-lg font-bold text-[var(--ink-primary)]">
                  {dict.dailyBriefing}
                </h2>
                <span className="font-mono text-[11px] tabular-nums text-[var(--ink-secondary)]">
                  {result.data.date}
                </span>
              </div>

              <div className="font-mono text-[11.5px] font-medium text-[var(--ink-secondary)] tabular-nums">
                {result.data.total_count} {dict.storiesWord} ·{" "}
                {totalSourcesAgg} {dict.sourcesWord} · {dict.minRead}
              </div>

              <Link
                href={`/${locale}/cluster/${briefingLead.id}`}
                className="block group"
              >
                <h3 className="font-editorial text-[17px] font-bold leading-snug text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline transition-colors">
                  {briefingHeadline}
                </h3>
              </Link>

              <p className="text-[13.5px] leading-relaxed text-[var(--ink-secondary)] line-clamp-3">
                {briefingSummary}
              </p>

              {(briefingLink2 || briefingLink3) && (
                <p className="border-t border-[var(--border-subtle)] pt-2.5 text-xs leading-relaxed text-[var(--ink-primary)]">
                  <span className="font-bold text-[var(--brand-forest-accent)]">+ </span>
                  {briefingLink2 && (
                    <Link
                      href={`/${locale}/cluster/${briefingLink2.id}`}
                      className="underline decoration-[var(--border-rule)] hover:text-[var(--brand-forest-accent)] hover:decoration-[var(--brand-forest-accent)]"
                    >
                      {locale === "bn"
                        ? briefingLink2.headline_bn
                        : briefingLink2.headline_en}
                    </Link>
                  )}
                  {briefingLink2 && briefingLink3 && (
                    <span className="text-[var(--ink-secondary)]">; </span>
                  )}
                  {briefingLink3 && (
                    <Link
                      href={`/${locale}/cluster/${briefingLink3.id}`}
                      className="underline decoration-[var(--border-rule)] hover:text-[var(--brand-forest-accent)] hover:decoration-[var(--brand-forest-accent)]"
                    >
                      {locale === "bn"
                        ? briefingLink3.headline_bn
                        : briefingLink3.headline_en}
                    </Link>
                  )}
                  <span className="text-[var(--ink-secondary)]">; {dict.andMore}</span>
                </p>
              )}
            </section>

            {/* Blindspot Watch */}
            <section className="space-y-3.5">
              <div className="broadsheet-section-rule space-y-1">
                <div className="flex items-center gap-2">
                  <BlindspotDoubleCircleIcon />
                  <h2 className="font-editorial text-lg font-bold text-[var(--ink-primary)]">
                    {dict.blindspotTitle}
                  </h2>
                </div>
                <p className="text-xs leading-relaxed text-[var(--ink-secondary)]">
                  {dict.blindspotExplainer}
                </p>
              </div>

              <div className="space-y-3">
                {blindspotCards.map((card, idx) => {
                  const isVermilion = idx === 0;
                  const borderClass = isVermilion
                    ? "border-2 border-[var(--tier-3)]"
                    : "border-2 border-[var(--tier-1)]";
                  const cardHeadline =
                    locale === "bn" ? card.headline_bn : card.headline_en;
                  const sourcesNum = getSourceCount(card);

                  return (
                    <Link
                      key={`blindspot-${card.id}-${idx}`}
                      href={`/${locale}/cluster/${card.id}`}
                      className={`block rounded-[var(--radius-sm)] bg-[var(--bg-surface)] p-4 hover:bg-[var(--bg-surface-hover)] transition-colors space-y-2.5 group ${borderClass}`}
                    >
                      <h3 className="font-editorial text-[15px] font-bold leading-snug text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline line-clamp-3">
                        {cardHeadline}
                      </h3>

                      <div className="flex items-center justify-between gap-2">
                        <span
                          className={`rounded-[var(--radius-xs)] px-2 py-0.5 text-[10.5px] font-bold uppercase tracking-wider ${
                            isVermilion
                              ? "bg-[var(--tier-3-tint)] text-[var(--tier-3-ink)]"
                              : "bg-[var(--tier-1-tint)] text-[var(--tier-1-ink)]"
                          }`}
                        >
                          {dict.blindspotTag}
                        </span>
                        <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] px-2 py-0.5 font-mono text-[10.5px] font-semibold text-[var(--ink-primary)] tabular-nums">
                          {sourcesNum} {dict.sourcesWord}
                        </span>
                      </div>

                      <SourceTierBar
                        breakdown={card.source_tier_breakdown}
                        locale={locale}
                        variant="mini"
                        trustScore={card.trust_score}
                        sourceCount={sourcesNum}
                      />
                    </Link>
                  );
                })}
              </div>

              <Link
                href={`/${locale}?view=blindspot`}
                className="flex w-full items-center justify-center rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-4 py-2 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest)] hover:text-[var(--rail-ink-primary)] transition-colors"
              >
                {dict.viewBlindspotFeed}
              </Link>
            </section>

            <LocalNewsWidget locale={locale} />
          </aside>
        </section>

        {/* 2) 2 Dynamic Category Spotlight Sections */}
        {topCategories.map((cat, catIdx) => {
          const catItems = items.filter((i) => i.category === cat);
          const catLead = catItems[0];
          if (!catLead) return null;

          const catBlindPool = sortBlindspotFirst(
            catItems.filter((i) => i.id !== catLead.id),
          );
          const fallbackPool = sortBlindspotFirst(
            items.filter((i) => i.id !== catLead.id),
          );
          const spotCards = [
            catBlindPool[0] ?? fallbackPool[0],
            catBlindPool[1] ?? fallbackPool[1],
          ].filter(Boolean) as NewsPinDetail[];

          const catTitle = CATEGORY_LABELS[cat][locale];
          const catLeadHeadline = cleanDisplayText(
            locale === "bn" ? catLead.headline_bn : catLead.headline_en,
          );
          const catLeadSummary = cleanDisplayText(
            locale === "bn" ? catLead.summary_bn : catLead.summary_en,
          );
          const catLeadLocation = getLocationLabel(
            catLead,
            locale,
            dict.nationalScope,
          );

          return (
            <section key={`spotlight-${cat}`} className="space-y-6">
              <div className="broadsheet-section-rule flex items-baseline justify-between gap-4">
                <h2 className="font-editorial text-2xl sm:text-[26px] font-bold text-[var(--ink-primary)]">
                  {catTitle}
                </h2>
                <Link
                  href={`/${locale}?category=${cat}`}
                  className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-3.5 py-1.5 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest)] hover:text-[var(--rail-ink-primary)] transition-colors shrink-0"
                >
                  {dict.readMore}
                </Link>
              </div>

              <div className="grid grid-cols-1 lg:grid-cols-12 gap-8">
                {/* Left 6 cols: Category Lead Dispatch */}
                <div className="lg:col-span-6 space-y-3.5">
                  <Link
                    href={`/${locale}/cluster/${catLead.id}`}
                    className="block group"
                  >
                    <h3 className="font-editorial text-xl sm:text-2xl font-bold leading-snug text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline transition-colors">
                      {catLeadHeadline}
                    </h3>
                  </Link>

                  <p className="max-w-[65ch] text-sm leading-relaxed text-[var(--ink-secondary)] line-clamp-3">
                    {catLeadSummary}
                  </p>

                  <SourceTierBar
                    breakdown={catLead.source_tier_breakdown}
                    locale={locale}
                    variant="hero"
                  />

                  <div className="flex flex-wrap items-center gap-2.5 text-xs text-[var(--ink-secondary)] pt-1">
                    <span className="font-semibold text-[var(--ink-primary)]">
                      {catLeadLocation}
                    </span>
                    <span aria-hidden="true">·</span>
                    <span className="font-mono text-[11px] tabular-nums">
                      {formatDhakaDateTime(catLead.event_time, locale)}
                    </span>
                    <TrustScoreBadge
                      score={catLead.trust_score}
                      locale={locale}
                      size="sm"
                      showLabel={false}
                    />
                  </div>
                </div>

                {/* Right 6 cols: Category Blindspots (hairline-divided, zero nested cards) */}
                <div className="lg:col-span-6 lg:border-l lg:border-[var(--border-rule)] lg:pl-7 space-y-4">
                  <h3 className="text-xs font-bold uppercase tracking-wider text-[var(--ink-secondary)]">
                    {catTitle} · {dict.blindspotsSuffix}
                  </h3>

                  <div className="divide-y divide-[var(--border-rule)] border-y border-[var(--border-rule)]">
                    {spotCards.map((sc, sIdx) => {
                      const scHeadline =
                        locale === "bn" ? sc.headline_bn : sc.headline_en;
                      const scLocation = getLocationLabel(
                        sc,
                        locale,
                        dict.nationalScope,
                      );
                      return (
                        <Link
                          key={`cat-spot-${cat}-${sc.id}-${sIdx}`}
                          href={`/${locale}/cluster/${sc.id}`}
                          className="block py-3.5 space-y-2 group hover:bg-[var(--bg-surface-hover)]/60 -mx-2 px-2 rounded-[var(--radius-xs)] transition-colors"
                        >
                          <h4 className="font-editorial text-[16px] font-bold leading-snug text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline">
                            {scHeadline}
                          </h4>
                          <div className="flex flex-wrap items-center gap-2 text-[11.5px]">
                            <span className="rounded-[var(--radius-xs)] bg-[var(--tier-3-tint)] px-2 py-0.5 font-bold text-[var(--tier-3-ink)]">
                              {dict.blindspotTag} · {Math.round(sc.trust_score)}%
                            </span>
                            <span className="text-[var(--ink-secondary)]">
                              {scLocation}
                            </span>
                          </div>
                          <SourceTierBar
                            breakdown={sc.source_tier_breakdown}
                            locale={locale}
                            variant="mini"
                            sourceCount={getSourceCount(sc)}
                          />
                        </Link>
                      );
                    })}
                  </div>
                </div>
              </div>

              {/* Single Live Map & Verification Watch Callout Banner after first spotlight */}
              {catIdx === 0 && (
                <div className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-5 flex flex-col sm:flex-row sm:items-center justify-between gap-4">
                  <div className="space-y-1">
                    <div className="flex items-center gap-2 font-editorial text-base font-bold text-[var(--ink-primary)]">
                      <MapIcon className="h-4 w-4 text-[var(--brand-forest)]" aria-hidden="true" />
                      <span>{dict.mapWatchTitle}</span>
                    </div>
                    <p className="max-w-[68ch] text-xs leading-relaxed text-[var(--ink-secondary)]">
                      {dict.mapWatchBody}
                    </p>
                  </div>
                  <a
                    href={`${mapBaseUrl}/?overlay=news`}
                    target="_blank"
                    rel="noopener noreferrer"
                    className="inline-flex shrink-0 items-center gap-1.5 rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-4 py-2 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] transition-colors"
                  >
                    <span>{dict.exploreMap}</span>
                    <ExternalLink className="h-3.5 w-3.5" aria-hidden="true" />
                  </a>
                </div>
              )}
            </section>
          );
        })}

        {/* 3) Latest News Stories + Top Stories & Explore Rail */}
        <section className="grid grid-cols-1 lg:grid-cols-12 gap-8">
          <div className="lg:col-span-8 space-y-4">
            <div className="broadsheet-section-rule">
              <h2 className="font-editorial text-2xl font-bold text-[var(--ink-primary)]">
                {dict.latestNewsStories}
              </h2>
            </div>

            <div className="border-t border-[var(--border-rule)]">
              {latestFeedItems.map((item) => (
                <StoryRow key={`latest-${item.id}`} item={item} locale={locale} />
              ))}
            </div>

            {result.data.next_cursor && (
              <div className="pt-4 flex justify-center">
                <Link
                  href={buildNextCursorHref(
                    locale,
                    rawQuery,
                    result.data.next_cursor,
                  )}
                  className="inline-flex items-center gap-2 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-6 py-2.5 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest)] hover:text-[var(--rail-ink-primary)] transition-colors"
                >
                  <span>{dict.loadMoreStories}</span>
                  <ChevronRight className="h-4 w-4" aria-hidden="true" />
                </Link>
              </div>
            )}
          </div>

          <aside className="lg:col-span-4 lg:border-l lg:border-[var(--border-rule)] lg:pl-7 space-y-8">
            <section className="space-y-2">
              <div className="broadsheet-section-rule">
                <h2 className="font-editorial text-lg font-bold text-[var(--ink-primary)]">
                  {dict.topNewsStories}
                </h2>
              </div>
              <div className="border-t border-[var(--border-rule)]">
                {topNewsStack.map((item) => (
                  <StoryRow
                    key={`top-${item.id}`}
                    item={item}
                    locale={locale}
                    compact
                  />
                ))}
              </div>
            </section>

            <ExploreTopicsRail locale={locale} />
          </aside>
        </section>
      </div>
    </PortalShell>
  );
}
