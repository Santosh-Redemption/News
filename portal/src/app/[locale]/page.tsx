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
} from "lucide-react";
import { FeedFilterBar } from "@/components/FeedFilterBar";
import { LocalNewsWidget } from "@/components/LocalNewsWidget";
import { PortalShell } from "@/components/PortalShell";
import { SourceTierBar } from "@/components/SourceTierBar";
import { StoryRow } from "@/components/StoryRow";
import { StoryThumbnail } from "@/components/StoryThumbnail";
import { fetchClusters } from "@/lib/api";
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

function getDistrictLabel(
  item: NewsPinDetail,
  locale: LanguageCode,
  nationalLabel: string,
): string {
  if (item.location_precision === "National") {
    return nationalLabel;
  }
  return (
    (locale === "bn" ? item.district_name_bn : item.district_name_en) ||
    PRECISION_LABELS[item.location_precision][locale]
  );
}

function getLeadOutlet(
  item: NewsPinDetail,
  locale: LanguageCode,
): string | null {
  if (!item.sources[0]) return null;
  return locale === "bn"
    ? item.sources[0].outlet_name_bn
    : item.sources[0].outlet_name_en;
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
    if (a.source_tier_breakdown.tier1_count !== b.source_tier_breakdown.tier1_count) {
      return a.source_tier_breakdown.tier1_count - b.source_tier_breakdown.tier1_count;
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
      <circle cx="8" cy="8" r="6" stroke="#e2573c" strokeWidth="2.2" />
      <circle cx="16" cy="8" r="6" stroke="#2f8be6" strokeWidth="2.2" />
    </svg>
  );
}

function ExploreTopicsRail({ locale }: { locale: LanguageCode }) {
  const dict = getDictionary(locale);

  return (
    <section className="space-y-4">
      <h3 className="text-base font-bold tracking-tight text-[#f5f6f8]">
        {dict.exploreTopicsDivisions}
      </h3>

      <ul className="divide-y divide-[#24262b] border-y border-[#24262b]">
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
                  <span className="flex h-8 w-8 shrink-0 items-center justify-center rounded-full bg-[#1b1c20] border border-[#2d3038] text-[10px] font-black tracking-wider text-[#2f8be6] group-hover:border-[#2f8be6]">
                    {abbr}
                  </span>
                  <span className="truncate text-sm font-medium text-[#d5d8df] group-hover:text-white">
                    {label}
                  </span>
                </div>
                <span className="flex h-6 w-6 shrink-0 items-center justify-center rounded-full border border-[#2d3038] bg-[#18191c] text-[#9aa0aa] group-hover:border-[#f5f6f8] group-hover:text-white">
                  <Plus className="h-3.5 w-3.5" />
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
                  <span className="flex h-8 w-8 shrink-0 items-center justify-center rounded-full bg-[#1b1c20] border border-[#2d3038] text-[10px] font-bold text-[#e2573c] group-hover:border-[#e2573c]">
                    <MapPin className="h-3.5 w-3.5" />
                  </span>
                  <span className="truncate text-sm font-medium text-[#d5d8df] group-hover:text-white">
                    {label}
                  </span>
                </div>
                <span className="flex h-6 w-6 shrink-0 items-center justify-center rounded-full border border-[#2d3038] bg-[#18191c] text-[#9aa0aa] group-hover:border-[#f5f6f8] group-hover:text-white">
                  <Plus className="h-3.5 w-3.5" />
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
          <div className="rounded-xl border border-[#e2573c]/40 bg-[#e2573c]/10 p-6 text-[#f5f6f8]">
            <div className="flex items-start gap-3">
              <ServerOff className="mt-0.5 h-5 w-5 shrink-0 text-[#ff8770]" />
              <div className="space-y-1">
                <h2 className="text-base font-bold">{dict.apiOfflineTitle}</h2>
                <p className="text-sm text-[#d5d8df]">{dict.apiOfflineBody}</p>
                <p className="font-mono text-xs text-[#ff8770] pt-1">
                  {result.message}
                </p>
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
          <div className="rounded-xl border border-dashed border-[#2d3038] bg-[#18191c] p-12 text-center space-y-3">
            <h2 className="text-lg font-bold text-[#f5f6f8]">
              {dict.noResultsTitle}
            </h2>
            <p className="text-sm text-[#9aa0aa] max-w-md mx-auto">
              {dict.noResultsBody}
            </p>
            {!isDefaultBriefing && (
              <div className="pt-2">
                <Link
                  href={`/${locale}`}
                  className="inline-flex items-center rounded-full border border-[#2d3038] bg-[#222429] px-4 py-2 text-xs font-semibold text-[#f5f6f8] hover:bg-[#2a2d35]"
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
          <div className="flex flex-wrap items-baseline justify-between gap-2">
            <h1 className="font-editorial text-2xl sm:text-3xl font-bold tracking-tight text-[#f5f6f8]">
              {viewHeading}
            </h1>
            <span className="text-xs tabular-nums text-[#9aa0aa]">
              {result.data.date} · {result.data.timezone}
            </span>
          </div>

          <FeedFilterBar
            locale={locale}
            initialFilters={filters}
            activeView={activeView}
          />

          {/* Active filter pills + Result count */}
          <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-[#9aa0aa]">
            <div className="flex flex-wrap items-center gap-2">
              <span className="font-semibold text-[#f5f6f8]">
                {dict.resultsCount}:{" "}
                <span className="tabular-nums">{displayItems.length}</span>
                {result.data.total_count > displayItems.length && (
                  <span className="text-[#9aa0aa] font-normal">
                    {" "}
                    / {result.data.total_count}
                  </span>
                )}
              </span>

              {activeView && (
                <span className="rounded-full bg-[#222429] border border-[#2d3038] px-2.5 py-0.5 font-medium text-[#f5f6f8]">
                  {activeView === "blindspot"
                    ? dict.navBlindspot
                    : dict.navLocal}
                </span>
              )}
              {selectedDivision && (
                <span className="rounded-full bg-[#2f8be6]/15 border border-[#2f8be6]/35 px-2.5 py-0.5 font-medium text-[#8cc4ff]">
                  {locale === "bn"
                    ? selectedDivision.name_bn
                    : selectedDivision.name_en}
                </span>
              )}
              {selectedDistrict && (
                <span className="rounded-full bg-[#2f8be6]/15 border border-[#2f8be6]/35 px-2.5 py-0.5 font-medium text-[#8cc4ff]">
                  {locale === "bn"
                    ? selectedDistrict.name_bn
                    : selectedDistrict.name_en}
                </span>
              )}
              {filters.q && (
                <span className="rounded-full bg-[#222429] border border-[#2d3038] px-2.5 py-0.5 font-medium text-[#d5d8df]">
                  “{filters.q}”
                </span>
              )}
            </div>
          </div>

          <div className="grid grid-cols-1 lg:grid-cols-12 gap-8">
            <div className="lg:col-span-8">
              <div className="border-t border-[#24262b]">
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
                    className="inline-flex items-center gap-2 rounded-full border border-[#2d3038] bg-[#18191c] px-5 py-2.5 text-xs font-bold text-[#f5f6f8] hover:border-[#4b5160] hover:bg-[#222429] transition-colors"
                  >
                    <span>{dict.loadMoreStories}</span>
                    <ChevronRight className="h-4 w-4" />
                  </Link>
                </div>
              )}
            </div>

            <aside className="lg:col-span-4 lg:border-l lg:border-[#24262b] lg:pl-6 space-y-6">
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
  /* DEFAULT BRIEFING VIEW                                                    */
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

  // Pick 2 Blindspot cards (prioritize low trust / zero Tier-1, distinct from leadHero if possible)
  const blindspotPool = sortBlindspotFirst(
    items.filter((i) => i.id !== leadHero.id),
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

  const leadHeadline =
    locale === "bn" ? leadHero.headline_bn : leadHero.headline_en;
  const leadDistrict = getDistrictLabel(
    leadHero,
    locale,
    dict.nationalScope,
  );
  const briefingHeadline =
    locale === "bn" ? briefingLead.headline_bn : briefingLead.headline_en;
  const briefingSummary =
    locale === "bn" ? briefingLead.summary_bn : briefingLead.summary_en;

  return (
    <PortalShell
      locale={locale}
      switchHrefBn={switchHrefBn}
      switchHrefEn={switchHrefEn}
    >
      <div className="space-y-10">
        {/* 1) 3-Column Above-the-Fold Grid */}
        <section className="grid grid-cols-1 xl:grid-cols-12 gap-6 items-start">
          {/* Left Column (xl:col-span-3): Daily Briefing + Top News Stories */}
          <div className="xl:col-span-3 space-y-6 order-2 xl:order-1">
            <div className="rounded-xl border border-[#26282e] bg-[#1b1c20] overflow-hidden">
              <div className="p-4 pb-3 border-b border-[#24262b] flex items-center justify-between">
                <h2 className="text-sm font-black uppercase tracking-wider text-[#f5f6f8]">
                  {dict.dailyBriefing}
                </h2>
                <span className="text-[11px] tabular-nums text-[#9aa0aa]">
                  {result.data.date}
                </span>
              </div>

              <Link
                href={`/${locale}/cluster/${briefingLead.id}`}
                className="block relative h-32 w-full border-b border-[#24262b]"
              >
                <StoryThumbnail
                  id={briefingLead.id}
                  category={briefingLead.category}
                  locationPrecision={briefingLead.location_precision}
                  districtId={briefingLead.district_id}
                  districtName={getDistrictLabel(
                    briefingLead,
                    locale,
                    dict.nationalScope,
                  )}
                  leadOutlet={getLeadOutlet(briefingLead, locale)}
                  isTravelAlert={briefingLead.is_travel_alert}
                  locale={locale}
                  variant="briefing"
                  className="h-full w-full"
                />
              </Link>

              <div className="p-4 space-y-2.5">
                <div className="text-[11px] font-medium text-[#9aa0aa] tabular-nums">
                  {result.data.total_count} {dict.storiesWord} ·{" "}
                  {totalSourcesAgg} {dict.sourcesWord} · {dict.minRead}
                </div>

                <Link
                  href={`/${locale}/cluster/${briefingLead.id}`}
                  className="block group"
                >
                  <h3 className="font-editorial text-[16px] font-bold leading-snug text-[#f5f6f8] group-hover:text-[#66b0ff] transition-colors">
                    {briefingHeadline}
                  </h3>
                </Link>

                <p className="text-xs leading-relaxed text-[#9aa0aa] line-clamp-3">
                  {briefingSummary}
                </p>

                {(briefingLink2 || briefingLink3) && (
                  <p className="pt-1 text-xs leading-relaxed text-[#d5d8df]">
                    <span className="font-bold text-[#9aa0aa]">+ </span>
                    {briefingLink2 && (
                      <Link
                        href={`/${locale}/cluster/${briefingLink2.id}`}
                        className="underline decoration-[#5e6470] underline-offset-2 hover:text-[#66b0ff]"
                      >
                        {locale === "bn"
                          ? briefingLink2.headline_bn
                          : briefingLink2.headline_en}
                      </Link>
                    )}
                    {briefingLink2 && briefingLink3 && (
                      <span className="text-[#9aa0aa]">; </span>
                    )}
                    {briefingLink3 && (
                      <Link
                        href={`/${locale}/cluster/${briefingLink3.id}`}
                        className="underline decoration-[#5e6470] underline-offset-2 hover:text-[#66b0ff]"
                      >
                        {locale === "bn"
                          ? briefingLink3.headline_bn
                          : briefingLink3.headline_en}
                      </Link>
                    )}
                    <span className="text-[#9aa0aa]">; {dict.andMore}</span>
                  </p>
                )}
              </div>
            </div>

            {/* Top News Stories compact stack */}
            <div className="space-y-1">
              <div className="flex items-center justify-between pb-2 border-b border-[#24262b]">
                <h2 className="text-sm font-black uppercase tracking-wider text-[#f5f6f8]">
                  {dict.topNewsStories}
                </h2>
              </div>
              <div>
                {topNewsStack.map((item) => (
                  <StoryRow
                    key={`top-${item.id}`}
                    item={item}
                    locale={locale}
                    compact
                  />
                ))}
              </div>
            </div>
          </div>

          {/* Center Column (xl:col-span-6): Giant Lead Hero + StoryRows */}
          <div className="xl:col-span-6 space-y-2 order-1 xl:order-2">
            <article className="group relative aspect-[16/10] w-full overflow-hidden rounded-xl border border-[#26282e] bg-[#18191c]">
              <StoryThumbnail
                id={leadHero.id}
                category={leadHero.category}
                locationPrecision={leadHero.location_precision}
                districtId={leadHero.district_id}
                districtName={leadDistrict}
                leadOutlet={getLeadOutlet(leadHero, locale)}
                isTravelAlert={leadHero.is_travel_alert}
                locale={locale}
                variant="hero"
                className="h-full w-full"
              />

              <div className="absolute inset-0 bg-gradient-to-t from-[#111214] via-[#111214]/75 to-transparent" />

              <div className="absolute inset-x-0 bottom-0 p-4 sm:p-6 space-y-3">
                <div className="flex flex-wrap items-center gap-2 text-[11px] font-semibold">
                  <span className="rounded-full bg-[#222429]/90 border border-[#323642] px-2.5 py-0.5 text-[#f5f6f8]">
                    {CATEGORY_LABELS[leadHero.category][locale]}
                  </span>
                  <span className="rounded-full bg-[#141518]/90 border border-[#2d3038] px-2.5 py-0.5 text-[#d5d8df]">
                    {leadDistrict}
                  </span>
                  {leadHero.is_travel_alert && (
                    <span className="inline-flex items-center gap-1 rounded-full bg-[#e2573c] px-2.5 py-0.5 text-[#111214] font-bold">
                      <AlertTriangle className="h-3 w-3" />
                      <span>{dict.travelAlertBadge}</span>
                    </span>
                  )}
                  <span className="text-[#9aa0aa] tabular-nums ml-auto">
                    {formatDhakaDateTime(leadHero.event_time, locale)}
                  </span>
                </div>

                <Link href={`/${locale}/cluster/${leadHero.id}`} className="block">
                  <h1 className="font-editorial text-xl sm:text-[26px] font-bold leading-tight text-[#f5f6f8] group-hover:text-[#66b0ff] transition-colors">
                    {leadHeadline}
                  </h1>
                </Link>

                <SourceTierBar
                  breakdown={leadHero.source_tier_breakdown}
                  locale={locale}
                  variant="hero"
                />
              </div>
            </article>

            {/* 3-4 StoryRow items directly underneath */}
            <div className="pt-1">
              {centerRows.map((item) => (
                <StoryRow key={`center-${item.id}`} item={item} locale={locale} />
              ))}
            </div>
          </div>

          {/* Right Column (xl:col-span-3): BLINDSPOT + Daily Local News */}
          <div className="xl:col-span-3 space-y-5 order-3">
            <section className="rounded-xl border border-[#26282e] bg-[#18191c] p-4 space-y-3.5">
              <div className="space-y-1">
                <div className="flex items-center gap-2">
                  <BlindspotDoubleCircleIcon />
                  <h2 className="text-base font-black tracking-[0.06em] uppercase text-[#f5f6f8]">
                    {dict.blindspotTitle}
                  </h2>
                </div>
                <p className="text-xs leading-relaxed text-[#9aa0aa]">
                  {dict.blindspotExplainer}
                </p>
              </div>

              <div className="space-y-3">
                {blindspotCards.map((card, idx) => {
                  const isCoral = idx === 0;
                  const borderClass = isCoral
                    ? "border-[3px] border-[#e2573c]"
                    : "border-[3px] border-[#2f8be6]";
                  const cardHeadline =
                    locale === "bn" ? card.headline_bn : card.headline_en;
                  const sourcesNum = getSourceCount(card);

                  return (
                    <Link
                      key={`blindspot-${card.id}-${idx}`}
                      href={`/${locale}/cluster/${card.id}`}
                      className={`block rounded-xl bg-[#1b1c20] p-3.5 hover:bg-[#222429] transition-colors space-y-2.5 ${borderClass}`}
                    >
                      <div className="flex items-center justify-between gap-2">
                        <span
                          className={`rounded-full px-2 py-0.5 text-[10px] font-bold uppercase tracking-wider ${
                            isCoral
                              ? "bg-[#e2573c]/20 text-[#ff8770]"
                              : "bg-[#2f8be6]/20 text-[#66b0ff]"
                          }`}
                        >
                          {dict.blindspotTag}
                        </span>
                        <span className="rounded-full bg-[#f0f1f4] px-2.5 py-0.5 text-[10.5px] font-bold text-[#111214] tabular-nums">
                          {sourcesNum} {dict.sourcesWord}
                        </span>
                      </div>

                      <h3 className="text-sm font-bold leading-snug text-[#f5f6f8] line-clamp-3">
                        {cardHeadline}
                      </h3>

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
                className="flex w-full items-center justify-center rounded-full border border-[#323642] bg-[#141518] px-4 py-2 text-xs font-bold text-[#f5f6f8] hover:border-[#f5f6f8] hover:bg-[#222429] transition-colors"
              >
                {dict.viewBlindspotFeed}
              </Link>
            </section>

            <LocalNewsWidget locale={locale} />
          </div>
        </section>

        {/* 2) 2 Dynamic Category Spotlight Sections */}
        {topCategories.map((cat) => {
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
          const catLeadHeadline =
            locale === "bn" ? catLead.headline_bn : catLead.headline_en;
          const catLeadSummary =
            locale === "bn" ? catLead.summary_bn : catLead.summary_en;
          const catLeadDistrict = getDistrictLabel(
            catLead,
            locale,
            dict.nationalScope,
          );

          return (
            <section
              key={`spotlight-${cat}`}
              className="border-t border-[#26282e] pt-8 space-y-5"
            >
              <div className="flex items-center justify-between gap-4">
                <h2 className="font-editorial text-2xl sm:text-[26px] font-bold text-[#f5f6f8]">
                  {catTitle}
                </h2>
                <Link
                  href={`/${locale}?category=${cat}`}
                  className="rounded-full border border-[#323642] bg-transparent px-4 py-1.5 text-xs font-bold text-[#f5f6f8] hover:border-[#f5f6f8] hover:bg-[#1b1c20] transition-colors"
                >
                  {dict.readMore}
                </Link>
              </div>

              <div className="grid grid-cols-1 lg:grid-cols-12 gap-6">
                {/* Left 6 cols: Latest {Category} News */}
                <div className="lg:col-span-6 space-y-3">
                  <div className="text-xs font-bold uppercase tracking-wider text-[#9aa0aa]">
                    {dict.latestPrefix} {catTitle} {dict.newsSuffix}
                  </div>

                  <Link
                    href={`/${locale}/cluster/${catLead.id}`}
                    className="block group space-y-3"
                  >
                    <div className="aspect-[16/9] w-full overflow-hidden rounded-xl border border-[#26282e]">
                      <StoryThumbnail
                        id={catLead.id}
                        category={catLead.category}
                        locationPrecision={catLead.location_precision}
                        districtId={catLead.district_id}
                        districtName={catLeadDistrict}
                        leadOutlet={getLeadOutlet(catLead, locale)}
                        isTravelAlert={catLead.is_travel_alert}
                        locale={locale}
                        variant="card"
                        className="h-full w-full"
                      />
                    </div>

                    <SourceTierBar
                      breakdown={catLead.source_tier_breakdown}
                      locale={locale}
                      variant="hero"
                    />

                    <h3 className="font-editorial text-2xl sm:text-[26px] font-bold leading-tight text-[#f5f6f8] group-hover:text-[#66b0ff] transition-colors">
                      {catLeadHeadline}
                    </h3>
                  </Link>

                  <p className="text-sm leading-relaxed text-[#9aa0aa] line-clamp-2">
                    {catLeadSummary}
                  </p>
                </div>

                {/* Right 6 cols: {Category} Blindspots + Live Map & Verification Watch */}
                <div className="lg:col-span-6 lg:border-l lg:border-[#24262b] lg:pl-6 space-y-5">
                  <div className="space-y-3">
                    <div className="text-xs font-bold uppercase tracking-wider text-[#9aa0aa]">
                      {catTitle} {dict.blindspotsSuffix}
                    </div>

                    <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
                      {spotCards.map((sc, sIdx) => {
                        const scHeadline =
                          locale === "bn" ? sc.headline_bn : sc.headline_en;
                        const scDistrict = getDistrictLabel(
                          sc,
                          locale,
                          dict.nationalScope,
                        );
                        return (
                          <Link
                            key={`cat-spot-${cat}-${sc.id}-${sIdx}`}
                            href={`/${locale}/cluster/${sc.id}`}
                            className="group rounded-xl border border-[#26282e] bg-[#1b1c20] overflow-hidden hover:border-[#3c404b] transition-colors flex flex-col"
                          >
                            <div className="h-28 w-full border-b border-[#24262b]">
                              <StoryThumbnail
                                id={sc.id}
                                category={sc.category}
                                locationPrecision={sc.location_precision}
                                districtId={sc.district_id}
                                districtName={scDistrict}
                                leadOutlet={getLeadOutlet(sc, locale)}
                                isTravelAlert={sc.is_travel_alert}
                                locale={locale}
                                variant="card"
                                className="h-full w-full"
                              />
                            </div>
                            <div className="p-3.5 flex-1 flex flex-col justify-between space-y-2.5">
                              <div className="space-y-1.5">
                                <span className="inline-block rounded-full bg-[#e2573c]/15 px-2 py-0.5 text-[10px] font-bold text-[#ff8770]">
                                  {dict.blindspotTag} · {Math.round(sc.trust_score)}%
                                </span>
                                <h4 className="text-sm font-bold leading-snug text-[#f5f6f8] group-hover:text-[#66b0ff] line-clamp-3">
                                  {scHeadline}
                                </h4>
                              </div>
                              <SourceTierBar
                                breakdown={sc.source_tier_breakdown}
                                locale={locale}
                                variant="mini"
                                sourceCount={getSourceCount(sc)}
                              />
                            </div>
                          </Link>
                        );
                      })}
                    </div>
                  </div>

                  {/* Live Map & Verification Watch callout card */}
                  <div className="rounded-xl border border-[#26282e] bg-[#1c1d21] p-4 sm:p-5 flex flex-col sm:flex-row sm:items-center justify-between gap-4">
                    <div className="space-y-1">
                      <div className="flex items-center gap-2 text-sm font-bold text-[#f5f6f8]">
                        <MapIcon className="h-4 w-4 text-[#2f8be6]" />
                        <span>{dict.mapWatchTitle}</span>
                      </div>
                      <p className="text-xs leading-relaxed text-[#9aa0aa]">
                        {dict.mapWatchBody}
                      </p>
                    </div>
                    <a
                      href={`${mapBaseUrl}/?overlay=news`}
                      target="_blank"
                      rel="noopener noreferrer"
                      className="inline-flex shrink-0 items-center gap-1.5 rounded-full bg-[#eceae4] px-4 py-2 text-xs font-bold text-[#111214] hover:bg-white transition-colors"
                    >
                      <span>{dict.exploreMap}</span>
                      <ExternalLink className="h-3 w-3" />
                    </a>
                  </div>
                </div>
              </div>
            </section>
          );
        })}

        {/* 3) Latest News Stories + Explore Topics & Divisions Rail */}
        <section className="border-t border-[#26282e] pt-8 grid grid-cols-1 lg:grid-cols-12 gap-8">
          <div className="lg:col-span-8 space-y-2">
            <h2 className="font-editorial text-2xl font-bold text-[#f5f6f8] pb-2">
              {dict.latestNewsStories}
            </h2>

            <div className="border-t border-[#24262b]">
              {latestFeedItems.map((item) => (
                <StoryRow key={`latest-${item.id}`} item={item} locale={locale} />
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
                  className="inline-flex items-center gap-2 rounded-full border border-[#323642] bg-[#18191c] px-6 py-2.5 text-xs font-bold text-[#f5f6f8] hover:border-[#f5f6f8] hover:bg-[#222429] transition-colors"
                >
                  <span>{dict.loadMoreStories}</span>
                  <ChevronRight className="h-4 w-4" />
                </Link>
              </div>
            )}
          </div>

          <aside className="lg:col-span-4 lg:border-l lg:border-[#24262b] lg:pl-6 space-y-6">
            <ExploreTopicsRail locale={locale} />
          </aside>
        </section>
      </div>
    </PortalShell>
  );
}
