import Link from "next/link";
import { notFound } from "next/navigation";
import {
  AlertTriangle,
  ArrowRight,
  ChevronRight,
  ExternalLink,
  EyeOff,
  Map as MapIcon,
  MapPin,
  Plus,
  ServerOff,
  ShieldCheck,
  X,
} from "lucide-react";
import {
  DivisionActivityPulse,
  type DivisionPulseRow,
} from "@/components/DivisionActivityPulse";
import { FeedFilterBar } from "@/components/FeedFilterBar";
import { HomepageFeedStream } from "@/components/HomepageFeedStream";
import { HomepageFilterToggle } from "@/components/HomepageFilterToggle";
import { LocalNewsWidget } from "@/components/LocalNewsWidget";
import { MediaCoveragePulse } from "@/components/MediaCoveragePulse";
import {
  OpinionAnalysisBand,
  type OpinionAnalysisEntry,
} from "@/components/OpinionAnalysisBand";
import { PortalShell } from "@/components/PortalShell";
import {
  RegionalDivisionDesk,
  type RegionalDivisionBucket,
} from "@/components/RegionalDivisionDesk";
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
  CONTENT_TYPE_LABELS,
  getDictionary,
  isSupportedLocale,
  PRECISION_LABELS,
} from "@/lib/i18n";
import {
  formatDhakaDateTime,
  formatRelativeDhakaTime,
  getMapBaseUrl,
} from "@/lib/mapLink";
import type {
  LanguageCode,
  LocationPrecision,
  NewsCategory,
  NewsPinDetail,
  OutletTier,
} from "@/types/contract";
import type { ClusterSearchFilters, ContentType } from "@/types/trace";

export const dynamic = "force-dynamic";

type RawSearchParams = Record<string, string | string[] | undefined>;

const VALID_CONTENT_TYPES: readonly ContentType[] = [
  "news",
  "opinion",
  "editorial",
  "feature",
  "analysis",
] as const;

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

function scoreLeadDispatch(item: NewsPinDetail): number {
  return (
    getSourceCount(item) * 15 +
    item.trust_score +
    (item.location_precision !== "National" ? 10 : 0)
  );
}

function tierChipClass(tier: OutletTier): string {
  if (tier === 1) {
    return "bg-[var(--tier-1)] text-white";
  }
  if (tier === 2) {
    return "bg-[var(--tier-2)] text-white";
  }
  return "bg-[var(--tier-3)] text-white";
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
        <h2 className="font-editorial text-base font-bold text-[var(--ink-primary)]">
          {dict.exploreTopicsDivisions}
        </h2>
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

  const rawContentType = firstParam(rawQuery.content_type);
  const contentType = VALID_CONTENT_TYPES.includes(rawContentType as ContentType)
    ? (rawContentType as ContentType)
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
    content_type: contentType,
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
    !filters.content_type &&
    filters.min_trust_score === undefined &&
    !filters.travel_alerts_only &&
    !filters.q &&
    !filters.cursor;

  const referenceNowMs = Date.now();

  const [
    result,
    verifiedResult,
    travelResult,
    analysisResult,
    editorialResult,
    opinionResult,
    featureResult,
    ...divisionResults
  ] = isDefaultBriefing
    ? await Promise.all([
        fetchClusters({ ...filters, content_type: "news", limit: 50 }),
        fetchClusters({
          min_trust_score: 75,
          content_type: "news",
          limit: 10,
        }),
        fetchClusters({ travel_alerts_only: true, limit: 5 }),
        fetchClusters({ content_type: "analysis", limit: 3 }),
        fetchClusters({ content_type: "editorial", limit: 3 }),
        fetchClusters({ content_type: "opinion", limit: 3 }),
        fetchClusters({ content_type: "feature", limit: 3 }),
        ...DIVISIONS.map((div) =>
          fetchClusters({
            division_id: div.id,
            content_type: "news",
            limit: 4,
          }),
        ),
      ])
    : [
        await fetchClusters(filters),
        null,
        null,
        null,
        null,
        null,
        null,
      ];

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
          : filters.content_type
            ? CONTENT_TYPE_LABELS[filters.content_type][locale]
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
              {filters.content_type && (
                <Link
                  href={buildWithoutParamHref(locale, rawQuery, ["content_type"])}
                  className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-2.5 py-0.5 font-medium text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
                >
                  <span>{CONTENT_TYPE_LABELS[filters.content_type][locale]}</span>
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
                  <StoryRow
                    key={item.id}
                    item={item}
                    locale={locale}
                    referenceNowMs={referenceNowMs}
                  />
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
  /* DEFAULT HYBRID BROADSHEET BRIEFING VIEW (ZERO-DUPLICATION CURATION)      */
  /* ======================================================================== */
  const items = result.data.items;
  const verifiedPool = verifiedResult?.ok ? verifiedResult.data.items : [];
  const verifiedTotalCount = verifiedResult?.ok
    ? verifiedResult.data.total_count
    : items.filter((i) => i.trust_score >= 75).length;

  const travelPool = travelResult?.ok ? travelResult.data.items : [];
  const travelTotalCount = travelResult?.ok
    ? travelResult.data.total_count
    : items.filter((i) => i.is_travel_alert).length;
  const travelAlerts = travelPool.slice(0, 3);

  const usedIds = new Set<string>();

  // 1) Lead Dispatch: best corroborated story from verifiedPool, fallback to items
  const leadCandidates = verifiedPool.length > 0 ? verifiedPool : items;
  const sortedLeadCandidates = [...leadCandidates].sort(
    (a, b) => scoreLeadDispatch(b) - scoreLeadDispatch(a),
  );
  const leadHero = sortedLeadCandidates[0] ?? items[0];
  usedIds.add(leadHero.id);

  // 2) Top Corroborated Stories (4 rows underneath Lead Dispatch, strictly unused)
  const corroboratedPool = [
    ...verifiedPool,
    ...[...items].sort((a, b) => b.trust_score - a.trust_score),
  ].filter((i) => !usedIds.has(i.id));
  const corroboratedRows: NewsPinDetail[] = [];
  for (const cand of corroboratedPool) {
    if (corroboratedRows.length >= 4) break;
    if (!usedIds.has(cand.id)) {
      corroboratedRows.push(cand);
      usedIds.add(cand.id);
    }
  }

  // 3) Blindspot Watch (2 strictly unused blindspot items)
  const blindspotCandidates = sortBlindspotFirst(
    items.filter(
      (i) =>
        !usedIds.has(i.id) && !travelAlerts.some((ta) => ta.id === i.id),
    ),
  );
  const blindspotFallback = sortBlindspotFirst(
    items.filter((i) => !usedIds.has(i.id)),
  );
  const blindspotSource =
    blindspotCandidates.length >= 2 ? blindspotCandidates : blindspotFallback;
  const blindspotCards = blindspotSource.slice(0, 2);
  for (const bc of blindspotCards) {
    usedIds.add(bc.id);
  }

  // 4) Daily Briefing Digest (strictly unused high-signal lead + 2 quick links)
  const briefingPool = [...items, ...verifiedPool]
    .filter(
      (i, idx, arr) =>
        !usedIds.has(i.id) &&
        !travelAlerts.some((ta) => ta.id === i.id) &&
        arr.findIndex((x) => x.id === i.id) === idx,
    )
    .sort((a, b) => scoreLeadDispatch(b) - scoreLeadDispatch(a));
  const briefingLead =
    briefingPool[0] ?? items.find((i) => !usedIds.has(i.id)) ?? leadHero;
  usedIds.add(briefingLead.id);
  const briefingLink2 = briefingPool[1];
  const briefingLink3 = briefingPool[2];
  if (briefingLink2) usedIds.add(briefingLink2.id);
  if (briefingLink3) usedIds.add(briefingLink3.id);

  // 5) Deduplicated remaining news pool -> reserve first 12 for Latest Stories,
  //    then curate 3-Column Topic Desks from the remaining pool with zero overlap!
  const remainingNewsPool: NewsPinDetail[] = [];
  const seenRemaining = new Set<string>();
  for (const it of [...items, ...verifiedPool]) {
    if (usedIds.has(it.id) || seenRemaining.has(it.id)) continue;
    seenRemaining.add(it.id);
    remainingNewsPool.push(it);
  }

  const streamReservedIds = new Set(
    remainingNewsPool.slice(0, 12).map((i) => i.id),
  );
  const deskCandidatePool = remainingNewsPool.filter(
    (i) => !streamReservedIds.has(i.id),
  );
  const deskCatCounts = new Map<NewsCategory, NewsPinDetail[]>();
  for (const it of deskCandidatePool) {
    const arr = deskCatCounts.get(it.category) ?? [];
    arr.push(it);
    deskCatCounts.set(it.category, arr);
  }
  const topicDesks = [...deskCatCounts.entries()]
    .filter(([, arr]) => arr.length >= 2)
    .sort((a, b) => b[1].length - a[1].length)
    .slice(0, 3)
    .map(([cat, arr]) => {
      const picked = arr.slice(0, 3);
      for (const p of picked) {
        usedIds.add(p.id);
      }
      return {
        category: cat,
        lead: picked[0],
        links: picked.slice(1, 3),
      };
    });

  // Final Latest Intelligence Stream excludes Lead, Corroborated, Blindspots,
  // Daily Briefing, AND Topic Desk stories (zero duplicates anywhere!).
  const latestFeedItems = remainingNewsPool.filter((i) => !usedIds.has(i.id));

  // 6) Opinion, Analysis & Features Monograph Entries (up to 4 unique items)
  const opinionSources: {
    ct: Exclude<ContentType, "news">;
    items: NewsPinDetail[];
  }[] = [
    {
      ct: "analysis",
      items: analysisResult?.ok ? analysisResult.data.items : [],
    },
    {
      ct: "editorial",
      items: editorialResult?.ok ? editorialResult.data.items : [],
    },
    {
      ct: "opinion",
      items: opinionResult?.ok ? opinionResult.data.items : [],
    },
    {
      ct: "feature",
      items: featureResult?.ok ? featureResult.data.items : [],
    },
  ];
  const opinionEntries: OpinionAnalysisEntry[] = [];
  const usedOpinionIds = new Set<string>();
  for (const bucket of opinionSources) {
    const first = bucket.items.find(
      (x) => !usedIds.has(x.id) && !usedOpinionIds.has(x.id),
    );
    if (first) {
      usedOpinionIds.add(first.id);
      opinionEntries.push({ contentType: bucket.ct, item: first });
    }
  }
  if (opinionEntries.length < 4) {
    for (const bucket of opinionSources) {
      for (const cand of bucket.items) {
        if (opinionEntries.length >= 4) break;
        if (!usedIds.has(cand.id) && !usedOpinionIds.has(cand.id)) {
          usedOpinionIds.add(cand.id);
          opinionEntries.push({ contentType: bucket.ct, item: cand });
        }
      }
    }
  }

  // 7) 8-Division Activity Pulse & Interactive Regional Desk
  const divisionPulseRows: DivisionPulseRow[] = [];
  const regionalDivisionBuckets: RegionalDivisionBucket[] = [];
  DIVISIONS.forEach((div, idx) => {
    const res = divisionResults[idx];
    const divItems = res && res.ok ? res.data.items : [];
    const totalCount =
      res && res.ok
        ? res.data.total_count
        : items.filter((it) => it.district_id?.startsWith(div.id)).length;
    divisionPulseRows.push({
      id: div.id,
      name_en: div.name_en,
      name_bn: div.name_bn,
      count: totalCount,
    });
    regionalDivisionBuckets.push({
      id: div.id,
      name_en: div.name_en,
      name_bn: div.name_bn,
      totalCount,
      items: divItems,
    });
  });

  const fmtNum = (n: number) =>
    locale === "bn" ? new Intl.NumberFormat("bn-BD").format(n) : String(n);

  const totalSourcesAgg = items.reduce(
    (sum, it) => sum + getSourceCount(it),
    0,
  );

  const leadHeadline = cleanDisplayText(
    locale === "bn" ? leadHero.headline_bn : leadHero.headline_en,
  );
  const leadSummary = cleanDisplayText(
    locale === "bn" ? leadHero.summary_bn : leadHero.summary_en,
  );
  const leadLocation = getLocationLabel(leadHero, locale, dict.nationalScope);
  const leadUniqueOutlets = leadHero.sources.filter(
    (src, idx, arr) =>
      arr.findIndex((s) => s.outlet_id === src.outlet_id) === idx,
  );
  const leadShownOutlets = leadUniqueOutlets.slice(0, 4);
  const leadExtraOutlets = Math.max(
    0,
    leadUniqueOutlets.length - leadShownOutlets.length,
  );

  const briefingHeadline = cleanDisplayText(
    locale === "bn" ? briefingLead.headline_bn : briefingLead.headline_en,
  );
  const briefingSummary = cleanDisplayText(
    locale === "bn" ? briefingLead.summary_bn : briefingLead.summary_en,
  );

  const nextCursorHref = result.data.next_cursor
    ? buildNextCursorHref(locale, rawQuery, result.data.next_cursor)
    : null;

  return (
    <PortalShell
      locale={locale}
      switchHrefBn={switchHrefBn}
      switchHrefEn={switchHrefEn}
    >
      <div className="space-y-10">
        {/* 1) Edition Pulse & 1-Tap Topic Ribbon */}
        <section
          aria-label={locale === "bn" ? "সংস্করণের সারসংক্ষেপ" : "Edition pulse"}
          className="border-b border-[var(--border-rule)] pb-4 space-y-3"
        >
          <HomepageFilterToggle locale={locale}>
            <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-2.5 py-1 font-mono text-[11.5px] font-semibold text-[var(--ink-primary)] tabular-nums">
              {fmtNum(result.data.total_count)} {dict.storiesWord}
            </span>

            <Link
              href={`/${locale}?min_trust_score=75`}
              className="inline-flex items-center gap-1.5 rounded-[var(--radius-xs)] border border-[var(--status-verified)]/35 bg-[var(--status-verified-tint)] px-2.5 py-1 text-[11.5px] font-bold text-[var(--status-verified-ink)] hover:border-[var(--status-verified)] transition-colors tabular-nums"
            >
              <ShieldCheck className="h-3.5 w-3.5" aria-hidden="true" />
              <span>
                {fmtNum(verifiedTotalCount)} {dict.verifiedStoriesStat}
              </span>
            </Link>

            {travelTotalCount > 0 && (
              <Link
                href={`/${locale}?travel_alerts_only=true`}
                className="inline-flex items-center gap-1.5 rounded-[var(--radius-xs)] border border-[var(--tier-3)]/35 bg-[var(--tier-3-tint)] px-2.5 py-1 text-[11.5px] font-bold text-[var(--tier-3-ink)] hover:border-[var(--tier-3)] transition-colors tabular-nums"
              >
                <AlertTriangle className="h-3.5 w-3.5" aria-hidden="true" />
                <span>
                  {fmtNum(travelTotalCount)} {dict.travelAlertsStat}
                </span>
              </Link>
            )}

            <Link
              href={`/${locale}?view=blindspot`}
              className="inline-flex items-center gap-1.5 rounded-[var(--radius-xs)] border border-[var(--tier-1)]/35 bg-[var(--tier-1-tint)] px-2.5 py-1 text-[11.5px] font-bold text-[var(--tier-1-ink)] hover:border-[var(--tier-1)] transition-colors"
            >
              <EyeOff className="h-3.5 w-3.5" aria-hidden="true" />
              <span>{dict.navBlindspot}</span>
            </Link>
          </HomepageFilterToggle>

          <nav
            aria-label={locale === "bn" ? "বিভাগীয় শর্টকাট" : "Category shortcuts"}
            className="flex items-center gap-1.5 overflow-x-auto pb-1"
          >
            {ALL_CATEGORIES.map((cat) => (
              <Link
                key={cat}
                href={`/${locale}?category=${cat}`}
                className="shrink-0 rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-2.5 py-1 text-xs font-semibold text-[var(--ink-secondary)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest)] hover:text-[var(--rail-ink-primary)] transition-colors"
              >
                {CATEGORY_LABELS[cat][locale]}
              </Link>
            ))}
          </nav>
        </section>

        {/* 2) Above-the-Fold 12-Column Broadsheet Grid */}
        <section className="grid grid-cols-1 xl:grid-cols-12 gap-8 items-start">
          {/* Left Main Column (8 cols): Lead Verified Dispatch + Top Corroborated Rows */}
          <div className="xl:col-span-8 space-y-7">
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

              {leadShownOutlets.length > 0 && (
                <div className="flex flex-wrap items-center gap-1.5">
                  {leadShownOutlets.map((src) => (
                    <span
                      key={src.outlet_id}
                      className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2 py-0.5 text-[11px] font-semibold text-[var(--ink-primary)]"
                    >
                      <span>
                        {locale === "bn"
                          ? src.outlet_name_bn
                          : src.outlet_name_en}
                      </span>
                      <span
                        className={`rounded-[1px] px-1 font-mono text-[9.5px] font-bold ${tierChipClass(src.tier)}`}
                      >
                        T{src.tier}
                      </span>
                    </span>
                  ))}
                  {leadExtraOutlets > 0 && (
                    <span className="font-mono text-[11px] font-semibold text-[var(--ink-secondary)] px-1">
                      +{fmtNum(leadExtraOutlets)} {dict.moreOutletsSuffix}
                    </span>
                  )}
                </div>
              )}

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
                  <time
                    dateTime={leadHero.event_time}
                    title={formatDhakaDateTime(leadHero.event_time, locale)}
                    className="font-mono text-[11px] tabular-nums"
                  >
                    {formatRelativeDhakaTime(
                      leadHero.event_time,
                      locale,
                      referenceNowMs,
                    )}
                  </time>
                </div>

                <div className="flex flex-wrap items-center gap-2">
                  <ViewOnMapButton
                    cluster={leadHero}
                    locale={locale}
                    variant="outline"
                  />
                  <Link
                    href={`/${locale}/cluster/${leadHero.id}`}
                    className="inline-flex items-center gap-1 rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-3 py-1.5 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] transition-colors"
                  >
                    <span>{dict.fullStoryCta}</span>
                    <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
                  </Link>
                </div>
              </div>
            </article>

            {/* Top Corroborated Stories */}
            {corroboratedRows.length > 0 && (
              <section className="space-y-2">
                <div className="broadsheet-section-rule flex items-baseline justify-between gap-2">
                  <h2 className="font-editorial text-lg font-bold text-[var(--ink-primary)]">
                    {dict.verifiedBriefingTitle}
                  </h2>
                  <Link
                    href={`/${locale}?min_trust_score=75`}
                    className="text-xs font-bold text-[var(--brand-forest-accent)] hover:text-[var(--brand-forest)] hover:underline"
                  >
                    {dict.seeAllVerified} →
                  </Link>
                </div>

                <div className="border-t border-[var(--border-rule)]">
                  {corroboratedRows.map((item) => (
                    <StoryRow
                      key={`corroborated-${item.id}`}
                      item={item}
                      locale={locale}
                      referenceNowMs={referenceNowMs}
                    />
                  ))}
                </div>
              </section>
            )}
          </div>

          {/* Right Dossier Rail (4 cols): Active Alerts + Blindspot Watch + Local Finder */}
          <aside
            aria-label={
              locale === "bn"
                ? "সতর্কতা ও ব্লাইন্ডস্পট কলাম"
                : "Alerts and Blindspot sidebar"
            }
            className="xl:col-span-4 xl:border-l xl:border-[var(--border-rule)] xl:pl-7 space-y-7"
          >
            {travelAlerts.length > 0 && (
              <section className="space-y-3">
                <div className="broadsheet-section-rule flex items-center justify-between gap-2">
                  <div className="flex items-center gap-2">
                    <AlertTriangle
                      className="h-4 w-4 text-[var(--tier-3)] shrink-0"
                      aria-hidden="true"
                    />
                    <h2 className="font-editorial text-lg font-bold text-[var(--ink-primary)]">
                      {dict.activeAlertsTitle}
                    </h2>
                  </div>
                </div>

                <div className="divide-y divide-[var(--border-rule)] border-y border-[var(--border-rule)] bg-[var(--bg-surface)] px-3.5">
                  {travelAlerts.map((alert) => {
                    const alertHeadline = cleanDisplayText(
                      locale === "bn" ? alert.headline_bn : alert.headline_en,
                    );
                    const alertLoc = getLocationLabel(
                      alert,
                      locale,
                      dict.nationalScope,
                    );
                    return (
                      <Link
                        key={`alert-${alert.id}`}
                        href={`/${locale}/cluster/${alert.id}`}
                        className="block py-3 space-y-1.5 group"
                      >
                        <h3 className="font-editorial text-[14.5px] font-bold leading-snug text-[var(--ink-primary)] group-hover:text-[var(--tier-3-ink)] group-hover:underline">
                          {alertHeadline}
                        </h3>
                        <div className="flex flex-wrap items-center justify-between gap-2 text-[11px] text-[var(--ink-secondary)]">
                          <span className="font-semibold text-[var(--tier-3-ink)]">
                            {alertLoc}
                          </span>
                          <time
                            dateTime={alert.event_time}
                            title={formatDhakaDateTime(alert.event_time, locale)}
                            className="font-mono tabular-nums"
                          >
                            {formatRelativeDhakaTime(
                              alert.event_time,
                              locale,
                              referenceNowMs,
                            )}
                          </time>
                        </div>
                      </Link>
                    );
                  })}
                </div>

                <Link
                  href={`/${locale}?travel_alerts_only=true`}
                  className="inline-flex items-center gap-1 text-xs font-bold text-[var(--tier-3-ink)] hover:underline"
                >
                  <span>{dict.viewAllAlerts}</span>
                  <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
                </Link>
              </section>
            )}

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
                  const cardHeadline = cleanDisplayText(
                    locale === "bn" ? card.headline_bn : card.headline_en,
                  );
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
                          {fmtNum(sourcesNum)} {dict.sourcesWord}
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

        {/* 3) Single Live Map & Verification Watch Callout Bar */}
        <section className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-5 flex flex-col sm:flex-row sm:items-center justify-between gap-4">
          <div className="space-y-1">
            <div className="flex items-center gap-2 font-editorial text-base font-bold text-[var(--ink-primary)]">
              <MapIcon
                className="h-4 w-4 text-[var(--brand-forest)]"
                aria-hidden="true"
              />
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
        </section>

        {/* 4) Balanced Latest Stream (12 initial rows) + Sticky Intelligence Rail */}
        <section className="grid grid-cols-1 lg:grid-cols-12 gap-8 items-start">
          <div className="lg:col-span-8">
            <HomepageFeedStream
              items={latestFeedItems}
              locale={locale}
              referenceNowMs={referenceNowMs}
              nextCursorHref={nextCursorHref}
            />
          </div>

          <aside
            aria-label={
              locale === "bn"
                ? "সংবাদমাধ্যম পালস, বিভাগ ও ব্রিফিং"
                : "Media pulse, division activity, and briefing sidebar"
            }
            className="lg:col-span-4 lg:sticky lg:top-16 lg:border-l lg:border-[var(--border-rule)] lg:pl-7 space-y-6"
          >
            <MediaCoveragePulse items={items} locale={locale} />

            <DivisionActivityPulse
              divisions={divisionPulseRows}
              locale={locale}
            />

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
                {fmtNum(result.data.total_count)} {dict.storiesWord} ·{" "}
                {fmtNum(totalSourcesAgg)} {dict.sourcesWord} · {dict.minRead}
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
                  <span className="font-bold text-[var(--brand-forest-accent)]">
                    +{" "}
                  </span>
                  {briefingLink2 && (
                    <Link
                      href={`/${locale}/cluster/${briefingLink2.id}`}
                      className="underline decoration-[var(--border-rule)] hover:text-[var(--brand-forest-accent)] hover:decoration-[var(--brand-forest-accent)]"
                    >
                      {cleanDisplayText(
                        locale === "bn"
                          ? briefingLink2.headline_bn
                          : briefingLink2.headline_en,
                      )}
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
                      {cleanDisplayText(
                        locale === "bn"
                          ? briefingLink3.headline_bn
                          : briefingLink3.headline_en,
                      )}
                    </Link>
                  )}
                  <span className="text-[var(--ink-secondary)]">
                    ; {dict.andMore}
                  </span>
                </p>
              )}
            </section>
          </aside>
        </section>

        {/* 5) Full-Width Opinion, Analysis & Features Monograph Strip */}
        <OpinionAnalysisBand
          entries={opinionEntries}
          locale={locale}
          referenceNowMs={referenceNowMs}
        />

        {/* 6) Full-Width 3-Column Category Desk Spotlights */}
        {topicDesks.length > 0 && (
          <section className="space-y-5">
            <div className="broadsheet-section-rule">
              <h2 className="font-editorial text-2xl font-bold text-[var(--ink-primary)]">
                {dict.categoryDesksTitle}
              </h2>
            </div>

            <div className="grid grid-cols-1 gap-8 md:grid-cols-3">
              {topicDesks.map((desk) => {
                const catTitle = CATEGORY_LABELS[desk.category][locale];
                const leadTitle = cleanDisplayText(
                  locale === "bn"
                    ? desk.lead.headline_bn
                    : desk.lead.headline_en,
                );
                const leadDesc = cleanDisplayText(
                  locale === "bn"
                    ? desk.lead.summary_bn
                    : desk.lead.summary_en,
                );
                const leadSrcCount = getSourceCount(desk.lead);

                return (
                  <div
                    key={`desk-${desk.category}`}
                    className="space-y-4 border-t border-[var(--border-rule)] pt-4"
                  >
                    <div className="flex items-baseline justify-between gap-2">
                      <h3 className="font-editorial text-lg font-bold text-[var(--ink-primary)]">
                        {catTitle}
                      </h3>
                      <Link
                        href={`/${locale}?category=${desk.category}`}
                        className="text-xs font-bold text-[var(--brand-forest-accent)] hover:text-[var(--brand-forest)] hover:underline shrink-0"
                      >
                        {dict.readMore} →
                      </Link>
                    </div>

                    <div className="space-y-2.5">
                      <Link
                        href={`/${locale}/cluster/${desk.lead.id}`}
                        className="block group"
                      >
                        <h4 className="font-editorial text-[16.5px] font-bold leading-snug text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline line-clamp-3">
                          {leadTitle}
                        </h4>
                      </Link>
                      <p className="text-xs leading-relaxed text-[var(--ink-secondary)] line-clamp-2">
                        {leadDesc}
                      </p>
                      <SourceTierBar
                        breakdown={desk.lead.source_tier_breakdown}
                        locale={locale}
                        variant="mini"
                        trustScore={desk.lead.trust_score}
                        sourceCount={leadSrcCount}
                      />
                    </div>

                    {desk.links.length > 0 && (
                      <ul className="divide-y divide-[var(--border-subtle)] border-t border-[var(--border-subtle)]">
                        {desk.links.map((item) => {
                          const itemTitle = cleanDisplayText(
                            locale === "bn"
                              ? item.headline_bn
                              : item.headline_en,
                          );
                          const itemLoc = getLocationLabel(
                            item,
                            locale,
                            dict.nationalScope,
                          );
                          return (
                            <li key={`desk-link-${item.id}`} className="py-2.5">
                              <Link
                                href={`/${locale}/cluster/${item.id}`}
                                className="block space-y-1 group"
                              >
                                <span className="block font-editorial text-sm font-bold leading-snug text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline line-clamp-2">
                                  {itemTitle}
                                </span>
                                <span className="flex items-center gap-2 text-[11px] text-[var(--ink-secondary)]">
                                  <span>{itemLoc}</span>
                                  <span aria-hidden="true">·</span>
                                  <time
                                    dateTime={item.event_time}
                                    title={formatDhakaDateTime(
                                      item.event_time,
                                      locale,
                                    )}
                                    className="font-mono tabular-nums"
                                  >
                                    {formatRelativeDhakaTime(
                                      item.event_time,
                                      locale,
                                      referenceNowMs,
                                    )}
                                  </time>
                                </span>
                              </Link>
                            </li>
                          );
                        })}
                      </ul>
                    )}
                  </div>
                );
              })}
            </div>
          </section>
        )}

        {/* 7) Full-Width Interactive Bangladesh 8-Division Regional Desk */}
        <RegionalDivisionDesk
          divisions={regionalDivisionBuckets}
          locale={locale}
          referenceNowMs={referenceNowMs}
          mapBaseUrl={mapBaseUrl}
        />
      </div>
    </PortalShell>
  );
}
