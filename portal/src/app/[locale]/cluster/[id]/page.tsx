import Link from "next/link";
import { notFound } from "next/navigation";
import {
  AlertTriangle,
  ArrowLeft,
  Clock,
  GitBranch,
  MapPin,
  ServerOff,
} from "lucide-react";
import { EventEvolutionTimeline } from "@/components/EventEvolutionTimeline";
import { PortalShell } from "@/components/PortalShell";
import { SourceTierBar } from "@/components/SourceTierBar";
import { StoryThumbnail } from "@/components/StoryThumbnail";
import { TracebackWorkspace } from "@/components/TracebackWorkspace";
import { TrustScoreBadge } from "@/components/TrustScoreBadge";
import { ViewOnMapButton } from "@/components/ViewOnMapButton";
import { WireAuditSection } from "@/components/WireAuditSection";
import { fetchClusterTrace } from "@/lib/api";
import {
  CATEGORY_LABELS,
  getDictionary,
  isSupportedLocale,
  PRECISION_LABELS,
  TIME_CONFIDENCE_LABELS,
} from "@/lib/i18n";
import { formatDhakaDateTime } from "@/lib/mapLink";
import type { LanguageCode } from "@/types/contract";
import type { RelatedClusterSummary } from "@/types/trace";

export const dynamic = "force-dynamic";

interface ClusterDetailPageProps {
  params: Promise<{ locale: string; id: string }>;
}

function RelatedClusterCard({
  item,
  locale,
  badgeLabel,
}: {
  item: RelatedClusterSummary;
  locale: LanguageCode;
  badgeLabel: string;
}) {
  const dict = getDictionary(locale);
  const headline = locale === "bn" ? item.headline_bn : item.headline_en;
  const district =
    item.location_precision === "National"
      ? dict.nationalScope
      : (locale === "bn" ? item.district_name_bn : item.district_name_en) ||
        PRECISION_LABELS[item.location_precision][locale];

  return (
    <Link
      href={`/${locale}/cluster/${item.id}`}
      className="block rounded-xl border border-[#26282e] bg-[#141518] p-4 hover:border-[#2f8be6]/60 hover:bg-[#1b1c20] transition-colors space-y-2"
    >
      <div className="flex flex-wrap items-center justify-between gap-2">
        <span className="rounded bg-[#222429] border border-[#2d3038] px-2 py-0.5 text-[10px] font-bold uppercase tracking-wider text-[#d5d8df]">
          {badgeLabel}
        </span>
        <TrustScoreBadge
          score={item.trust_score}
          locale={locale}
          size="sm"
          showLabel={false}
        />
      </div>
      <h3 className="font-editorial text-sm font-bold text-[#f5f6f8] leading-snug">
        {headline}
      </h3>
      <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-[#9aa0aa]">
        <span>{district}</span>
        <span className="tabular-nums">
          {formatDhakaDateTime(item.event_time, locale)}
        </span>
      </div>
    </Link>
  );
}

export default async function ClusterDetailPage({
  params,
}: ClusterDetailPageProps) {
  const { locale: rawLocale, id } = await params;
  if (!isSupportedLocale(rawLocale)) {
    notFound();
  }
  const locale: LanguageCode = rawLocale;
  const dict = getDictionary(locale);

  const result = await fetchClusterTrace(id);

  return (
    <PortalShell
      locale={locale}
      switchHrefBn={`/bn/cluster/${id}`}
      switchHrefEn={`/en/cluster/${id}`}
    >
      <div className="mx-auto max-w-5xl space-y-6">
        <div>
          <Link
            href={`/${locale}`}
            className="inline-flex items-center gap-1.5 text-xs font-semibold text-[#66b0ff] hover:text-white hover:underline"
          >
            <ArrowLeft className="h-3.5 w-3.5" />
            <span>{dict.backToFeed}</span>
          </Link>
        </div>

        {!result.ok ? (
          result.notFound ? (
            <div className="rounded-xl border border-[#26282e] bg-[#18191c] p-8 text-center space-y-3">
              <h2 className="text-lg font-bold text-[#f5f6f8]">
                {dict.notFoundTitle}
              </h2>
              <p className="text-sm text-[#9aa0aa]">{dict.notFoundBody}</p>
              <div className="pt-2">
                <Link
                  href={`/${locale}`}
                  className="inline-flex items-center gap-1.5 rounded-full bg-[#f0f1f4] px-4 py-2 text-xs font-bold text-[#111214] hover:bg-white"
                >
                  <ArrowLeft className="h-3.5 w-3.5" />
                  <span>{dict.backToFeed}</span>
                </Link>
              </div>
            </div>
          ) : (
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
          )
        ) : (
          (() => {
            const {
              cluster,
              fact_attributions_detailed,
              revisions,
              all_articles,
              parent_cluster,
              followup_clusters,
            } = result.data;

            const headline =
              locale === "bn" ? cluster.headline_bn : cluster.headline_en;
            const summary =
              locale === "bn" ? cluster.summary_bn : cluster.summary_en;

            const locationParts: string[] = [];
            if (cluster.location_precision === "National") {
              locationParts.push(dict.nationalScope);
            } else {
              if (cluster.resolved_landmark) {
                locationParts.push(cluster.resolved_landmark);
              }
              const upazila =
                locale === "bn"
                  ? cluster.upazila_name_bn
                  : cluster.upazila_name_en;
              if (upazila) locationParts.push(upazila);
              const district =
                locale === "bn"
                  ? cluster.district_name_bn
                  : cluster.district_name_en;
              if (district) locationParts.push(district);
            }

            const districtLabel =
              cluster.location_precision === "National"
                ? dict.nationalScope
                : (locale === "bn"
                    ? cluster.district_name_bn
                    : cluster.district_name_en) || null;
            const leadOutlet = cluster.sources[0]
              ? locale === "bn"
                ? cluster.sources[0].outlet_name_bn
                : cluster.sources[0].outlet_name_en
              : null;

            return (
              <div className="space-y-6">
                {/* Story Hero Card */}
                <section className="overflow-hidden rounded-xl border border-[#26282e] bg-[#18191c]">
                  <div className="relative h-40 sm:h-52 w-full border-b border-[#26282e]">
                    <StoryThumbnail
                      id={cluster.id}
                      category={cluster.category}
                      locationPrecision={cluster.location_precision}
                      districtId={cluster.district_id}
                      districtName={districtLabel}
                      leadOutlet={leadOutlet}
                      isTravelAlert={cluster.is_travel_alert}
                      locale={locale}
                      variant="hero"
                      className="h-full w-full"
                    />
                    <div className="absolute inset-0 bg-gradient-to-t from-[#18191c] via-[#18191c]/35 to-transparent" />
                  </div>

                  <div className="p-5 sm:p-7 space-y-5 -mt-8 relative">
                    <div className="flex flex-wrap items-center justify-between gap-3">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="rounded-full bg-[#222429] border border-[#2d3038] px-3 py-1 text-xs font-semibold text-[#f5f6f8]">
                          {CATEGORY_LABELS[cluster.category][locale]}
                        </span>
                        <span className="rounded-full border border-[#2d3038] bg-[#141518] px-3 py-1 text-xs font-medium text-[#9aa0aa]">
                          {PRECISION_LABELS[cluster.location_precision][locale]}
                        </span>
                        {cluster.is_travel_alert && (
                          <span className="inline-flex items-center gap-1 rounded-full border border-[#e2573c]/45 bg-[#e2573c]/20 px-3 py-1 text-xs font-bold text-[#ff8770]">
                            <AlertTriangle className="h-3.5 w-3.5" />
                            <span>{dict.travelAlertBadge}</span>
                          </span>
                        )}
                      </div>

                      <div className="flex flex-wrap items-center gap-2.5">
                        <TrustScoreBadge
                          score={cluster.trust_score}
                          locale={locale}
                          size="lg"
                        />
                        <ViewOnMapButton
                          cluster={cluster}
                          locale={locale}
                          variant="primary"
                        />
                      </div>
                    </div>

                    <h1 className="font-editorial text-2xl font-bold leading-tight text-[#f5f6f8] sm:text-3xl">
                      {headline}
                    </h1>

                    <div className="grid grid-cols-1 gap-3 border-y border-[#24262b] py-3.5 text-xs text-[#9aa0aa] sm:grid-cols-3">
                      <div className="flex items-start gap-2">
                        <MapPin className="mt-0.5 h-4 w-4 shrink-0 text-[#e2573c]" />
                        <div>
                          <div className="font-semibold text-[#f5f6f8]">
                            {dict.locationLabel}
                          </div>
                          <div>{locationParts.join(" · ")}</div>
                        </div>
                      </div>

                      <div className="flex items-start gap-2">
                        <Clock className="mt-0.5 h-4 w-4 shrink-0 text-[#2f8be6]" />
                        <div>
                          <div className="font-semibold text-[#f5f6f8]">
                            {dict.eventTimeLabel}
                          </div>
                          <div className="tabular-nums text-[#d5d8df]">
                            {formatDhakaDateTime(cluster.event_time, locale)}
                          </div>
                          <div className="text-[11px] text-[#9aa0aa]">
                            {
                              TIME_CONFIDENCE_LABELS[
                                cluster.event_time_confidence
                              ][locale]
                            }
                          </div>
                        </div>
                      </div>

                      <div className="flex items-start gap-2">
                        <Clock className="mt-0.5 h-4 w-4 shrink-0 text-[#5e6470]" />
                        <div>
                          <div className="font-semibold text-[#f5f6f8]">
                            {dict.publishedTimeLabel}
                          </div>
                          <div className="tabular-nums text-[#d5d8df]">
                            {formatDhakaDateTime(cluster.published_time, locale)}
                          </div>
                        </div>
                      </div>
                    </div>

                    <SourceTierBar
                      breakdown={cluster.source_tier_breakdown}
                      locale={locale}
                      variant="detailed"
                    />
                  </div>
                </section>

                {/* Interactive Attributed Summary + Claim Evidence Drawer */}
                <TracebackWorkspace
                  summary={summary}
                  sources={cluster.sources}
                  claims={fact_attributions_detailed}
                  locale={locale}
                />

                {/* Event Evolution Timeline (Revisions 1..N) */}
                <EventEvolutionTimeline
                  revisions={revisions}
                  locale={locale}
                />

                {/* Wire-Duplicate Audit */}
                <WireAuditSection articles={all_articles} locale={locale} />

                {/* Multi-Day Story Thread (parent_cluster & followup_clusters) */}
                <section className="rounded-xl border border-[#26282e] bg-[#18191c] p-5 sm:p-6 space-y-4">
                  <div className="flex items-center gap-2 border-b border-[#24262b] pb-3">
                    <GitBranch className="h-5 w-5 text-[#2f8be6]" />
                    <h2 className="text-lg font-bold text-[#f5f6f8]">
                      {dict.storyThreadTitle}
                    </h2>
                  </div>

                  {!parent_cluster && followup_clusters.length === 0 ? (
                    <p className="text-sm text-[#9aa0aa]">
                      {dict.noRelatedClusters}
                    </p>
                  ) : (
                    <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
                      {parent_cluster && (
                        <RelatedClusterCard
                          item={parent_cluster}
                          locale={locale}
                          badgeLabel={dict.parentClusterLabel}
                        />
                      )}
                      {followup_clusters.map((rel) => (
                        <RelatedClusterCard
                          key={rel.id}
                          item={rel}
                          locale={locale}
                          badgeLabel={dict.followupClustersLabel}
                        />
                      ))}
                    </div>
                  )}
                </section>
              </div>
            );
          })()
        )}
      </div>
    </PortalShell>
  );
}
