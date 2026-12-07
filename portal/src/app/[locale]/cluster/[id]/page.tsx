import Link from "next/link";
import { notFound } from "next/navigation";
import {
  AlertTriangle,
  ArrowLeft,
  Clock,
  EyeOff,
  GitBranch,
  Languages,
  MapPin,
  ServerOff,
} from "lucide-react";
import { CopyCitationMenu } from "@/components/CopyCitationMenu";
import { PortalShell } from "@/components/PortalShell";
import { SourceTierBar } from "@/components/SourceTierBar";
import { StoryDossierWorkbench } from "@/components/StoryDossierWorkbench";
import { TrustScoreBadge } from "@/components/TrustScoreBadge";
import { ViewOnMapButton } from "@/components/ViewOnMapButton";
import { fetchClusterTrace } from "@/lib/api";
import { cleanDisplayText } from "@/lib/editorialText";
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

function RelatedClusterLink({
  item,
  locale,
  badgeLabel,
}: {
  item: RelatedClusterSummary;
  locale: LanguageCode;
  badgeLabel: string;
}) {
  const dict = getDictionary(locale);
  const headline = cleanDisplayText(
    locale === "bn" ? item.headline_bn : item.headline_en,
  );
  const district =
    item.location_precision === "National"
      ? dict.nationalScope
      : (locale === "bn" ? item.district_name_bn : item.district_name_en) ||
        PRECISION_LABELS[item.location_precision][locale];

  return (
    <Link
      href={`/${locale}/cluster/${item.id}`}
      className="block py-3 first:pt-0 last:pb-0 space-y-1.5 group hover:bg-[var(--bg-surface-hover)]/50 -mx-2 px-2 rounded-[var(--radius-xs)] transition-colors"
    >
      <h3 className="font-editorial text-[14.5px] font-bold text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline leading-snug">
        {headline}
      </h3>
      <div className="flex flex-wrap items-center justify-between gap-2 text-[11px]">
        <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] px-1.5 py-0.5 font-bold uppercase tracking-wider text-[var(--ink-primary)]">
          {badgeLabel}
        </span>
        <TrustScoreBadge
          score={item.trust_score}
          locale={locale}
          size="sm"
          showLabel={false}
        />
      </div>
      <div className="flex flex-wrap items-center justify-between gap-2 text-[11px] text-[var(--ink-secondary)]">
        <span>{district}</span>
        <span className="font-mono tabular-nums">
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
      <div className="mx-auto max-w-[1280px] space-y-6">
        {!result.ok ? (
          <>
            <div>
              <Link
                href={`/${locale}`}
                className="inline-flex items-center gap-1.5 text-xs font-bold text-[var(--brand-forest-accent)] hover:text-[var(--brand-forest)] hover:underline"
              >
                <ArrowLeft className="h-3.5 w-3.5" aria-hidden="true" />
                <span>{dict.backToFeed}</span>
              </Link>
            </div>

            {result.notFound ? (
              <div className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-8 text-center space-y-3">
                <h1 className="font-editorial text-xl font-bold text-[var(--ink-primary)]">
                  {dict.notFoundTitle}
                </h1>
                <p className="text-sm text-[var(--ink-secondary)]">
                  {dict.notFoundBody}
                </p>
                <div className="pt-2">
                  <Link
                    href={`/${locale}`}
                    className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-4 py-2 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] transition-colors"
                  >
                    <ArrowLeft className="h-3.5 w-3.5" aria-hidden="true" />
                    <span>{dict.backToFeed}</span>
                  </Link>
                </div>
              </div>
            ) : (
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
            )}
          </>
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

            const headline = cleanDisplayText(
              locale === "bn" ? cluster.headline_bn : cluster.headline_en,
            );
            const summary =
              locale === "bn" ? cluster.summary_bn : cluster.summary_en;

            const locationParts: string[] = [];
            if (cluster.location_precision === "National") {
              locationParts.push(dict.nationalScope);
            } else {
              if (cluster.resolved_landmark) {
                locationParts.push(cluster.resolved_landmark);
              }
              const locality =
                locale === "bn"
                  ? cluster.locality_name_bn
                  : cluster.locality_name_en;
              if (locality) locationParts.push(locality);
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

            const pCodeParts = [cluster.district_id, cluster.upazila_id].filter(
              Boolean,
            );

            const isBlindspot =
              cluster.trust_score < 65 ||
              cluster.source_tier_breakdown.tier1_count === 0 ||
              cluster.source_tier_breakdown.unique_original_count <= 1;

            const sortedArticleTimes = [...all_articles]
              .map((a) => ({
                raw: a.published_time,
                ms: new Date(a.published_time).getTime(),
              }))
              .filter((t) => !Number.isNaN(t.ms))
              .sort((a, b) => a.ms - b.ms);
            const firstReportedIso =
              sortedArticleTimes[0]?.raw ?? cluster.published_time;
            const latestReportedIso =
              sortedArticleTimes[sortedArticleTimes.length - 1]?.raw ??
              cluster.published_time;

            const bnArticles = all_articles.filter(
              (a) => a.language === "bn",
            ).length;
            const enArticles = all_articles.filter(
              (a) => a.language === "en",
            ).length;

            return (
              <div className="space-y-6">
                {/* Top Action Strip */}
                <div className="flex flex-wrap items-center justify-between gap-3">
                  <Link
                    href={`/${locale}`}
                    className="inline-flex items-center gap-1.5 text-xs font-bold text-[var(--brand-forest-accent)] hover:text-[var(--brand-forest)] hover:underline"
                  >
                    <ArrowLeft className="h-3.5 w-3.5" aria-hidden="true" />
                    <span>{dict.backToFeed}</span>
                  </Link>

                  <div className="flex flex-wrap items-center gap-2">
                    <CopyCitationMenu cluster={cluster} locale={locale} />
                    <ViewOnMapButton
                      cluster={cluster}
                      locale={locale}
                      variant="outline"
                    />
                  </div>
                </div>

                {/* 2-Column Editorial Dossier */}
                <div className="grid grid-cols-1 xl:grid-cols-12 gap-8 items-start">
                  {/* Main Reading & Research Column (8 cols) */}
                  <div className="xl:col-span-8 space-y-8">
                    {/* Story Masthead */}
                    <header className="space-y-4">
                      <h1 className="font-editorial text-2xl sm:text-[34px] font-bold leading-[1.2] tracking-[-0.015em] text-[var(--ink-primary)] text-balance">
                        {headline}
                      </h1>

                      <div className="flex flex-wrap items-center gap-2 text-xs text-[var(--ink-secondary)]">
                        <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-2.5 py-0.5 font-bold text-[var(--ink-primary)]">
                          {CATEGORY_LABELS[cluster.category][locale]}
                        </span>
                        {cluster.subcategory && (
                          <span className="rounded-[var(--radius-xs)] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2 py-0.5 font-mono text-[11px] font-medium text-[var(--ink-secondary)]">
                            {cluster.subcategory}
                          </span>
                        )}
                        <span className="font-medium text-[var(--ink-primary)]">
                          {locationParts.join(" · ")}
                        </span>
                        <span aria-hidden="true">·</span>
                        <span className="font-mono text-[11.5px] tabular-nums">
                          {formatDhakaDateTime(cluster.event_time, locale)}
                        </span>
                        {cluster.is_travel_alert && (
                          <span className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--tier-3)]/40 bg-[var(--tier-3-tint)] px-2 py-0.5 text-[11px] font-bold text-[var(--tier-3-ink)]">
                            <AlertTriangle className="h-3 w-3" aria-hidden="true" />
                            <span>{dict.travelAlertBadge}</span>
                          </span>
                        )}
                      </div>
                    </header>

                    {/* Key Takeaways + Inline Citation Peek + Tabbed Research Workbench */}
                    <StoryDossierWorkbench
                      summary={summary}
                      sources={cluster.sources}
                      claims={fact_attributions_detailed}
                      revisions={revisions}
                      articles={all_articles}
                      locale={locale}
                    />
                  </div>

                  {/* Sticky Context Rail (4 cols) */}
                  <aside className="xl:col-span-4 xl:sticky xl:top-16 space-y-5">
                    {/* 1) Credibility & Source Balance Plate */}
                    <section className="border border-[var(--border-rule)] border-t-2 border-t-[var(--border-strong)] bg-[var(--bg-surface)] p-5 space-y-4">
                      <div className="space-y-2.5">
                        <h2 className="font-editorial text-base font-bold text-[var(--ink-primary)]">
                          {dict.credibilityTitle}
                        </h2>
                        <TrustScoreBadge
                          score={cluster.trust_score}
                          locale={locale}
                          size="md"
                        />
                      </div>

                      {isBlindspot && (
                        <div className="flex items-start gap-2 rounded-[var(--radius-sm)] border border-[var(--tier-3)]/35 bg-[var(--tier-3-tint)] p-3 text-xs leading-relaxed text-[var(--tier-3-ink)]">
                          <EyeOff className="mt-0.5 h-3.5 w-3.5 shrink-0" aria-hidden="true" />
                          <span className="font-medium">
                            {dict.blindspotWarning}
                          </span>
                        </div>
                      )}

                      <SourceTierBar
                        breakdown={cluster.source_tier_breakdown}
                        locale={locale}
                        variant="detailed"
                        compact
                      />

                      <div className="pt-1">
                        <ViewOnMapButton
                          cluster={cluster}
                          locale={locale}
                          variant="primary"
                        />
                      </div>
                    </section>

                    {/* 2) Event Fact Sheet (5W Ledger) */}
                    <section className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-4 sm:p-5 space-y-3">
                      <h2 className="font-editorial text-base font-bold text-[var(--ink-primary)] border-b border-[var(--border-rule)] pb-2.5">
                        {dict.factSheetTitle}
                      </h2>

                      <dl className="divide-y divide-[var(--border-subtle)] text-xs">
                        <div className="py-2.5 first:pt-0 space-y-0.5">
                          <dt className="flex items-center gap-1.5 font-bold text-[var(--ink-secondary)]">
                            <MapPin className="h-3.5 w-3.5 text-[var(--tier-3)]" aria-hidden="true" />
                            <span>{dict.locationLabel}</span>
                          </dt>
                          <dd className="text-[var(--ink-primary)] font-medium pl-5">
                            {locationParts.join(" · ")}
                            <span className="ml-1.5 rounded-[var(--radius-xs)] bg-[var(--bg-surface-subtle)] px-1.5 py-0.5 font-mono text-[10px] text-[var(--ink-secondary)]">
                              {PRECISION_LABELS[cluster.location_precision][locale]}
                            </span>
                          </dd>
                          {pCodeParts.length > 0 && (
                            <dd className="pl-5 font-mono text-[10.5px] text-[var(--ink-secondary)]">
                              {pCodeParts.join(" / ")}
                            </dd>
                          )}
                        </div>

                        <div className="py-2.5 space-y-0.5">
                          <dt className="flex items-center gap-1.5 font-bold text-[var(--ink-secondary)]">
                            <Clock className="h-3.5 w-3.5 text-[var(--tier-1)]" aria-hidden="true" />
                            <span>{dict.eventTimeLabel}</span>
                          </dt>
                          <dd className="pl-5 font-mono text-[11.5px] tabular-nums text-[var(--ink-primary)]">
                            {formatDhakaDateTime(cluster.event_time, locale)}
                          </dd>
                          <dd className="pl-5 text-[11px] text-[var(--ink-secondary)]">
                            {
                              TIME_CONFIDENCE_LABELS[
                                cluster.event_time_confidence
                              ][locale]
                            }
                            {cluster.event_time_evidence && (
                              <span className="ml-1 font-mono text-[10.5px]">
                                (“{cluster.event_time_evidence}”)
                              </span>
                            )}
                          </dd>
                        </div>

                        <div className="py-2.5 space-y-0.5">
                          <dt className="flex items-center gap-1.5 font-bold text-[var(--ink-secondary)]">
                            <Clock className="h-3.5 w-3.5 text-[var(--ink-secondary)]" aria-hidden="true" />
                            <span>{dict.coverageSpanLabel}</span>
                          </dt>
                          <dd className="pl-5 font-mono text-[11px] tabular-nums text-[var(--ink-primary)]">
                            {formatDhakaDateTime(firstReportedIso, locale)}
                            {latestReportedIso !== firstReportedIso && (
                              <>
                                <span className="mx-1 text-[var(--ink-secondary)]">
                                  →
                                </span>
                                {formatDhakaDateTime(latestReportedIso, locale)}
                              </>
                            )}
                          </dd>
                        </div>

                        <div className="py-2.5 last:pb-0 space-y-0.5">
                          <dt className="flex items-center gap-1.5 font-bold text-[var(--ink-secondary)]">
                            <Languages className="h-3.5 w-3.5 text-[var(--brand-forest-accent)]" aria-hidden="true" />
                            <span>{dict.languagesLabel}</span>
                          </dt>
                          <dd className="pl-5 font-mono text-[11.5px] tabular-nums text-[var(--ink-primary)]">
                            {bnArticles} বাংলা · {enArticles} EN
                          </dd>
                        </div>
                      </dl>
                    </section>

                    {/* 3) Multi-Day Story Thread */}
                    <section className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-4 sm:p-5 space-y-3">
                      <h2 className="flex items-center gap-2 font-editorial text-base font-bold text-[var(--ink-primary)] border-b border-[var(--border-rule)] pb-2.5">
                        <GitBranch className="h-4 w-4 text-[var(--brand-forest)]" aria-hidden="true" />
                        <span>{dict.storyThreadTitle}</span>
                      </h2>

                      {!parent_cluster && followup_clusters.length === 0 ? (
                        <p className="text-xs text-[var(--ink-secondary)]">
                          {dict.noRelatedClusters}
                        </p>
                      ) : (
                        <div className="divide-y divide-[var(--border-subtle)]">
                          {parent_cluster && (
                            <RelatedClusterLink
                              item={parent_cluster}
                              locale={locale}
                              badgeLabel={dict.parentClusterLabel}
                            />
                          )}
                          {followup_clusters.map((rel) => (
                            <RelatedClusterLink
                              key={rel.id}
                              item={rel}
                              locale={locale}
                              badgeLabel={dict.followupClustersLabel}
                            />
                          ))}
                        </div>
                      )}
                    </section>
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
