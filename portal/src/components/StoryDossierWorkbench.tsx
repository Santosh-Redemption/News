"use client";

import { useRef, useState, type KeyboardEvent } from "react";
import Link from "next/link";
import { ArrowRight, ExternalLink, GitBranch, Quote, X } from "lucide-react";
import { cleanDisplayText } from "@/lib/editorialText";
import { getDictionary, PRECISION_LABELS, SCOPE_LABELS } from "@/lib/i18n";
import { formatDhakaDateTime } from "@/lib/mapLink";
import { scopeBadgeToneClass } from "@/lib/scopeUi";
import { AttributedSummary } from "./AttributedSummary";
import { ClaimEvidenceDrawer } from "./ClaimEvidenceDrawer";
import { CorroborationBadge } from "./CorroborationBadge";
import { CoverageComparator } from "./CoverageComparator";
import type { ArticleSource, LanguageCode } from "@/types/contract";
import type {
  RelatedClusterSummary,
  TraceArticleItem,
  TraceFactAttribution,
} from "@/types/trace";

interface StoryDossierWorkbenchProps {
  currentClusterId?: string;
  summary: string;
  sources: ArticleSource[];
  claims: TraceFactAttribution[];
  articles: TraceArticleItem[];
  parentCluster: RelatedClusterSummary | null;
  followupClusters: RelatedClusterSummary[];
  threadClusters?: RelatedClusterSummary[];
  locale: LanguageCode;
}

type WorkbenchTab = "coverage" | "evidence" | "thread";

export function StoryDossierWorkbench({
  currentClusterId,
  summary,
  sources,
  claims,
  articles,
  parentCluster,
  followupClusters,
  threadClusters,
  locale,
}: StoryDossierWorkbenchProps) {
  const dict = getDictionary(locale);
  const [activeOutletId, setActiveOutletId] = useState<string | null>(null);
  const [activeTab, setActiveTab] = useState<WorkbenchTab>("evidence");
  const [selectedClaimIndex, setSelectedClaimIndex] = useState<number | null>(
    claims.length > 0 ? 0 : null,
  );
  const tabRefs = useRef<(HTMLButtonElement | null)[]>([]);

  const handleSelectOutlet = (outletId: string) => {
    if (activeOutletId === outletId) {
      setActiveOutletId(null);
      return;
    }
    setActiveOutletId(outletId);
    const matchingIdx = claims.findIndex((c) => c.outlet_ids.includes(outletId));
    if (matchingIdx !== -1) {
      setSelectedClaimIndex(matchingIdx);
    }
  };

  const activeSource = activeOutletId
    ? sources.find((s) => s.outlet_id === activeOutletId) ?? null
    : null;

  const peekEvidence = activeOutletId
    ? claims
        .filter((c) => c.outlet_ids.includes(activeOutletId))
        .flatMap((c) => c.evidence)
        .filter((ev) => ev.outlet_id === activeOutletId)
        .slice(0, 2)
    : [];

  const peekArticles = activeOutletId
    ? articles.filter((a) => a.outlet_id === activeOutletId).slice(0, 2)
    : [];

  const fmtNum = (n: number) =>
    locale === "bn" ? new Intl.NumberFormat("bn-BD").format(n) : String(n);

  const hasFullThread = Boolean(threadClusters && threadClusters.length > 0);
  const threadCount = hasFullThread
    ? threadClusters!.length
    : (parentCluster ? 1 : 0) + followupClusters.length;

  const tabs: { id: WorkbenchTab; label: string; count: number }[] = [
    { id: "evidence", label: dict.tabEvidence, count: claims.length },
    { id: "thread", label: dict.linkedThreadCount, count: threadCount },
    { id: "coverage", label: dict.tabCoverage, count: articles.length },
  ];

  const handleTabKeyDown = (e: KeyboardEvent<HTMLButtonElement>, idx: number) => {
    let nextIdx: number | null = null;
    if (e.key === "ArrowRight") {
      nextIdx = (idx + 1) % tabs.length;
    } else if (e.key === "ArrowLeft") {
      nextIdx = (idx - 1 + tabs.length) % tabs.length;
    } else if (e.key === "Home") {
      nextIdx = 0;
    } else if (e.key === "End") {
      nextIdx = tabs.length - 1;
    }
    if (nextIdx === null) return;
    e.preventDefault();
    setActiveTab(tabs[nextIdx].id);
    tabRefs.current[nextIdx]?.focus();
  };

  return (
    <div className="space-y-8">
      {/* 1) Key Takeaways & Inline Citation Peek */}
      <section className="space-y-4">
        <div className="broadsheet-section-rule flex flex-wrap items-baseline justify-between gap-2">
          <div>
            <h2 className="font-editorial text-xl font-bold text-[var(--ink-primary)]">
              {dict.keyTakeawaysTitle}
            </h2>
            <p className="mt-1 text-xs text-[var(--ink-secondary)]">
              {dict.keyTakeawaysHint}
            </p>
          </div>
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

        <div className="border border-[var(--border-rule)] border-t-2 border-t-[var(--border-strong)] bg-[var(--bg-surface)] p-5 sm:p-6">
          <AttributedSummary
            summary={summary}
            sources={sources}
            locale={locale}
            activeOutletId={activeOutletId}
            onSelectOutlet={handleSelectOutlet}
            asTakeaways
          />
        </div>

        {/* Inline Source Evidence Peek Drawer */}
        {activeOutletId && (
          <div
            key={activeOutletId}
            role="region"
            aria-label={dict.inlineEvidenceLabel}
            className="press-evidence-enter rounded-[var(--radius-sm)] border border-[var(--brand-forest)] bg-[var(--bg-surface)] p-4 sm:p-5 space-y-3"
          >
            <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[var(--border-rule)] pb-2.5">
              <div className="flex flex-wrap items-center gap-2">
                <span className="text-xs font-bold uppercase tracking-wider text-[var(--brand-forest-accent)]">
                  {dict.inlineEvidenceLabel}
                </span>
                <span className="text-sm font-bold text-[var(--ink-primary)]">
                  {activeSource
                    ? locale === "bn"
                      ? activeSource.outlet_name_bn
                      : activeSource.outlet_name_en
                    : activeOutletId}
                </span>
                {activeSource && (
                  <span
                    className={`inline-flex items-center rounded-[var(--radius-xs)] border px-2 py-0.5 text-[11px] font-semibold ${scopeBadgeToneClass(activeSource.outlet_scope)}`}
                  >
                    {SCOPE_LABELS[activeSource.outlet_scope][locale]}
                  </span>
                )}
              </div>

              <button
                type="button"
                onClick={() => setActiveOutletId(null)}
                aria-label={dict.allClaimsFilter}
                className="inline-flex h-7 w-7 items-center justify-center rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-secondary)] hover:border-[var(--brand-forest)] hover:text-[var(--ink-primary)] cursor-pointer"
              >
                <X className="h-3.5 w-3.5" aria-hidden="true" />
              </button>
            </div>

            {peekEvidence.length > 0 ? (
              <div className="space-y-3">
                {peekEvidence.map((ev, idx) => (
                  <div key={`${ev.article_id}-${idx}`} className="space-y-2">
                    <blockquote className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] px-4 py-3 text-[14.5px] leading-relaxed text-[var(--ink-primary)] max-w-[68ch]">
                      <Quote
                        className="mr-1.5 inline-block h-3.5 w-3.5 text-[var(--brand-forest-accent)] align-text-top"
                        aria-hidden="true"
                      />
                      <span>“{ev.verbatim_quote}”</span>
                    </blockquote>
                    <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
                      <span className="font-mono text-[11px] text-[var(--ink-secondary)] tabular-nums">
                        {formatDhakaDateTime(ev.published_time, locale)}
                      </span>
                      <a
                        href={ev.article_url}
                        target="_blank"
                        rel="noopener noreferrer"
                        className="inline-flex items-center gap-1 font-bold text-[var(--brand-forest-accent)] hover:text-[var(--brand-forest)] hover:underline"
                      >
                        <span>{dict.openOriginalArticle}</span>
                        <ExternalLink className="h-3 w-3" aria-hidden="true" />
                      </a>
                    </div>
                  </div>
                ))}
              </div>
            ) : peekArticles.length > 0 ? (
              <div className="divide-y divide-[var(--border-subtle)]">
                {peekArticles.map((art) => (
                  <div key={art.id} className="py-2 first:pt-0 last:pb-0 space-y-1">
                    <p className="font-editorial text-sm font-bold text-[var(--ink-primary)]">
                      {art.title}
                    </p>
                    <div className="flex items-center justify-between text-xs">
                      <span className="font-mono text-[11px] text-[var(--ink-secondary)] tabular-nums">
                        {formatDhakaDateTime(art.published_time, locale)}
                      </span>
                      <a
                        href={art.url}
                        target="_blank"
                        rel="noopener noreferrer"
                        className="inline-flex items-center gap-1 font-bold text-[var(--brand-forest-accent)] hover:underline"
                      >
                        <span>{dict.openOriginalArticle}</span>
                        <ExternalLink className="h-3 w-3" aria-hidden="true" />
                      </a>
                    </div>
                  </div>
                ))}
              </div>
            ) : null}

            <div className="flex justify-end border-t border-[var(--border-subtle)] pt-2.5">
              <button
                type="button"
                onClick={() => setActiveTab("evidence")}
                className="inline-flex items-center gap-1.5 text-xs font-bold text-[var(--brand-forest-accent)] hover:text-[var(--brand-forest)] hover:underline cursor-pointer"
              >
                <span>{dict.viewAllEvidence}</span>
                <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
              </button>
            </div>
          </div>
        )}
      </section>

      {/* 2) Tabbed Research Workbench */}
      <section className="space-y-5">
        <div className="broadsheet-section-rule pb-0">
          <div
            role="tablist"
            aria-label={locale === "bn" ? "গবেষণা ও যাচাই ট্যাব" : "Research workbench sections"}
            className="flex flex-wrap items-center gap-1 border-b border-[var(--border-rule)]"
          >
            {tabs.map((tab, idx) => {
              const selected = activeTab === tab.id;
              return (
                <button
                  key={tab.id}
                  ref={(el) => {
                    tabRefs.current[idx] = el;
                  }}
                  id={`workbench-tab-${tab.id}`}
                  role="tab"
                  type="button"
                  tabIndex={selected ? 0 : -1}
                  aria-selected={selected}
                  aria-controls={`workbench-panel-${tab.id}`}
                  onClick={() => setActiveTab(tab.id)}
                  onKeyDown={(e) => handleTabKeyDown(e, idx)}
                  className={`inline-flex items-center gap-2 border-b-2 px-3.5 py-2.5 text-xs sm:text-sm font-bold transition-colors cursor-pointer -mb-[1px] ${
                    selected
                      ? "border-[var(--brand-forest)] text-[var(--brand-forest)] bg-[var(--bg-surface)]"
                      : "border-transparent text-[var(--ink-secondary)] hover:text-[var(--ink-primary)] hover:border-[var(--border-rule)]"
                  }`}
                >
                  <span>{tab.label}</span>
                  <span
                    className={`rounded-[var(--radius-xs)] px-1.5 py-0.5 font-mono text-[11px] tabular-nums ${
                      selected
                        ? "bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                        : "bg-[var(--bg-surface-subtle)] text-[var(--ink-secondary)]"
                    }`}
                  >
                    {fmtNum(tab.count)}
                  </span>
                </button>
              );
            })}
          </div>
        </div>

        <div
          id={`workbench-panel-${activeTab}`}
          role="tabpanel"
          aria-labelledby={`workbench-tab-${activeTab}`}
        >
          {activeTab === "coverage" && (
            <CoverageComparator articles={articles} locale={locale} />
          )}

          {activeTab === "evidence" && (
            <ClaimEvidenceDrawer
              claims={claims}
              locale={locale}
              selectedClaimIndex={selectedClaimIndex}
              onSelectClaim={setSelectedClaimIndex}
              filterOutletId={activeOutletId}
              onClearOutletFilter={() => setActiveOutletId(null)}
              hideSectionHeader
            />
          )}

          {activeTab === "thread" && (
            <div className="space-y-4">
              {threadCount === 0 ? (
                <div className="rounded-[var(--radius-sm)] border border-dashed border-[var(--border-rule)] bg-[var(--bg-surface)] p-8 text-center space-y-2">
                  <GitBranch
                    className="mx-auto h-5 w-5 text-[var(--ink-secondary)]"
                    aria-hidden="true"
                  />
                  <p className="text-sm text-[var(--ink-secondary)]">
                    {dict.noRelatedClusters}
                  </p>
                </div>
              ) : hasFullThread ? (
                <ol className="relative space-y-3 border-l border-[var(--border-rule)] ml-2.5 pl-6">
                  {threadClusters!.map((item, idx) => {
                    const isCurrent = Boolean(
                      currentClusterId && item.id === currentClusterId,
                    );
                    const isParent = Boolean(
                      parentCluster && item.id === parentCluster.id,
                    );
                    const isFollowup = followupClusters.some(
                      (f) => f.id === item.id,
                    );
                    const roleBadge = isCurrent
                      ? locale === "bn"
                        ? "বর্তমান সংবাদ"
                        : "Current Story"
                      : isParent
                        ? dict.parentClusterLabel
                        : isFollowup
                          ? dict.followupClustersLabel
                          : locale === "bn"
                            ? "ধারাবাহিক ধাপ"
                            : "Timeline Step";

                    const relHeadline = cleanDisplayText(
                      locale === "bn" ? item.headline_bn : item.headline_en,
                    );
                    const district =
                      item.location_precision === "National"
                        ? dict.nationalScope
                        : (locale === "bn"
                            ? item.district_name_bn
                            : item.district_name_en) ||
                          PRECISION_LABELS[item.location_precision][locale];

                    const cardInner = (
                      <>
                        <div className="space-y-2">
                          <div className="flex flex-wrap items-center justify-between gap-2 text-[11px]">
                            <div className="flex flex-wrap items-center gap-1.5">
                              <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] px-1.5 py-0.5 font-mono font-bold tabular-nums text-[var(--ink-primary)]">
                                #{fmtNum(idx + 1)}
                              </span>
                              <span
                                className={`rounded-[var(--radius-xs)] border px-1.5 py-0.5 font-bold uppercase tracking-wider ${
                                  isCurrent
                                    ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                                    : "border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] text-[var(--ink-primary)]"
                                }`}
                              >
                                {roleBadge}
                              </span>
                            </div>
                            <CorroborationBadge
                              score={item.corroboration_index}
                              locale={locale}
                              size="sm"
                              showLabel={false}
                            />
                          </div>
                          <h3
                            className={`font-editorial text-[15px] font-bold leading-snug line-clamp-3 ${
                              isCurrent
                                ? "text-[var(--brand-forest)]"
                                : "text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline"
                            }`}
                          >
                            {relHeadline}
                          </h3>
                        </div>
                        <div className="flex flex-wrap items-center justify-between gap-2 border-t border-[var(--border-subtle)] pt-2 text-[11px] text-[var(--ink-secondary)]">
                          <span>{district}</span>
                          <span className="font-mono tabular-nums">
                            {formatDhakaDateTime(item.event_time, locale)}
                          </span>
                        </div>
                      </>
                    );

                    return (
                      <li key={item.id} className="relative">
                        <span
                          aria-hidden="true"
                          className={`absolute -left-[31px] top-4 flex h-3.5 w-3.5 items-center justify-center rounded-full border-2 border-[var(--brand-forest)] ${
                            isCurrent
                              ? "bg-[var(--brand-forest)]"
                              : "bg-[var(--bg-canvas)]"
                          }`}
                        >
                          {!isCurrent && (
                            <span className="h-1.5 w-1.5 rounded-full bg-[var(--brand-forest)]" />
                          )}
                        </span>
                        {isCurrent ? (
                          <article
                            aria-current="step"
                            className="flex flex-col justify-between gap-3 rounded-[var(--radius-sm)] border-2 border-[var(--brand-forest)] bg-[var(--brand-forest-tint)]/35 p-4"
                          >
                            {cardInner}
                          </article>
                        ) : (
                          <Link
                            href={`/${locale}/cluster/${item.id}`}
                            className="flex flex-col justify-between gap-3 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-4 group hover:border-[var(--brand-forest)] hover:bg-[var(--bg-surface-hover)]/40 transition-colors"
                          >
                            {cardInner}
                          </Link>
                        )}
                      </li>
                    );
                  })}
                </ol>
              ) : (
                <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
                  {[
                    ...(parentCluster
                      ? [{ item: parentCluster, badge: dict.parentClusterLabel }]
                      : []),
                    ...followupClusters.map((rel) => ({
                      item: rel,
                      badge: dict.followupClustersLabel,
                    })),
                  ].map(({ item, badge }) => {
                    const relHeadline = cleanDisplayText(
                      locale === "bn" ? item.headline_bn : item.headline_en,
                    );
                    const district =
                      item.location_precision === "National"
                        ? dict.nationalScope
                        : (locale === "bn"
                            ? item.district_name_bn
                            : item.district_name_en) ||
                          PRECISION_LABELS[item.location_precision][locale];

                    return (
                      <Link
                        key={item.id}
                        href={`/${locale}/cluster/${item.id}`}
                        className="flex flex-col justify-between gap-3 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-4 group hover:border-[var(--brand-forest)] hover:bg-[var(--bg-surface-hover)]/40 transition-colors"
                      >
                        <div className="space-y-2">
                          <div className="flex flex-wrap items-center justify-between gap-2 text-[11px]">
                            <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] px-1.5 py-0.5 font-bold uppercase tracking-wider text-[var(--ink-primary)]">
                              {badge}
                            </span>
                            <CorroborationBadge
                              score={item.corroboration_index}
                              locale={locale}
                              size="sm"
                              showLabel={false}
                            />
                          </div>
                          <h3 className="font-editorial text-[15px] font-bold text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline leading-snug line-clamp-3">
                            {relHeadline}
                          </h3>
                        </div>
                        <div className="flex flex-wrap items-center justify-between gap-2 border-t border-[var(--border-subtle)] pt-2 text-[11px] text-[var(--ink-secondary)]">
                          <span>{district}</span>
                          <span className="font-mono tabular-nums">
                            {formatDhakaDateTime(item.event_time, locale)}
                          </span>
                        </div>
                      </Link>
                    );
                  })}
                </div>
              )}
            </div>
          )}
        </div>
      </section>
    </div>
  );
}
