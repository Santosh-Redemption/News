"use client";

import { useMemo, useState } from "react";
import {
  ChevronDown,
  ChevronUp,
  ExternalLink,
  GitCommitHorizontal,
  TrendingUp,
} from "lucide-react";
import { cleanDisplayText } from "@/lib/editorialText";
import { getDictionary, SCOPE_SHORT_LABELS } from "@/lib/i18n";
import { formatDhakaDateTime } from "@/lib/mapLink";
import { scopeChipSolidClass, scopeOutlineHoverClass } from "@/lib/scopeUi";
import { AttributedSummary } from "./AttributedSummary";
import { CorroborationBadge } from "./CorroborationBadge";
import { CoverageScopeBar } from "./CoverageScopeBar";
import type { ArticleSource, LanguageCode } from "@/types/contract";
import type { ClusterRevisionItem, TraceArticleItem } from "@/types/trace";

interface EventEvolutionTimelineProps {
  revisions: ClusterRevisionItem[];
  articles?: TraceArticleItem[];
  locale: LanguageCode;
  hideSectionHeader?: boolean;
  variant?: "full" | "rail";
}

const INITIAL_VISIBLE = 5;

export function EventEvolutionTimeline({
  revisions,
  articles = [],
  locale,
  hideSectionHeader = false,
  variant = "full",
}: EventEvolutionTimelineProps) {
  const dict = getDictionary(locale);
  const [expandedRevs, setExpandedRevs] = useState<Record<number, boolean>>({});
  const [showAll, setShowAll] = useState(false);

  const isRail = variant === "rail";
  const fmtNum = (n: number) =>
    locale === "bn" ? new Intl.NumberFormat("bn-BD").format(n) : String(n);

  const chronological = useMemo(
    () => [...revisions].sort((a, b) => a.revision_no - b.revision_no),
    [revisions],
  );

  const prevByRevNo = useMemo(() => {
    const map = new Map<number, ClusterRevisionItem>();
    for (let i = 1; i < chronological.length; i++) {
      map.set(chronological[i].revision_no, chronological[i - 1]);
    }
    return map;
  }, [chronological]);

  const articleById = useMemo(
    () => new Map(articles.map((a) => [a.id, a])),
    [articles],
  );

  const summarySources = useMemo<ArticleSource[]>(() => {
    const byOutlet = new Map<string, TraceArticleItem>();
    for (const art of articles) {
      const existing = byOutlet.get(art.outlet_id);
      if (!existing || (existing.is_wire_duplicate && !art.is_wire_duplicate)) {
        byOutlet.set(art.outlet_id, art);
      }
    }
    return Array.from(byOutlet.values()).map((art) => ({
      outlet_id: art.outlet_id,
      outlet_name_en: art.outlet_name_en,
      outlet_name_bn: art.outlet_name_bn,
      outlet_scope: art.outlet_scope,
      language: art.language,
      is_wire_duplicate: art.is_wire_duplicate,
      title: art.title,
      url: art.url,
      published_time: art.published_time,
    }));
  }, [articles]);

  const reverseChronological = useMemo(
    () => [...chronological].reverse(),
    [chronological],
  );

  const hasOlderRevs = reverseChronological.length > INITIAL_VISIBLE;
  const displayed = useMemo(
    () =>
      hasOlderRevs && !showAll
        ? reverseChronological.slice(0, INITIAL_VISIBLE)
        : reverseChronological,
    [reverseChronological, hasOlderRevs, showAll],
  );
  const hiddenCount = Math.max(0, reverseChronological.length - displayed.length);

  const latestRevNo =
    chronological[chronological.length - 1]?.revision_no ?? null;

  const toggleRev = (revNo: number) => {
    setExpandedRevs((prev) => ({ ...prev, [revNo]: !prev[revNo] }));
  };

  const getTriggerOutlets = (triggerIds: string[]): TraceArticleItem[] => {
    const seenArticles = new Set<string>();
    const out: TraceArticleItem[] = [];
    for (const tid of triggerIds) {
      const art = articleById.get(tid);
      if (art && !seenArticles.has(art.id)) {
        seenArticles.add(art.id);
        out.push(art);
      }
    }
    return out;
  };

  const countLabel = `${fmtNum(chronological.length)} ${
    locale === "bn"
      ? "টি সংস্করণ"
      : chronological.length === 1
        ? "revision"
        : "revisions"
  }`;

  if (chronological.length === 0) {
    if (isRail) {
      return (
        <section className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-4 sm:p-5 space-y-3">
          <div className="flex items-center gap-2 border-b border-[var(--border-rule)] pb-2.5">
            <GitCommitHorizontal
              className="h-4 w-4 text-[var(--brand-forest)] shrink-0"
              aria-hidden="true"
            />
            <h2 className="font-editorial text-base font-bold text-[var(--ink-primary)]">
              {dict.timelineTitle}
            </h2>
          </div>
          <p className="text-xs text-[var(--ink-secondary)]">{dict.timelineEmpty}</p>
        </section>
      );
    }

    return (
      <section className="space-y-3">
        {!hideSectionHeader && (
          <div className="broadsheet-section-rule flex items-center gap-2">
            <GitCommitHorizontal
              className="h-5 w-5 text-[var(--brand-forest)]"
              aria-hidden="true"
            />
            <h2 className="font-editorial text-xl font-bold text-[var(--ink-primary)]">
              {dict.timelineTitle}
            </h2>
          </div>
        )}
        <p className="text-sm text-[var(--ink-secondary)]">{dict.timelineEmpty}</p>
      </section>
    );
  }

  const timelineNodes = (
    <ol
      className={
        isRail
          ? "relative space-y-3.5 border-l border-[var(--border-rule)] ml-2 pl-4"
          : "relative space-y-3.5 border-l border-[var(--border-rule)] ml-2.5 pl-6"
      }
    >
      {displayed.map((rev) => {
        const prevRev = prevByRevNo.get(rev.revision_no) ?? null;
        const scoreDelta = prevRev
          ? Number(
              (rev.corroboration_index - prevRev.corroboration_index).toFixed(1),
            )
          : null;
        const isExpanded = !!expandedRevs[rev.revision_no];
        const isLatest =
          chronological.length > 1 && rev.revision_no === latestRevNo;
        const triggerOutlets = getTriggerOutlets(rev.trigger_article_ids);
        const whatChanged = cleanDisplayText(
          locale === "bn" ? rev.what_changed_bn : rev.what_changed_en,
        );
        const headline = cleanDisplayText(
          locale === "bn" ? rev.headline_bn : rev.headline_en,
        );
        const summary = cleanDisplayText(
          locale === "bn" ? rev.summary_bn : rev.summary_en,
        );

        const triggerChips =
          triggerOutlets.length > 0 ? (
            <div className="flex flex-wrap items-center gap-1.5">
              {triggerOutlets.map((art) => {
                const outletName =
                  locale === "bn" ? art.outlet_name_bn : art.outlet_name_en;
                return (
                  <a
                    key={art.id}
                    href={art.url}
                    target="_blank"
                    rel="noopener noreferrer"
                    title={
                      rev.revision_no > 1
                        ? `${dict.newSourceAddedPrefix}: ${outletName}`
                        : `${dict.initialSourcePrefix}: ${outletName}`
                    }
                    className={`inline-flex items-center gap-1 rounded-[var(--radius-xs)] border px-2 py-0.5 text-[11px] font-semibold transition-colors ${scopeOutlineHoverClass(art.outlet_scope)}`}
                  >
                    {rev.revision_no > 1 && (
                      <span aria-hidden="true" className="font-mono font-bold">
                        +
                      </span>
                    )}
                    <span>{outletName}</span>
                    <span
                      className={`rounded-[1px] px-1 font-mono text-[9.5px] font-bold ${scopeChipSolidClass(art.outlet_scope)}`}
                    >
                      {SCOPE_SHORT_LABELS[art.outlet_scope][locale]}
                    </span>
                    <ExternalLink
                      className="h-2.5 w-2.5 opacity-75"
                      aria-hidden="true"
                    />
                  </a>
                );
              })}
            </div>
          ) : (
            <span className="font-mono text-[11px] text-[var(--ink-secondary)] tabular-nums">
              {locale === "bn"
                ? `ট্রিগার: ${fmtNum(rev.trigger_article_ids.length)}টি`
                : `${rev.trigger_article_ids.length} trigger(s)`}
            </span>
          );

        if (isRail) {
          return (
            <li
              key={rev.revision_no}
              className="relative border-b border-[var(--border-subtle)] pb-3.5 last:border-b-0 last:pb-0"
            >
              <span
                aria-hidden="true"
                className={`absolute -left-[23px] top-1.5 flex h-3 w-3 items-center justify-center rounded-full border-2 border-[var(--brand-forest)] ${
                  isLatest
                    ? "bg-[var(--brand-forest)]"
                    : "bg-[var(--bg-surface)]"
                }`}
              >
                {!isLatest && (
                  <span className="h-1 w-1 rounded-full bg-[var(--brand-forest)]" />
                )}
              </span>

              <div className="space-y-2">
                <div className="flex flex-wrap items-center justify-between gap-1.5">
                  <div className="flex flex-wrap items-center gap-1.5">
                    <span className="rounded-[var(--radius-xs)] bg-[var(--brand-forest)] px-1.5 py-0.5 font-mono text-[11px] font-bold text-[var(--rail-ink-primary)] tabular-nums">
                      #{rev.revision_no}
                    </span>
                    {isLatest && (
                      <span className="rounded-[var(--radius-xs)] border border-[var(--status-verified)]/35 bg-[var(--status-verified-tint)] px-1.5 py-0.5 text-[10px] font-bold uppercase tracking-wider text-[var(--status-verified-ink)]">
                        {dict.latestRevisionBadge}
                      </span>
                    )}
                  </div>

                  <div className="flex flex-wrap items-center gap-1.5">
                    <CorroborationBadge
                      score={rev.corroboration_index}
                      locale={locale}
                      size="sm"
                      showLabel={false}
                    />
                    {scoreDelta !== null && scoreDelta !== 0 && (
                      <span
                        className={`inline-flex items-center gap-0.5 rounded-[var(--radius-xs)] px-1.5 py-0.5 font-mono text-[10.5px] font-bold tabular-nums ${
                          scoreDelta > 0
                            ? "bg-[var(--status-verified-tint)] text-[var(--status-verified-ink)]"
                            : "bg-[var(--corr-single-tint)] text-[var(--corr-single-ink)]"
                        }`}
                      >
                        <TrendingUp className="h-2.5 w-2.5" aria-hidden="true" />
                        {scoreDelta > 0
                          ? `+${scoreDelta.toFixed(1)}`
                          : scoreDelta.toFixed(1)}
                      </span>
                    )}
                  </div>
                </div>

                <div className="font-mono text-[11px] text-[var(--ink-secondary)] tabular-nums">
                  {formatDhakaDateTime(rev.created_at, locale)}
                </div>

                {triggerChips}

                <p className="text-[13px] leading-relaxed text-[var(--ink-primary)]">
                  {whatChanged}
                </p>

                <div className="flex flex-wrap items-center justify-between gap-2 pt-0.5">
                  <CoverageScopeBar
                    breakdown={rev.coverage_breakdown}
                    locale={locale}
                    variant="mini"
                  />
                  <button
                    type="button"
                    aria-expanded={isExpanded}
                    onClick={() => toggleRev(rev.revision_no)}
                    className="inline-flex items-center gap-1 text-[11.5px] font-bold text-[var(--brand-forest-accent)] hover:text-[var(--brand-forest)] hover:underline cursor-pointer"
                  >
                    <span>
                      {isExpanded ? dict.hideSnapshot : dict.showSnapshot}
                    </span>
                    {isExpanded ? (
                      <ChevronUp className="h-3.5 w-3.5" aria-hidden="true" />
                    ) : (
                      <ChevronDown className="h-3.5 w-3.5" aria-hidden="true" />
                    )}
                  </button>
                </div>

                {isExpanded && (
                  <div className="rounded-[var(--radius-xs)] bg-[var(--bg-surface-subtle)] p-2.5 space-y-1.5">
                    <h3 className="font-editorial text-sm font-bold text-[var(--ink-primary)] leading-snug">
                      {headline}
                    </h3>
                    <AttributedSummary
                      summary={summary}
                      sources={summarySources}
                      locale={locale}
                      className="text-xs leading-relaxed text-[var(--ink-secondary)]"
                    />
                  </div>
                )}
              </div>
            </li>
          );
        }

        return (
          <li key={rev.revision_no} className="relative">
            <span
              aria-hidden="true"
              className={`absolute -left-[31px] top-4 flex h-3.5 w-3.5 items-center justify-center rounded-full border-2 border-[var(--brand-forest)] ${
                isLatest ? "bg-[var(--brand-forest)]" : "bg-[var(--bg-canvas)]"
              }`}
            >
              {!isLatest && (
                <span className="h-1.5 w-1.5 rounded-full bg-[var(--brand-forest)]" />
              )}
            </span>

            <div className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-3.5 sm:p-4 space-y-2.5">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex flex-wrap items-center gap-2">
                  <span className="rounded-[var(--radius-xs)] bg-[var(--brand-forest)] px-2 py-0.5 font-mono text-xs font-bold text-[var(--rail-ink-primary)] tabular-nums">
                    #{rev.revision_no}
                  </span>
                  {isLatest && (
                    <span className="rounded-[var(--radius-xs)] border border-[var(--status-verified)]/35 bg-[var(--status-verified-tint)] px-2 py-0.5 text-[10.5px] font-bold uppercase tracking-wider text-[var(--status-verified-ink)]">
                      {dict.latestRevisionBadge}
                    </span>
                  )}
                  <span className="font-mono text-xs font-medium text-[var(--ink-secondary)] tabular-nums">
                    {formatDhakaDateTime(rev.created_at, locale)}
                  </span>
                </div>

                <div className="flex flex-wrap items-center gap-2">
                  <CorroborationBadge
                    score={rev.corroboration_index}
                    locale={locale}
                    size="sm"
                    showLabel={false}
                  />
                  {scoreDelta !== null && scoreDelta !== 0 && (
                    <span
                      className={`inline-flex items-center gap-0.5 rounded-[var(--radius-xs)] px-1.5 py-0.5 font-mono text-[11px] font-bold tabular-nums ${
                        scoreDelta > 0
                          ? "bg-[var(--status-verified-tint)] text-[var(--status-verified-ink)]"
                          : "bg-[var(--corr-single-tint)] text-[var(--corr-single-ink)]"
                      }`}
                    >
                      <TrendingUp className="h-3 w-3" aria-hidden="true" />
                      {scoreDelta > 0
                        ? `+${scoreDelta.toFixed(1)}`
                        : scoreDelta.toFixed(1)}
                    </span>
                  )}
                </div>
              </div>

              {triggerOutlets.length > 0 && triggerChips}

              <p className="text-sm font-medium leading-relaxed text-[var(--ink-primary)]">
                {whatChanged}
              </p>

              <div className="flex flex-wrap items-center justify-between gap-2 border-t border-[var(--border-subtle)] pt-2">
                <div className="flex flex-wrap items-center gap-3">
                  <CoverageScopeBar
                    breakdown={rev.coverage_breakdown}
                    locale={locale}
                    variant="mini"
                  />
                  {triggerOutlets.length === 0 && triggerChips}
                </div>
                <button
                  type="button"
                  aria-expanded={isExpanded}
                  onClick={() => toggleRev(rev.revision_no)}
                  className="inline-flex items-center gap-1 text-xs font-bold text-[var(--brand-forest-accent)] hover:text-[var(--brand-forest)] hover:underline cursor-pointer"
                >
                  <span>
                    {isExpanded ? dict.hideSnapshot : dict.showSnapshot}
                  </span>
                  {isExpanded ? (
                    <ChevronUp className="h-3.5 w-3.5" aria-hidden="true" />
                  ) : (
                    <ChevronDown className="h-3.5 w-3.5" aria-hidden="true" />
                  )}
                </button>
              </div>

              {isExpanded && (
                <div className="mt-2 space-y-2 border-t border-[var(--border-rule)] pt-3">
                  <h3 className="font-editorial text-base font-bold text-[var(--ink-primary)]">
                    {headline}
                  </h3>
                  <AttributedSummary
                    summary={summary}
                    sources={summarySources}
                    locale={locale}
                    className="max-w-[68ch] text-sm leading-relaxed text-[var(--ink-secondary)]"
                  />
                </div>
              )}
            </div>
          </li>
        );
      })}
    </ol>
  );

  const toggleControl = hasOlderRevs && (
    <div className={isRail ? "pt-1 flex justify-center border-t border-[var(--border-subtle)]" : "pt-2 flex justify-center"}>
      <button
        type="button"
        onClick={() => setShowAll((prev) => !prev)}
        className="w-full rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-3 py-1.5 text-xs font-bold text-[var(--brand-forest-accent)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest)] hover:text-[var(--rail-ink-primary)] transition-colors cursor-pointer tabular-nums"
      >
        {showAll
          ? dict.showLatestRevisions
          : `${dict.showOlderRevisions} (+${fmtNum(hiddenCount)})`}
      </button>
    </div>
  );

  if (isRail) {
    return (
      <section className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-4 sm:p-5 space-y-3.5">
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[var(--border-rule)] pb-2.5">
          <div className="flex items-center gap-2">
            <GitCommitHorizontal
              className="h-4 w-4 text-[var(--brand-forest)] shrink-0"
              aria-hidden="true"
            />
            <h2 className="font-editorial text-base font-bold text-[var(--ink-primary)]">
              {dict.timelineTitle}
            </h2>
          </div>
          <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] px-2 py-0.5 font-mono text-[11px] font-semibold text-[var(--ink-primary)] tabular-nums">
            {countLabel}
          </span>
        </div>

        {timelineNodes}
        {toggleControl}
      </section>
    );
  }

  return (
    <section className="space-y-4">
      {!hideSectionHeader && (
        <div className="broadsheet-section-rule flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <GitCommitHorizontal
              className="h-5 w-5 text-[var(--brand-forest)]"
              aria-hidden="true"
            />
            <h2 className="font-editorial text-xl font-bold text-[var(--ink-primary)]">
              {dict.timelineTitle}
            </h2>
          </div>
          <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-2.5 py-0.5 font-mono text-xs font-semibold text-[var(--ink-primary)] tabular-nums">
            {countLabel}
          </span>
        </div>
      )}

      {timelineNodes}
      {toggleControl}
    </section>
  );
}
