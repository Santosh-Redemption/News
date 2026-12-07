"use client";

import { useMemo, useState } from "react";
import {
  ChevronDown,
  ChevronUp,
  GitCommitHorizontal,
  TrendingUp,
} from "lucide-react";
import { cleanDisplayText } from "@/lib/editorialText";
import { getDictionary } from "@/lib/i18n";
import { formatDhakaDateTime } from "@/lib/mapLink";
import { SourceTierBar } from "./SourceTierBar";
import { TrustScoreBadge } from "./TrustScoreBadge";
import type { LanguageCode } from "@/types/contract";
import type { ClusterRevisionItem } from "@/types/trace";

interface EventEvolutionTimelineProps {
  revisions: ClusterRevisionItem[];
  locale: LanguageCode;
  hideSectionHeader?: boolean;
}

export function EventEvolutionTimeline({
  revisions,
  locale,
  hideSectionHeader = false,
}: EventEvolutionTimelineProps) {
  const dict = getDictionary(locale);
  const [expandedRevs, setExpandedRevs] = useState<Record<number, boolean>>({});
  const [showAll, setShowAll] = useState(false);

  const sorted = useMemo(
    () => [...revisions].sort((a, b) => a.revision_no - b.revision_no),
    [revisions],
  );

  const milestoneRevs = useMemo(() => {
    if (sorted.length <= 5) return sorted;
    return sorted.filter((rev, idx) => {
      if (idx === 0 || idx === sorted.length - 1) return true;
      const prev = sorted[idx - 1];
      const delta = Math.abs(rev.trust_score - prev.trust_score);
      const t1Changed =
        rev.source_tier_breakdown.tier1_count !==
        prev.source_tier_breakdown.tier1_count;
      return delta >= 3 || t1Changed;
    });
  }, [sorted]);

  const hasHiddenMinorRevs =
    sorted.length > 5 && milestoneRevs.length < sorted.length;
  const displayed =
    hasHiddenMinorRevs && !showAll ? milestoneRevs : sorted;

  const toggleRev = (revNo: number) => {
    setExpandedRevs((prev) => ({ ...prev, [revNo]: !prev[revNo] }));
  };

  if (sorted.length === 0) {
    return (
      <section className="space-y-3">
        {!hideSectionHeader && (
          <div className="broadsheet-section-rule flex items-center gap-2">
            <GitCommitHorizontal className="h-5 w-5 text-[var(--brand-forest)]" aria-hidden="true" />
            <h2 className="font-editorial text-xl font-bold text-[var(--ink-primary)]">
              {dict.timelineTitle}
            </h2>
          </div>
        )}
        <p className="text-sm text-[var(--ink-secondary)]">{dict.timelineEmpty}</p>
      </section>
    );
  }

  return (
    <section className="space-y-4">
      {!hideSectionHeader && (
        <div className="broadsheet-section-rule flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <GitCommitHorizontal className="h-5 w-5 text-[var(--brand-forest)]" aria-hidden="true" />
            <h2 className="font-editorial text-xl font-bold text-[var(--ink-primary)]">
              {dict.timelineTitle}
            </h2>
          </div>
          <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-2.5 py-0.5 font-mono text-xs font-semibold text-[var(--ink-primary)] tabular-nums">
            {sorted.length}{" "}
            {locale === "bn"
              ? "টি সংস্করণ"
              : sorted.length === 1
                ? "revision"
                : "revisions"}
          </span>
        </div>
      )}

      {hasHiddenMinorRevs && (
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[var(--border-rule)] pb-3 text-xs">
          <span className="text-[var(--ink-secondary)] tabular-nums">
            {dict.milestonesSummary}:{" "}
            <strong className="font-mono text-[var(--ink-primary)]">
              {showAll ? sorted.length : milestoneRevs.length} / {sorted.length}
            </strong>
          </span>
          <button
            type="button"
            onClick={() => setShowAll((prev) => !prev)}
            className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-2.5 py-1 text-xs font-bold text-[var(--brand-forest-accent)] hover:border-[var(--brand-forest)] cursor-pointer"
          >
            {showAll
              ? dict.showMilestonesOnly
              : `${dict.showAllRevisions} (${sorted.length})`}
          </button>
        </div>
      )}

      <ol className="relative space-y-3.5 border-l border-[var(--border-rule)] ml-2.5 pl-6">
        {displayed.map((rev) => {
          const fullIdx = sorted.findIndex(
            (s) => s.revision_no === rev.revision_no,
          );
          const prevRev = fullIdx > 0 ? sorted[fullIdx - 1] : null;
          const scoreDelta = prevRev
            ? Number((rev.trust_score - prevRev.trust_score).toFixed(1))
            : null;
          const isExpanded = !!expandedRevs[rev.revision_no];
          const whatChanged = cleanDisplayText(
            locale === "bn" ? rev.what_changed_bn : rev.what_changed_en,
          );
          const headline = cleanDisplayText(
            locale === "bn" ? rev.headline_bn : rev.headline_en,
          );
          const summary = cleanDisplayText(
            locale === "bn" ? rev.summary_bn : rev.summary_en,
          );

          return (
            <li key={rev.revision_no} className="relative">
              <span
                aria-hidden="true"
                className="absolute -left-[31px] top-4 flex h-3.5 w-3.5 items-center justify-center rounded-full border-2 border-[var(--brand-forest)] bg-[var(--bg-canvas)]"
              >
                <span className="h-1.5 w-1.5 rounded-full bg-[var(--brand-forest)]" />
              </span>

              <div className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-3.5 sm:p-4 space-y-2.5">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="rounded-[var(--radius-xs)] bg-[var(--brand-forest)] px-2 py-0.5 font-mono text-xs font-bold text-[var(--rail-ink-primary)] tabular-nums">
                      #{rev.revision_no}
                    </span>
                    <span className="font-mono text-xs font-medium text-[var(--ink-secondary)] tabular-nums">
                      {formatDhakaDateTime(rev.created_at, locale)}
                    </span>
                  </div>

                  <div className="flex flex-wrap items-center gap-2">
                    <TrustScoreBadge
                      score={rev.trust_score}
                      locale={locale}
                      size="sm"
                      showLabel={false}
                    />
                    {scoreDelta !== null && scoreDelta !== 0 && (
                      <span
                        className={`inline-flex items-center gap-0.5 rounded-[var(--radius-xs)] px-1.5 py-0.5 font-mono text-[11px] font-bold tabular-nums ${
                          scoreDelta > 0
                            ? "bg-[var(--status-verified-tint)] text-[var(--status-verified-ink)]"
                            : "bg-[var(--tier-3-tint)] text-[var(--tier-3-ink)]"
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

                <p className="text-sm font-medium leading-relaxed text-[var(--ink-primary)]">
                  {whatChanged}
                </p>

                <div className="flex flex-wrap items-center justify-between gap-2 border-t border-[var(--border-subtle)] pt-2">
                  <div className="flex flex-wrap items-center gap-3">
                    <SourceTierBar
                      breakdown={rev.source_tier_breakdown}
                      locale={locale}
                      variant="mini"
                    />
                    <span className="font-mono text-[11px] text-[var(--ink-secondary)] tabular-nums">
                      {locale === "bn"
                        ? `ট্রিগার: ${rev.trigger_article_ids.length}টি`
                        : `${rev.trigger_article_ids.length} trigger(s)`}
                    </span>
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
                    <p className="max-w-[68ch] text-sm leading-relaxed text-[var(--ink-secondary)]">
                      {summary}
                    </p>
                  </div>
                )}
              </div>
            </li>
          );
        })}
      </ol>
    </section>
  );
}
