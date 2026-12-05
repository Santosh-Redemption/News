"use client";

import { useState } from "react";
import {
  ChevronDown,
  ChevronUp,
  GitCommitHorizontal,
  TrendingUp,
} from "lucide-react";
import { getDictionary } from "@/lib/i18n";
import { formatDhakaDateTime } from "@/lib/mapLink";
import { SourceTierBar } from "./SourceTierBar";
import { TrustScoreBadge } from "./TrustScoreBadge";
import type { LanguageCode } from "@/types/contract";
import type { ClusterRevisionItem } from "@/types/trace";

interface EventEvolutionTimelineProps {
  revisions: ClusterRevisionItem[];
  locale: LanguageCode;
}

export function EventEvolutionTimeline({
  revisions,
  locale,
}: EventEvolutionTimelineProps) {
  const dict = getDictionary(locale);
  const [expandedRevs, setExpandedRevs] = useState<Record<number, boolean>>({});

  const sorted = [...revisions].sort((a, b) => a.revision_no - b.revision_no);

  const toggleRev = (revNo: number) => {
    setExpandedRevs((prev) => ({ ...prev, [revNo]: !prev[revNo] }));
  };

  if (sorted.length === 0) {
    return (
      <section className="rounded-xl border border-[#26282e] bg-[#18191c] p-5">
        <h2 className="text-lg font-bold text-[#f5f6f8]">
          {dict.timelineTitle}
        </h2>
        <p className="mt-2 text-sm text-[#9aa0aa]">{dict.timelineEmpty}</p>
      </section>
    );
  }

  return (
    <section className="rounded-xl border border-[#26282e] bg-[#18191c] p-5 sm:p-6 space-y-5">
      <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[#24262b] pb-3">
        <div className="flex items-center gap-2">
          <GitCommitHorizontal className="h-5 w-5 text-[#2f8be6]" />
          <h2 className="text-lg font-bold text-[#f5f6f8]">
            {dict.timelineTitle}
          </h2>
        </div>
        <span className="rounded-full bg-[#222429] border border-[#2d3038] px-2.5 py-0.5 text-xs font-semibold text-[#d5d8df] tabular-nums">
          {sorted.length}{" "}
          {locale === "bn"
            ? "টি সংস্করণ"
            : sorted.length === 1
              ? "revision"
              : "revisions"}
        </span>
      </div>

      <ol className="relative space-y-6 border-l-2 border-[#2d3038] ml-3 pl-6">
        {sorted.map((rev, idx) => {
          const prevRev = idx > 0 ? sorted[idx - 1] : null;
          const scoreDelta = prevRev
            ? Number((rev.trust_score - prevRev.trust_score).toFixed(1))
            : null;
          const isExpanded = !!expandedRevs[rev.revision_no];
          const whatChanged =
            locale === "bn" ? rev.what_changed_bn : rev.what_changed_en;
          const headline = locale === "bn" ? rev.headline_bn : rev.headline_en;
          const summary = locale === "bn" ? rev.summary_bn : rev.summary_en;

          return (
            <li key={rev.revision_no} className="relative">
              <span className="absolute -left-[33px] top-1 flex h-4 w-4 items-center justify-center rounded-full border-2 border-[#2f8be6] bg-[#111214]">
                <span className="h-1.5 w-1.5 rounded-full bg-[#2f8be6]" />
              </span>

              <div className="rounded-xl border border-[#26282e] bg-[#141518] p-4 space-y-3">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="rounded bg-[#2f8be6] px-2 py-0.5 text-xs font-bold text-[#111214] tabular-nums">
                      {dict.revisionLabel} #{rev.revision_no}
                    </span>
                    <span className="text-xs font-medium text-[#9aa0aa] tabular-nums">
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
                        className={`inline-flex items-center gap-0.5 rounded px-1.5 py-0.5 text-[11px] font-bold tabular-nums ${
                          scoreDelta > 0
                            ? "bg-emerald-500/15 text-emerald-300"
                            : "bg-[#e2573c]/20 text-[#ff8770]"
                        }`}
                      >
                        <TrendingUp className="h-3 w-3" />
                        {scoreDelta > 0
                          ? `+${scoreDelta.toFixed(1)}`
                          : scoreDelta.toFixed(1)}
                      </span>
                    )}
                  </div>
                </div>

                <div className="rounded-lg border border-[#26282e] bg-[#1b1c20] px-3 py-2">
                  <span className="text-[10.5px] font-bold uppercase tracking-wider text-[#66b0ff] block">
                    {dict.whatChangedLabel}
                  </span>
                  <p className="mt-0.5 text-sm font-medium text-[#f5f6f8]">
                    {whatChanged}
                  </p>
                </div>

                <SourceTierBar
                  breakdown={rev.source_tier_breakdown}
                  locale={locale}
                  compact
                />

                <div className="flex items-center justify-between pt-1">
                  <span className="text-xs text-[#9aa0aa] tabular-nums">
                    {locale === "bn"
                      ? `ট্রিগার প্রতিবেদন: ${rev.trigger_article_ids.length}টি`
                      : `Triggered by ${rev.trigger_article_ids.length} article(s)`}
                  </span>
                  <button
                    type="button"
                    onClick={() => toggleRev(rev.revision_no)}
                    className="inline-flex items-center gap-1 text-xs font-semibold text-[#66b0ff] hover:text-white cursor-pointer"
                  >
                    <span>
                      {isExpanded ? dict.hideSnapshot : dict.showSnapshot}
                    </span>
                    {isExpanded ? (
                      <ChevronUp className="h-3.5 w-3.5" />
                    ) : (
                      <ChevronDown className="h-3.5 w-3.5" />
                    )}
                  </button>
                </div>

                {isExpanded && (
                  <div className="mt-2 space-y-2 border-t border-[#24262b] pt-3">
                    <h4 className="font-editorial text-sm font-bold text-[#f5f6f8]">
                      {headline}
                    </h4>
                    <p className="text-xs leading-relaxed text-[#9aa0aa]">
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
