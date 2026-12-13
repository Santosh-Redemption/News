import Link from "next/link";
import { cleanDisplayText } from "@/lib/editorialText";
import { CONTENT_TYPE_LABELS, getDictionary } from "@/lib/i18n";
import { formatDhakaDateTime, formatRelativeDhakaTime } from "@/lib/mapLink";
import type { LanguageCode, NewsPinDetail } from "@/types/contract";
import type { ContentType } from "@/types/trace";

export interface OpinionAnalysisEntry {
  contentType: Exclude<ContentType, "news">;
  item: NewsPinDetail;
}

interface OpinionAnalysisBandProps {
  entries: OpinionAnalysisEntry[];
  locale: LanguageCode;
  referenceNowMs: number;
}

function contentTypeTone(ct: Exclude<ContentType, "news">): string {
  if (ct === "analysis") {
    return "bg-[var(--scope-national-tint)] text-[var(--scope-national-ink)] border-[var(--scope-national)]/35";
  }
  if (ct === "editorial") {
    return "bg-[var(--brand-forest-tint)] text-[var(--brand-forest)] border-[var(--brand-forest)]/30";
  }
  if (ct === "opinion") {
    return "bg-[var(--scope-local-tint)] text-[var(--scope-local-ink)] border-[var(--scope-local)]/35";
  }
  return "bg-[var(--corr-single-tint)] text-[var(--corr-single-ink)] border-[var(--corr-single)]/35";
}

export function OpinionAnalysisBand({
  entries,
  locale,
  referenceNowMs,
}: OpinionAnalysisBandProps) {
  if (entries.length === 0) return null;
  const dict = getDictionary(locale);

  return (
    <section className="space-y-4">
      <div className="broadsheet-section-rule flex flex-wrap items-baseline justify-between gap-3">
        <div>
          <h2 className="font-editorial text-2xl font-bold text-[var(--ink-primary)]">
            {dict.opinionDeskTitle}
          </h2>
          <p className="mt-1 text-xs text-[var(--ink-secondary)]">
            {dict.opinionDeskSubtitle}
          </p>
        </div>
      </div>

      <div className="grid grid-cols-1 gap-5 sm:grid-cols-2 xl:grid-cols-4">
        {entries.map(({ contentType, item }) => {
          const headline = cleanDisplayText(
            locale === "bn" ? item.headline_bn : item.headline_en,
          );
          const summary = cleanDisplayText(
            locale === "bn" ? item.summary_bn : item.summary_en,
          );
          const leadOutlet = item.sources[0]
            ? locale === "bn"
              ? item.sources[0].outlet_name_bn
              : item.sources[0].outlet_name_en
            : null;
          const exactTime = formatDhakaDateTime(item.event_time, locale);
          const relTime = formatRelativeDhakaTime(
            item.event_time,
            locale,
            referenceNowMs,
          );

          return (
            <Link
              key={`opinion-${contentType}-${item.id}`}
              href={`/${locale}/cluster/${item.id}`}
              className="flex flex-col justify-between rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-4 space-y-3 hover:border-[var(--brand-forest)] hover:bg-[var(--bg-surface-hover)]/60 transition-colors group"
            >
              <div className="space-y-2">
                <h3 className="font-editorial text-[16.5px] font-bold leading-snug text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline line-clamp-3">
                  {headline}
                </h3>
                <p className="text-xs leading-relaxed text-[var(--ink-secondary)] line-clamp-2">
                  {summary}
                </p>
              </div>

              <div className="flex flex-wrap items-center justify-between gap-2 border-t border-[var(--border-subtle)] pt-2.5 text-[11px]">
                <span
                  className={`rounded-[var(--radius-xs)] border px-2 py-0.5 font-bold uppercase tracking-wider ${contentTypeTone(contentType)}`}
                >
                  {CONTENT_TYPE_LABELS[contentType][locale]}
                </span>
                <div className="flex items-center gap-1.5 text-[var(--ink-secondary)] min-w-0">
                  {leadOutlet && (
                    <span className="truncate font-semibold text-[var(--ink-primary)]">
                      {leadOutlet}
                    </span>
                  )}
                  <time
                    dateTime={item.event_time}
                    title={exactTime}
                    className="font-mono shrink-0 tabular-nums"
                  >
                    {relTime}
                  </time>
                </div>
              </div>
            </Link>
          );
        })}
      </div>
    </section>
  );
}
