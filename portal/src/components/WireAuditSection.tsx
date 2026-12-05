import { Copy, ExternalLink, FileCheck2 } from "lucide-react";
import { getDictionary, TIER_LABELS } from "@/lib/i18n";
import { formatDhakaDateTime } from "@/lib/mapLink";
import type { LanguageCode } from "@/types/contract";
import type { TraceArticleItem } from "@/types/trace";

interface WireAuditSectionProps {
  articles: TraceArticleItem[];
  locale: LanguageCode;
}

export function WireAuditSection({ articles, locale }: WireAuditSectionProps) {
  const dict = getDictionary(locale);

  const originals = articles.filter((a) => !a.is_wire_duplicate);
  const duplicates = articles.filter((a) => a.is_wire_duplicate);
  const articleById = new Map(articles.map((a) => [a.id, a]));

  return (
    <section className="rounded-xl border border-[#26282e] bg-[#18191c] p-5 sm:p-6 space-y-5">
      <div className="border-b border-[#24262b] pb-3">
        <h2 className="text-lg font-bold text-[#f5f6f8]">
          {dict.wireAuditTitle}
        </h2>
        <p className="text-xs text-[#9aa0aa] mt-0.5">{dict.wireAuditSubtitle}</p>
      </div>

      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        {/* Original Articles */}
        <div className="space-y-3">
          <div className="flex items-center justify-between">
            <span className="inline-flex items-center gap-1.5 text-sm font-bold text-emerald-400">
              <FileCheck2 className="h-4 w-4" />
              <span>{dict.originalReportingTab}</span>
            </span>
            <span className="rounded-full bg-emerald-500/15 px-2.5 py-0.5 text-xs font-bold text-emerald-300 tabular-nums">
              {originals.length}
            </span>
          </div>

          {originals.length === 0 ? (
            <p className="rounded-lg border border-dashed border-[#2d3038] p-4 text-xs text-[#9aa0aa]">
              {dict.noOriginalArticles}
            </p>
          ) : (
            <ul className="space-y-2.5">
              {originals.map((art) => {
                const outletName =
                  locale === "bn" ? art.outlet_name_bn : art.outlet_name_en;
                return (
                  <li
                    key={art.id}
                    className="rounded-lg border border-[#26282e] bg-[#141518] p-3.5 space-y-1.5"
                  >
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="text-xs font-bold text-[#f5f6f8]">
                          {outletName}
                        </span>
                        <span className="rounded border border-[#2d3038] bg-[#1b1c20] px-1.5 py-0.5 text-[10px] font-semibold text-[#d5d8df]">
                          {TIER_LABELS[art.tier][locale]}
                        </span>
                        <span className="rounded bg-[#222429] px-1.5 py-0.5 text-[10px] font-semibold uppercase text-[#9aa0aa]">
                          {art.language}
                        </span>
                      </div>
                      <span className="text-[11px] text-[#9aa0aa] tabular-nums">
                        {formatDhakaDateTime(art.published_time, locale)}
                      </span>
                    </div>
                    <p className="text-sm font-medium text-[#f5f6f8]">
                      {art.title}
                    </p>
                    <div className="flex items-center justify-between pt-1">
                      <span className="font-mono text-[10px] text-[#6f7682]">
                        {art.id.slice(0, 8)}
                      </span>
                      <a
                        href={art.url}
                        target="_blank"
                        rel="noopener noreferrer"
                        className="inline-flex items-center gap-1 text-xs font-semibold text-[#66b0ff] hover:text-white hover:underline"
                      >
                        <span>{dict.openOriginalArticle}</span>
                        <ExternalLink className="h-3 w-3" />
                      </a>
                    </div>
                  </li>
                );
              })}
            </ul>
          )}
        </div>

        {/* Wire / Syndicated Duplicates */}
        <div className="space-y-3">
          <div className="flex items-center justify-between">
            <span className="inline-flex items-center gap-1.5 text-sm font-bold text-[#d5d8df]">
              <Copy className="h-4 w-4 text-[#9aa0aa]" />
              <span>{dict.wireDuplicatesTab}</span>
            </span>
            <span className="rounded-full bg-[#222429] border border-[#2d3038] px-2.5 py-0.5 text-xs font-bold text-[#d5d8df] tabular-nums">
              {duplicates.length}
            </span>
          </div>

          {duplicates.length === 0 ? (
            <p className="rounded-lg border border-dashed border-[#2d3038] p-4 text-xs text-[#9aa0aa]">
              {dict.noWireDuplicates}
            </p>
          ) : (
            <ul className="space-y-2.5">
              {duplicates.map((art) => {
                const outletName =
                  locale === "bn" ? art.outlet_name_bn : art.outlet_name_en;
                const parentArt = art.duplicate_of_article_id
                  ? articleById.get(art.duplicate_of_article_id)
                  : undefined;
                const parentLabel = parentArt
                  ? `${locale === "bn" ? parentArt.outlet_name_bn : parentArt.outlet_name_en} (${parentArt.id.slice(0, 8)})`
                  : art.duplicate_of_article_id
                    ? art.duplicate_of_article_id.slice(0, 8)
                    : "—";

                return (
                  <li
                    key={art.id}
                    className="rounded-lg border border-dashed border-[#323642] bg-[#141518]/80 p-3.5 space-y-1.5"
                  >
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="text-xs font-bold text-[#d5d8df]">
                          {outletName}
                        </span>
                        <span className="rounded border border-[#2d3038] bg-[#1b1c20] px-1.5 py-0.5 text-[10px] font-semibold text-[#9aa0aa]">
                          {TIER_LABELS[art.tier][locale]}
                        </span>
                      </div>
                      <span className="text-[11px] text-[#9aa0aa] tabular-nums">
                        {formatDhakaDateTime(art.published_time, locale)}
                      </span>
                    </div>
                    <p className="text-sm text-[#b5bac4]">{art.title}</p>
                    <div className="flex flex-wrap items-center justify-between gap-2 pt-1 text-xs">
                      <span className="inline-flex items-center gap-1 rounded bg-[#e2573c]/15 border border-[#e2573c]/35 px-2 py-0.5 text-[11px] font-medium text-[#ff8770]">
                        <span>{dict.duplicateOfLabel}</span>
                        <span className="font-mono">{parentLabel}</span>
                      </span>
                      <a
                        href={art.url}
                        target="_blank"
                        rel="noopener noreferrer"
                        className="inline-flex items-center gap-1 text-xs font-semibold text-[#9aa0aa] hover:text-[#f5f6f8] hover:underline"
                      >
                        <span>{dict.openOriginalArticle}</span>
                        <ExternalLink className="h-3 w-3" />
                      </a>
                    </div>
                  </li>
                );
              })}
            </ul>
          )}
        </div>
      </div>
    </section>
  );
}
