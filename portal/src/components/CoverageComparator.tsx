"use client";

import { useMemo, useState } from "react";
import { ArrowUpDown, Copy, ExternalLink, FileCheck2, Search } from "lucide-react";
import { getDictionary, SCOPE_LABELS } from "@/lib/i18n";
import { formatDhakaDateTime } from "@/lib/mapLink";
import { SCOPE_SORT_ORDER, scopeBadgeToneClass } from "@/lib/scopeUi";
import type { LanguageCode, OutletScope } from "@/types/contract";
import type { TraceArticleItem } from "@/types/trace";

interface CoverageComparatorProps {
  articles: TraceArticleItem[];
  locale: LanguageCode;
}

type StatusFilter = "all" | "original" | "wire";
type ScopeFilter = "all" | OutletScope;
type LangFilter = "all" | "bn" | "en";
type SortMode = "chronological" | "scope";

const PAGE_STEP = 12;

export function CoverageComparator({
  articles,
  locale,
}: CoverageComparatorProps) {
  const dict = getDictionary(locale);
  const [statusFilter, setStatusFilter] = useState<StatusFilter>("all");
  const [scopeFilter, setScopeFilter] = useState<ScopeFilter>("all");
  const [langFilter, setLangFilter] = useState<LangFilter>("all");
  const [query, setQuery] = useState("");
  const [sortMode, setSortMode] = useState<SortMode>("chronological");
  const [visibleLimit, setVisibleLimit] = useState(PAGE_STEP);

  const articleById = useMemo(
    () => new Map(articles.map((a) => [a.id, a])),
    [articles],
  );

  const counts = useMemo(() => {
    let original = 0;
    let wire = 0;
    let international = 0;
    let national = 0;
    let local = 0;
    let bn = 0;
    let en = 0;
    for (const a of articles) {
      if (a.is_wire_duplicate) wire += 1;
      else original += 1;
      if (a.outlet_scope === "international") international += 1;
      else if (a.outlet_scope === "national") national += 1;
      else local += 1;
      if (a.language === "bn") bn += 1;
      else en += 1;
    }
    return {
      total: articles.length,
      original,
      wire,
      international,
      national,
      local,
      bn,
      en,
    };
  }, [articles]);

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    const list = articles.filter((art) => {
      if (statusFilter === "original" && art.is_wire_duplicate) return false;
      if (statusFilter === "wire" && !art.is_wire_duplicate) return false;
      if (scopeFilter !== "all" && art.outlet_scope !== scopeFilter) return false;
      if (langFilter !== "all" && art.language !== langFilter) return false;
      if (q) {
        const hay = `${art.title} ${art.outlet_name_en} ${art.outlet_name_bn}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });

    return [...list].sort((a, b) => {
      if (sortMode === "scope") {
        if (a.is_wire_duplicate !== b.is_wire_duplicate) {
          return a.is_wire_duplicate ? 1 : -1;
        }
        const diff =
          SCOPE_SORT_ORDER[a.outlet_scope] - SCOPE_SORT_ORDER[b.outlet_scope];
        if (diff !== 0) return diff;
      }
      return (
        new Date(a.published_time).getTime() -
        new Date(b.published_time).getTime()
      );
    });
  }, [articles, statusFilter, scopeFilter, langFilter, query, sortMode]);

  const displayed = filtered.slice(0, visibleLimit);
  const remaining = Math.max(0, filtered.length - displayed.length);

  const pillClass = (active: boolean) =>
    `rounded-[var(--radius-xs)] border px-2.5 py-1 text-xs font-semibold transition-colors cursor-pointer ${
      active
        ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
        : "border-[var(--border-rule)] bg-[var(--bg-surface)] text-[var(--ink-secondary)] hover:border-[var(--brand-forest)] hover:text-[var(--ink-primary)]"
    }`;

  return (
    <div className="space-y-4">
      {/* Filter & Search Toolbar */}
      <div className="space-y-3 border-b border-[var(--border-rule)] pb-4">
        <div className="flex flex-col gap-2.5 sm:flex-row sm:items-center sm:justify-between">
          <div className="relative flex-1 max-w-md">
            <Search
              className="pointer-events-none absolute left-3 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-[var(--ink-secondary)]"
              aria-hidden="true"
            />
            <input
              type="search"
              value={query}
              onChange={(e) => {
                setQuery(e.target.value);
                setVisibleLimit(PAGE_STEP);
              }}
              placeholder={dict.coverageSearchPlaceholder}
              aria-label={dict.coverageSearchPlaceholder}
              className="w-full rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] py-1.5 pl-8 pr-3 text-xs text-[var(--ink-primary)] placeholder:text-[var(--ink-muted)] focus:border-[var(--brand-forest-accent)] focus:outline-none"
            />
          </div>

          <button
            type="button"
            onClick={() =>
              setSortMode((m) => (m === "chronological" ? "scope" : "chronological"))
            }
            className="inline-flex items-center gap-1.5 self-start sm:self-auto rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-2.5 py-1.5 text-xs font-semibold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] cursor-pointer"
          >
            <ArrowUpDown className="h-3.5 w-3.5 text-[var(--ink-secondary)]" aria-hidden="true" />
            <span>
              {sortMode === "scope" ? dict.sortByScope : dict.sortChronological}
            </span>
          </button>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          {/* Status Filter */}
          <div className="flex flex-wrap items-center gap-1.5" role="group" aria-label={locale === "bn" ? "প্রতিবেদনের ধরন" : "Reporting type"}>
            <button
              type="button"
              aria-pressed={statusFilter === "all"}
              onClick={() => {
                setStatusFilter("all");
                setVisibleLimit(PAGE_STEP);
              }}
              className={pillClass(statusFilter === "all")}
            >
              {dict.filterAll} ({counts.total})
            </button>
            <button
              type="button"
              aria-pressed={statusFilter === "original"}
              onClick={() => {
                setStatusFilter("original");
                setVisibleLimit(PAGE_STEP);
              }}
              className={pillClass(statusFilter === "original")}
            >
              {dict.filterOriginal} ({counts.original})
            </button>
            {counts.wire > 0 && (
              <button
                type="button"
                aria-pressed={statusFilter === "wire"}
                onClick={() => {
                  setStatusFilter("wire");
                  setVisibleLimit(PAGE_STEP);
                }}
                className={pillClass(statusFilter === "wire")}
              >
                {dict.filterWire} ({counts.wire})
              </button>
            )}
          </div>

          <span className="text-[var(--border-rule)] hidden sm:inline" aria-hidden="true">|</span>

          {/* Scope Filter */}
          <div className="flex flex-wrap items-center gap-1.5" role="group" aria-label={locale === "bn" ? "সূত্রের পরিসর" : "Outlet scope"}>
            <button
              type="button"
              aria-pressed={scopeFilter === "all"}
              onClick={() => {
                setScopeFilter("all");
                setVisibleLimit(PAGE_STEP);
              }}
              className={pillClass(scopeFilter === "all")}
            >
              {dict.allScopes}
            </button>
            {counts.international > 0 && (
              <button
                type="button"
                aria-pressed={scopeFilter === "international"}
                onClick={() => {
                  setScopeFilter("international");
                  setVisibleLimit(PAGE_STEP);
                }}
                className={pillClass(scopeFilter === "international")}
              >
                {SCOPE_LABELS.international[locale]} ({counts.international})
              </button>
            )}
            {counts.national > 0 && (
              <button
                type="button"
                aria-pressed={scopeFilter === "national"}
                onClick={() => {
                  setScopeFilter("national");
                  setVisibleLimit(PAGE_STEP);
                }}
                className={pillClass(scopeFilter === "national")}
              >
                {SCOPE_LABELS.national[locale]} ({counts.national})
              </button>
            )}
            {counts.local > 0 && (
              <button
                type="button"
                aria-pressed={scopeFilter === "local"}
                onClick={() => {
                  setScopeFilter("local");
                  setVisibleLimit(PAGE_STEP);
                }}
                className={pillClass(scopeFilter === "local")}
              >
                {SCOPE_LABELS.local[locale]} ({counts.local})
              </button>
            )}
          </div>

          {/* Language Filter (when bilingual coverage exists) */}
          {counts.bn > 0 && counts.en > 0 && (
            <>
              <span className="text-[var(--border-rule)] hidden sm:inline" aria-hidden="true">|</span>
              <div className="flex flex-wrap items-center gap-1.5" role="group" aria-label={locale === "bn" ? "ভাষা" : "Language"}>
                <button
                  type="button"
                  aria-pressed={langFilter === "all"}
                  onClick={() => {
                    setLangFilter("all");
                    setVisibleLimit(PAGE_STEP);
                  }}
                  className={pillClass(langFilter === "all")}
                >
                  {dict.allLanguages}
                </button>
                <button
                  type="button"
                  aria-pressed={langFilter === "bn"}
                  onClick={() => {
                    setLangFilter("bn");
                    setVisibleLimit(PAGE_STEP);
                  }}
                  className={pillClass(langFilter === "bn")}
                >
                  বাংলা ({counts.bn})
                </button>
                <button
                  type="button"
                  aria-pressed={langFilter === "en"}
                  onClick={() => {
                    setLangFilter("en");
                    setVisibleLimit(PAGE_STEP);
                  }}
                  className={pillClass(langFilter === "en")}
                >
                  EN ({counts.en})
                </button>
              </div>
            </>
          )}
        </div>
      </div>

      {/* Article Framing List */}
      {displayed.length === 0 ? (
        <p className="rounded-[var(--radius-sm)] border border-dashed border-[var(--border-rule)] bg-[var(--bg-surface)] p-6 text-center text-sm text-[var(--ink-secondary)]">
          {dict.noMatchingArticles}
        </p>
      ) : (
        <ul className="divide-y divide-[var(--border-rule)] border-b border-[var(--border-rule)]">
          {displayed.map((art) => {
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
                className="py-3.5 space-y-2 hover:bg-[var(--bg-surface-hover)]/50 -mx-2 px-2 rounded-[var(--radius-xs)] transition-colors"
              >
                <a
                  href={art.url}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="block group"
                >
                  <h3
                    className={`font-editorial text-[16px] font-bold leading-snug group-hover:text-[var(--brand-forest-accent)] group-hover:underline ${
                      art.is_wire_duplicate
                        ? "text-[var(--ink-secondary)]"
                        : "text-[var(--ink-primary)]"
                    }`}
                  >
                    {art.title}
                  </h3>
                </a>

                <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="font-bold text-[var(--ink-primary)]">
                      {outletName}
                    </span>
                    <span
                      className={`inline-flex items-center rounded-[var(--radius-xs)] border px-1.5 py-0.5 text-[10.5px] font-semibold ${scopeBadgeToneClass(art.outlet_scope)}`}
                    >
                      {SCOPE_LABELS[art.outlet_scope][locale]}
                    </span>
                    <span className="rounded-[var(--radius-xs)] bg-[var(--bg-surface-subtle)] px-1.5 py-0.5 font-mono text-[10.5px] font-semibold uppercase text-[var(--ink-secondary)]">
                      {art.language}
                    </span>
                    {art.is_wire_duplicate ? (
                      <span className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--corr-single)]/35 bg-[var(--corr-single-tint)] px-2 py-0.5 text-[10.5px] font-medium text-[var(--corr-single-ink)]">
                        <Copy className="h-3 w-3" aria-hidden="true" />
                        <span>{dict.duplicateOfLabel}</span>
                        <span className="font-mono">{parentLabel}</span>
                      </span>
                    ) : (
                      <span className="inline-flex items-center gap-1 text-[11px] font-semibold text-[var(--status-verified-ink)]">
                        <FileCheck2 className="h-3 w-3" aria-hidden="true" />
                        <span>{dict.filterOriginal}</span>
                      </span>
                    )}
                  </div>

                  <div className="flex items-center gap-3">
                    <span className="font-mono text-[11px] text-[var(--ink-secondary)] tabular-nums">
                      {formatDhakaDateTime(art.published_time, locale)}
                    </span>
                    <a
                      href={art.url}
                      target="_blank"
                      rel="noopener noreferrer"
                      className="inline-flex items-center gap-1 text-xs font-bold text-[var(--brand-forest-accent)] hover:text-[var(--brand-forest)] hover:underline"
                    >
                      <span>{dict.openOriginalArticle}</span>
                      <ExternalLink className="h-3 w-3" aria-hidden="true" />
                    </a>
                  </div>
                </div>
              </li>
            );
          })}
        </ul>
      )}

      {remaining > 0 && (
        <div className="flex justify-center pt-1">
          <button
            type="button"
            onClick={() => setVisibleLimit((n) => n + PAGE_STEP)}
            className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-4 py-2 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest)] hover:text-[var(--rail-ink-primary)] transition-colors cursor-pointer"
          >
            {dict.showMoreArticles} (+{remaining})
          </button>
        </div>
      )}
    </div>
  );
}
