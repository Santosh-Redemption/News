"use client";

import { useMemo, useRef, useState, type KeyboardEvent } from "react";
import Link from "next/link";
import { ChevronRight } from "lucide-react";
import { cleanDisplayText, detectTextScript } from "@/lib/editorialText";
import { getDictionary } from "@/lib/i18n";
import { StoryRow } from "./StoryRow";
import type { LanguageCode, NewsPinDetail } from "@/types/contract";

interface HomepageFeedStreamProps {
  items: NewsPinDetail[];
  locale: LanguageCode;
  referenceNowMs: number;
  nextCursorHref: string | null;
}

type StreamTab = "all" | "verified" | "local" | "blindspot";
type ScriptFilter = "all" | "bn" | "en";
type StreamSort = "newest" | "corroboration" | "sources";

const INITIAL_STREAM_ROWS = 12;

function getSourceCount(item: NewsPinDetail): number {
  return (
    item.sources.length ||
    item.coverage_breakdown.international_count +
      item.coverage_breakdown.national_count +
      item.coverage_breakdown.local_count
  );
}

function isVerifiedItem(item: NewsPinDetail): boolean {
  return getSourceCount(item) >= 2 || item.corroboration_index >= 70;
}

function isBlindspotItem(item: NewsPinDetail): boolean {
  return (
    item.coverage_breakdown.local_count > 0 &&
    item.coverage_breakdown.national_count === 0 &&
    item.coverage_breakdown.international_count === 0
  );
}

export function HomepageFeedStream({
  items,
  locale,
  referenceNowMs,
  nextCursorHref,
}: HomepageFeedStreamProps) {
  const dict = getDictionary(locale);
  const [activeTab, setActiveTab] = useState<StreamTab>("all");
  const [scriptFilter, setScriptFilter] = useState<ScriptFilter>("all");
  const [sortBy, setSortBy] = useState<StreamSort>("newest");
  const [visibleCount, setVisibleCount] = useState(INITIAL_STREAM_ROWS);
  const tabRefs = useRef<(HTMLButtonElement | null)[]>([]);

  const fmtNum = (n: number) =>
    locale === "bn" ? new Intl.NumberFormat("bn-BD").format(n) : String(n);

  const tabCounts = useMemo(
    () => ({
      all: items.length,
      verified: items.filter(isVerifiedItem).length,
      local: items.filter((i) => i.location_precision !== "National").length,
      blindspot: items.filter(isBlindspotItem).length,
    }),
    [items],
  );

  const filteredItems = useMemo(() => {
    const filtered = items.filter((item) => {
      if (activeTab === "verified" && !isVerifiedItem(item)) return false;
      if (activeTab === "local" && item.location_precision === "National") {
        return false;
      }
      if (activeTab === "blindspot" && !isBlindspotItem(item)) return false;

      if (scriptFilter !== "all") {
        const headline = cleanDisplayText(
          locale === "bn" ? item.headline_bn : item.headline_en,
        );
        const script = detectTextScript(headline);
        if (scriptFilter === "bn" && script === "en") return false;
        if (scriptFilter === "en" && script === "bn") return false;
      }
      return true;
    });

    if (sortBy === "newest") {
      return [...filtered].sort(
        (a, b) => b.event_time_epoch - a.event_time_epoch,
      );
    }
    if (sortBy === "corroboration") {
      return [...filtered].sort(
        (a, b) => b.corroboration_index - a.corroboration_index,
      );
    }
    return [...filtered].sort((a, b) => getSourceCount(b) - getSourceCount(a));
  }, [items, activeTab, scriptFilter, sortBy, locale]);

  const displayedItems = filteredItems.slice(0, visibleCount);
  const remainingLocal = Math.max(0, filteredItems.length - displayedItems.length);

  const tabs: { id: StreamTab; label: string; count: number }[] = [
    { id: "all", label: dict.streamTabAll, count: tabCounts.all },
    { id: "verified", label: dict.streamTabVerified, count: tabCounts.verified },
    { id: "local", label: dict.streamTabLocal, count: tabCounts.local },
    { id: "blindspot", label: dict.streamTabBlindspot, count: tabCounts.blindspot },
  ];

  const handleTabChange = (nextTab: StreamTab) => {
    setActiveTab(nextTab);
    setVisibleCount(INITIAL_STREAM_ROWS);
  };

  const handleTabKeyDown = (
    e: KeyboardEvent<HTMLButtonElement>,
    idx: number,
  ) => {
    let nextIdx: number | null = null;
    if (e.key === "ArrowRight") nextIdx = (idx + 1) % tabs.length;
    else if (e.key === "ArrowLeft") {
      nextIdx = (idx - 1 + tabs.length) % tabs.length;
    } else if (e.key === "Home") nextIdx = 0;
    else if (e.key === "End") nextIdx = tabs.length - 1;
    if (nextIdx === null) return;
    e.preventDefault();
    handleTabChange(tabs[nextIdx].id);
    tabRefs.current[nextIdx]?.focus();
  };

  const pillClass = (active: boolean) =>
    `rounded-[var(--radius-xs)] border px-2 py-1 text-[11.5px] font-semibold transition-colors cursor-pointer ${
      active
        ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
        : "border-[var(--border-rule)] bg-[var(--bg-surface)] text-[var(--ink-secondary)] hover:border-[var(--brand-forest)] hover:text-[var(--ink-primary)]"
    }`;

  return (
    <div className="space-y-4">
      <div className="broadsheet-section-rule flex flex-wrap items-baseline justify-between gap-3">
        <h2 className="font-editorial text-2xl font-bold text-[var(--ink-primary)]">
          {dict.latestNewsStories}
        </h2>
      </div>

      {/* Interactive Stream Controls */}
      <div className="flex flex-col gap-3 border-b border-[var(--border-rule)] pb-3 sm:flex-row sm:items-center sm:justify-between">
        <div
          role="tablist"
          aria-label={locale === "bn" ? "সংবাদ ধারা ফিল্টার" : "Story stream views"}
          className="flex flex-wrap items-center gap-1.5"
        >
          {tabs.map((tab, idx) => {
            const selected = activeTab === tab.id;
            return (
              <button
                key={tab.id}
                ref={(el) => {
                  tabRefs.current[idx] = el;
                }}
                id={`stream-tab-${tab.id}`}
                role="tab"
                type="button"
                tabIndex={selected ? 0 : -1}
                aria-selected={selected}
                aria-controls="homepage-stream-panel"
                onClick={() => handleTabChange(tab.id)}
                onKeyDown={(e) => handleTabKeyDown(e, idx)}
                className={`inline-flex items-center gap-1.5 rounded-[var(--radius-xs)] border px-2.5 py-1 text-xs font-bold transition-colors cursor-pointer ${
                  selected
                    ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                    : "border-[var(--border-rule)] bg-[var(--bg-surface)] text-[var(--ink-secondary)] hover:border-[var(--brand-forest)] hover:text-[var(--ink-primary)]"
                }`}
              >
                <span>{tab.label}</span>
                <span
                  className={`font-mono text-[10.5px] tabular-nums ${
                    selected ? "opacity-90" : "text-[var(--ink-secondary)]"
                  }`}
                >
                  {fmtNum(tab.count)}
                </span>
              </button>
            );
          })}
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <div
            className="flex items-center gap-1"
            role="group"
            aria-label={locale === "bn" ? "ভাষা অনুযায়ী" : "Script filter"}
          >
            <button
              type="button"
              aria-pressed={scriptFilter === "all"}
              onClick={() => {
                setScriptFilter("all");
                setVisibleCount(INITIAL_STREAM_ROWS);
              }}
              className={pillClass(scriptFilter === "all")}
            >
              {dict.filterAll}
            </button>
            <button
              type="button"
              aria-pressed={scriptFilter === "bn"}
              onClick={() => {
                setScriptFilter("bn");
                setVisibleCount(INITIAL_STREAM_ROWS);
              }}
              className={pillClass(scriptFilter === "bn")}
            >
              বাংলা
            </button>
            <button
              type="button"
              aria-pressed={scriptFilter === "en"}
              onClick={() => {
                setScriptFilter("en");
                setVisibleCount(INITIAL_STREAM_ROWS);
              }}
              className={pillClass(scriptFilter === "en")}
            >
              EN
            </button>
          </div>

          <select
            value={sortBy}
            onChange={(e) => {
              setSortBy(e.target.value as StreamSort);
              setVisibleCount(INITIAL_STREAM_ROWS);
            }}
            aria-label={locale === "bn" ? "সংবাদ ক্রম" : "Sort stories"}
            className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-2.5 py-1 text-[11.5px] font-semibold text-[var(--ink-primary)] focus:border-[var(--brand-forest-accent)]"
          >
            <option value="newest">{dict.sortNewest}</option>
            <option value="corroboration">{dict.sortHighestCorroboration}</option>
            <option value="sources">{dict.sortMostSources}</option>
          </select>
        </div>
      </div>

      {/* Story List */}
      <div
        id="homepage-stream-panel"
        role="tabpanel"
        aria-labelledby={`stream-tab-${activeTab}`}
      >
        {displayedItems.length === 0 ? (
          <div className="rounded-[var(--radius-sm)] border border-dashed border-[var(--border-rule)] bg-[var(--bg-surface)] p-8 text-center space-y-3">
            <p className="text-sm text-[var(--ink-secondary)]">
              {dict.noStreamMatches}
            </p>
            <button
              type="button"
              onClick={() => {
                setActiveTab("all");
                setScriptFilter("all");
                setVisibleCount(INITIAL_STREAM_ROWS);
              }}
              className="rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-3.5 py-1.5 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] cursor-pointer"
            >
              {dict.streamTabAll}
            </button>
          </div>
        ) : (
          <div className="border-t border-[var(--border-rule)]">
            {displayedItems.map((item) => (
              <StoryRow
                key={`latest-${item.id}`}
                item={item}
                locale={locale}
                referenceNowMs={referenceNowMs}
              />
            ))}
          </div>
        )}

        {remainingLocal > 0 ? (
          <div className="pt-5 flex justify-center">
            <button
              type="button"
              onClick={() => setVisibleCount((n) => n + INITIAL_STREAM_ROWS)}
              className="inline-flex items-center gap-2 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-5 py-2 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest)] hover:text-[var(--rail-ink-primary)] transition-colors cursor-pointer tabular-nums"
            >
              <span>
                {dict.showMoreInStream} (+{fmtNum(remainingLocal)})
              </span>
            </button>
          </div>
        ) : (
          activeTab === "all" &&
          scriptFilter === "all" &&
          nextCursorHref && (
            <div className="pt-5 flex justify-center">
              <Link
                href={nextCursorHref}
                className="inline-flex items-center gap-2 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-6 py-2.5 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest)] hover:text-[var(--rail-ink-primary)] transition-colors"
              >
                <span>{dict.loadMoreStories}</span>
                <ChevronRight className="h-4 w-4" aria-hidden="true" />
              </Link>
            </div>
          )
        )}
      </div>
    </div>
  );
}
