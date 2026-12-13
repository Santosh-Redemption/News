"use client";

import { useRef, useState, type KeyboardEvent } from "react";
import Link from "next/link";
import { ArrowRight, ExternalLink, MapPin } from "lucide-react";
import { getDictionary } from "@/lib/i18n";
import { StoryRow } from "./StoryRow";
import type { LanguageCode, NewsPinDetail } from "@/types/contract";

export interface RegionalDivisionBucket {
  id: string;
  name_en: string;
  name_bn: string;
  totalCount: number;
  items: NewsPinDetail[];
}

interface RegionalDivisionDeskProps {
  divisions: RegionalDivisionBucket[];
  locale: LanguageCode;
  referenceNowMs: number;
  mapBaseUrl: string;
}

export function RegionalDivisionDesk({
  divisions,
  locale,
  referenceNowMs,
  mapBaseUrl,
}: RegionalDivisionDeskProps) {
  const dict = getDictionary(locale);
  const sorted = [...divisions].sort((a, b) => b.totalCount - a.totalCount);
  const [activeId, setActiveId] = useState<string>(sorted[0]?.id ?? "");
  const tabRefs = useRef<(HTMLButtonElement | null)[]>([]);

  if (sorted.length === 0) return null;

  const activeDivision =
    sorted.find((d) => d.id === activeId) ?? sorted[0];

  const fmtNum = (n: number) =>
    locale === "bn" ? new Intl.NumberFormat("bn-BD").format(n) : String(n);

  const handleTabKeyDown = (
    e: KeyboardEvent<HTMLButtonElement>,
    idx: number,
  ) => {
    let nextIdx: number | null = null;
    if (e.key === "ArrowRight") nextIdx = (idx + 1) % sorted.length;
    else if (e.key === "ArrowLeft") {
      nextIdx = (idx - 1 + sorted.length) % sorted.length;
    } else if (e.key === "Home") nextIdx = 0;
    else if (e.key === "End") nextIdx = sorted.length - 1;
    if (nextIdx === null) return;
    e.preventDefault();
    setActiveId(sorted[nextIdx].id);
    tabRefs.current[nextIdx]?.focus();
  };

  const activeLabel =
    locale === "bn" ? activeDivision.name_bn : activeDivision.name_en;

  return (
    <section className="space-y-4">
      <div className="broadsheet-section-rule">
        <h2 className="font-editorial text-2xl font-bold text-[var(--ink-primary)]">
          {dict.regionalDeskTitle}
        </h2>
        <p className="mt-1 text-xs text-[var(--ink-secondary)]">
          {dict.regionalDeskSubtitle}
        </p>
      </div>

      {/* 8-Division Interactive Tablist */}
      <div
        role="tablist"
        aria-label={dict.regionalDeskTitle}
        className="flex flex-wrap items-center gap-1.5 border-b border-[var(--border-rule)] pb-3"
      >
        {sorted.map((div, idx) => {
          const selected = div.id === activeDivision.id;
          const label = locale === "bn" ? div.name_bn : div.name_en;
          return (
            <button
              key={div.id}
              ref={(el) => {
                tabRefs.current[idx] = el;
              }}
              id={`division-tab-${div.id}`}
              role="tab"
              type="button"
              tabIndex={selected ? 0 : -1}
              aria-selected={selected}
              aria-controls="regional-division-panel"
              onClick={() => setActiveId(div.id)}
              onKeyDown={(e) => handleTabKeyDown(e, idx)}
              className={`inline-flex items-center gap-1.5 rounded-[var(--radius-xs)] border px-3 py-1.5 text-xs font-bold transition-colors cursor-pointer ${
                selected
                  ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                  : "border-[var(--border-rule)] bg-[var(--bg-surface)] text-[var(--ink-secondary)] hover:border-[var(--brand-forest)] hover:text-[var(--ink-primary)]"
              }`}
            >
              <span>{label}</span>
              <span
                className={`font-mono text-[10.5px] tabular-nums ${
                  selected ? "opacity-90" : "text-[var(--ink-secondary)]"
                }`}
              >
                {fmtNum(div.totalCount)}
              </span>
            </button>
          );
        })}
      </div>

      {/* Selected Division Snapshot */}
      <div
        id="regional-division-panel"
        role="tabpanel"
        aria-labelledby={`division-tab-${activeDivision.id}`}
        className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-4 sm:p-5 space-y-4"
      >
        <div className="flex flex-wrap items-center justify-between gap-3 border-b border-[var(--border-subtle)] pb-3">
          <div className="flex items-center gap-2">
            <MapPin
              className="h-4 w-4 text-[var(--scope-local)] shrink-0"
              aria-hidden="true"
            />
            <h3 className="font-editorial text-lg font-bold text-[var(--ink-primary)]">
              {activeLabel}
            </h3>
            <span className="rounded-[var(--radius-xs)] border border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-2 py-0.5 font-mono text-[11px] font-semibold text-[var(--ink-secondary)] tabular-nums">
              {fmtNum(activeDivision.totalCount)} {dict.storiesWord}
            </span>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <a
              href={`${mapBaseUrl}/?overlay=news`}
              target="_blank"
              rel="noopener noreferrer"
              className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2.5 py-1 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
            >
              <span>{dict.exploreDivisionMap}</span>
              <ExternalLink className="h-3 w-3 opacity-70" aria-hidden="true" />
            </a>
            <Link
              href={`/${locale}?division_id=${activeDivision.id}`}
              className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] bg-[var(--brand-forest)] px-3 py-1 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] transition-colors"
            >
              <span>{dict.viewDivisionFeed}</span>
              <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
            </Link>
          </div>
        </div>

        {activeDivision.items.length === 0 ? (
          <p className="py-4 text-center text-xs text-[var(--ink-secondary)]">
            {dict.noStreamMatches}
          </p>
        ) : (
          <div className="grid grid-cols-1 md:grid-cols-2 gap-x-8">
            {activeDivision.items.slice(0, 4).map((item) => (
              <StoryRow
                key={`div-${activeDivision.id}-${item.id}`}
                item={item}
                locale={locale}
                compact
                referenceNowMs={referenceNowMs}
              />
            ))}
          </div>
        )}
      </div>
    </section>
  );
}
