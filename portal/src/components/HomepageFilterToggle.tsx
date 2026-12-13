"use client";

import { useMemo, useState, type ReactNode } from "react";
import Link from "next/link";
import { SlidersHorizontal } from "lucide-react";
import {
  buildFeedHref,
  buildPresetState,
  FEED_FILTER_PRESETS,
  parseFeedFilterParams,
} from "@/lib/filterUrl";
import { getDictionary } from "@/lib/i18n";
import { FeedFilterBar } from "./FeedFilterBar";
import type { LanguageCode } from "@/types/contract";

interface HomepageFilterToggleProps {
  locale: LanguageCode;
  todayBst: string;
  children?: ReactNode;
}

export function HomepageFilterToggle({
  locale,
  todayBst,
  children,
}: HomepageFilterToggleProps) {
  const dict = getDictionary(locale);
  const [open, setOpen] = useState(false);
  const emptyState = useMemo(() => parseFeedFilterParams({}), []);

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2.5 border border-[var(--border-rule)] bg-[var(--bg-surface)] rounded-[var(--radius-sm)] px-3 py-2">
        <div className="flex flex-wrap items-center gap-1.5">
          {children}
          <span className="text-[11px] font-semibold text-[var(--ink-secondary)] pr-1">
            {dict.editorialPresetsLabel}
          </span>
          {FEED_FILTER_PRESETS.map((preset) => {
            const href = buildFeedHref(
              locale,
              buildPresetState(preset, todayBst),
            );
            return (
              <Link
                key={preset.id}
                href={href}
                className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2.5 py-1 text-[11.5px] font-semibold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest-tint)] hover:text-[var(--brand-forest)] transition-colors"
              >
                {dict[preset.labelKey]}
              </Link>
            );
          })}
        </div>

        <button
          type="button"
          aria-expanded={open}
          aria-controls="homepage-filter-drawer"
          onClick={() => setOpen((prev) => !prev)}
          className={`inline-flex shrink-0 items-center gap-1.5 rounded-[var(--radius-sm)] border px-3 py-1.5 text-xs font-bold transition-colors cursor-pointer ${
            open
              ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
              : "border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
          }`}
        >
          <SlidersHorizontal className="h-3.5 w-3.5" aria-hidden="true" />
          <span>{dict.advancedFiltersButtonLabel}</span>
        </button>
      </div>

      {open && (
        <div id="homepage-filter-drawer" className="press-evidence-enter">
          <FeedFilterBar
            locale={locale}
            initialState={emptyState}
            todayBst={todayBst}
            compact
          />
        </div>
      )}
    </div>
  );
}
