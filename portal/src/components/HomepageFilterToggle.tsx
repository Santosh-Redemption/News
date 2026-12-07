"use client";

import { useState, type ReactNode } from "react";
import { SlidersHorizontal } from "lucide-react";
import { getDictionary } from "@/lib/i18n";
import { FeedFilterBar } from "./FeedFilterBar";
import type { LanguageCode } from "@/types/contract";

interface HomepageFilterToggleProps {
  locale: LanguageCode;
  children?: ReactNode;
}

export function HomepageFilterToggle({
  locale,
  children,
}: HomepageFilterToggleProps) {
  const dict = getDictionary(locale);
  const [open, setOpen] = useState(false);

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap items-center gap-2">{children}</div>

        <button
          type="button"
          aria-expanded={open}
          aria-controls="homepage-filter-drawer"
          onClick={() => setOpen((prev) => !prev)}
          className={`inline-flex shrink-0 items-center gap-1.5 rounded-[var(--radius-sm)] border px-3 py-1.5 text-xs font-bold transition-colors cursor-pointer ${
            open
              ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
              : "border-[var(--border-rule)] bg-[var(--bg-surface)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
          }`}
        >
          <SlidersHorizontal className="h-3.5 w-3.5" aria-hidden="true" />
          <span>{dict.toggleFiltersLabel}</span>
        </button>
      </div>

      {open && (
        <div id="homepage-filter-drawer" className="press-evidence-enter">
          <FeedFilterBar locale={locale} initialFilters={{}} />
        </div>
      )}
    </div>
  );
}
