"use client";

import Link from "next/link";
import { ExternalLink, Map as MapIcon, Menu } from "lucide-react";
import { getDictionary } from "@/lib/i18n";
import { getMapBaseUrl } from "@/lib/mapLink";
import type { LanguageCode } from "@/types/contract";

interface TopUtilityBarProps {
  locale: LanguageCode;
  onOpenMobileMenu: () => void;
}

export function TopUtilityBar({
  locale,
  onOpenMobileMenu,
}: TopUtilityBarProps) {
  const dict = getDictionary(locale);
  const mapUrl = `${getMapBaseUrl()}/?overlay=news`;

  return (
    <header className="sticky top-0 z-30 flex h-12 w-full items-center justify-between border-b border-[var(--border-rule)] bg-[var(--bg-surface)]/95 px-4 backdrop-blur-[2px] lg:px-8">
      {/* Mobile drawer toggle + compact brand on <lg */}
      <div className="flex items-center gap-2.5 lg:hidden">
        <button
          type="button"
          onClick={onOpenMobileMenu}
          aria-label={locale === "bn" ? "নেভিগেশন মেনু খুলুন" : "Open navigation menu"}
          className="inline-flex h-9 w-9 items-center justify-center rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:bg-[var(--bg-surface-hover)] cursor-pointer"
        >
          <Menu className="h-4 w-4" />
        </button>
        <Link
          href={`/${locale}`}
          aria-label="APARAJEYO — News Intelligence"
          className="inline-flex items-center py-0.5"
        >
          <img
            src="/brand/aparajeyo-masthead.png"
            alt="Aparajeyo News Intelligence"
            width={109}
            height={28}
            className="h-7 w-auto object-contain"
          />
        </Link>
      </div>

      {/* Desktop Archival Dateline & Map Utility Strip */}
      <div className="hidden lg:flex w-full items-center justify-between gap-4">
        <div className="flex items-center gap-3 min-w-0">
          <span className="inline-flex items-center rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] px-2 py-0.5 font-mono text-[11px] font-medium text-[var(--ink-primary)] shrink-0">
            {dict.editionBadge}
          </span>
          <span className="text-xs font-medium text-[var(--ink-secondary)] truncate">
            {dict.topTagline}
          </span>
        </div>

        <a
          href={mapUrl}
          target="_blank"
          rel="noopener noreferrer"
          className="inline-flex shrink-0 items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--brand-forest)] bg-transparent px-3 py-1.5 text-xs font-bold text-[var(--brand-forest)] hover:bg-[var(--brand-forest)] hover:text-[var(--rail-ink-primary)] transition-colors"
        >
          <MapIcon className="h-3.5 w-3.5" aria-hidden="true" />
          <span>{dict.exploreMap}</span>
          <ExternalLink className="h-3 w-3 opacity-75" aria-hidden="true" />
        </a>
      </div>

      {/* Mobile compact Map CTA */}
      <div className="flex items-center lg:hidden">
        <a
          href={mapUrl}
          target="_blank"
          rel="noopener noreferrer"
          className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--brand-forest)] bg-[var(--brand-forest)] px-2.5 py-1.5 text-[11px] font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] transition-colors"
        >
          <MapIcon className="h-3 w-3" aria-hidden="true" />
          <span>{dict.exploreMap}</span>
        </a>
      </div>
    </header>
  );
}
