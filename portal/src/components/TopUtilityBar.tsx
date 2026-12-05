"use client";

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
    <header className="sticky top-0 z-30 flex h-11 w-full items-center justify-between border-b border-[#24262b] bg-[#141518]/95 px-4 backdrop-blur-sm lg:px-6">
      {/* Mobile drawer toggle + compact brand on <lg */}
      <div className="flex items-center gap-2.5 lg:hidden">
        <button
          type="button"
          onClick={onOpenMobileMenu}
          aria-label="Open navigation menu"
          className="inline-flex h-8 w-8 items-center justify-center rounded-lg border border-[#26282e] bg-[#1b1c20] text-[#f5f6f8] hover:bg-[#222429] cursor-pointer"
        >
          <Menu className="h-4 w-4" />
        </button>
        <span className="text-xs font-black tracking-[0.14em] uppercase text-[#f5f6f8]">
          APARAJEYO
        </span>
      </div>

      {/* Centered tagline + off-white Explore Map CTA */}
      <div className="hidden lg:flex w-full items-center justify-center gap-3">
        <span className="text-xs font-medium text-[#9aa0aa]">
          {dict.topTagline}
        </span>
        <a
          href={mapUrl}
          target="_blank"
          rel="noopener noreferrer"
          className="inline-flex items-center gap-1.5 rounded-full bg-[#eceae4] px-3 py-1 text-[11px] font-bold text-[#111214] hover:bg-white transition-colors"
        >
          <MapIcon className="h-3 w-3" />
          <span>{dict.exploreMap}</span>
          <ExternalLink className="h-2.5 w-2.5 opacity-60" />
        </a>
      </div>

      {/* Mobile compact Map CTA */}
      <div className="flex items-center lg:hidden">
        <a
          href={mapUrl}
          target="_blank"
          rel="noopener noreferrer"
          className="inline-flex items-center gap-1 rounded-full bg-[#eceae4] px-2.5 py-1 text-[11px] font-bold text-[#111214] hover:bg-white transition-colors"
        >
          <MapIcon className="h-3 w-3" />
          <span>{dict.exploreMap}</span>
        </a>
      </div>
    </header>
  );
}
