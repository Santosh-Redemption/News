"use client";

import { useState, type FormEvent } from "react";
import Link from "next/link";
import { usePathname, useRouter, useSearchParams } from "next/navigation";
import {
  AlertTriangle,
  EyeOff,
  Globe,
  Hash,
  Map as MapIcon,
  MapPin,
  Newspaper,
  Search,
  X,
} from "lucide-react";
import { ALL_CATEGORIES, CATEGORY_LABELS, getDictionary } from "@/lib/i18n";
import { getMapBaseUrl } from "@/lib/mapLink";
import type { LanguageCode, NewsCategory } from "@/types/contract";

const TOPIC_ORDER: readonly NewsCategory[] = [
  "transport",
  "politics",
  "economy",
  "weather_disaster",
  "civic",
  "crime",
  "health",
  "education",
  "other",
];

interface LeftSidebarProps {
  locale: LanguageCode;
  switchHrefBn: string;
  switchHrefEn: string;
  mobileOpen: boolean;
  onCloseMobile: () => void;
}

export function LeftSidebar({
  locale,
  switchHrefBn,
  switchHrefEn,
  mobileOpen,
  onCloseMobile,
}: LeftSidebarProps) {
  const dict = getDictionary(locale);
  const router = useRouter();
  const pathname = usePathname();
  const searchParams = useSearchParams();

  const currentQ = searchParams.get("q") ?? "";
  const [searchInput, setSearchInput] = useState(currentQ);

  const currentPrecision = searchParams.get("precision");
  const currentView = searchParams.get("view");
  const currentCategory = searchParams.get("category");
  const currentTravelOnly = searchParams.get("travel_alerts_only") === "true";
  const currentDistrict = searchParams.get("district_id");
  const currentDivision = searchParams.get("division_id");

  const isFeedPage =
    pathname === `/${locale}` || pathname === `/${locale}/`;

  const isBriefingActive =
    isFeedPage &&
    !currentPrecision &&
    !currentView &&
    !currentCategory &&
    !currentTravelOnly &&
    !currentDistrict &&
    !currentDivision &&
    !currentQ;

  const isNationalActive = isFeedPage && currentPrecision === "National";
  const isBlindspotActive = isFeedPage && currentView === "blindspot";
  const isLocalActive =
    isFeedPage &&
    (currentView === "local" || Boolean(currentDistrict) || Boolean(currentDivision));
  const isTravelActive = isFeedPage && currentTravelOnly;

  const mapUrl = `${getMapBaseUrl()}/?overlay=news`;

  const handleSearch = (e: FormEvent) => {
    e.preventDefault();
    const trimmed = searchInput.trim();
    onCloseMobile();
    if (trimmed) {
      router.push(`/${locale}?q=${encodeURIComponent(trimmed)}`);
    } else {
      router.push(`/${locale}`);
    }
  };

  const navLinkClass = (active: boolean) =>
    `flex items-center gap-2.5 rounded-lg px-2.5 py-2 text-[13px] font-medium transition-colors ${
      active
        ? "bg-[#222429] text-[#f5f6f8] font-semibold ring-1 ring-inset ring-[#30343e]"
        : "text-[#9aa0aa] hover:bg-[#1b1c20] hover:text-[#f5f6f8]"
    }`;

  const railContent = (
    <div className="flex h-full flex-col justify-between bg-[#151619] px-3.5 py-4 text-[#f5f6f8]">
      <div className="space-y-4 overflow-y-auto pr-0.5">
        {/* Top masthead row: APARAJEYO + BN | EN toggle */}
        <div className="flex items-center justify-between gap-2">
          <Link
            href={`/${locale}`}
            onClick={onCloseMobile}
            className="text-[15px] font-black tracking-[0.14em] uppercase text-[#f5f6f8] hover:text-white"
          >
            APARAJEYO
          </Link>

          <div className="flex items-center gap-1.5">
            <div className="inline-flex items-center rounded-md border border-[#2d3038] bg-[#111214] p-0.5 text-[10.5px] font-bold">
              <Link
                href={switchHrefBn}
                onClick={onCloseMobile}
                className={`rounded px-1.5 py-0.5 transition-colors ${
                  locale === "bn"
                    ? "bg-[#2f8be6] text-white"
                    : "text-[#9aa0aa] hover:text-[#f5f6f8]"
                }`}
              >
                BN
              </Link>
              <Link
                href={switchHrefEn}
                onClick={onCloseMobile}
                className={`rounded px-1.5 py-0.5 transition-colors ${
                  locale === "en"
                    ? "bg-[#2f8be6] text-white"
                    : "text-[#9aa0aa] hover:text-[#f5f6f8]"
                }`}
              >
                EN
              </Link>
            </div>
            <button
              type="button"
              onClick={onCloseMobile}
              aria-label="Close menu"
              className="inline-flex h-7 w-7 items-center justify-center rounded-md text-[#9aa0aa] hover:bg-[#222429] hover:text-[#f5f6f8] lg:hidden cursor-pointer"
            >
              <X className="h-4 w-4" />
            </button>
          </div>
        </div>

        {/* High-contrast white full-width pill CTA */}
        <a
          href={mapUrl}
          target="_blank"
          rel="noopener noreferrer"
          className="flex w-full items-center justify-center gap-2 rounded-full bg-[#f0f1f4] px-3.5 py-2 text-xs font-bold text-[#111214] hover:bg-white transition-colors shadow-xs"
        >
          <MapIcon className="h-3.5 w-3.5" />
          <span>{dict.openLiveMap}</span>
        </a>

        {/* Dark pill search input */}
        <form onSubmit={handleSearch}>
          <div className="relative">
            <Search className="pointer-events-none absolute left-3 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-[#9aa0aa]" />
            <input
              type="search"
              value={searchInput}
              onChange={(e) => setSearchInput(e.target.value)}
              placeholder={dict.searchPlaceholder}
              className="w-full rounded-full border border-[#2d3038] bg-[#1c1e22] py-1.5 pl-8 pr-3 text-xs text-[#f5f6f8] placeholder:text-[#6f7682] focus:border-[#2f8be6] focus:outline-none"
            />
          </div>
        </form>

        {/* Primary Nav */}
        <nav aria-label="Primary sections" className="space-y-0.5">
          <Link
            href={`/${locale}`}
            onClick={onCloseMobile}
            className={navLinkClass(isBriefingActive)}
          >
            <Newspaper className="h-4 w-4 shrink-0 text-[#2f8be6]" />
            <span>{dict.navBriefing}</span>
          </Link>
          <Link
            href={`/${locale}?precision=National`}
            onClick={onCloseMobile}
            className={navLinkClass(isNationalActive)}
          >
            <Globe className="h-4 w-4 shrink-0 text-[#9aa0aa]" />
            <span>{dict.navNational}</span>
          </Link>
          <Link
            href={`/${locale}?view=blindspot`}
            onClick={onCloseMobile}
            className={navLinkClass(isBlindspotActive)}
          >
            <EyeOff className="h-4 w-4 shrink-0 text-[#e2573c]" />
            <span>{dict.navBlindspot}</span>
          </Link>
          <Link
            href={`/${locale}?view=local`}
            onClick={onCloseMobile}
            className={navLinkClass(isLocalActive)}
          >
            <MapPin className="h-4 w-4 shrink-0 text-[#2f8be6]" />
            <span>{dict.navLocal}</span>
          </Link>
          <Link
            href={`/${locale}?travel_alerts_only=true`}
            onClick={onCloseMobile}
            className={navLinkClass(isTravelActive)}
          >
            <AlertTriangle className="h-4 w-4 shrink-0 text-[#e2573c]" />
            <span>{dict.navTravelAlerts}</span>
          </Link>
        </nav>

        {/* Trending Topics (all 9 NewsCategory slugs) */}
        <div className="border-t border-[#24262b] pt-3.5 space-y-1.5">
          <div className="px-2.5 text-[10.5px] font-bold uppercase tracking-[0.12em] text-[#6f7682]">
            {dict.trendingTopics}
          </div>
          <ul className="space-y-0.5">
            {TOPIC_ORDER.filter((cat) => ALL_CATEGORIES.includes(cat)).map(
              (cat) => {
                const active = isFeedPage && currentCategory === cat;
                return (
                  <li key={cat}>
                    <Link
                      href={`/${locale}?category=${cat}`}
                      onClick={onCloseMobile}
                      className={`flex items-center gap-2 rounded-lg px-2.5 py-1.5 text-[12.5px] transition-colors ${
                        active
                          ? "bg-[#222429] text-[#f5f6f8] font-semibold"
                          : "text-[#9aa0aa] hover:bg-[#1b1c20] hover:text-[#f5f6f8]"
                      }`}
                    >
                      <Hash className="h-3 w-3 shrink-0 text-[#5e6470]" />
                      <span className="truncate">
                        {CATEGORY_LABELS[cat][locale]}
                      </span>
                    </Link>
                  </li>
                );
              },
            )}
          </ul>
        </div>
      </div>

      {/* Bottom utility strip */}
      <div className="mt-4 border-t border-[#24262b] pt-3 flex items-center justify-between text-[11px] text-[#9aa0aa]">
        <span className="font-medium truncate">{dict.bdEdition}</span>
        <div className="flex items-center gap-1.5 shrink-0">
          <Link
            href={switchHrefBn}
            onClick={onCloseMobile}
            className={
              locale === "bn"
                ? "font-bold text-[#f5f6f8]"
                : "hover:text-[#f5f6f8]"
            }
          >
            বাংলা
          </Link>
          <span className="text-[#4a4f5c]">/</span>
          <Link
            href={switchHrefEn}
            onClick={onCloseMobile}
            className={
              locale === "en"
                ? "font-bold text-[#f5f6f8]"
                : "hover:text-[#f5f6f8]"
            }
          >
            EN
          </Link>
        </div>
      </div>
    </div>
  );

  return (
    <>
      {/* Desktop Fixed Rail */}
      <aside className="hidden lg:fixed lg:inset-y-0 lg:left-0 lg:z-40 lg:block lg:w-[228px] lg:border-r lg:border-[#26282e]">
        {railContent}
      </aside>

      {/* Mobile Drawer */}
      {mobileOpen && (
        <div className="fixed inset-0 z-50 lg:hidden">
          <div
            className="fixed inset-0 bg-black/70 backdrop-blur-xs"
            onClick={onCloseMobile}
            aria-hidden="true"
          />
          <aside className="fixed inset-y-0 left-0 z-50 w-[256px] border-r border-[#26282e] shadow-2xl">
            {railContent}
          </aside>
        </div>
      )}
    </>
  );
}
