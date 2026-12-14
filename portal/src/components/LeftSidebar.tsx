"use client";

import { useEffect, useRef, useState, type FormEvent } from "react";
import Link from "next/link";
import { usePathname, useRouter, useSearchParams } from "next/navigation";
import {
  Activity,
  AlertTriangle,
  EyeOff,
  Globe,
  Hash,
  Map as MapIcon,
  MapPin,
  Newspaper,
  Search,
  ShieldAlert,
  X,
} from "lucide-react";
import { hasAnyActiveFilter, parseFeedFilterParams } from "@/lib/filterUrl";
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

  const rawParams: Record<string, string | string[]> = {};
  for (const key of searchParams.keys()) {
    const all = searchParams.getAll(key);
    rawParams[key] = all.length > 1 ? all : (all[0] ?? "");
  }
  const filterState = parseFeedFilterParams(rawParams);
  const currentQ = filterState.q ?? "";
  const [searchInput, setSearchInput] = useState(currentQ);
  const closeBtnRef = useRef<HTMLButtonElement>(null);

  useEffect(() => {
    setSearchInput(currentQ);
  }, [currentQ]);

  useEffect(() => {
    if (!mobileOpen) return;
    closeBtnRef.current?.focus();
    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        onCloseMobile();
      }
    };
    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
  }, [mobileOpen, onCloseMobile]);

  const isFeedPage =
    pathname === `/${locale}` || pathname === `/${locale}/`;

  const isBriefingActive =
    isFeedPage && !hasAnyActiveFilter(filterState) && !filterState.cursor;

  const isNationalActive =
    isFeedPage && filterState.precisions.includes("National");
  const isBlindspotActive =
    isFeedPage &&
    (filterState.activeView === "blindspot" ||
      filterState.coverage_scope === "local_only");
  const isLocalActive =
    isFeedPage &&
    (filterState.activeView === "local" ||
      Boolean(filterState.district_id) ||
      Boolean(filterState.division_id) ||
      Boolean(filterState.upazila_id));
  const isTravelActive = isFeedPage && Boolean(filterState.travel_alerts_only);
  const isAlertsActive =
    pathname === `/${locale}/alerts` || pathname === `/${locale}/alerts/`;
  const isEventsActive =
    pathname === `/${locale}/events` ||
    pathname.startsWith(`/${locale}/events/`);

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
    `flex items-center gap-2.5 rounded-[var(--radius-sm)] px-2.5 py-2 text-[13.5px] font-medium transition-colors ${active
      ? "bg-[var(--bg-rail-elevated)] text-[var(--rail-ink-primary)] font-semibold ring-1 ring-inset ring-[var(--rail-ink-secondary)]/30"
      : "text-[var(--rail-ink-secondary)] hover:bg-[var(--bg-rail-hover)] hover:text-[var(--rail-ink-primary)]"
    }`;

  const railContent = (
    <div className="flex h-full flex-col justify-between bg-[var(--bg-rail)] px-4 py-4 text-[var(--rail-ink-primary)]">
      <div className="space-y-4 overflow-y-auto pr-0.5">
        {/* Masthead + Locale Switcher */}
        <div className="flex items-start justify-between gap-2 border-b border-[var(--rail-border)] pb-3.5">
          <Link
            href={`/${locale}`}
            onClick={onCloseMobile}
            className="group flex min-w-0 items-center gap-2"
          >
            <span className="flex h-8 w-8 shrink-0 items-center justify-center rounded-[var(--radius-sm)] bg-[var(--bg-canvas)] p-1 shadow-[inset_0_0_0_1px_rgba(245,242,235,0.2)] transition-transform group-hover:scale-[1.03]">
              <img
                src="/brand/aparajeyo-emblem.png"
                alt=""
                width={24}
                height={24}
                className="h-6 w-6 object-contain"
              />
            </span>
            <span className="min-w-0">
              <span className="font-editorial block whitespace-nowrap text-[14.5px] font-bold tracking-[0.06em] uppercase text-[var(--rail-ink-primary)] group-hover:text-white">
                APARAJEYO
              </span>
              <span className="mt-0.5 block truncate text-[10.5px] font-medium text-[var(--rail-ink-secondary)]">
                {dict.intelligence}
              </span>
            </span>
          </Link>

          <div className="flex items-center gap-1.5 shrink-0">
            <div
              className="inline-flex items-center rounded-[var(--radius-xs)] border border-[var(--rail-border)] bg-[var(--bg-rail-elevated)] p-0.5 text-[11px] font-bold"
              role="group"
              aria-label="Language"
            >
              <Link
                href={switchHrefBn}
                onClick={onCloseMobile}
                className={`rounded-[var(--radius-xs)] px-2 py-0.5 transition-colors ${locale === "bn"
                    ? "bg-[var(--bg-canvas)] text-[var(--brand-forest)]"
                    : "text-[var(--rail-ink-secondary)] hover:text-white"
                  }`}
              >
                BN
              </Link>
              <Link
                href={switchHrefEn}
                onClick={onCloseMobile}
                className={`rounded-[var(--radius-xs)] px-2 py-0.5 transition-colors ${locale === "en"
                    ? "bg-[var(--bg-canvas)] text-[var(--brand-forest)]"
                    : "text-[var(--rail-ink-secondary)] hover:text-white"
                  }`}
              >
                EN
              </Link>
            </div>
            <button
              ref={closeBtnRef}
              type="button"
              onClick={onCloseMobile}
              aria-label={locale === "bn" ? "মেনু বন্ধ করুন" : "Close navigation menu"}
              className="inline-flex h-8 w-8 items-center justify-center rounded-[var(--radius-sm)] text-[var(--rail-ink-secondary)] hover:bg-[var(--bg-rail-elevated)] hover:text-white lg:hidden cursor-pointer"
            >
              <X className="h-4 w-4" />
            </button>
          </div>
        </div>

        {/* High-contrast Paper Live Map CTA */}
        <a
          href={mapUrl}
          target="_blank"
          rel="noopener noreferrer"
          className="flex w-full items-center justify-center gap-2 rounded-[var(--radius-sm)] bg-[var(--bg-surface)] px-3.5 py-2.5 text-xs font-bold text-[var(--brand-forest)] hover:bg-white transition-colors"
        >
          <MapIcon className="h-3.5 w-3.5 shrink-0" />
          <span>{dict.openLiveMap}</span>
        </a>

        {/* Search inside Forest Rail */}
        <form onSubmit={handleSearch} role="search">
          <div className="relative">
            <Search
              className="pointer-events-none absolute left-3 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-[var(--rail-ink-secondary)]"
              aria-hidden="true"
            />
            <input
              type="search"
              value={searchInput}
              onChange={(e) => setSearchInput(e.target.value)}
              placeholder={dict.searchPlaceholder}
              aria-label={dict.searchPlaceholder}
              className="w-full rounded-[var(--radius-sm)] border border-[var(--rail-border)] bg-[var(--bg-rail-elevated)] py-2 pl-8 pr-3 text-xs text-[var(--rail-ink-primary)] placeholder:text-[var(--rail-ink-secondary)]/80 focus:border-[var(--bg-canvas)] focus:outline-none"
            />
          </div>
        </form>

        {/* Primary Sections */}
        <nav aria-label={locale === "bn" ? "প্রধান বিভাগ" : "Primary sections"} className="space-y-0.5">
          <Link
            href={`/${locale}`}
            onClick={onCloseMobile}
            aria-current={isBriefingActive ? "page" : undefined}
            className={navLinkClass(isBriefingActive)}
          >
            <Newspaper className="h-4 w-4 shrink-0 text-[var(--rail-ink-secondary)]" aria-hidden="true" />
            <span>{dict.navBriefing}</span>
          </Link>
          <Link
            href={`/${locale}?precision=National&all_dates=true`}
            onClick={onCloseMobile}
            aria-current={isNationalActive ? "page" : undefined}
            className={navLinkClass(isNationalActive)}
          >
            <Globe className="h-4 w-4 shrink-0 text-[var(--rail-ink-secondary)]" aria-hidden="true" />
            <span>{dict.navNational}</span>
          </Link>
          <Link
            href={`/${locale}?view=blindspot`}
            onClick={onCloseMobile}
            aria-current={isBlindspotActive ? "page" : undefined}
            className={navLinkClass(isBlindspotActive)}
          >
            <EyeOff className="h-4 w-4 shrink-0 text-[#f39b8f]" aria-hidden="true" />
            <span>{dict.navBlindspot}</span>
          </Link>
          <Link
            href={`/${locale}?view=local`}
            onClick={onCloseMobile}
            aria-current={isLocalActive ? "page" : undefined}
            className={navLinkClass(isLocalActive)}
          >
            <MapPin className="h-4 w-4 shrink-0 text-[var(--rail-ink-secondary)]" aria-hidden="true" />
            <span>{dict.navLocal}</span>
          </Link>
          <Link
            href={`/${locale}?travel_alerts_only=true`}
            onClick={onCloseMobile}
            aria-current={isTravelActive ? "page" : undefined}
            className={navLinkClass(isTravelActive)}
          >
            <AlertTriangle className="h-4 w-4 shrink-0 text-[#f39b8f]" aria-hidden="true" />
            <span>{dict.navTravelAlerts}</span>
          </Link>
          <Link
            href={`/${locale}/alerts`}
            onClick={onCloseMobile}
            aria-current={isAlertsActive ? "page" : undefined}
            className={navLinkClass(isAlertsActive)}
          >
            <ShieldAlert className="h-4 w-4 shrink-0 text-[#f39b8f]" aria-hidden="true" />
            <span>{dict.navOfficialAlerts}</span>
          </Link>
          <Link
            href={`/${locale}/events`}
            onClick={onCloseMobile}
            aria-current={isEventsActive ? "page" : undefined}
            className={navLinkClass(isEventsActive)}
          >
            <Activity className="h-4 w-4 shrink-0 text-[#f39b8f]" aria-hidden="true" />
            <span>{dict.navDevelopingEvents}</span>
          </Link>
        </nav>

        {/* Trending Topics */}
        <div className="border-t border-[var(--rail-border)] pt-3.5 space-y-1.5">
          <div className="px-2.5 text-[11px] font-bold uppercase tracking-[0.1em] text-[var(--rail-ink-secondary)]">
            {dict.trendingTopics}
          </div>
          <ul className="space-y-0.5">
            {TOPIC_ORDER.filter((cat) => ALL_CATEGORIES.includes(cat)).map(
              (cat) => {
                const active =
                  isFeedPage && filterState.categories.includes(cat);
                return (
                  <li key={cat}>
                    <Link
                      href={`/${locale}?category=${cat}`}
                      onClick={onCloseMobile}
                      aria-current={active ? "page" : undefined}
                      className={`flex items-center gap-2 rounded-[var(--radius-sm)] px-2.5 py-1.5 text-[13px] transition-colors ${active
                          ? "bg-[var(--bg-rail-elevated)] text-[var(--rail-ink-primary)] font-semibold ring-1 ring-inset ring-[var(--rail-ink-secondary)]/30"
                          : "text-[var(--rail-ink-secondary)] hover:bg-[var(--bg-rail-hover)] hover:text-[var(--rail-ink-primary)]"
                        }`}
                    >
                      <Hash className="h-3 w-3 shrink-0 opacity-75" aria-hidden="true" />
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

      {/* Bottom Utility Strip */}
      <div className="mt-4 border-t border-[var(--rail-border)] pt-3 flex items-center justify-between text-[11.5px] text-[var(--rail-ink-secondary)]">
        <span className="font-mono text-[10.5px] tracking-tight truncate">
          BST (UTC+06:00)
        </span>
        <div className="flex items-center gap-1.5 shrink-0">
          <Link
            href={switchHrefBn}
            onClick={onCloseMobile}
            className={
              locale === "bn"
                ? "font-bold text-[var(--rail-ink-primary)] underline"
                : "hover:text-[var(--rail-ink-primary)]"
            }
          >
            বাংলা
          </Link>
          <span className="opacity-50" aria-hidden="true">/</span>
          <Link
            href={switchHrefEn}
            onClick={onCloseMobile}
            className={
              locale === "en"
                ? "font-bold text-[var(--rail-ink-primary)] underline"
                : "hover:text-[var(--rail-ink-primary)]"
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
      {/* Desktop Fixed Forest-Ink Rail */}
      <aside
        aria-label={locale === "bn" ? "পোর্টাল নেভিগেশন" : "Portal navigation"}
        className="hidden lg:fixed lg:inset-y-0 lg:left-0 lg:z-40 lg:block lg:w-[244px] lg:border-r lg:border-[var(--rail-border)]"
      >
        {railContent}
      </aside>

      {/* Mobile Drawer */}
      {mobileOpen && (
        <div
          className="fixed inset-0 z-50 lg:hidden"
          role="dialog"
          aria-modal="true"
          aria-label={locale === "bn" ? "নেভিগেশন মেনু" : "Navigation menu"}
        >
          <div
            className="fixed inset-0 bg-[#0a1c17]/65 backdrop-blur-[2px]"
            onClick={onCloseMobile}
            aria-hidden="true"
          />
          <aside className="fixed inset-y-0 left-0 z-50 w-[264px] border-r border-[var(--rail-border)] shadow-[0_12px_32px_rgba(14,43,35,0.28)]">
            {railContent}
          </aside>
        </div>
      )}
    </>
  );
}
