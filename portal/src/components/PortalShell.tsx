"use client";

import { Suspense, useEffect, useState, type ReactNode } from "react";
import { LeftSidebar } from "./LeftSidebar";
import { TopUtilityBar } from "./TopUtilityBar";
import type { LanguageCode } from "@/types/contract";

interface PortalShellProps {
  locale: LanguageCode;
  switchHrefBn: string;
  switchHrefEn: string;
  children: ReactNode;
}

export function PortalShell({
  locale,
  switchHrefBn,
  switchHrefEn,
  children,
}: PortalShellProps) {
  const [mobileOpen, setMobileOpen] = useState(false);

  useEffect(() => {
    document.documentElement.lang = locale;
  }, [locale]);

  const skipLabel =
    locale === "bn" ? "মূল সংবাদের অংশে যান" : "Skip to main content";

  return (
    <div className="min-h-screen bg-[var(--bg-canvas)] text-[var(--ink-primary)]">
      <a
        href="#main-content"
        className="sr-only focus:not-sr-only focus:fixed focus:top-2 focus:left-2 focus:z-50 focus:rounded-[var(--radius-sm)] focus:bg-[var(--brand-forest)] focus:px-3.5 focus:py-2 focus:text-xs focus:font-semibold focus:text-[var(--rail-ink-primary)] focus:shadow-md"
      >
        {skipLabel}
      </a>

      <Suspense fallback={null}>
        <LeftSidebar
          locale={locale}
          switchHrefBn={switchHrefBn}
          switchHrefEn={switchHrefEn}
          mobileOpen={mobileOpen}
          onCloseMobile={() => setMobileOpen(false)}
        />
      </Suspense>

      <div className="flex min-h-screen flex-col lg:pl-[244px]">
        <TopUtilityBar
          locale={locale}
          onOpenMobileMenu={() => setMobileOpen(true)}
        />
        <main
          id="main-content"
          className="mx-auto w-full max-w-[1360px] flex-1 px-4 py-6 sm:px-6 lg:px-8"
        >
          {children}
        </main>
      </div>
    </div>
  );
}
