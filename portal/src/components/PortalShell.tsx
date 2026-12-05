"use client";

import { Suspense, useState, type ReactNode } from "react";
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

  return (
    <div className="min-h-screen bg-[#111214] text-[#f5f6f8]">
      <Suspense fallback={null}>
        <LeftSidebar
          locale={locale}
          switchHrefBn={switchHrefBn}
          switchHrefEn={switchHrefEn}
          mobileOpen={mobileOpen}
          onCloseMobile={() => setMobileOpen(false)}
        />
      </Suspense>

      <div className="lg:pl-[228px] flex min-h-screen flex-col">
        <TopUtilityBar
          locale={locale}
          onOpenMobileMenu={() => setMobileOpen(true)}
        />
        <main className="mx-auto w-full max-w-[1380px] flex-1 px-4 py-6 sm:px-6 lg:px-8">
          {children}
        </main>
      </div>
    </div>
  );
}
