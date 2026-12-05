"use client";

import { useState } from "react";
import { getDictionary } from "@/lib/i18n";
import { AttributedSummary } from "./AttributedSummary";
import { ClaimEvidenceDrawer } from "./ClaimEvidenceDrawer";
import type { ArticleSource, LanguageCode } from "@/types/contract";
import type { TraceFactAttribution } from "@/types/trace";

interface TracebackWorkspaceProps {
  summary: string;
  sources: ArticleSource[];
  claims: TraceFactAttribution[];
  locale: LanguageCode;
}

/**
 * Interactive client bridge pairing AttributedSummary ([Outlet] chips)
 * with ClaimEvidenceDrawer (verbatim quotes & claim provenance).
 */
export function TracebackWorkspace({
  summary,
  sources,
  claims,
  locale,
}: TracebackWorkspaceProps) {
  const dict = getDictionary(locale);
  const [activeOutletId, setActiveOutletId] = useState<string | null>(null);
  const [selectedClaimIndex, setSelectedClaimIndex] = useState<number | null>(
    claims.length > 0 ? 0 : null,
  );

  const handleSelectOutlet = (outletId: string) => {
    if (activeOutletId === outletId) {
      setActiveOutletId(null);
      return;
    }
    setActiveOutletId(outletId);
    const matchingIdx = claims.findIndex((c) => c.outlet_ids.includes(outletId));
    if (matchingIdx !== -1) {
      setSelectedClaimIndex(matchingIdx);
    }
  };

  return (
    <div className="space-y-6">
      <section className="rounded-xl border border-[#26282e] bg-[#18191c] p-5 sm:p-6 space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[#24262b] pb-3">
          <div>
            <h2 className="text-lg font-bold text-[#f5f6f8]">
              {dict.attributedSummaryTitle}
            </h2>
            <p className="text-xs text-[#9aa0aa]">{dict.attributedSummaryHint}</p>
          </div>
          {activeOutletId && (
            <button
              type="button"
              onClick={() => setActiveOutletId(null)}
              className="text-xs font-semibold text-[#66b0ff] hover:underline cursor-pointer"
            >
              {dict.allClaimsFilter}
            </button>
          )}
        </div>

        <AttributedSummary
          summary={summary}
          sources={sources}
          locale={locale}
          activeOutletId={activeOutletId}
          onSelectOutlet={handleSelectOutlet}
        />
      </section>

      <section className="rounded-xl border border-[#26282e] bg-[#18191c] p-5 sm:p-6">
        <ClaimEvidenceDrawer
          claims={claims}
          locale={locale}
          selectedClaimIndex={selectedClaimIndex}
          onSelectClaim={setSelectedClaimIndex}
          filterOutletId={activeOutletId}
          onClearOutletFilter={() => setActiveOutletId(null)}
        />
      </section>
    </div>
  );
}
