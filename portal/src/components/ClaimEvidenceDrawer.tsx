"use client";

import { CheckCircle2, ExternalLink, Quote, X } from "lucide-react";
import { getDictionary, TIER_LABELS } from "@/lib/i18n";
import { formatDhakaDateTime } from "@/lib/mapLink";
import type { LanguageCode, OutletTier } from "@/types/contract";
import type { TraceFactAttribution } from "@/types/trace";

interface ClaimEvidenceDrawerProps {
  claims: TraceFactAttribution[];
  locale: LanguageCode;
  selectedClaimIndex: number | null;
  onSelectClaim: (index: number | null) => void;
  filterOutletId?: string | null;
  onClearOutletFilter?: () => void;
}

function tierBadgeClass(tier: OutletTier): string {
  if (tier === 1) {
    return "bg-[#2f8be6]/15 text-[#66b0ff] border-[#2f8be6]/35";
  }
  if (tier === 2) {
    return "bg-[#5e6470]/25 text-[#d5d8df] border-[#5e6470]/45";
  }
  return "bg-[#e2573c]/15 text-[#ff8770] border-[#e2573c]/35";
}

export function ClaimEvidenceDrawer({
  claims,
  locale,
  selectedClaimIndex,
  onSelectClaim,
  filterOutletId = null,
  onClearOutletFilter,
}: ClaimEvidenceDrawerProps) {
  const dict = getDictionary(locale);

  const visibleClaims = claims
    .map((claim, originalIndex) => ({ claim, originalIndex }))
    .filter(({ claim }) =>
      filterOutletId ? claim.outlet_ids.includes(filterOutletId) : true,
    );

  const activeEntry =
    selectedClaimIndex !== null && claims[selectedClaimIndex]
      ? { claim: claims[selectedClaimIndex], index: selectedClaimIndex }
      : visibleClaims.length > 0
        ? { claim: visibleClaims[0].claim, index: visibleClaims[0].originalIndex }
        : null;

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div>
          <h3 className="text-base font-bold text-[#f5f6f8]">
            {dict.claimsTitle}
          </h3>
          <p className="text-xs text-[#9aa0aa]">{dict.claimsHint}</p>
        </div>

        {filterOutletId && (
          <button
            type="button"
            onClick={onClearOutletFilter}
            className="inline-flex items-center gap-1.5 rounded-full border border-[#2f8be6]/40 bg-[#2f8be6]/15 px-3 py-1 text-xs font-semibold text-[#8cc4ff] hover:bg-[#2f8be6]/25 cursor-pointer"
          >
            <span>
              {dict.filteredByOutlet} {filterOutletId}
            </span>
            <X className="h-3.5 w-3.5" />
          </button>
        )}
      </div>

      <div className="grid grid-cols-1 gap-4 lg:grid-cols-12">
        {/* Claim selector list */}
        <div className="space-y-2.5 lg:col-span-5">
          {visibleClaims.map(({ claim, originalIndex }) => {
            const isSelected = activeEntry?.index === originalIndex;
            const claimText = locale === "bn" ? claim.claim_bn : claim.claim_en;
            return (
              <button
                key={originalIndex}
                type="button"
                onClick={() => onSelectClaim(originalIndex)}
                className={`w-full rounded-xl border p-3.5 text-left transition-all cursor-pointer ${
                  isSelected
                    ? "border-[#2f8be6] bg-[#222429] ring-1 ring-[#2f8be6]"
                    : "border-[#26282e] bg-[#141518] hover:border-[#3a3e48] hover:bg-[#1b1c20]"
                }`}
              >
                <div className="flex items-start justify-between gap-2.5">
                  <span
                    className={`inline-flex h-5 w-5 shrink-0 items-center justify-center rounded-full text-[11px] font-bold ${
                      isSelected
                        ? "bg-[#2f8be6] text-[#111214]"
                        : "bg-[#2a2d35] text-[#f5f6f8]"
                    }`}
                  >
                    {originalIndex + 1}
                  </span>
                  <p className="flex-1 text-sm font-medium leading-snug text-[#f5f6f8]">
                    {claimText}
                  </p>
                </div>
                <div className="mt-2.5 flex flex-wrap items-center justify-between gap-2 pl-7">
                  <div className="flex flex-wrap gap-1">
                    {claim.outlet_ids.map((oid) => (
                      <span
                        key={oid}
                        className="rounded border border-[#2d3038] bg-[#1b1c20] px-1.5 py-0.5 text-[11px] font-medium text-[#9aa0aa]"
                      >
                        {oid}
                      </span>
                    ))}
                  </div>
                  <span className="text-[11px] font-semibold text-[#66b0ff] tabular-nums">
                    {claim.evidence.length}{" "}
                    {locale === "bn" ? "টি উদ্ধৃতি" : "quotes"}
                  </span>
                </div>
              </button>
            );
          })}
        </div>

        {/* Evidence Drawer / Inspector panel */}
        <div className="lg:col-span-7">
          {activeEntry ? (
            <div className="rounded-xl border border-[#26282e] bg-[#141518] p-4 sm:p-5 space-y-4">
              <div className="flex items-start justify-between gap-3 border-b border-[#24262b] pb-3">
                <div className="space-y-1">
                  <div className="inline-flex items-center gap-1.5 text-xs font-bold uppercase tracking-wider text-[#66b0ff]">
                    <CheckCircle2 className="h-3.5 w-3.5" />
                    <span>
                      {locale === "bn"
                        ? `দাবি #${activeEntry.index + 1}`
                        : `Claim #${activeEntry.index + 1}`}
                    </span>
                  </div>
                  <p className="text-sm font-semibold text-[#f5f6f8]">
                    {locale === "bn"
                      ? activeEntry.claim.claim_bn
                      : activeEntry.claim.claim_en}
                  </p>
                </div>
              </div>

              <div className="space-y-3">
                <div className="text-[11px] font-bold uppercase tracking-wider text-[#9aa0aa]">
                  {dict.verbatimQuoteLabel} ({activeEntry.claim.evidence.length})
                </div>

                {activeEntry.claim.evidence.length === 0 ? (
                  <p className="rounded-lg border border-dashed border-[#2d3038] bg-[#18191c] p-4 text-xs text-[#9aa0aa]">
                    {locale === "bn"
                      ? "এই দাবির জন্য পৃথক উদ্ধৃতি নথিভুক্ত নেই।"
                      : "No verbatim excerpt linked to this claim."}
                  </p>
                ) : (
                  activeEntry.claim.evidence.map((ev, evIdx) => {
                    const outletName =
                      locale === "bn" ? ev.outlet_name_bn : ev.outlet_name_en;
                    return (
                      <div
                        key={`${ev.article_id}-${evIdx}`}
                        className="rounded-lg border border-[#26282e] bg-[#1b1c20] p-4 space-y-2.5"
                      >
                        <div className="flex flex-wrap items-center justify-between gap-2">
                          <div className="flex flex-wrap items-center gap-2">
                            <span className="text-sm font-bold text-[#f5f6f8]">
                              {outletName}
                            </span>
                            <span
                              className={`inline-flex items-center rounded border px-2 py-0.5 text-[11px] font-semibold ${tierBadgeClass(ev.tier)}`}
                            >
                              {TIER_LABELS[ev.tier][locale]}
                            </span>
                          </div>
                          <span className="text-xs text-[#9aa0aa] tabular-nums">
                            {formatDhakaDateTime(ev.published_time, locale)}
                          </span>
                        </div>

                        <blockquote className="relative rounded-md border-l-4 border-[#2f8be6] bg-[#141518] px-3.5 py-2.5 text-sm leading-relaxed text-[#d5d8df]">
                          <Quote className="mb-1 inline-block h-3.5 w-3.5 text-[#2f8be6] mr-1.5" />
                          <span>“{ev.verbatim_quote}”</span>
                        </blockquote>

                        <div className="flex justify-end">
                          <a
                            href={ev.article_url}
                            target="_blank"
                            rel="noopener noreferrer"
                            className="inline-flex items-center gap-1 text-xs font-semibold text-[#66b0ff] hover:text-white hover:underline"
                          >
                            <span>{dict.openOriginalArticle}</span>
                            <ExternalLink className="h-3 w-3" />
                          </a>
                        </div>
                      </div>
                    );
                  })
                )}
              </div>
            </div>
          ) : (
            <div className="flex h-full min-h-[180px] items-center justify-center rounded-xl border border-dashed border-[#2d3038] bg-[#141518] p-6 text-center text-sm text-[#9aa0aa]">
              {dict.selectClaimPrompt}
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
