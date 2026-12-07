"use client";

import { CheckCircle2, ExternalLink, Quote, X } from "lucide-react";
import {
  cleanDisplayText,
  detectTextScript,
  isNearDuplicateText,
} from "@/lib/editorialText";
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
  hideSectionHeader?: boolean;
}

function tierBadgeClass(tier: OutletTier): string {
  if (tier === 1) {
    return "bg-[var(--tier-1-tint)] text-[var(--tier-1-ink)] border-[var(--tier-1)]/35";
  }
  if (tier === 2) {
    return "bg-[var(--tier-2-tint)] text-[var(--tier-2-ink)] border-[var(--tier-2)]/35";
  }
  return "bg-[var(--tier-3-tint)] text-[var(--tier-3-ink)] border-[var(--tier-3)]/35";
}

export function ClaimEvidenceDrawer({
  claims,
  locale,
  selectedClaimIndex,
  onSelectClaim,
  filterOutletId = null,
  onClearOutletFilter,
  hideSectionHeader = false,
}: ClaimEvidenceDrawerProps) {
  const dict = getDictionary(locale);

  const visibleClaims = claims
    .map((claim, originalIndex) => ({ claim, originalIndex }))
    .filter(({ claim }) =>
      filterOutletId ? claim.outlet_ids.includes(filterOutletId) : true,
    );

  const selectedInVisible =
    selectedClaimIndex !== null
      ? visibleClaims.find((v) => v.originalIndex === selectedClaimIndex)
      : undefined;

  const activeEntry = selectedInVisible
    ? { claim: selectedInVisible.claim, index: selectedInVisible.originalIndex }
    : visibleClaims.length > 0
      ? { claim: visibleClaims[0].claim, index: visibleClaims[0].originalIndex }
      : null;

  const activeRawClaim = activeEntry
    ? locale === "bn"
      ? activeEntry.claim.claim_bn
      : activeEntry.claim.claim_en
    : "";
  const activeCleanClaim = cleanDisplayText(activeRawClaim);
  const allEvidenceMatchesClaim =
    activeEntry !== null &&
    activeEntry.claim.evidence.length > 0 &&
    activeEntry.claim.evidence.every((ev) =>
      isNearDuplicateText(activeCleanClaim, ev.verbatim_quote),
    );

  return (
    <div className="space-y-4">
      {(!hideSectionHeader || filterOutletId) && (
        <div
          className={`${
            hideSectionHeader ? "" : "broadsheet-section-rule"
          } flex flex-wrap items-baseline justify-between gap-2`}
        >
          {!hideSectionHeader && (
            <div>
              <h2 className="font-editorial text-xl font-bold text-[var(--ink-primary)]">
                {dict.claimsTitle}
              </h2>
              <p className="mt-1 text-xs text-[var(--ink-secondary)]">
                {dict.claimsHint}
              </p>
            </div>
          )}

          {filterOutletId && (
            <button
              type="button"
              onClick={onClearOutletFilter}
              className="inline-flex items-center gap-1.5 rounded-[var(--radius-xs)] border border-[var(--tier-1)]/40 bg-[var(--tier-1-tint)] px-3 py-1 text-xs font-bold text-[var(--tier-1-ink)] hover:border-[var(--brand-forest)] cursor-pointer"
            >
              <span>
                {dict.filteredByOutlet} {filterOutletId}
              </span>
              <X className="h-3.5 w-3.5" aria-hidden="true" />
            </button>
          )}
        </div>
      )}

      <div className="grid grid-cols-1 gap-5 lg:grid-cols-12 items-start">
        {/* Claim selector list */}
        <div className="space-y-2.5 lg:col-span-5">
          {visibleClaims.map(({ claim, originalIndex }) => {
            const isSelected = activeEntry?.index === originalIndex;
            const rawClaimText =
              locale === "bn" ? claim.claim_bn : claim.claim_en;
            const cleanClaimText = cleanDisplayText(rawClaimText);
            const script = detectTextScript(cleanClaimText);

            return (
              <button
                key={originalIndex}
                type="button"
                aria-pressed={isSelected}
                onClick={() => onSelectClaim(originalIndex)}
                className={`w-full rounded-[var(--radius-sm)] border p-3.5 text-left transition-colors cursor-pointer ${
                  isSelected
                    ? "border-[var(--brand-forest)] bg-[var(--bg-surface)] ring-1 ring-inset ring-[var(--brand-forest)]"
                    : "border-[var(--border-rule)] bg-[var(--bg-surface)]/70 hover:border-[var(--brand-forest-accent)] hover:bg-[var(--bg-surface)]"
                }`}
              >
                <div className="flex items-start gap-2.5">
                  <span
                    className={`mt-0.5 inline-flex h-5 w-5 shrink-0 items-center justify-center rounded-[var(--radius-xs)] font-mono text-[11px] font-bold ${
                      isSelected
                        ? "bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                        : "bg-[var(--bg-surface-subtle)] text-[var(--ink-primary)]"
                    }`}
                  >
                    {originalIndex + 1}
                  </span>
                  <p className="flex-1 text-sm font-semibold leading-snug text-[var(--ink-primary)] line-clamp-3">
                    {cleanClaimText}
                  </p>
                </div>
                <div className="mt-2.5 flex flex-wrap items-center justify-between gap-2 pl-7">
                  <div className="flex flex-wrap items-center gap-1">
                    {claim.outlet_ids.map((oid) => (
                      <span
                        key={oid}
                        className="rounded-[var(--radius-xs)] border border-[var(--border-subtle)] bg-[var(--bg-canvas)] px-1.5 py-0.5 font-mono text-[10.5px] font-medium text-[var(--ink-secondary)]"
                      >
                        {oid}
                      </span>
                    ))}
                    {script !== locale && script !== "mixed" && (
                      <span className="rounded-[var(--radius-xs)] bg-[var(--bg-surface-subtle)] px-1.5 py-0.5 font-mono text-[10px] font-bold uppercase text-[var(--ink-secondary)]">
                        {script}
                      </span>
                    )}
                  </div>
                  <span className="text-[11px] font-bold text-[var(--brand-forest-accent)] tabular-nums">
                    {claim.evidence.length}{" "}
                    {locale === "bn"
                      ? "টি উদ্ধৃতি"
                      : claim.evidence.length === 1
                        ? "quote"
                        : "quotes"}
                  </span>
                </div>
              </button>
            );
          })}
        </div>

        {/* Evidence Inspector Plate */}
        <div className="lg:col-span-7">
          {activeEntry ? (
            <div
              key={`${activeEntry.index}-${filterOutletId ?? "all"}`}
              className="press-evidence-enter border border-[var(--border-rule)] border-t-2 border-t-[var(--brand-forest)] bg-[var(--bg-surface)] p-5 space-y-4"
            >
              <div className="space-y-1.5 border-b border-[var(--border-rule)] pb-3.5">
                {!allEvidenceMatchesClaim && (
                  <p className="font-editorial text-base font-bold leading-snug text-[var(--ink-primary)]">
                    {activeCleanClaim}
                  </p>
                )}
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="inline-flex items-center gap-1.5 font-mono text-[11px] font-semibold uppercase tracking-wider text-[var(--brand-forest-accent)]">
                    <CheckCircle2 className="h-3.5 w-3.5" aria-hidden="true" />
                    <span>
                      {locale === "bn"
                        ? `দাবি #${activeEntry.index + 1}`
                        : `Claim #${activeEntry.index + 1}`}
                    </span>
                  </div>
                  <span className="text-[11px] font-medium text-[var(--ink-secondary)]">
                    {allEvidenceMatchesClaim
                      ? dict.verbatimMatchesClaim
                      : dict.claimEvidenceHeading}
                  </span>
                </div>
              </div>

              <div className="space-y-3.5">
                <div className="text-[11px] font-bold uppercase tracking-wider text-[var(--ink-secondary)]">
                  {dict.verbatimQuoteLabel} ({activeEntry.claim.evidence.length})
                </div>

                {activeEntry.claim.evidence.length === 0 ? (
                  <p className="rounded-[var(--radius-sm)] border border-dashed border-[var(--border-rule)] bg-[var(--bg-canvas)] p-4 text-xs text-[var(--ink-secondary)]">
                    {locale === "bn"
                      ? "এই দাবির জন্য পৃথক উদ্ধৃতি নথিভুক্ত নেই।"
                      : "No verbatim excerpt linked to this claim."}
                  </p>
                ) : (
                  <div className="divide-y divide-[var(--border-rule)] border-y border-[var(--border-rule)]">
                    {activeEntry.claim.evidence.map((ev, evIdx) => {
                      const outletName =
                        locale === "bn" ? ev.outlet_name_bn : ev.outlet_name_en;
                      return (
                        <div
                          key={`${ev.article_id}-${evIdx}`}
                          className="py-4 space-y-2.5"
                        >
                          <div className="flex flex-wrap items-center justify-between gap-2">
                            <div className="flex flex-wrap items-center gap-2">
                              <span className="text-sm font-bold text-[var(--ink-primary)]">
                                {outletName}
                              </span>
                              <span
                                className={`inline-flex items-center rounded-[var(--radius-xs)] border px-2 py-0.5 text-[11px] font-semibold ${tierBadgeClass(ev.tier)}`}
                              >
                                {TIER_LABELS[ev.tier][locale]}
                              </span>
                            </div>
                            <span className="font-mono text-[11px] text-[var(--ink-secondary)] tabular-nums">
                              {formatDhakaDateTime(ev.published_time, locale)}
                            </span>
                          </div>

                          <blockquote className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] px-4 py-3 text-[14.5px] leading-relaxed text-[var(--ink-primary)] max-w-[65ch]">
                            <Quote
                              className="mr-1.5 inline-block h-3.5 w-3.5 text-[var(--brand-forest-accent)] align-text-top"
                              aria-hidden="true"
                            />
                            <span>“{ev.verbatim_quote}”</span>
                          </blockquote>

                          <div className="flex justify-end">
                            <a
                              href={ev.article_url}
                              target="_blank"
                              rel="noopener noreferrer"
                              className="inline-flex items-center gap-1 text-xs font-bold text-[var(--brand-forest-accent)] hover:text-[var(--brand-forest)] hover:underline"
                            >
                              <span>{dict.openOriginalArticle}</span>
                              <ExternalLink className="h-3 w-3" aria-hidden="true" />
                            </a>
                          </div>
                        </div>
                      );
                    })}
                  </div>
                )}
              </div>
            </div>
          ) : (
            <div className="flex h-full min-h-[180px] items-center justify-center rounded-[var(--radius-sm)] border border-dashed border-[var(--border-rule)] bg-[var(--bg-surface)] p-6 text-center text-sm text-[var(--ink-secondary)]">
              {dict.selectClaimPrompt}
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
