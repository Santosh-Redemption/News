"use client";

import { Fragment } from "react";
import { cleanDisplayText, splitSummaryIntoTakeaways } from "@/lib/editorialText";
import { SCOPE_LABELS, SCOPE_SHORT_LABELS } from "@/lib/i18n";
import { scopeChipSolidClass } from "@/lib/scopeUi";
import type { ArticleSource, LanguageCode } from "@/types/contract";

interface AttributedSummaryProps {
  summary: string;
  sources: ArticleSource[];
  locale: LanguageCode;
  activeOutletId?: string | null;
  onSelectOutlet?: (outletId: string) => void;
  asTakeaways?: boolean;
  className?: string;
}

/**
 * Renders neutral bilingual summary prose or bulleted Key Takeaways
 * with clickable [Outlet] citation chips.
 */
export function AttributedSummary({
  summary,
  sources,
  locale,
  activeOutletId = null,
  onSelectOutlet,
  asTakeaways = false,
  className,
}: AttributedSummaryProps) {
  const outletByLabel = new Map<string, ArticleSource>();
  for (const src of sources) {
    outletByLabel.set(src.outlet_name_en.trim().toLowerCase(), src);
    outletByLabel.set(src.outlet_name_bn.trim().toLowerCase(), src);
    outletByLabel.set(src.outlet_id.trim().toLowerCase(), src);
  }

  const renderInlineTokens = (text: string) => {
    const tokens = text.split(/(\[[^\[\]]+\])/g);
    return tokens.map((token, idx) => {
      const match = /^\[([^\[\]]+)\]$/.exec(token);
      if (!match) {
        return <Fragment key={idx}>{token}</Fragment>;
      }

      const inner = match[1].trim();
      const source = outletByLabel.get(inner.toLowerCase());
      const isActive = Boolean(source && activeOutletId === source.outlet_id);

      if (!source) {
        return (
          <span
            key={idx}
            className="ml-1 mr-0.5 inline-flex items-center rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] px-1.5 py-0.5 text-xs font-semibold text-[var(--ink-secondary)] align-baseline"
          >
            {inner}
          </span>
        );
      }

      const displayName =
        locale === "bn" ? source.outlet_name_bn : source.outlet_name_en;

      const scopeChipColor = scopeChipSolidClass(source.outlet_scope);
      const scopeFull = SCOPE_LABELS[source.outlet_scope][locale];
      const scopeShort = SCOPE_SHORT_LABELS[source.outlet_scope][locale];

      const nextToken = tokens[idx + 1] ?? "";
      const followedByPunct = /^[.।,?!;:]/.test(nextToken);

      const chipContent = (
        <>
          <span>{displayName}</span>
          <span
            className={`rounded-[1px] px-1 font-mono text-[10px] font-bold ${
              isActive
                ? "bg-[var(--bg-canvas)] text-[var(--brand-forest)]"
                : scopeChipColor
            }`}
          >
            {scopeShort}
          </span>
        </>
      );

      const chipToneClass = isActive
        ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
        : onSelectOutlet
          ? "border-[var(--scope-national)]/40 bg-[var(--scope-national-tint)] text-[var(--scope-national-ink)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest-tint)] hover:text-[var(--brand-forest)]"
          : "border-[var(--scope-national)]/40 bg-[var(--scope-national-tint)] text-[var(--scope-national-ink)]";

      const chipClassName = `ml-1 ${followedByPunct ? "mr-0" : "mr-1"} inline-flex items-center gap-1 rounded-[var(--radius-xs)] border px-1.5 py-0.5 text-xs font-semibold align-baseline ${
        onSelectOutlet ? "transition-colors cursor-pointer " : ""
      }${chipToneClass}`;

      if (!onSelectOutlet) {
        return (
          <span
            key={idx}
            title={`${displayName} (${scopeFull})`}
            className={chipClassName}
          >
            {chipContent}
          </span>
        );
      }

      return (
        <button
          key={idx}
          type="button"
          aria-pressed={isActive}
          onClick={() => onSelectOutlet(source.outlet_id)}
          title={`${displayName} (${scopeFull})`}
          className={chipClassName}
        >
          {chipContent}
        </button>
      );
    });
  };

  if (asTakeaways) {
    const takeaways = splitSummaryIntoTakeaways(summary);
    return (
      <ul className="max-w-[68ch] space-y-3.5 text-[16px] leading-[1.7] text-[var(--ink-primary)]">
        {takeaways.map((item, idx) => (
          <li key={idx} className="flex items-start gap-3">
            <span
              aria-hidden="true"
              className="mt-2.5 h-1.5 w-1.5 shrink-0 rounded-[1px] bg-[var(--brand-forest)]"
            />
            <span className="min-w-0 flex-1">{renderInlineTokens(item)}</span>
          </li>
        ))}
      </ul>
    );
  }

  const cleaned = cleanDisplayText(summary);
  return (
    <div
      className={
        className ??
        "max-w-[68ch] text-[16px] leading-[1.75] text-[var(--ink-primary)]"
      }
    >
      {renderInlineTokens(cleaned)}
    </div>
  );
}
