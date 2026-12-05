"use client";

import { Fragment } from "react";
import type { ArticleSource, LanguageCode } from "@/types/contract";

interface AttributedSummaryProps {
  summary: string;
  sources: ArticleSource[];
  locale: LanguageCode;
  activeOutletId?: string | null;
  onSelectOutlet?: (outletId: string) => void;
}

/**
 * Renders neutral bilingual summary prose with clickable [Outlet] citation chips.
 * Clicking a chip notifies the parent traceback explorer to focus claims/evidence by that outlet.
 */
export function AttributedSummary({
  summary,
  sources,
  locale,
  activeOutletId = null,
  onSelectOutlet,
}: AttributedSummaryProps) {
  const outletByLabel = new Map<string, ArticleSource>();
  for (const src of sources) {
    outletByLabel.set(src.outlet_name_en.trim().toLowerCase(), src);
    outletByLabel.set(src.outlet_name_bn.trim().toLowerCase(), src);
    outletByLabel.set(src.outlet_id.trim().toLowerCase(), src);
  }

  const tokens = summary.split(/(\[[^\[\]]+\])/g);

  return (
    <div className="text-[15.5px] leading-relaxed text-[#d5d8df]">
      {tokens.map((token, idx) => {
        const match = /^\[([^\[\]]+)\]$/.exec(token);
        if (!match) {
          return <Fragment key={idx}>{token}</Fragment>;
        }

        const inner = match[1].trim();
        const source = outletByLabel.get(inner.toLowerCase());
        const isActive = source && activeOutletId === source.outlet_id;

        if (!source) {
          return (
            <span
              key={idx}
              className="mx-0.5 inline-flex items-center rounded border border-[#2d3038] bg-[#222429] px-1.5 py-0.5 text-xs font-semibold text-[#9aa0aa] align-baseline"
            >
              {inner}
            </span>
          );
        }

        const displayName =
          locale === "bn" ? source.outlet_name_bn : source.outlet_name_en;

        const tierChipColor =
          source.tier === 1
            ? "bg-[#2f8be6]/20 text-[#66b0ff]"
            : source.tier === 2
              ? "bg-[#5e6470]/30 text-[#d5d8df]"
              : "bg-[#e2573c]/20 text-[#ff8770]";

        return (
          <button
            key={idx}
            type="button"
            onClick={() => onSelectOutlet?.(source.outlet_id)}
            title={`${displayName} (Tier ${source.tier})`}
            className={`mx-0.5 inline-flex items-center gap-1 rounded border px-1.5 py-0.5 text-xs font-semibold transition-colors align-baseline cursor-pointer ${
              isActive
                ? "border-[#2f8be6] bg-[#2f8be6] text-[#111214] shadow-xs"
                : "border-[#2f8be6]/40 bg-[#2f8be6]/15 text-[#8cc4ff] hover:border-[#2f8be6] hover:bg-[#2f8be6]/25"
            }`}
          >
            <span>{inner}</span>
            <span
              className={`rounded px-1 text-[10px] font-bold ${
                isActive ? "bg-[#111214]/20 text-[#111214]" : tierChipColor
              }`}
            >
              T{source.tier}
            </span>
          </button>
        );
      })}
    </div>
  );
}
