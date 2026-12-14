"use client";

import { useEffect, useRef, useState, type KeyboardEvent as ReactKeyboardEvent } from "react";
import { Check, ChevronDown, Copy } from "lucide-react";
import { cleanDisplayText, splitSummaryIntoTakeaways } from "@/lib/editorialText";
import { getDictionary } from "@/lib/i18n";
import { formatDhakaDateTime } from "@/lib/mapLink";
import type { LanguageCode, NewsPinDetail } from "@/types/contract";

interface CopyCitationMenuProps {
  cluster: NewsPinDetail;
  locale: LanguageCode;
}

type CitationFormat = "markdown" | "apa" | "bibtex" | "brief";

export function CopyCitationMenu({ cluster, locale }: CopyCitationMenuProps) {
  const dict = getDictionary(locale);
  const [open, setOpen] = useState(false);
  const [copiedFormat, setCopiedFormat] = useState<CitationFormat | null>(null);
  const containerRef = useRef<HTMLDivElement>(null);
  const triggerRef = useRef<HTMLButtonElement>(null);
  const itemRefs = useRef<(HTMLButtonElement | null)[]>([]);

  useEffect(() => {
    if (!open) return;
    itemRefs.current[0]?.focus();

    const handleOutside = (e: MouseEvent) => {
      if (
        containerRef.current &&
        !containerRef.current.contains(e.target as Node)
      ) {
        setOpen(false);
      }
    };
    const handleKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        setOpen(false);
        triggerRef.current?.focus();
      }
    };
    document.addEventListener("mousedown", handleOutside);
    window.addEventListener("keydown", handleKey);
    return () => {
      document.removeEventListener("mousedown", handleOutside);
      window.removeEventListener("keydown", handleKey);
    };
  }, [open]);

  const buildCitation = (format: CitationFormat): string => {
    const headline = cleanDisplayText(
      locale === "bn" ? cluster.headline_bn : cluster.headline_en,
    );
    const summary = locale === "bn" ? cluster.summary_bn : cluster.summary_en;
    const takeaways = splitSummaryIntoTakeaways(summary);
    const eventTimeStr = formatDhakaDateTime(cluster.event_time, locale);
    const shortId = cluster.id.slice(0, 8);
    const sourceCount =
      cluster.sources.length ||
      cluster.coverage_breakdown.international_count +
        cluster.coverage_breakdown.national_count +
        cluster.coverage_breakdown.local_count;
    const canonicalUrl =
      typeof window !== "undefined" ? window.location.href : cluster.portal_url;

    const parsedDate = new Date(cluster.event_time);
    const year = Number.isNaN(parsedDate.getTime())
      ? "2026"
      : String(parsedDate.getFullYear());
    const apaDate = Number.isNaN(parsedDate.getTime())
      ? "n.d."
      : new Intl.DateTimeFormat("en-US", {
          timeZone: "Asia/Dhaka",
          year: "numeric",
          month: "long",
          day: "numeric",
        }).format(parsedDate);

    if (format === "markdown") {
      return `[${headline}](${canonicalUrl}) — Aparajeyo News Intelligence (Corroboration: ${cluster.corroboration_index.toFixed(1)}/100, ${sourceCount} sources, ${eventTimeStr})`;
    }

    if (format === "apa") {
      return `Aparajeyo News Intelligence. (${apaDate}). ${headline} [Cluster ${shortId}]. ${canonicalUrl}`;
    }

    if (format === "bibtex") {
      const safeTitle = headline.replace(/[{}]/g, "");
      return `@misc{aparajeyo_${shortId},\n  title = {{${safeTitle}}},\n  author = {{Aparajeyo News Intelligence}},\n  year = {${year}},\n  howpublished = {\\url{${canonicalUrl}}},\n  note = {Corroboration Index: ${cluster.corroboration_index.toFixed(1)}/100; Sources: ${sourceCount}; Event Time: ${eventTimeStr}}\n}`;
    }

    const outletNames = cluster.sources
      .map((s) => (locale === "bn" ? s.outlet_name_bn : s.outlet_name_en))
      .filter((v, i, a) => a.indexOf(v) === i)
      .join(", ");
    const bullets = takeaways.map((t) => `- ${t}`).join("\n");
    return `${headline}\n${eventTimeStr} · Corroboration: ${cluster.corroboration_index.toFixed(1)}/100 (${sourceCount} sources)\n\n${bullets}\n\nSources: ${outletNames || "—"}\nURL: ${canonicalUrl}`;
  };

  const handleCopy = async (format: CitationFormat) => {
    const text = buildCitation(format);
    try {
      if (navigator.clipboard?.writeText) {
        await navigator.clipboard.writeText(text);
      } else {
        const ta = document.createElement("textarea");
        ta.value = text;
        ta.style.position = "fixed";
        ta.style.opacity = "0";
        document.body.appendChild(ta);
        ta.select();
        document.execCommand("copy");
        document.body.removeChild(ta);
      }
      setCopiedFormat(format);
      setOpen(false);
      triggerRef.current?.focus();
      window.setTimeout(() => setCopiedFormat(null), 2200);
    } catch {
      setOpen(false);
      triggerRef.current?.focus();
    }
  };

  const options: { id: CitationFormat; label: string }[] = [
    { id: "markdown", label: dict.citeMarkdown },
    { id: "apa", label: dict.citeApa },
    { id: "bibtex", label: dict.citeBibtex },
    { id: "brief", label: dict.citeBrief },
  ];

  const handleMenuKeyDown = (
    e: ReactKeyboardEvent<HTMLButtonElement>,
    idx: number,
  ) => {
    if (e.key === "ArrowDown") {
      e.preventDefault();
      itemRefs.current[(idx + 1) % options.length]?.focus();
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      itemRefs.current[(idx - 1 + options.length) % options.length]?.focus();
    } else if (e.key === "Home") {
      e.preventDefault();
      itemRefs.current[0]?.focus();
    } else if (e.key === "End") {
      e.preventDefault();
      itemRefs.current[options.length - 1]?.focus();
    }
  };

  return (
    <div ref={containerRef} className="relative inline-block">
      <button
        ref={triggerRef}
        type="button"
        aria-expanded={open}
        aria-haspopup="menu"
        onClick={() => setOpen((prev) => !prev)}
        onKeyDown={(e) => {
          if (e.key === "ArrowDown" && !open) {
            e.preventDefault();
            setOpen(true);
          }
        }}
        className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-3 py-1.5 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:text-[var(--brand-forest)] transition-colors cursor-pointer whitespace-nowrap"
      >
        {copiedFormat ? (
          <Check className="h-3.5 w-3.5 text-[var(--status-verified-ink)]" aria-hidden="true" />
        ) : (
          <Copy className="h-3.5 w-3.5 text-[var(--ink-secondary)]" aria-hidden="true" />
        )}
        <span>{copiedFormat ? dict.copiedLabel : dict.copyCitationLabel}</span>
        <ChevronDown className="h-3 w-3 opacity-70" aria-hidden="true" />
      </button>

      <span className="sr-only" aria-live="polite">
        {copiedFormat ? dict.copiedLabel : ""}
      </span>

      {open && (
        <div
          role="menu"
          aria-label={dict.copyCitationLabel}
          className="absolute left-0 sm:left-auto sm:right-0 z-30 mt-1.5 w-48 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] py-1 shadow-[0_8px_20px_rgba(14,43,35,0.14)]"
        >
          {options.map((opt, idx) => (
            <button
              key={opt.id}
              ref={(el) => {
                itemRefs.current[idx] = el;
              }}
              type="button"
              role="menuitem"
              onClick={() => void handleCopy(opt.id)}
              onKeyDown={(e) => handleMenuKeyDown(e, idx)}
              className="flex w-full items-center justify-between px-3 py-2 text-left text-xs font-semibold text-[var(--ink-primary)] hover:bg-[var(--bg-surface-hover)] hover:text-[var(--brand-forest)] focus:bg-[var(--bg-surface-hover)] focus:text-[var(--brand-forest)] cursor-pointer"
            >
              <span>{opt.label}</span>
            </button>
          ))}
        </div>
      )}
    </div>
  );
}
