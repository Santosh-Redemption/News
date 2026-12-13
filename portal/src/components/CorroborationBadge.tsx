import { CheckCircle2, Info, ShieldCheck } from "lucide-react";
import { getDictionary } from "@/lib/i18n";
import type { LanguageCode } from "@/types/contract";

interface CorroborationBadgeProps {
  score: number;
  locale: LanguageCode;
  size?: "sm" | "md" | "lg";
  showLabel?: boolean;
}

/**
 * Displays the equal-weight Corroboration Index (0-100) with dignified neutral slate
 * styling for single-source reports (< 50) and progressive editorial/green tones for
 * multi-source corroboration.
 */
export function CorroborationBadge({
  score,
  locale,
  size = "md",
  showLabel = true,
}: CorroborationBadgeProps) {
  const dict = getDictionary(locale);
  const clamped = Math.max(0, Math.min(100, Number(score) || 0));

  let toneClasses =
    "bg-[var(--corr-single-tint)] text-[var(--corr-single-ink)] border-[var(--corr-single)]/35";
  let statusText = dict.corrSingleSource;
  let Icon = Info;

  if (clamped >= 85) {
    toneClasses =
      "bg-[var(--status-verified-tint)] text-[var(--status-verified-ink)] border-[var(--status-verified)]/40";
    statusText = dict.corrBroadlyConfirmed;
    Icon = CheckCircle2;
  } else if (clamped >= 70) {
    toneClasses =
      "bg-[var(--brand-forest-tint)] text-[var(--brand-forest)] border-[var(--brand-forest)]/35";
    statusText = dict.corrCorroborated;
    Icon = ShieldCheck;
  } else if (clamped >= 50) {
    toneClasses =
      "bg-[var(--scope-national-tint)] text-[var(--scope-national-ink)] border-[var(--scope-national)]/35";
    statusText = dict.corrMultiSource;
    Icon = ShieldCheck;
  }

  const sizeClasses =
    size === "sm"
      ? "px-2 py-0.5 text-[11.5px] gap-1"
      : size === "lg"
        ? "px-3.5 py-1.5 text-sm gap-2"
        : "px-2.5 py-1 text-xs gap-1.5";

  return (
    <div
      className={`inline-flex items-center rounded-[var(--radius-xs)] border font-semibold ${toneClasses} ${sizeClasses}`}
      title={`${dict.corroborationLabel}: ${clamped.toFixed(1)} / 100 (${statusText})`}
    >
      <Icon
        className={size === "lg" ? "h-4 w-4 shrink-0" : "h-3.5 w-3.5 shrink-0"}
        aria-hidden="true"
      />
      <span className="tabular-nums font-bold">{clamped.toFixed(1)}</span>
      {showLabel && <span className="font-medium">· {statusText}</span>}
    </div>
  );
}
