import { ShieldAlert, ShieldCheck } from "lucide-react";
import { getDictionary } from "@/lib/i18n";
import type { LanguageCode } from "@/types/contract";

interface TrustScoreBadgeProps {
  score: number;
  locale: LanguageCode;
  size?: "sm" | "md" | "lg";
  showLabel?: boolean;
}

export function TrustScoreBadge({
  score,
  locale,
  size = "md",
  showLabel = true,
}: TrustScoreBadgeProps) {
  const dict = getDictionary(locale);
  const clamped = Math.max(0, Math.min(100, Number(score) || 0));

  let toneClasses =
    "bg-[var(--tier-3-tint)] text-[var(--tier-3-ink)] border-[var(--tier-3)]/35";
  let statusText = dict.trustLow;
  let Icon = ShieldAlert;

  if (clamped >= 85) {
    toneClasses =
      "bg-[var(--tier-1-tint)] text-[var(--tier-1-ink)] border-[var(--tier-1)]/35";
    statusText = dict.trustVerified;
    Icon = ShieldCheck;
  } else if (clamped >= 70) {
    toneClasses =
      "bg-[var(--status-verified-tint)] text-[var(--status-verified-ink)] border-[var(--status-verified)]/35";
    statusText = dict.trustHigh;
    Icon = ShieldCheck;
  } else if (clamped >= 50) {
    toneClasses =
      "bg-[var(--tier-2-tint)] text-[var(--tier-2-ink)] border-[var(--tier-2)]/35";
    statusText = dict.trustModerate;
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
      title={`${dict.trustScoreLabel}: ${clamped.toFixed(1)} / 100 (${statusText})`}
    >
      <Icon
        className={size === "lg" ? "h-4 w-4 shrink-0" : "h-3.5 w-3.5 shrink-0"}
        aria-hidden="true"
      />
      <span className="tabular-nums font-bold">{clamped.toFixed(1)}</span>
      {showLabel && (
        <span className="font-medium">· {statusText}</span>
      )}
    </div>
  );
}
