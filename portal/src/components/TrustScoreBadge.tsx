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
    "bg-[#e2573c]/15 text-[#ff8770] border-[#e2573c]/35 ring-[#e2573c]/15";
  let statusText = dict.trustLow;
  let Icon = ShieldAlert;

  if (clamped >= 85) {
    toneClasses =
      "bg-[#2f8be6]/15 text-[#66b0ff] border-[#2f8be6]/35 ring-[#2f8be6]/15";
    statusText = dict.trustVerified;
    Icon = ShieldCheck;
  } else if (clamped >= 70) {
    toneClasses =
      "bg-emerald-500/15 text-emerald-300 border-emerald-500/35 ring-emerald-500/15";
    statusText = dict.trustHigh;
    Icon = ShieldCheck;
  } else if (clamped >= 50) {
    toneClasses =
      "bg-[#5e6470]/25 text-[#d5d8df] border-[#5e6470]/45 ring-[#5e6470]/15";
    statusText = dict.trustModerate;
    Icon = ShieldCheck;
  }

  const sizeClasses =
    size === "sm"
      ? "px-2 py-0.5 text-xs gap-1"
      : size === "lg"
        ? "px-3.5 py-2 text-sm gap-2"
        : "px-2.5 py-1 text-xs gap-1.5";

  return (
    <div
      className={`inline-flex items-center rounded-full border font-semibold ring-1 ring-inset ${toneClasses} ${sizeClasses}`}
      title={`${dict.trustScoreLabel}: ${clamped.toFixed(1)} / 100 (${statusText})`}
    >
      <Icon
        className={size === "lg" ? "h-4 w-4 shrink-0" : "h-3.5 w-3.5 shrink-0"}
      />
      <span className="tabular-nums font-bold">{clamped.toFixed(1)}</span>
      {showLabel && (
        <span className="font-medium opacity-90">· {statusText}</span>
      )}
    </div>
  );
}
