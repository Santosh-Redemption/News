import { ExternalLink, MapPin } from "lucide-react";
import { getDictionary } from "@/lib/i18n";
import { buildMapDeepLink } from "@/lib/mapLink";
import type { LanguageCode } from "@/types/contract";

interface ViewOnMapButtonProps {
  cluster: {
    id: string;
    district_id: string | null;
    event_time: string;
  };
  locale: LanguageCode;
  variant?: "primary" | "outline";
}

export function ViewOnMapButton({
  cluster,
  locale,
  variant = "outline",
}: ViewOnMapButtonProps) {
  const dict = getDictionary(locale);
  const href = buildMapDeepLink(cluster);
  const label =
    cluster.district_id !== null ? dict.viewOnMap : dict.viewNationalOnMap;

  const baseStyles =
    "inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] px-3.5 py-1.5 text-xs font-bold transition-colors whitespace-nowrap";
  const variantStyles =
    variant === "primary"
      ? "bg-[var(--brand-forest)] text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)]"
      : "border border-[var(--border-rule)] bg-[var(--bg-surface)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:text-[var(--brand-forest)]";

  return (
    <a
      href={href}
      target="_blank"
      rel="noopener noreferrer"
      className={`${baseStyles} ${variantStyles}`}
    >
      <MapPin
        className={`h-3.5 w-3.5 shrink-0 ${
          variant === "primary"
            ? "text-[var(--rail-ink-secondary)]"
            : "text-[var(--scope-local)]"
        }`}
        aria-hidden="true"
      />
      <span>{label}</span>
      <ExternalLink className="h-3 w-3 opacity-70 shrink-0" aria-hidden="true" />
    </a>
  );
}
