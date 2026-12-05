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
    "inline-flex items-center gap-1.5 rounded-full px-3.5 py-1.5 text-xs font-bold transition-colors whitespace-nowrap";
  const variantStyles =
    variant === "primary"
      ? "bg-[#eceae4] text-[#111214] hover:bg-white shadow-xs"
      : "border border-[#2d3038] bg-[#1b1c20] text-[#f5f6f8] hover:bg-[#222429] hover:border-[#3c404b]";

  return (
    <a
      href={href}
      target="_blank"
      rel="noopener noreferrer"
      className={`${baseStyles} ${variantStyles}`}
    >
      <MapPin className="h-3.5 w-3.5 text-[#e2573c] shrink-0" />
      <span>{label}</span>
      <ExternalLink className="h-3 w-3 opacity-60 shrink-0" />
    </a>
  );
}
