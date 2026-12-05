import Link from "next/link";
import { AlertTriangle, MapPin } from "lucide-react";
import { CATEGORY_LABELS, getDictionary, PRECISION_LABELS } from "@/lib/i18n";
import { buildMapDeepLink } from "@/lib/mapLink";
import { SourceTierBar } from "./SourceTierBar";
import { StoryThumbnail } from "./StoryThumbnail";
import type { LanguageCode, NewsPinDetail } from "@/types/contract";

interface StoryRowProps {
  item: NewsPinDetail;
  locale: LanguageCode;
  compact?: boolean;
}

export function StoryRow({ item, locale, compact = false }: StoryRowProps) {
  const dict = getDictionary(locale);
  const headline = locale === "bn" ? item.headline_bn : item.headline_en;
  const districtName =
    item.location_precision === "National"
      ? dict.nationalScope
      : (locale === "bn" ? item.district_name_bn : item.district_name_en) ||
        PRECISION_LABELS[item.location_precision][locale];
  const upazilaName =
    locale === "bn" ? item.upazila_name_bn : item.upazila_name_en;
  const locationEyebrow = upazilaName
    ? `${upazilaName}, ${districtName}`
    : districtName;

  const leadOutlet = item.sources[0]
    ? locale === "bn"
      ? item.sources[0].outlet_name_bn
      : item.sources[0].outlet_name_en
    : null;

  const mapHref = buildMapDeepLink(item);
  const sourceCount =
    item.sources.length ||
    item.source_tier_breakdown.tier1_count +
      item.source_tier_breakdown.tier2_count +
      item.source_tier_breakdown.tier3_count;

  return (
    <article
      className={`border-b border-[#24262b] ${
        compact ? "py-3" : "py-4"
      } flex items-center justify-between gap-4`}
    >
      <div className="min-w-0 flex-1 space-y-1.5">
        <div className="flex flex-wrap items-center gap-2 text-[11.5px] text-[#9aa0aa]">
          <span className="font-medium text-[#b5bac4]">
            {CATEGORY_LABELS[item.category][locale]}
          </span>
          <span className="text-[#4a4f5c]">·</span>
          <span className="truncate">{locationEyebrow}</span>
          {item.is_travel_alert && (
            <span className="inline-flex items-center gap-1 rounded-full bg-[#e2573c]/15 px-2 py-0.5 text-[10px] font-bold text-[#ff8770] ring-1 ring-inset ring-[#e2573c]/40">
              <AlertTriangle className="h-2.5 w-2.5" />
              <span>{dict.travelAlertBadge}</span>
            </span>
          )}
        </div>

        <Link href={`/${locale}/cluster/${item.id}`} className="block group">
          <h3
            className={`${
              compact
                ? "text-[14.5px] leading-snug"
                : "text-[16px] sm:text-[17px] leading-snug"
            } font-bold text-[#f5f6f8] group-hover:text-[#66b0ff] transition-colors line-clamp-2`}
          >
            {headline}
          </h3>
        </Link>

        <div className="flex flex-wrap items-center gap-2.5 pt-0.5">
          <SourceTierBar
            breakdown={item.source_tier_breakdown}
            locale={locale}
            variant="mini"
            trustScore={item.trust_score}
            sourceCount={sourceCount}
          />
          <a
            href={mapHref}
            target="_blank"
            rel="noopener noreferrer"
            title={
              item.district_id !== null
                ? dict.viewOnMap
                : dict.viewNationalOnMap
            }
            aria-label={
              item.district_id !== null
                ? dict.viewOnMap
                : dict.viewNationalOnMap
            }
            className="inline-flex items-center gap-1 rounded px-1.5 py-0.5 text-[11px] text-[#9aa0aa] hover:bg-[#222429] hover:text-[#f5f6f8] transition-colors"
          >
            <MapPin className="h-3 w-3 text-[#e2573c]" />
          </a>
        </div>
      </div>

      {!compact && (
        <Link
          href={`/${locale}/cluster/${item.id}`}
          className="block w-[112px] h-[76px] shrink-0 rounded-lg overflow-hidden border border-[#26282e] hover:border-[#3c404b] transition-colors"
          tabIndex={-1}
        >
          <StoryThumbnail
            id={item.id}
            category={item.category}
            locationPrecision={item.location_precision}
            districtId={item.district_id}
            districtName={districtName}
            leadOutlet={leadOutlet}
            isTravelAlert={item.is_travel_alert}
            locale={locale}
            variant="row"
            className="w-full h-full"
          />
        </Link>
      )}
    </article>
  );
}
