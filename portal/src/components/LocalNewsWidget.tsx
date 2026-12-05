"use client";

import { useMemo, useState, type FormEvent } from "react";
import { useRouter } from "next/navigation";
import { MapPin, Search } from "lucide-react";
import { DISTRICTS } from "@/lib/geo";
import { getDictionary } from "@/lib/i18n";
import type { LanguageCode } from "@/types/contract";

interface LocalNewsWidgetProps {
  locale: LanguageCode;
  selectedDistrictId?: string;
}

export function LocalNewsWidget({
  locale,
  selectedDistrictId = "",
}: LocalNewsWidgetProps) {
  const dict = getDictionary(locale);
  const router = useRouter();
  const [query, setQuery] = useState("");
  const [districtId, setDistrictId] = useState(selectedDistrictId);

  const sortedDistricts = useMemo(() => {
    const sorted = [...DISTRICTS].sort((a, b) =>
      locale === "bn"
        ? a.name_bn.localeCompare(b.name_bn)
        : a.name_en.localeCompare(b.name_en),
    );
    const trimmed = query.trim().toLowerCase();
    if (!trimmed) return sorted;
    return sorted.filter(
      (d) =>
        d.name_en.toLowerCase().includes(trimmed) ||
        d.name_bn.toLowerCase().includes(trimmed) ||
        d.id.toLowerCase().includes(trimmed),
    );
  }, [locale, query]);

  const handleSubmit = (e: FormEvent) => {
    e.preventDefault();
    const targetId =
      districtId ||
      (sortedDistricts.length === 1 ? sortedDistricts[0].id : "");
    if (!targetId) {
      router.push(`/${locale}?view=local`);
      return;
    }
    router.push(`/${locale}?district_id=${encodeURIComponent(targetId)}`);
  };

  return (
    <section className="rounded-xl border border-[#26282e] bg-[#1b1c20] p-4 space-y-3">
      <div className="flex items-start gap-2.5">
        <span className="mt-0.5 flex h-7 w-7 shrink-0 items-center justify-center rounded-lg bg-[#222429] border border-[#2d3038] text-[#2f8be6]">
          <MapPin className="h-4 w-4" />
        </span>
        <div>
          <h3 className="text-[15px] font-bold text-[#f5f6f8]">
            {dict.dailyLocalNewsTitle}
          </h3>
          <p className="text-xs leading-relaxed text-[#9aa0aa] mt-0.5">
            {dict.dailyLocalNewsBody}
          </p>
        </div>
      </div>

      <form onSubmit={handleSubmit} className="space-y-2.5">
        <div className="relative">
          <Search className="pointer-events-none absolute left-3 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-[#9aa0aa]" />
          <input
            type="text"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder={dict.searchDistrictPlaceholder}
            className="w-full rounded-lg border border-[#2d3038] bg-[#111214] py-1.5 pl-8 pr-3 text-xs text-[#f5f6f8] placeholder:text-[#6e7480] focus:border-[#2f8be6] focus:outline-none"
          />
        </div>

        <select
          value={districtId}
          onChange={(e) => setDistrictId(e.target.value)}
          aria-label={dict.districtLabel}
          className="w-full rounded-lg border border-[#2d3038] bg-[#111214] px-2.5 py-2 text-xs font-medium text-[#f5f6f8] focus:border-[#2f8be6] focus:outline-none"
        >
          <option value="">{dict.selectDistrictPlaceholder}</option>
          {sortedDistricts.map((d) => (
            <option key={d.id} value={d.id}>
              {locale === "bn" ? `${d.name_bn} (${d.name_en})` : d.name_en}
            </option>
          ))}
        </select>

        <button
          type="submit"
          className="w-full rounded-full bg-[#eceae4] px-4 py-2 text-xs font-bold text-[#111214] hover:bg-white transition-colors cursor-pointer"
        >
          {dict.setLocationCta}
        </button>
      </form>
    </section>
  );
}
