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
    <section className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] p-4 space-y-3">
      <div className="flex items-start gap-2.5">
        <span className="mt-0.5 flex h-7 w-7 shrink-0 items-center justify-center rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--brand-forest-tint)] text-[var(--brand-forest)]">
          <MapPin className="h-4 w-4" aria-hidden="true" />
        </span>
        <div>
          <h3 className="font-editorial text-[16px] font-bold text-[var(--ink-primary)]">
            {dict.dailyLocalNewsTitle}
          </h3>
          <p className="text-xs leading-relaxed text-[var(--ink-secondary)] mt-0.5">
            {dict.dailyLocalNewsBody}
          </p>
        </div>
      </div>

      <form onSubmit={handleSubmit} className="space-y-2.5">
        <div className="relative">
          <Search
            className="pointer-events-none absolute left-3 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-[var(--ink-secondary)]"
            aria-hidden="true"
          />
          <input
            type="text"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder={dict.searchDistrictPlaceholder}
            aria-label={dict.searchDistrictPlaceholder}
            className="w-full rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] py-1.5 pl-8 pr-3 text-xs text-[var(--ink-primary)] placeholder:text-[var(--ink-muted)] focus:border-[var(--brand-forest-accent)] focus:outline-none"
          />
        </div>

        <select
          value={districtId}
          onChange={(e) => setDistrictId(e.target.value)}
          aria-label={dict.districtLabel}
          className="w-full rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2.5 py-2 text-xs font-medium text-[var(--ink-primary)] focus:border-[var(--brand-forest-accent)] focus:outline-none"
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
          className="w-full rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-4 py-2 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] transition-colors cursor-pointer"
        >
          {dict.setLocationCta}
        </button>
      </form>
    </section>
  );
}
