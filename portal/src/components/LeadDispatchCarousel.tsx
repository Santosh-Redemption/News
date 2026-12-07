"use client";

import {
  useCallback,
  useEffect,
  useRef,
  useState,
  type FocusEvent,
  type KeyboardEvent,
  type TouchEvent,
} from "react";
import Link from "next/link";
import {
  AlertTriangle,
  ArrowRight,
  ChevronLeft,
  ChevronRight,
  Pause,
  Play,
} from "lucide-react";
import { cleanDisplayText } from "@/lib/editorialText";
import { CATEGORY_LABELS, getDictionary, PRECISION_LABELS } from "@/lib/i18n";
import { formatDhakaDateTime, formatRelativeDhakaTime } from "@/lib/mapLink";
import { SourceTierBar } from "./SourceTierBar";
import { TrustScoreBadge } from "./TrustScoreBadge";
import { ViewOnMapButton } from "./ViewOnMapButton";
import type {
  LanguageCode,
  NewsPinDetail,
  OutletTier,
} from "@/types/contract";

interface LeadDispatchCarouselProps {
  items: NewsPinDetail[];
  locale: LanguageCode;
  referenceNowMs: number;
}

const AUTO_SHUFFLE_MS = 5000;
const SWIPE_THRESHOLD_PX = 40;

function tierChipClass(tier: OutletTier): string {
  if (tier === 1) {
    return "bg-[var(--tier-1)] text-white";
  }
  if (tier === 2) {
    return "bg-[var(--tier-2)] text-white";
  }
  return "bg-[var(--tier-3)] text-white";
}

function getLocationLabel(
  item: NewsPinDetail,
  locale: LanguageCode,
  nationalLabel: string,
): string {
  if (item.location_precision === "National") {
    return nationalLabel;
  }
  const locality =
    locale === "bn" ? item.locality_name_bn : item.locality_name_en;
  const upazila =
    locale === "bn" ? item.upazila_name_bn : item.upazila_name_en;
  const district =
    (locale === "bn" ? item.district_name_bn : item.district_name_en) ||
    PRECISION_LABELS[item.location_precision][locale];

  const parts = [locality, upazila, district].filter(
    (v, i, arr): v is string => Boolean(v) && arr.indexOf(v) === i,
  );
  return parts.join(", ");
}

export function LeadDispatchCarousel({
  items,
  locale,
  referenceNowMs,
}: LeadDispatchCarouselProps) {
  const dict = getDictionary(locale);
  const [activeIndex, setActiveIndex] = useState(0);
  const [isPaused, setIsPaused] = useState(false);
  const [isHovered, setIsHovered] = useState(false);
  const [isFocusedWithin, setIsFocusedWithin] = useState(false);
  const [prefersReducedMotion, setPrefersReducedMotion] = useState(false);
  const touchStartX = useRef<number | null>(null);

  const safeIndex = items.length > 0 ? activeIndex % items.length : 0;

  const fmtNum = (n: number) =>
    locale === "bn" ? new Intl.NumberFormat("bn-BD").format(n) : String(n);

  useEffect(() => {
    const mq = window.matchMedia("(prefers-reduced-motion: reduce)");
    const update = () => setPrefersReducedMotion(mq.matches);
    update();
    mq.addEventListener("change", update);
    return () => mq.removeEventListener("change", update);
  }, []);

  const goPrev = useCallback(() => {
    if (items.length <= 1) return;
    setActiveIndex((prev) => (prev - 1 + items.length) % items.length);
  }, [items.length]);

  const goNext = useCallback(() => {
    if (items.length <= 1) return;
    setActiveIndex((prev) => (prev + 1) % items.length);
  }, [items.length]);

  useEffect(() => {
    if (
      isPaused ||
      isHovered ||
      isFocusedWithin ||
      prefersReducedMotion ||
      items.length <= 1
    ) {
      return;
    }

    const timer = window.setInterval(() => {
      setActiveIndex((prev) => (prev + 1) % items.length);
    }, AUTO_SHUFFLE_MS);

    return () => window.clearInterval(timer);
  }, [
    isPaused,
    isHovered,
    isFocusedWithin,
    prefersReducedMotion,
    items.length,
    safeIndex,
  ]);

  if (items.length === 0) {
    return null;
  }

  const handleBlur = (e: FocusEvent<HTMLElement>) => {
    if (
      e.relatedTarget instanceof Node &&
      e.currentTarget.contains(e.relatedTarget)
    ) {
      return;
    }
    setIsFocusedWithin(false);
  };

  const handleTouchStart = (e: TouchEvent<HTMLElement>) => {
    touchStartX.current = e.touches[0]?.clientX ?? null;
  };

  const handleTouchEnd = (e: TouchEvent<HTMLElement>) => {
    if (touchStartX.current === null || items.length <= 1) return;
    const endX = e.changedTouches[0]?.clientX ?? touchStartX.current;
    const deltaX = endX - touchStartX.current;
    touchStartX.current = null;
    if (Math.abs(deltaX) < SWIPE_THRESHOLD_PX) return;
    if (deltaX < 0) {
      goNext();
    } else {
      goPrev();
    }
  };

  const handleControlKeyDown = (e: KeyboardEvent<HTMLDivElement>) => {
    if (e.key === "ArrowLeft") {
      e.preventDefault();
      goPrev();
    } else if (e.key === "ArrowRight") {
      e.preventDefault();
      goNext();
    }
  };

  return (
    <article
      aria-roledescription="carousel"
      aria-label={dict.leadCarouselLabel}
      onMouseEnter={() => setIsHovered(true)}
      onMouseLeave={() => setIsHovered(false)}
      onFocus={() => setIsFocusedWithin(true)}
      onBlur={handleBlur}
      onTouchStart={handleTouchStart}
      onTouchEnd={handleTouchEnd}
      className="border border-[var(--border-rule)] border-t-2 border-t-[var(--border-strong)] bg-[var(--bg-surface)] p-5 sm:p-7 space-y-5"
    >
      <div className="overflow-hidden">
        <div
          className="flex transition-transform duration-500 ease-[cubic-bezier(0.22,1,0.36,1)] motion-reduce:transition-none"
          style={{ transform: `translate3d(-${safeIndex * 100}%, 0, 0)` }}
        >
          {items.map((item, idx) => {
            const isActive = idx === safeIndex;
            const headline = cleanDisplayText(
              locale === "bn" ? item.headline_bn : item.headline_en,
            );
            const summary = cleanDisplayText(
              locale === "bn" ? item.summary_bn : item.summary_en,
            );
            const location = getLocationLabel(item, locale, dict.nationalScope);
            const uniqueOutlets = item.sources.filter(
              (src, sIdx, arr) =>
                arr.findIndex((s) => s.outlet_id === src.outlet_id) === sIdx,
            );
            const shownOutlets = uniqueOutlets.slice(0, 4);
            const extraOutlets = Math.max(
              0,
              uniqueOutlets.length - shownOutlets.length,
            );

            return (
              <div
                key={item.id}
                role="group"
                aria-roledescription="slide"
                aria-label={`${idx + 1} / ${items.length}`}
                aria-hidden={!isActive}
                inert={!isActive ? true : undefined}
                className="w-full shrink-0 flex flex-col justify-between gap-4"
              >
                <div className="space-y-4">
                  <Link href={`/${locale}/cluster/${item.id}`} className="block group">
                    {isActive ? (
                      <h1 className="font-editorial text-2xl sm:text-[32px] font-bold leading-[1.2] tracking-[-0.015em] text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline transition-colors text-balance">
                        {headline}
                      </h1>
                    ) : (
                      <h2 className="font-editorial text-2xl sm:text-[32px] font-bold leading-[1.2] tracking-[-0.015em] text-[var(--ink-primary)] group-hover:text-[var(--brand-forest-accent)] group-hover:underline transition-colors text-balance">
                        {headline}
                      </h2>
                    )}
                  </Link>

                  <p className="max-w-[68ch] text-[15px] leading-relaxed text-[var(--ink-secondary)] line-clamp-3">
                    {summary}
                  </p>

                  {shownOutlets.length > 0 && (
                    <div className="flex flex-wrap items-center gap-1.5">
                      {shownOutlets.map((src) => (
                        <span
                          key={src.outlet_id}
                          className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2 py-0.5 text-[11px] font-semibold text-[var(--ink-primary)]"
                        >
                          <span>
                            {locale === "bn"
                              ? src.outlet_name_bn
                              : src.outlet_name_en}
                          </span>
                          <span
                            className={`rounded-[1px] px-1 font-mono text-[9.5px] font-bold ${tierChipClass(src.tier)}`}
                          >
                            T{src.tier}
                          </span>
                        </span>
                      ))}
                      {extraOutlets > 0 && (
                        <span className="font-mono text-[11px] font-semibold text-[var(--ink-secondary)] px-1">
                          +{fmtNum(extraOutlets)} {dict.moreOutletsSuffix}
                        </span>
                      )}
                    </div>
                  )}

                  <SourceTierBar
                    breakdown={item.source_tier_breakdown}
                    locale={locale}
                    variant="hero"
                  />
                </div>

                <div className="flex flex-wrap items-center justify-between gap-3 border-t border-[var(--border-subtle)] pt-3.5 text-xs">
                  <div className="flex flex-wrap items-center gap-2 text-[var(--ink-secondary)]">
                    <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] px-2 py-0.5 font-semibold text-[var(--ink-primary)]">
                      {CATEGORY_LABELS[item.category][locale]}
                    </span>
                    <span className="font-medium text-[var(--ink-primary)]">
                      {location}
                    </span>
                    <TrustScoreBadge
                      score={item.trust_score}
                      locale={locale}
                      size="sm"
                      showLabel={false}
                    />
                    {item.is_travel_alert && (
                      <span className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--tier-3)]/35 bg-[var(--tier-3-tint)] px-2 py-0.5 font-bold text-[var(--tier-3-ink)]">
                        <AlertTriangle className="h-3 w-3" aria-hidden="true" />
                        <span>{dict.travelAlertBadge}</span>
                      </span>
                    )}
                    <time
                      dateTime={item.event_time}
                      title={formatDhakaDateTime(item.event_time, locale)}
                      className="font-mono text-[11px] tabular-nums"
                    >
                      {formatRelativeDhakaTime(
                        item.event_time,
                        locale,
                        referenceNowMs,
                      )}
                    </time>
                  </div>

                  <div className="flex flex-wrap items-center gap-2">
                    <ViewOnMapButton
                      cluster={item}
                      locale={locale}
                      variant="outline"
                    />
                    <Link
                      href={`/${locale}/cluster/${item.id}`}
                      className="inline-flex items-center gap-1 rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-3 py-1.5 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] transition-colors"
                    >
                      <span>{dict.fullStoryCta}</span>
                      <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
                    </Link>
                  </div>
                </div>
              </div>
            );
          })}
        </div>
      </div>

      {items.length > 1 && (
        <div
          onKeyDown={handleControlKeyDown}
          className="flex flex-wrap items-center justify-between gap-3 border-t border-[var(--border-rule)] pt-3.5"
        >
          <div className="flex items-center gap-1.5">
            {items.map((slideItem, idx) => {
              const selected = idx === safeIndex;
              const slideHeadline = cleanDisplayText(
                locale === "bn"
                  ? slideItem.headline_bn
                  : slideItem.headline_en,
              );
              return (
                <button
                  key={slideItem.id}
                  type="button"
                  aria-current={selected ? "true" : undefined}
                  aria-label={`${dict.goToDispatchPrefix} ${idx + 1}: ${slideHeadline}`}
                  onClick={() => setActiveIndex(idx)}
                  className="group py-2 px-0.5 cursor-pointer"
                >
                  <span
                    className={`block h-1.5 rounded-[var(--radius-xs)] transition-all ${selected
                        ? "w-8 bg-[var(--brand-forest)]"
                        : "w-4 bg-[var(--border-rule)] group-hover:bg-[var(--ink-secondary)]"
                      }`}
                  />
                </button>
              );
            })}
          </div>

          <div className="flex items-center gap-1.5">
            <button
              type="button"
              aria-pressed={isPaused}
              aria-label={
                isPaused ? dict.resumeAutoShuffle : dict.pauseAutoShuffle
              }
              title={isPaused ? dict.resumeAutoShuffle : dict.pauseAutoShuffle}
              onClick={() => setIsPaused((prev) => !prev)}
              className="inline-flex h-8 w-8 items-center justify-center rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest)] hover:text-[var(--rail-ink-primary)] transition-colors cursor-pointer"
            >
              {isPaused ? (
                <Play className="h-3.5 w-3.5" aria-hidden="true" />
              ) : (
                <Pause className="h-3.5 w-3.5" aria-hidden="true" />
              )}
            </button>

            <button
              type="button"
              aria-label={dict.prevLeadDispatch}
              title={dict.prevLeadDispatch}
              onClick={goPrev}
              className="inline-flex h-8 w-8 items-center justify-center rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest)] hover:text-[var(--rail-ink-primary)] transition-colors cursor-pointer"
            >
              <ChevronLeft className="h-4 w-4" aria-hidden="true" />
            </button>

            <button
              type="button"
              aria-label={dict.nextLeadDispatch}
              title={dict.nextLeadDispatch}
              onClick={goNext}
              className="inline-flex h-8 w-8 items-center justify-center rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:bg-[var(--brand-forest)] hover:text-[var(--rail-ink-primary)] transition-colors cursor-pointer"
            >
              <ChevronRight className="h-4 w-4" aria-hidden="true" />
            </button>
          </div>
        </div>
      )}
    </article>
  );
}
