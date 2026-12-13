import type { OutletScope } from "@/types/contract";

const SCOPE_BADGE_TONE: Record<OutletScope, string> = {
  international:
    "bg-[var(--scope-intl-tint)] text-[var(--scope-intl-ink)] border-[var(--scope-intl)]/35",
  national:
    "bg-[var(--scope-national-tint)] text-[var(--scope-national-ink)] border-[var(--scope-national)]/35",
  local:
    "bg-[var(--scope-local-tint)] text-[var(--scope-local-ink)] border-[var(--scope-local)]/35",
};

const SCOPE_CHIP_SOLID: Record<OutletScope, string> = {
  international: "bg-[var(--scope-intl)] text-white",
  national: "bg-[var(--scope-national)] text-white",
  local: "bg-[var(--scope-local)] text-white",
};

const SCOPE_OUTLINE_HOVER: Record<OutletScope, string> = {
  international:
    "border-[var(--scope-intl)]/35 bg-[var(--scope-intl-tint)] text-[var(--scope-intl-ink)] hover:border-[var(--scope-intl)]",
  national:
    "border-[var(--scope-national)]/35 bg-[var(--scope-national-tint)] text-[var(--scope-national-ink)] hover:border-[var(--scope-national)]",
  local:
    "border-[var(--scope-local)]/35 bg-[var(--scope-local-tint)] text-[var(--scope-local-ink)] hover:border-[var(--scope-local)]",
};

export const SCOPE_SORT_ORDER: Record<OutletScope, number> = {
  international: 0,
  national: 1,
  local: 2,
};

/** Returns dignified WCAG AA tinted badge classes for an OutletScope. */
export function scopeBadgeToneClass(scope: OutletScope): string {
  return SCOPE_BADGE_TONE[scope] ?? SCOPE_BADGE_TONE.local;
}

/** Returns high-contrast solid pill classes for an OutletScope short tag. */
export function scopeChipSolidClass(scope: OutletScope): string {
  return SCOPE_CHIP_SOLID[scope] ?? SCOPE_CHIP_SOLID.local;
}

/** Returns interactive link pill classes with hover border for an OutletScope. */
export function scopeOutlineHoverClass(scope: OutletScope): string {
  return SCOPE_OUTLINE_HOVER[scope] ?? SCOPE_OUTLINE_HOVER.local;
}
