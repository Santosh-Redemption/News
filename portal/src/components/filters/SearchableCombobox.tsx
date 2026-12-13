"use client";

import {
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
  type KeyboardEvent,
} from "react";
import { Check, ChevronDown, Search, X } from "lucide-react";

export interface ComboboxOption {
  id: string;
  label: string;
  searchText: string;
  group?: string;
  count?: number;
}

interface SearchableComboboxProps {
  id: string;
  label: string;
  placeholder: string;
  options: ComboboxOption[];
  selectedIds: string[];
  multi?: boolean;
  grouped?: boolean;
  disabled?: boolean;
  loading?: boolean;
  emptyText: string;
  allLabel?: string;
  searchPlaceholder?: string;
  onChange: (nextIds: string[]) => void;
}

export function SearchableCombobox({
  id,
  label,
  placeholder,
  options,
  selectedIds,
  multi = false,
  grouped = false,
  disabled = false,
  loading = false,
  emptyText,
  allLabel,
  searchPlaceholder,
  onChange,
}: SearchableComboboxProps) {
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState("");
  const [activeIndex, setActiveIndex] = useState(0);

  const containerRef = useRef<HTMLDivElement>(null);
  const triggerRef = useRef<HTMLButtonElement>(null);
  const searchInputRef = useRef<HTMLInputElement>(null);
  const listboxId = useId();

  const selectedSet = useMemo(() => new Set(selectedIds), [selectedIds]);
  const optionsById = useMemo(
    () => new Map(options.map((opt) => [opt.id, opt])),
    [options],
  );

  const filteredOptions = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return options;
    return options.filter((opt) => opt.searchText.toLowerCase().includes(q));
  }, [options, query]);

  const orderedSections = useMemo(() => {
    if (!grouped) {
      return [{ group: undefined, items: filteredOptions }];
    }
    const groups = new Map<string, ComboboxOption[]>();
    for (const opt of filteredOptions) {
      const key = opt.group ?? "";
      const bucket = groups.get(key);
      if (bucket) {
        bucket.push(opt);
      } else {
        groups.set(key, [opt]);
      }
    }
    return Array.from(groups.entries()).map(([group, items]) => ({
      group: group || undefined,
      items,
    }));
  }, [filteredOptions, grouped]);

  const flatVisibleOptions = useMemo(
    () => orderedSections.flatMap((sec) => sec.items),
    [orderedSections],
  );

  useEffect(() => {
    if (!open) return;
    setActiveIndex(0);
    const frame = requestAnimationFrame(() => {
      searchInputRef.current?.focus();
    });
    const handlePointerDown = (e: PointerEvent) => {
      if (
        containerRef.current &&
        !containerRef.current.contains(e.target as Node)
      ) {
        setOpen(false);
      }
    };
    document.addEventListener("pointerdown", handlePointerDown);
    return () => {
      cancelAnimationFrame(frame);
      document.removeEventListener("pointerdown", handlePointerDown);
    };
  }, [open]);

  const toggleOption = (optionId: string) => {
    if (multi) {
      const next = selectedSet.has(optionId)
        ? selectedIds.filter((item) => item !== optionId)
        : [...selectedIds, optionId];
      onChange(next);
    } else {
      onChange(selectedSet.has(optionId) ? [] : [optionId]);
      setOpen(false);
      triggerRef.current?.focus();
    }
  };

  const handleClearSelection = () => {
    onChange([]);
    setQuery("");
    if (!multi) {
      setOpen(false);
      triggerRef.current?.focus();
    }
  };

  const handleKeyDown = (e: KeyboardEvent) => {
    if (e.key === "Escape") {
      e.preventDefault();
      setOpen(false);
      triggerRef.current?.focus();
      return;
    }
    if (flatVisibleOptions.length === 0) return;

    if (e.key === "ArrowDown") {
      e.preventDefault();
      setActiveIndex((prev) => (prev + 1) % flatVisibleOptions.length);
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      setActiveIndex(
        (prev) =>
          (prev - 1 + flatVisibleOptions.length) % flatVisibleOptions.length,
      );
    } else if (e.key === "Enter") {
      e.preventDefault();
      const target = flatVisibleOptions[activeIndex];
      if (target) toggleOption(target.id);
    }
  };

  const summaryLabel = useMemo(() => {
    if (selectedIds.length === 0) return placeholder;
    if (selectedIds.length === 1) {
      return optionsById.get(selectedIds[0])?.label ?? selectedIds[0];
    }
    const first = optionsById.get(selectedIds[0])?.label ?? selectedIds[0];
    return `${first} +${selectedIds.length - 1}`;
  }, [optionsById, placeholder, selectedIds]);

  const activeOptionId = flatVisibleOptions[activeIndex]?.id;

  return (
    <div ref={containerRef} className="relative">
      <label
        htmlFor={id}
        className="mb-1 block text-[11px] font-bold uppercase tracking-wider text-[var(--ink-secondary)]"
      >
        {label}
      </label>

      <div className="relative">
        <button
          ref={triggerRef}
          id={id}
          type="button"
          disabled={disabled}
          role="combobox"
          aria-haspopup="listbox"
          aria-expanded={open}
          aria-controls={listboxId}
          onClick={() => {
            if (!disabled) {
              setQuery("");
              setOpen((prev) => !prev);
            }
          }}
          className={`flex w-full items-center justify-between gap-2 rounded-[var(--radius-sm)] border px-2.5 py-2 text-left text-xs font-medium transition-colors ${
            disabled
              ? "cursor-not-allowed border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] text-[var(--ink-muted)]"
              : open
                ? "cursor-pointer border-[var(--brand-forest)] bg-[var(--bg-canvas)] text-[var(--ink-primary)]"
                : selectedIds.length > 0
                  ? "cursor-pointer border-[var(--brand-forest-accent)] bg-[var(--brand-forest-tint)]/45 text-[var(--ink-primary)]"
                  : "cursor-pointer border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
          }`}
        >
          <span
            className={`truncate ${
              selectedIds.length > 0 && !disabled ? "pr-5" : ""
            }`}
          >
            {summaryLabel}
          </span>
          <ChevronDown
            className={`h-3.5 w-3.5 shrink-0 text-[var(--ink-secondary)] transition-transform ${
              open ? "rotate-180" : ""
            }`}
            aria-hidden="true"
          />
        </button>

        {selectedIds.length > 0 && !disabled && (
          <button
            type="button"
            aria-label={allLabel ?? "Clear"}
            onClick={handleClearSelection}
            className="absolute right-7 top-1/2 -translate-y-1/2 inline-flex h-4 w-4 items-center justify-center rounded-[var(--radius-xs)] text-[var(--ink-secondary)] hover:bg-[var(--border-subtle)] hover:text-[var(--ink-primary)] cursor-pointer"
          >
            <X className="h-3 w-3" aria-hidden="true" />
          </button>
        )}
      </div>

      {open && (
        <div
          onKeyDown={handleKeyDown}
          className="absolute left-0 right-0 z-30 mt-1 min-w-[220px] rounded-[var(--radius-sm)] border border-[var(--border-strong)] bg-[var(--bg-surface)]"
        >
          <div className="border-b border-[var(--border-subtle)] p-2">
            <div className="relative">
              <Search
                className="pointer-events-none absolute left-2.5 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-[var(--ink-secondary)]"
                aria-hidden="true"
              />
              <input
                ref={searchInputRef}
                type="text"
                value={query}
                onChange={(e) => {
                  setQuery(e.target.value);
                  setActiveIndex(0);
                }}
                placeholder={searchPlaceholder ?? placeholder}
                aria-label={searchPlaceholder ?? label}
                aria-controls={listboxId}
                aria-activedescendant={
                  activeOptionId ? `${listboxId}-${activeOptionId}` : undefined
                }
                className="w-full rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] py-1.5 pl-8 pr-2.5 text-xs text-[var(--ink-primary)] placeholder:text-[var(--ink-muted)] focus:border-[var(--brand-forest)] focus:outline-none"
              />
            </div>
          </div>

          <div
            id={listboxId}
            role="listbox"
            aria-multiselectable={multi}
            aria-label={label}
            className="max-h-60 overflow-y-auto py-1"
          >
            {allLabel && selectedIds.length > 0 && (
              <button
                type="button"
                onClick={handleClearSelection}
                className="flex w-full items-center justify-between border-b border-[var(--border-subtle)] px-3 py-1.5 text-left text-[11px] font-semibold text-[var(--brand-forest-accent)] hover:bg-[var(--bg-surface-hover)] cursor-pointer"
              >
                <span>{allLabel}</span>
                <X className="h-3 w-3" aria-hidden="true" />
              </button>
            )}

            {loading ? (
              <div className="px-3 py-4 text-center text-xs text-[var(--ink-secondary)]">
                {emptyText}
              </div>
            ) : flatVisibleOptions.length === 0 ? (
              <div className="px-3 py-4 text-center text-xs text-[var(--ink-secondary)]">
                {emptyText}
              </div>
            ) : (
              orderedSections.map((section) => (
                <div key={section.group ?? "__ungrouped__"}>
                  {section.group && (
                    <div className="border-t border-[var(--border-subtle)] bg-[var(--bg-surface-subtle)] px-3 py-1 text-[10px] font-bold uppercase tracking-wider text-[var(--ink-secondary)] first:border-t-0">
                      {section.group}
                    </div>
                  )}
                  {section.items.map((opt) => {
                    const isSelected = selectedSet.has(opt.id);
                    const flatIdx = flatVisibleOptions.findIndex(
                      (item) => item.id === opt.id,
                    );
                    const isActive = flatIdx === activeIndex;
                    const isZeroCount = opt.count === 0;
                    return (
                      <button
                        key={opt.id}
                        id={`${listboxId}-${opt.id}`}
                        type="button"
                        role="option"
                        aria-selected={isSelected}
                        onMouseEnter={() => {
                          if (flatIdx >= 0) setActiveIndex(flatIdx);
                        }}
                        onClick={() => toggleOption(opt.id)}
                        className={`flex w-full items-center justify-between gap-2 px-3 py-1.5 text-left text-xs transition-colors cursor-pointer ${
                          isSelected
                            ? "bg-[var(--brand-forest-tint)] font-semibold text-[var(--brand-forest)]"
                            : isActive
                              ? "bg-[var(--bg-surface-hover)] text-[var(--ink-primary)]"
                              : "text-[var(--ink-primary)] hover:bg-[var(--bg-surface-hover)]"
                        } ${isZeroCount && !isSelected ? "opacity-55" : ""}`}
                      >
                        <span className="flex min-w-0 items-center gap-2">
                          <span
                            className={`flex h-3.5 w-3.5 shrink-0 items-center justify-center rounded-[var(--radius-xs)] border ${
                              isSelected
                                ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                                : "border-[var(--border-rule)] bg-[var(--bg-canvas)]"
                            }`}
                            aria-hidden="true"
                          >
                            {isSelected && <Check className="h-2.5 w-2.5" />}
                          </span>
                          <span className="truncate">{opt.label}</span>
                        </span>
                        {opt.count !== undefined && (
                          <span className="font-mono text-[11px] tabular-nums text-[var(--ink-secondary)] shrink-0">
                            {opt.count}
                          </span>
                        )}
                      </button>
                    );
                  })}
                </div>
              ))
            )}
          </div>
        </div>
      )}
    </div>
  );
}
