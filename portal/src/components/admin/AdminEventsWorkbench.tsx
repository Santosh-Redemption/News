"use client";

import { useCallback, useEffect, useId, useRef, useState } from "react";
import {
  Activity,
  Check,
  Edit3,
  ExternalLink,
  Eye,
  EyeOff,
  LogOut,
  MapPin,
  Pin,
  PinOff,
  RefreshCw,
  RotateCcw,
  Search,
  ShieldCheck,
  Trash2,
  X,
} from "lucide-react";
import { fetchAdminEvents, patchAdminEvent } from "@/lib/adminApi";
import { cleanDisplayText } from "@/lib/editorialText";
import {
  CATEGORY_LABELS,
  EVENT_STATUS_LABELS,
  EVENT_TIER_LABELS,
} from "@/lib/i18n";
import {
  buildEventMapDeepLink,
  formatDhakaDateTime,
  formatRelativeDhakaTime,
  getMapBaseUrl,
} from "@/lib/mapLink";
import type {
  AdminDevelopingEventCounts,
  AdminDevelopingEventItem,
  AdminEventPatchPayload,
  AdminReviewState,
} from "@/types/admin";
import type {
  DevelopingEventStatus,
  DevelopingEventTier,
} from "@/types/contract";

const SESSION_KEY_STORAGE = "aparajeyo_admin_api_key";

const EMPTY_COUNTS: AdminDevelopingEventCounts = {
  pending: 0,
  live: 0,
  retired: 0,
  all: 0,
};

const REVIEW_TABS: { id: AdminReviewState; label: string }[] = [
  { id: "pending", label: "Pending" },
  { id: "live", label: "Live" },
  { id: "retired", label: "Retired" },
  { id: "all", label: "All" },
];

const ALL_STATUSES: DevelopingEventStatus[] = [
  "developing",
  "monitoring",
  "resolved",
  "archived",
];

function formatDistrictSummary(ev: AdminDevelopingEventItem): string {
  const primary = ev.primary_district_name_en;
  const extra = Math.max(
    0,
    ev.affected_district_ids.filter((id) => id !== ev.primary_district_id).length,
  );
  if (!primary && ev.affected_district_ids.length === 0) {
    return "National";
  }
  const base = primary || `${ev.affected_district_ids.length} district(s)`;
  return extra > 0 ? `${base} +${extra}` : base;
}

export function AdminEventsWorkbench() {
  const [hydrated, setHydrated] = useState(false);
  const [apiKey, setApiKey] = useState<string | null>(null);

  // Auth gate form state
  const [keyInput, setKeyInput] = useState("");
  const [showKey, setShowKey] = useState(false);
  const [authError, setAuthError] = useState<string | null>(null);
  const [authSubmitting, setAuthSubmitting] = useState(false);
  const keyErrorId = useId();
  const keyHelpId = useId();

  // Workbench state
  const [reviewState, setReviewState] = useState<AdminReviewState>("pending");
  const [tierFilter, setTierFilter] = useState<DevelopingEventTier | "">("");
  const [searchInput, setSearchInput] = useState("");
  const [appliedQuery, setAppliedQuery] = useState("");
  const [counts, setCounts] = useState<AdminDevelopingEventCounts>(EMPTY_COUNTS);
  const [items, setItems] = useState<AdminDevelopingEventItem[]>([]);
  const [loading, setLoading] = useState(false);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [busyEventId, setBusyEventId] = useState<string | null>(null);
  const [statusMessage, setStatusMessage] = useState<string | null>(null);
  const [referenceNowMs, setReferenceNowMs] = useState<number>(() => Date.now());

  // Edit modal state (native <dialog>)
  const dialogRef = useRef<HTMLDialogElement | null>(null);
  const editHeadingId = useId();
  const editFormHeadingId = useId();
  const [editingEvent, setEditingEvent] = useState<AdminDevelopingEventItem | null>(
    null,
  );
  const [editTier, setEditTier] = useState<DevelopingEventTier>("trending");
  const [editStatus, setEditStatus] = useState<DevelopingEventStatus>("developing");
  const [editTitleEn, setEditTitleEn] = useState("");
  const [editTitleBn, setEditTitleBn] = useState("");
  const [editSummaryEn, setEditSummaryEn] = useState("");
  const [editSummaryBn, setEditSummaryBn] = useState("");
  const [editSaving, setEditSaving] = useState(false);
  const [editError, setEditError] = useState<string | null>(null);

  const abortRef = useRef<AbortController | null>(null);
  const reqSeqRef = useRef(0);
  const skipNextAutoFetchRef = useRef(false);
  const filtersRef = useRef({
    reviewState,
    tier: tierFilter,
    q: appliedQuery,
  });

  useEffect(() => {
    filtersRef.current = {
      reviewState,
      tier: tierFilter,
      q: appliedQuery,
    };
  }, [reviewState, tierFilter, appliedQuery]);

  const abortInFlight = useCallback(() => {
    reqSeqRef.current += 1;
    if (abortRef.current) {
      abortRef.current.abort();
      abortRef.current = null;
    }
  }, []);

  useEffect(() => {
    return () => {
      abortInFlight();
    };
  }, [abortInFlight]);

  const announce = useCallback((msg: string) => {
    setStatusMessage(msg);
  }, []);

  const clearSession = useCallback(
    (reason?: string) => {
      abortInFlight();
      try {
        window.sessionStorage.removeItem(SESSION_KEY_STORAGE);
      } catch {
        // Ignore storage failures
      }
      setApiKey(null);
      setItems([]);
      setCounts(EMPTY_COUNTS);
      setLoading(false);
      setLoadError(null);
      if (reason) {
        setAuthError(reason);
      }
    },
    [abortInFlight],
  );

  const loadEvents = useCallback(
    async (
      key: string,
      opts: {
        reviewState: AdminReviewState;
        tier: DevelopingEventTier | "";
        q: string;
      },
    ) => {
      abortInFlight();
      const controller = new AbortController();
      abortRef.current = controller;
      const mySeq = reqSeqRef.current;

      setLoading(true);
      setLoadError(null);
      const result = await fetchAdminEvents(key, {
        reviewState: opts.reviewState,
        tier: opts.tier || undefined,
        q: opts.q || undefined,
        limit: 100,
        signal: controller.signal,
      });

      if (mySeq !== reqSeqRef.current || result.ok === false && result.aborted) {
        return;
      }

      abortRef.current = null;
      setLoading(false);
      setReferenceNowMs(Date.now());

      if (!result.ok) {
        if (result.unauthorized) {
          clearSession("Invalid or expired ADMIN_API_KEY. Please sign in again.");
          return;
        }
        setLoadError(result.message);
        return;
      }

      setCounts(result.data.counts);
      setItems(result.data.items);
    },
    [abortInFlight, clearSession],
  );

  useEffect(() => {
    let saved: string | null = null;
    try {
      saved = window.sessionStorage.getItem(SESSION_KEY_STORAGE);
    } catch {
      saved = null;
    }
    if (saved && saved.trim().length > 0) {
      setApiKey(saved.trim());
    }
    setHydrated(true);
  }, []);

  useEffect(() => {
    if (!apiKey) return;
    if (skipNextAutoFetchRef.current) {
      skipNextAutoFetchRef.current = false;
      return;
    }
    void loadEvents(apiKey, {
      reviewState,
      tier: tierFilter,
      q: appliedQuery,
    });
  }, [apiKey, reviewState, tierFilter, appliedQuery, loadEvents]);

  useEffect(() => {
    const dlg = dialogRef.current;
    if (editingEvent && dlg && !dlg.open) {
      dlg.showModal();
    }
  }, [editingEvent]);

  const handleSignIn = async (e: React.FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const candidate = keyInput.trim();
    if (!candidate) {
      setAuthError("Enter the ADMIN_API_KEY configured on news-api.");
      return;
    }
    setAuthSubmitting(true);
    setAuthError(null);
    const check = await fetchAdminEvents(candidate, {
      reviewState: "pending",
      limit: 100,
    });
    setAuthSubmitting(false);

    if (!check.ok) {
      if (check.disabled) {
        setAuthError(
          "Admin overrides are disabled on news-api (ADMIN_API_KEY is not configured).",
        );
      } else if (check.unauthorized) {
        setAuthError("Invalid ADMIN_API_KEY. Check your secret and try again.");
      } else {
        setAuthError(check.message);
      }
      return;
    }

    try {
      window.sessionStorage.setItem(SESSION_KEY_STORAGE, candidate);
    } catch {
      // Proceed in memory if sessionStorage is unavailable
    }
    skipNextAutoFetchRef.current = true;
    setKeyInput("");
    setShowKey(false);
    setReviewState("pending");
    setTierFilter("");
    setSearchInput("");
    setAppliedQuery("");
    setCounts(check.data.counts);
    setItems(check.data.items);
    setReferenceNowMs(Date.now());
    setApiKey(candidate);
    announce("Signed in to developing situations admin console.");
  };

  const handleSearchSubmit = (e: React.FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    setAppliedQuery(searchInput.trim());
  };

  const handleMutate = async (
    event: AdminDevelopingEventItem,
    payload: AdminEventPatchPayload,
    successLabel: string,
  ): Promise<boolean> => {
    if (!apiKey) return false;
    setBusyEventId(event.id);
    setLoadError(null);
    const res = await patchAdminEvent(apiKey, event.id, payload);
    setBusyEventId(null);

    if (!res.ok) {
      if (res.unauthorized) {
        clearSession("Session rejected by news-api. Please sign in again.");
        return false;
      }
      setLoadError(res.message);
      announce(`Error: ${res.message}`);
      return false;
    }

    announce(successLabel);
    await loadEvents(apiKey, filtersRef.current);
    return true;
  };

  const openEditDialog = (ev: AdminDevelopingEventItem) => {
    setEditingEvent(ev);
    setEditTier(ev.sensitivity_tier);
    setEditStatus(ev.status);
    setEditTitleEn(ev.title_en);
    setEditTitleBn(ev.title_bn);
    setEditSummaryEn(ev.situation_summary_en);
    setEditSummaryBn(ev.situation_summary_bn);
    setEditError(null);
  };

  const closeEditDialog = () => {
    const dlg = dialogRef.current;
    if (dlg?.open) {
      dlg.close();
    }
    setEditingEvent(null);
    setEditError(null);
  };

  const handleEditSave = async (e: React.FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    if (!apiKey || !editingEvent) return;

    if (
      !editTitleEn.trim() ||
      !editTitleBn.trim() ||
      !editSummaryEn.trim() ||
      !editSummaryBn.trim()
    ) {
      setEditError(
        "Titles and situation summaries cannot be blank. Use Reset to LLM to clear a manual lock.",
      );
      return;
    }

    const payload: AdminEventPatchPayload = {
      sensitivity_tier: editTier,
    };
    if (!editingEvent.is_force_retired) {
      payload.status = editStatus;
    }
    if (editTitleEn !== editingEvent.title_en) {
      payload.title_en = editTitleEn;
    }
    if (editTitleBn !== editingEvent.title_bn) {
      payload.title_bn = editTitleBn;
    }
    if (editSummaryEn !== editingEvent.situation_summary_en) {
      payload.situation_summary_en = editSummaryEn;
    }
    if (editSummaryBn !== editingEvent.situation_summary_bn) {
      payload.situation_summary_bn = editSummaryBn;
    }

    setEditSaving(true);
    setEditError(null);
    const res = await patchAdminEvent(apiKey, editingEvent.id, payload);
    setEditSaving(false);

    if (!res.ok) {
      if (res.unauthorized) {
        closeEditDialog();
        clearSession("Session rejected by news-api. Please sign in again.");
        return;
      }
      setEditError(res.message);
      return;
    }

    const updatedTitle = cleanDisplayText(res.data.title_en || res.data.title_bn);
    closeEditDialog();
    announce(`Saved changes to "${updatedTitle}".`);
    await loadEvents(apiKey, filtersRef.current);
  };

  const handleResetField = async (target: "title" | "summary") => {
    if (!apiKey || !editingEvent) return;
    const payload: AdminEventPatchPayload =
      target === "title"
        ? { title_en: null, title_bn: null }
        : { situation_summary_en: null, situation_summary_bn: null };
    setEditSaving(true);
    setEditError(null);
    const res = await patchAdminEvent(apiKey, editingEvent.id, payload);
    setEditSaving(false);

    if (!res.ok) {
      if (res.unauthorized) {
        closeEditDialog();
        clearSession("Session rejected by news-api. Please sign in again.");
        return;
      }
      setEditError(res.message);
      return;
    }

    announce(
      target === "title"
        ? "Title lock cleared; worker LLM may refresh on next cycle."
        : "Summary lock cleared; worker LLM may refresh on next cycle.",
    );
    closeEditDialog();
    await loadEvents(apiKey, filtersRef.current);
  };

  if (!hydrated) {
    return (
      <main lang="en" className="min-h-screen bg-[var(--bg-canvas)] text-[var(--ink-primary)] flex items-center justify-center p-6">
        <p className="font-mono text-xs text-[var(--ink-secondary)]">
          Loading admin console...
        </p>
      </main>
    );
  }

  if (!apiKey) {
    return (
      <main lang="en" className="min-h-screen bg-[var(--bg-canvas)] text-[var(--ink-primary)] flex items-center justify-center p-6">
        <section className="w-full max-w-md border border-[var(--border-rule)] border-t-2 border-t-[var(--brand-forest)] bg-[var(--bg-surface)] p-6 sm:p-8 space-y-6">
          <header className="space-y-2">
            <div className="inline-flex items-center gap-2 font-mono text-[11px] font-semibold uppercase tracking-[0.06em] text-[var(--brand-forest-accent)]">
              <ShieldCheck className="h-4 w-4" aria-hidden="true" />
              <span>Restricted Operator Console</span>
            </div>
            <h1 className="font-editorial text-2xl font-bold leading-tight text-[var(--ink-primary)]">
              Developing Situations Review
            </h1>
            <p
              id={keyHelpId}
              className="text-sm leading-relaxed text-[var(--ink-secondary)]"
            >
              Sign in with the <code className="font-mono text-xs">ADMIN_API_KEY</code>{" "}
              configured on <code className="font-mono text-xs">news-api</code>.
              The key stays in this browser tab&apos;s{" "}
              <code className="font-mono text-xs">sessionStorage</code> only.
            </p>
          </header>

          <form onSubmit={handleSignIn} className="space-y-4">
            <div className="space-y-1.5">
              <label
                htmlFor="admin-api-key"
                className="block text-sm font-semibold text-[var(--ink-primary)]"
              >
                Admin API Key <span aria-hidden="true">*</span>
              </label>
              <div className="flex items-stretch gap-2">
                <input
                  id="admin-api-key"
                  name="admin_api_key"
                  type={showKey ? "text" : "password"}
                  value={keyInput}
                  onChange={(e) => {
                    setKeyInput(e.target.value);
                    if (authError) setAuthError(null);
                  }}
                  autoComplete="current-password"
                  autoCorrect="off"
                  autoCapitalize="none"
                  spellCheck={false}
                  required
                  aria-invalid={authError ? "true" : undefined}
                  aria-describedby={authError ? `${keyHelpId} ${keyErrorId}` : keyHelpId}
                  className="min-h-12 flex-1 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-3 text-base font-mono text-[var(--ink-primary)]"
                />
                <button
                  type="button"
                  aria-pressed={showKey}
                  aria-label={showKey ? "Hide API key" : "Show API key"}
                  onClick={() => setShowKey((prev) => !prev)}
                  className="min-h-12 min-w-12 inline-flex items-center justify-center rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] text-[var(--ink-secondary)] hover:border-[var(--brand-forest)] hover:text-[var(--ink-primary)] cursor-pointer"
                >
                  {showKey ? (
                    <EyeOff className="h-4 w-4" aria-hidden="true" />
                  ) : (
                    <Eye className="h-4 w-4" aria-hidden="true" />
                  )}
                </button>
              </div>
            </div>

            {authError && (
              <p
                id={keyErrorId}
                role="alert"
                className="rounded-[var(--radius-sm)] border border-[var(--alert-hazard)]/40 bg-[var(--alert-hazard-tint)] px-3 py-2 text-xs font-medium text-[var(--alert-hazard-ink)]"
              >
                {authError}
              </p>
            )}

            <button
              type="submit"
              disabled={authSubmitting}
              className="w-full min-h-12 inline-flex items-center justify-center gap-2 rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-4 text-sm font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] disabled:opacity-60 transition-colors cursor-pointer"
            >
              {authSubmitting ? "Verifying key..." : "Unlock Review Console"}
            </button>
          </form>
        </section>
      </main>
    );
  }

  return (
    <div lang="en" className="min-h-screen bg-[var(--bg-canvas)] text-[var(--ink-primary)]">
      <header className="border-b-2 border-[var(--border-strong)] bg-[var(--bg-surface)]">
        <div className="mx-auto max-w-6xl px-4 sm:px-6 py-4 flex flex-wrap items-center justify-between gap-4">
          <div className="space-y-0.5">
            <div className="inline-flex items-center gap-1.5 font-mono text-[11px] font-semibold uppercase tracking-[0.06em] text-[var(--brand-forest-accent)]">
              <ShieldCheck className="h-3.5 w-3.5" aria-hidden="true" />
              <span>Admin Moderation · Unlisted Route</span>
            </div>
            <h1 className="font-editorial text-2xl font-bold text-[var(--ink-primary)]">
              Developing Situations Gate
            </h1>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <a
              href="/en"
              target="_blank"
              rel="noopener noreferrer"
              className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-3 py-2 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
            >
              <span>Portal</span>
              <ExternalLink className="h-3 w-3" aria-hidden="true" />
            </a>
            <a
              href={`${getMapBaseUrl()}/?overlay=news`}
              target="_blank"
              rel="noopener noreferrer"
              className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-3 py-2 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
            >
              <span>Map</span>
              <ExternalLink className="h-3 w-3" aria-hidden="true" />
            </a>
            <button
              type="button"
              onClick={() =>
                void loadEvents(apiKey, {
                  reviewState,
                  tier: tierFilter,
                  q: appliedQuery,
                })
              }
              disabled={loading}
              className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-3 py-2 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] disabled:opacity-60 cursor-pointer"
            >
              <RefreshCw
                className={`h-3.5 w-3.5 ${loading ? "animate-spin" : ""}`}
                aria-hidden="true"
              />
              <span>Refresh</span>
            </button>
            <button
              type="button"
              onClick={() => clearSession()}
              className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--alert-hazard)]/40 bg-[var(--alert-hazard-tint)] px-3 py-2 text-xs font-bold text-[var(--alert-hazard-ink)] hover:border-[var(--alert-hazard)] cursor-pointer"
            >
              <LogOut className="h-3.5 w-3.5" aria-hidden="true" />
              <span>Sign Out</span>
            </button>
          </div>
        </div>
      </header>

      <main className="mx-auto max-w-6xl px-4 sm:px-6 py-6 space-y-5">
        {/* Live polite status announcer */}
        <div
          role="status"
          aria-live="polite"
          className={
            statusMessage
              ? "flex items-center justify-between gap-3 rounded-[var(--radius-sm)] border border-[var(--status-verified)]/40 bg-[var(--status-verified-tint)] px-4 py-2.5 text-sm font-medium text-[var(--status-verified-ink)]"
              : "sr-only"
          }
        >
          <span>{statusMessage || ""}</span>
          {statusMessage && (
            <button
              type="button"
              aria-label="Dismiss status message"
              onClick={() => setStatusMessage(null)}
              className="text-[var(--status-verified-ink)] hover:opacity-75 cursor-pointer"
            >
              <X className="h-4 w-4" aria-hidden="true" />
            </button>
          )}
        </div>

        {/* Review-state tabs */}
        <nav
          aria-label="Review state filter"
          className="flex flex-wrap items-center gap-2 border-b border-[var(--border-rule)] pb-3"
        >
          {REVIEW_TABS.map((tab) => {
            const active = reviewState === tab.id;
            const count = counts[tab.id];
            return (
              <button
                key={tab.id}
                type="button"
                aria-pressed={active}
                onClick={() => setReviewState(tab.id)}
                className={`inline-flex items-center gap-2 rounded-[var(--radius-sm)] border px-3.5 py-2 text-sm font-bold transition-colors cursor-pointer ${
                  active
                    ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                    : "border-[var(--border-rule)] bg-[var(--bg-surface)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
                }`}
              >
                <span>{tab.label}</span>
                <span
                  className={`rounded-[var(--radius-xs)] px-1.5 py-0.5 font-mono text-[11px] tabular-nums ${
                    active
                      ? "bg-[var(--bg-rail-elevated)] text-[var(--rail-ink-primary)]"
                      : "bg-[var(--bg-surface-subtle)] text-[var(--ink-secondary)]"
                  }`}
                >
                  {count}
                </span>
              </button>
            );
          })}
        </nav>

        {/* Search & tier filter */}
        <search className="rounded-none border border-[var(--border-rule)] bg-[var(--bg-surface)] p-4">
          <form
            onSubmit={handleSearchSubmit}
            className="flex flex-col md:flex-row md:items-end gap-4"
          >
            <div className="flex-1 space-y-1">
              <label
                htmlFor="admin-search-q"
                className="block text-xs font-bold uppercase tracking-[0.04em] text-[var(--ink-secondary)]"
              >
                Search titles or summaries (EN / BN)
              </label>
              <div className="flex items-stretch gap-2">
                <input
                  id="admin-search-q"
                  name="q"
                  type="search"
                  value={searchInput}
                  onChange={(e) => setSearchInput(e.target.value)}
                  autoCorrect="off"
                  autoCapitalize="none"
                  spellCheck={false}
                  className="min-h-10 flex-1 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-3 text-base text-[var(--ink-primary)]"
                />
                <button
                  type="submit"
                  className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-4 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] cursor-pointer"
                >
                  <Search className="h-3.5 w-3.5" aria-hidden="true" />
                  <span>Filter</span>
                </button>
                {appliedQuery && (
                  <button
                    type="button"
                    onClick={() => {
                      setSearchInput("");
                      setAppliedQuery("");
                    }}
                    className="inline-flex items-center gap-1 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-3 text-xs font-bold text-[var(--ink-secondary)] hover:text-[var(--ink-primary)] cursor-pointer"
                  >
                    Clear
                  </button>
                )}
              </div>
            </div>

            <fieldset className="space-y-1">
              <legend className="text-xs font-bold uppercase tracking-[0.04em] text-[var(--ink-secondary)]">
                Tier
              </legend>
              <div className="flex items-center gap-3 min-h-10">
                {(
                  [
                    { value: "", label: "All" },
                    { value: "crisis", label: "Crisis" },
                    { value: "trending", label: "Trending" },
                  ] as const
                ).map((opt) => (
                  <label
                    key={opt.value || "all"}
                    className="inline-flex items-center gap-1.5 text-sm font-medium text-[var(--ink-primary)] cursor-pointer"
                  >
                    <input
                      type="radio"
                      name="tier_filter"
                      value={opt.value}
                      checked={tierFilter === opt.value}
                      onChange={() => setTierFilter(opt.value)}
                      className="accent-[var(--brand-forest)]"
                    />
                    <span>{opt.label}</span>
                  </label>
                ))}
              </div>
            </fieldset>
          </form>
        </search>

        {loadError && (
          <div
            role="alert"
            className="rounded-none border border-[var(--alert-hazard)]/40 border-t-2 border-t-[var(--alert-hazard)] bg-[var(--alert-hazard-tint)] p-4 text-sm font-medium text-[var(--alert-hazard-ink)]"
          >
            {loadError}
          </div>
        )}

        {loading && items.length === 0 ? (
          <div className="border border-[var(--border-rule)] bg-[var(--bg-surface)] p-10 text-center font-mono text-xs text-[var(--ink-secondary)]">
            Loading developing situations...
          </div>
        ) : items.length === 0 ? (
          <div className="border border-dashed border-[var(--border-rule)] bg-[var(--bg-surface)] p-10 text-center space-y-1.5">
            <h2 className="font-editorial text-lg font-bold text-[var(--ink-primary)]">
              No events in &ldquo;{reviewState}&rdquo;
            </h2>
            <p className="text-sm text-[var(--ink-secondary)]">
              Switch tabs or clear your search/tier filters to inspect other events.
            </p>
          </div>
        ) : (
          <div className="space-y-4">
            {items.map((ev) => {
              const isCrisis = ev.sensitivity_tier === "crisis";
              const isBusy = busyEventId === ev.id;
              const isPendingTabItem =
                !ev.is_approved &&
                !ev.is_force_retired &&
                (ev.status === "developing" || ev.status === "monitoring");
              const isLiveItem =
                ev.is_approved &&
                !ev.is_force_retired &&
                (ev.status === "developing" || ev.status === "monitoring");
              const isRetiredItem =
                ev.is_force_retired ||
                ev.status === "resolved" ||
                ev.status === "archived";

              return (
                <article
                  key={ev.id}
                  className={`rounded-none border border-[var(--border-rule)] border-t-2 ${
                    isCrisis
                      ? "border-t-[var(--alert-hazard)]"
                      : "border-t-[var(--scope-national)]"
                  } bg-[var(--bg-surface)] p-5 space-y-4`}
                >
                  <div className="space-y-2">
                    <div className="grid grid-cols-1 lg:grid-cols-2 gap-2">
                      <h2 className="font-editorial text-lg font-bold leading-snug text-[var(--ink-primary)]">
                        {cleanDisplayText(ev.title_en) || "(Untitled EN)"}
                      </h2>
                      <p
                        lang="bn"
                        className="font-editorial text-lg font-bold leading-snug text-[var(--ink-primary)]"
                      >
                        {cleanDisplayText(ev.title_bn) || "(শিরোনাম নেই)"}
                      </p>
                    </div>

                    <div className="flex flex-wrap items-center gap-2 text-xs text-[var(--ink-secondary)]">
                      <span
                        className={`inline-flex items-center gap-1 rounded-[var(--radius-xs)] border px-2 py-0.5 font-bold ${
                          isCrisis
                            ? "border-[var(--alert-hazard)]/40 bg-[var(--alert-hazard-tint)] text-[var(--alert-hazard-ink)]"
                            : "border-[var(--scope-national)]/40 bg-[var(--scope-national-tint)] text-[var(--scope-national-ink)]"
                        }`}
                      >
                        <Activity className="h-3 w-3" aria-hidden="true" />
                        <span>
                          {EVENT_TIER_LABELS[ev.sensitivity_tier].en} ·{" "}
                          {EVENT_STATUS_LABELS[ev.status].en}
                        </span>
                      </span>

                      <span
                        className={`rounded-[var(--radius-xs)] border px-2 py-0.5 font-bold ${
                          ev.is_approved && !ev.is_force_retired
                            ? "border-[var(--status-verified)]/40 bg-[var(--status-verified-tint)] text-[var(--status-verified-ink)]"
                            : "border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] text-[var(--ink-secondary)]"
                        }`}
                      >
                        {ev.is_force_retired
                          ? "Force Retired"
                          : ev.is_approved
                            ? "Approved"
                            : isRetiredItem
                              ? "Unapproved"
                              : "Pending Review"}
                      </span>

                      {ev.is_pinned_spotlight && (
                        <span className="inline-flex items-center gap-1 rounded-[var(--radius-xs)] border border-[var(--brand-forest)]/40 bg-[var(--brand-forest-tint)] px-2 py-0.5 font-bold text-[var(--brand-forest)]">
                          <Pin className="h-3 w-3" aria-hidden="true" />
                          <span>Pinned #1</span>
                        </span>
                      )}

                      {ev.is_manual_title && (
                        <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2 py-0.5 font-mono text-[11px] font-semibold text-[var(--ink-primary)]">
                          Manual Title
                        </span>
                      )}

                      {ev.is_manual_summary && (
                        <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2 py-0.5 font-mono text-[11px] font-semibold text-[var(--ink-primary)]">
                          Manual Summary
                        </span>
                      )}

                      <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] px-2 py-0.5 font-semibold text-[var(--ink-primary)]">
                        {CATEGORY_LABELS[ev.primary_category].en}
                      </span>

                      <span className="font-mono text-[11px] font-bold tabular-nums text-[var(--ink-primary)]">
                        Day {ev.distinct_bst_days} · {ev.cluster_count} updates ·{" "}
                        {ev.unique_original_sources_count} sources · Corr{" "}
                        {Math.round(ev.max_corroboration_index)} · Score{" "}
                        {Math.round(ev.spotlight_score)}
                      </span>

                      <span className="inline-flex items-center gap-1 text-[var(--ink-primary)]">
                        <MapPin
                          className="h-3 w-3 text-[var(--scope-local)]"
                          aria-hidden="true"
                        />
                        <span>{formatDistrictSummary(ev)}</span>
                      </span>

                      <time
                        dateTime={ev.last_development_at}
                        title={formatDhakaDateTime(ev.last_development_at, "en")}
                        className="font-mono text-[11px] tabular-nums"
                      >
                        {formatRelativeDhakaTime(
                          ev.last_development_at,
                          "en",
                          referenceNowMs,
                        )}
                      </time>
                    </div>
                  </div>

                  <div className="grid grid-cols-1 lg:grid-cols-2 gap-4 border-t border-[var(--border-subtle)] pt-3 text-sm leading-relaxed text-[var(--ink-secondary)]">
                    <p>{cleanDisplayText(ev.situation_summary_en) || "(No EN summary)"}</p>
                    <p lang="bn">
                      {cleanDisplayText(ev.situation_summary_bn) || "(বাংলা সারাংশ নেই)"}
                    </p>
                  </div>

                  {ev.recent_steps.length > 0 && (
                    <div className="border-t border-[var(--border-subtle)] pt-3 space-y-1.5">
                      <div className="font-mono text-[11px] font-semibold uppercase tracking-[0.04em] text-[var(--ink-secondary)]">
                        Recent Steps
                      </div>
                      <ul className="flex flex-wrap gap-2">
                        {ev.recent_steps.map((step) => (
                          <li key={`${ev.id}-${step.cluster_id}`}>
                            <a
                              href={`/en/cluster/${step.cluster_id}`}
                              target="_blank"
                              rel="noopener noreferrer"
                              className="inline-flex items-center gap-1.5 rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2.5 py-1 text-xs text-[var(--ink-primary)] hover:border-[var(--brand-forest)] hover:underline"
                            >
                              <span className="font-mono text-[10px] font-bold text-[var(--ink-secondary)]">
                                D{step.day_number}
                              </span>
                              <span className="max-w-[300px] truncate">
                                {cleanDisplayText(step.headline_en)}
                              </span>
                              <ExternalLink className="h-3 w-3 shrink-0 opacity-70" aria-hidden="true" />
                            </a>
                          </li>
                        ))}
                      </ul>
                    </div>
                  )}

                  {/* Actions */}
                  <div className="flex flex-wrap items-center justify-between gap-3 border-t border-[var(--border-rule)] pt-3">
                    <div className="flex flex-wrap items-center gap-2">
                      {isPendingTabItem && (
                        <>
                          <button
                            type="button"
                            disabled={isBusy}
                            onClick={() =>
                              void handleMutate(
                                ev,
                                { is_approved: true },
                                `Approved and published "${cleanDisplayText(ev.title_en)}".`,
                              )
                            }
                            className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-3 py-2 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] disabled:opacity-60 cursor-pointer"
                          >
                            <Check className="h-3.5 w-3.5" aria-hidden="true" />
                            <span>Approve &amp; Publish</span>
                          </button>

                          <button
                            type="button"
                            disabled={isBusy}
                            onClick={() =>
                              void handleMutate(
                                ev,
                                { is_approved: true, is_pinned_spotlight: true },
                                `Approved and pinned "${cleanDisplayText(ev.title_en)}" as #1 spotlight.`,
                              )
                            }
                            className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--brand-forest)] bg-[var(--brand-forest-tint)] px-3 py-2 text-xs font-bold text-[var(--brand-forest)] hover:bg-[var(--brand-forest)] hover:text-[var(--rail-ink-primary)] disabled:opacity-60 cursor-pointer"
                          >
                            <Pin className="h-3.5 w-3.5" aria-hidden="true" />
                            <span>Approve &amp; Pin #1</span>
                          </button>

                          <button
                            type="button"
                            disabled={isBusy}
                            onClick={() =>
                              void handleMutate(
                                ev,
                                { is_force_retired: true, is_approved: false },
                                `Rejected and hid "${cleanDisplayText(ev.title_en)}".`,
                              )
                            }
                            className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--alert-hazard)]/40 bg-[var(--alert-hazard-tint)] px-3 py-2 text-xs font-bold text-[var(--alert-hazard-ink)] hover:border-[var(--alert-hazard)] disabled:opacity-60 cursor-pointer"
                          >
                            <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
                            <span>Reject / Hide</span>
                          </button>
                        </>
                      )}

                      {isLiveItem && (
                        <>
                          <button
                            type="button"
                            disabled={isBusy}
                            onClick={() =>
                              void handleMutate(
                                ev,
                                { is_pinned_spotlight: !ev.is_pinned_spotlight },
                                ev.is_pinned_spotlight
                                  ? `Unpinned "${cleanDisplayText(ev.title_en)}".`
                                  : `Pinned "${cleanDisplayText(ev.title_en)}" as #1 spotlight.`,
                              )
                            }
                            className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--brand-forest)] bg-[var(--brand-forest-tint)] px-3 py-2 text-xs font-bold text-[var(--brand-forest)] hover:bg-[var(--brand-forest)] hover:text-[var(--rail-ink-primary)] disabled:opacity-60 cursor-pointer"
                          >
                            {ev.is_pinned_spotlight ? (
                              <>
                                <PinOff className="h-3.5 w-3.5" aria-hidden="true" />
                                <span>Unpin</span>
                              </>
                            ) : (
                              <>
                                <Pin className="h-3.5 w-3.5" aria-hidden="true" />
                                <span>Pin Spotlight</span>
                              </>
                            )}
                          </button>

                          <button
                            type="button"
                            disabled={isBusy}
                            onClick={() =>
                              void handleMutate(
                                ev,
                                { is_approved: false },
                                `Unpublished "${cleanDisplayText(ev.title_en)}" back to pending.`,
                              )
                            }
                            className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-3 py-2 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] disabled:opacity-60 cursor-pointer"
                          >
                            <RotateCcw className="h-3.5 w-3.5" aria-hidden="true" />
                            <span>Unpublish</span>
                          </button>

                          <button
                            type="button"
                            disabled={isBusy}
                            onClick={() =>
                              void handleMutate(
                                ev,
                                { is_force_retired: true },
                                `Force-retired "${cleanDisplayText(ev.title_en)}".`,
                              )
                            }
                            className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--alert-hazard)]/40 bg-[var(--alert-hazard-tint)] px-3 py-2 text-xs font-bold text-[var(--alert-hazard-ink)] hover:border-[var(--alert-hazard)] disabled:opacity-60 cursor-pointer"
                          >
                            <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
                            <span>Retire / Hide</span>
                          </button>
                        </>
                      )}

                      {isRetiredItem && (
                        <>
                          <button
                            type="button"
                            disabled={isBusy}
                            onClick={() =>
                              void handleMutate(
                                ev,
                                {
                                  is_force_retired: false,
                                  status: "developing",
                                  is_approved: true,
                                },
                                `Restored and published "${cleanDisplayText(ev.title_en)}".`,
                              )
                            }
                            className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-3 py-2 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] disabled:opacity-60 cursor-pointer"
                          >
                            <Check className="h-3.5 w-3.5" aria-hidden="true" />
                            <span>Restore &amp; Publish</span>
                          </button>

                          <button
                            type="button"
                            disabled={isBusy}
                            onClick={() =>
                              void handleMutate(
                                ev,
                                {
                                  is_force_retired: false,
                                  status: "developing",
                                  is_approved: false,
                                },
                                `Moved "${cleanDisplayText(ev.title_en)}" back to pending review.`,
                              )
                            }
                            className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-3 py-2 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] disabled:opacity-60 cursor-pointer"
                          >
                            <RotateCcw className="h-3.5 w-3.5" aria-hidden="true" />
                            <span>Move to Pending</span>
                          </button>

                          {!ev.is_force_retired && ev.is_approved && (
                            <button
                              type="button"
                              disabled={isBusy}
                              onClick={() =>
                                void handleMutate(
                                  ev,
                                  { is_force_retired: true },
                                  `Force-retired "${cleanDisplayText(ev.title_en)}" from recent archive.`,
                                )
                              }
                              className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--alert-hazard)]/40 bg-[var(--alert-hazard-tint)] px-3 py-2 text-xs font-bold text-[var(--alert-hazard-ink)] hover:border-[var(--alert-hazard)] disabled:opacity-60 cursor-pointer"
                            >
                              <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
                              <span>Force Retire / Hide</span>
                            </button>
                          )}
                        </>
                      )}

                      <button
                        type="button"
                        disabled={isBusy}
                        onClick={() => openEditDialog(ev)}
                        className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-3 py-2 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] disabled:opacity-60 cursor-pointer"
                      >
                        <Edit3 className="h-3.5 w-3.5" aria-hidden="true" />
                        <span>Edit</span>
                      </button>
                    </div>

                    {isLiveItem && (
                      <div className="flex flex-wrap items-center gap-3 text-xs">
                        <a
                          href={`/en/events/${ev.id}`}
                          target="_blank"
                          rel="noopener noreferrer"
                          className="inline-flex items-center gap-1 font-bold text-[var(--brand-forest-accent)] hover:underline"
                        >
                          <span>Dossier</span>
                          <ExternalLink className="h-3 w-3" aria-hidden="true" />
                        </a>
                        <a
                          href={buildEventMapDeepLink(ev.id)}
                          target="_blank"
                          rel="noopener noreferrer"
                          className="inline-flex items-center gap-1 font-bold text-[var(--ink-primary)] hover:underline"
                        >
                          <span>Map</span>
                          <ExternalLink className="h-3 w-3" aria-hidden="true" />
                        </a>
                      </div>
                    )}
                  </div>
                </article>
              );
            })}
          </div>
        )}
      </main>

      {/* Native modal <dialog> editor (per Modern Web Guidance) */}
      <dialog
        ref={dialogRef}
        aria-labelledby={editHeadingId}
        onCancel={(e) => {
          if (editSaving) {
            e.preventDefault();
          }
        }}
        onClose={(e) => {
          e.currentTarget.returnValue = "";
          setEditingEvent(null);
          setEditError(null);
        }}
        className="m-auto w-[min(94vw,46rem)] max-h-[90vh] overflow-y-auto rounded-none border border-[var(--border-strong)] border-t-2 border-t-[var(--brand-forest)] bg-[var(--bg-surface)] p-0 text-[var(--ink-primary)]"
      >
        {editingEvent && (
          <div className="p-5 sm:p-6 space-y-5">
            <div className="flex items-start justify-between gap-4 border-b border-[var(--border-rule)] pb-3">
              <div>
                <h2
                  id={editHeadingId}
                  className="font-editorial text-xl font-bold text-[var(--ink-primary)]"
                >
                  Edit Developing Situation
                </h2>
                <p className="font-mono text-[11px] text-[var(--ink-secondary)] mt-0.5">
                  {editingEvent.id} · rev {editingEvent.current_revision_no}
                </p>
              </div>
              <button
                type="button"
                aria-label="Close editor"
                onClick={closeEditDialog}
                className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] p-1.5 text-[var(--ink-secondary)] hover:border-[var(--brand-forest)] hover:text-[var(--ink-primary)] cursor-pointer"
              >
                <X className="h-4 w-4" aria-hidden="true" />
              </button>
            </div>

            <form
              aria-labelledby={editFormHeadingId}
              onSubmit={handleEditSave}
              className="space-y-4"
            >
              <span id={editFormHeadingId} className="sr-only">
                Developing situation edit fields
              </span>

              <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
                <fieldset className="space-y-1.5 border border-[var(--border-subtle)] p-3">
                  <legend className="px-1 text-xs font-bold uppercase tracking-[0.04em] text-[var(--ink-secondary)]">
                    Sensitivity Tier
                  </legend>
                  <div className="flex items-center gap-4">
                    {(["crisis", "trending"] as DevelopingEventTier[]).map((t) => (
                      <label
                        key={t}
                        className="inline-flex items-center gap-1.5 text-sm font-medium text-[var(--ink-primary)] cursor-pointer"
                      >
                        <input
                          type="radio"
                          name="sensitivity_tier"
                          value={t}
                          checked={editTier === t}
                          onChange={() => setEditTier(t)}
                          className="accent-[var(--brand-forest)]"
                        />
                        <span>{EVENT_TIER_LABELS[t].en}</span>
                      </label>
                    ))}
                  </div>
                </fieldset>

                <fieldset className="space-y-1.5 border border-[var(--border-subtle)] p-3">
                  <legend className="px-1 text-xs font-bold uppercase tracking-[0.04em] text-[var(--ink-secondary)]">
                    Lifecycle Status
                  </legend>
                  <div className="flex flex-wrap items-center gap-3">
                    {ALL_STATUSES.map((st) => (
                      <label
                        key={st}
                        className={`inline-flex items-center gap-1.5 text-sm font-medium ${
                          editingEvent.is_force_retired
                            ? "text-[var(--ink-muted)] cursor-not-allowed"
                            : "text-[var(--ink-primary)] cursor-pointer"
                        }`}
                      >
                        <input
                          type="radio"
                          name="status"
                          value={st}
                          disabled={editingEvent.is_force_retired}
                          checked={editStatus === st}
                          onChange={() => setEditStatus(st)}
                          className="accent-[var(--brand-forest)]"
                        />
                        <span>{EVENT_STATUS_LABELS[st].en}</span>
                      </label>
                    ))}
                  </div>
                  {editingEvent.is_force_retired && (
                    <p className="text-[11px] text-[var(--ink-secondary)]">
                      Restore this event first to change lifecycle status.
                    </p>
                  )}
                </fieldset>
              </div>

              <div className="space-y-1">
                <label
                  htmlFor="edit-title-en"
                  className="block text-xs font-bold uppercase tracking-[0.04em] text-[var(--ink-secondary)]"
                >
                  Title (English)
                </label>
                <input
                  id="edit-title-en"
                  name="title_en"
                  type="text"
                  required
                  autoFocus
                  value={editTitleEn}
                  onChange={(e) => setEditTitleEn(e.target.value)}
                  className="min-h-11 w-full rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-3 text-base text-[var(--ink-primary)]"
                />
              </div>

              <div className="space-y-1">
                <label
                  htmlFor="edit-title-bn"
                  className="block text-xs font-bold uppercase tracking-[0.04em] text-[var(--ink-secondary)]"
                >
                  Title (Bangla)
                </label>
                <input
                  id="edit-title-bn"
                  name="title_bn"
                  lang="bn"
                  type="text"
                  required
                  value={editTitleBn}
                  onChange={(e) => setEditTitleBn(e.target.value)}
                  className="min-h-11 w-full rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-3 text-base text-[var(--ink-primary)]"
                />
              </div>

              <div className="space-y-1">
                <label
                  htmlFor="edit-summary-en"
                  className="block text-xs font-bold uppercase tracking-[0.04em] text-[var(--ink-secondary)]"
                >
                  Situation Summary (English)
                </label>
                <textarea
                  id="edit-summary-en"
                  name="situation_summary_en"
                  rows={4}
                  required
                  value={editSummaryEn}
                  onChange={(e) => setEditSummaryEn(e.target.value)}
                  className="w-full rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-3 py-2 text-base leading-relaxed text-[var(--ink-primary)]"
                />
              </div>

              <div className="space-y-1">
                <label
                  htmlFor="edit-summary-bn"
                  className="block text-xs font-bold uppercase tracking-[0.04em] text-[var(--ink-secondary)]"
                >
                  Situation Summary (Bangla)
                </label>
                <textarea
                  id="edit-summary-bn"
                  name="situation_summary_bn"
                  lang="bn"
                  rows={4}
                  required
                  value={editSummaryBn}
                  onChange={(e) => setEditSummaryBn(e.target.value)}
                  className="w-full rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-3 py-2 text-base leading-relaxed text-[var(--ink-primary)]"
                />
              </div>

              <div className="flex flex-wrap items-center gap-2 border-t border-[var(--border-subtle)] pt-3">
                <button
                  type="button"
                  disabled={editSaving || !editingEvent.is_manual_title}
                  onClick={() => void handleResetField("title")}
                  className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-3 py-2 text-xs font-bold text-[var(--ink-secondary)] hover:border-[var(--brand-forest)] hover:text-[var(--ink-primary)] disabled:opacity-45 cursor-pointer"
                >
                  <RotateCcw className="h-3 w-3" aria-hidden="true" />
                  <span>Reset title to LLM</span>
                </button>
                <button
                  type="button"
                  disabled={editSaving || !editingEvent.is_manual_summary}
                  onClick={() => void handleResetField("summary")}
                  className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-3 py-2 text-xs font-bold text-[var(--ink-secondary)] hover:border-[var(--brand-forest)] hover:text-[var(--ink-primary)] disabled:opacity-45 cursor-pointer"
                >
                  <RotateCcw className="h-3 w-3" aria-hidden="true" />
                  <span>Reset summary to LLM</span>
                </button>
              </div>

              {editError && (
                <p
                  role="alert"
                  className="rounded-[var(--radius-sm)] border border-[var(--alert-hazard)]/40 bg-[var(--alert-hazard-tint)] px-3 py-2 text-xs font-medium text-[var(--alert-hazard-ink)]"
                >
                  {editError}
                </p>
              )}

              <div className="flex flex-wrap items-center justify-end gap-2 border-t border-[var(--border-rule)] pt-4">
                <button
                  type="button"
                  disabled={editSaving}
                  onClick={closeEditDialog}
                  className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-4 py-2 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] cursor-pointer"
                >
                  Cancel
                </button>
                <button
                  type="submit"
                  disabled={editSaving}
                  className="rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-4 py-2 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] disabled:opacity-60 cursor-pointer"
                >
                  {editSaving ? "Saving..." : "Save changes"}
                </button>
              </div>
            </form>
          </div>
        )}
      </dialog>
    </div>
  );
}
