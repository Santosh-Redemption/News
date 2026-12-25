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
import {
  fetchAdminEvents,
  patchAdminEvent,
  patchAdminPolicy,
  previewAdminPolicy,
} from "@/lib/adminApi";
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
  DevelopingEventPolicy,
  DevelopingEventPolicyPreview,
  PublishingMode,
} from "@/types/admin";
import type {
  DevelopingEventStatus,
  DevelopingEventTier,
} from "@/types/contract";

const SESSION_KEY_STORAGE = "aparajeyo_admin_api_key";

const EMPTY_COUNTS: AdminDevelopingEventCounts = {
  pending: 0,
  live: 0,
  auto_live: 0,
  retired: 0,
  all: 0,
};

const DEFAULT_POLICY: DevelopingEventPolicy = {
  mode: "manual",
  allow_crisis: true,
  allow_trending: false,
  min_corroboration: 75,
  min_sources: 4,
  max_auto_live: 5,
  updated_at: "",
};

const MODE_LABELS: Record<PublishingMode, string> = {
  manual: "Manual Gate",
  autopilot: "Autopilot",
  open: "Open All",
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

function parseNumberField(raw: string): number | null {
  if (raw.trim() === "") return null;
  const parsed = Number(raw);
  return Number.isFinite(parsed) ? parsed : null;
}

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

  // Publishing policy state
  const [savedPolicy, setSavedPolicy] = useState<DevelopingEventPolicy>(DEFAULT_POLICY);
  const [draftMode, setDraftMode] = useState<PublishingMode>("manual");
  const [draftAllowCrisis, setDraftAllowCrisis] = useState(true);
  const [draftAllowTrending, setDraftAllowTrending] = useState(false);
  const [draftMinCorr, setDraftMinCorr] = useState("75");
  const [draftMinSources, setDraftMinSources] = useState("4");
  const [draftMaxAutoLive, setDraftMaxAutoLive] = useState("5");
  const [policyPreview, setPolicyPreview] =
    useState<DevelopingEventPolicyPreview | null>(null);
  const [policyPreviewLoading, setPolicyPreviewLoading] = useState(false);
  const [policySaving, setPolicySaving] = useState(false);
  const [policyError, setPolicyError] = useState<string | null>(null);
  const previewAbortRef = useRef<AbortController | null>(null);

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
  const apiKeyRef = useRef<string | null>(apiKey);
  const policyDirtyRef = useRef(false);
  const filtersRef = useRef({
    reviewState,
    tier: tierFilter,
    q: appliedQuery,
  });

  useEffect(() => {
    apiKeyRef.current = apiKey;
  }, [apiKey]);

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

  const syncPolicyDraft = useCallback((p: DevelopingEventPolicy) => {
    setSavedPolicy(p);
    setDraftMode(p.mode);
    setDraftAllowCrisis(p.allow_crisis);
    setDraftAllowTrending(p.allow_trending);
    setDraftMinCorr(String(p.min_corroboration));
    setDraftMinSources(String(p.min_sources));
    setDraftMaxAutoLive(String(p.max_auto_live));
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
      syncPolicyDraft(DEFAULT_POLICY);
      setPolicyPreview(null);
      setPolicyError(null);
      setLoading(false);
      setLoadError(null);
      if (previewAbortRef.current) {
        previewAbortRef.current.abort();
        previewAbortRef.current = null;
      }
      if (reason) {
        setAuthError(reason);
      }
    },
    [abortInFlight, syncPolicyDraft],
  );

  const parsedMinCorr = parseNumberField(draftMinCorr);
  const parsedMinSources = parseNumberField(draftMinSources);
  const parsedMaxAutoLive = parseNumberField(draftMaxAutoLive);
  const policyDirty =
    draftMode !== savedPolicy.mode ||
    draftAllowCrisis !== savedPolicy.allow_crisis ||
    draftAllowTrending !== savedPolicy.allow_trending ||
    parsedMinCorr === null ||
    parsedMinCorr !== savedPolicy.min_corroboration ||
    parsedMinSources === null ||
    parsedMinSources !== savedPolicy.min_sources ||
    parsedMaxAutoLive === null ||
    parsedMaxAutoLive !== savedPolicy.max_auto_live;

  useEffect(() => {
    policyDirtyRef.current = policyDirty;
  }, [policyDirty]);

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
      if (result.data.policy && !policyDirtyRef.current) {
        syncPolicyDraft(result.data.policy);
      }
    },
    [abortInFlight, clearSession, syncPolicyDraft],
  );

  useEffect(() => {
    if (!apiKey || !policyDirty) {
      setPolicyPreview(null);
      setPolicyPreviewLoading(false);
      if (previewAbortRef.current) {
        previewAbortRef.current.abort();
        previewAbortRef.current = null;
      }
      return;
    }

    const minCorr = parseNumberField(draftMinCorr);
    const minSrc = parseNumberField(draftMinSources);
    const maxAuto = parseNumberField(draftMaxAutoLive);
    if (
      minCorr === null ||
      minCorr < 0 ||
      minCorr > 100 ||
      minSrc === null ||
      !Number.isInteger(minSrc) ||
      minSrc < 1 ||
      minSrc > 50 ||
      maxAuto === null ||
      !Number.isInteger(maxAuto) ||
      maxAuto < 1 ||
      maxAuto > 50
    ) {
      setPolicyPreview(null);
      setPolicyPreviewLoading(false);
      return;
    }

    const timer = window.setTimeout(() => {
      if (previewAbortRef.current) {
        previewAbortRef.current.abort();
      }
      const controller = new AbortController();
      previewAbortRef.current = controller;
      setPolicyPreviewLoading(true);
      setPolicyError(null);
      void previewAdminPolicy(
        apiKey,
        {
          mode: draftMode,
          allow_crisis: draftAllowCrisis,
          allow_trending: draftAllowTrending,
          min_corroboration: minCorr,
          min_sources: minSrc,
          max_auto_live: maxAuto,
        },
        controller.signal,
      ).then((res) => {
        if (controller.signal.aborted) return;
        setPolicyPreviewLoading(false);
        if (!res.ok) {
          if (res.aborted) return;
          if (res.unauthorized) {
            clearSession("Session rejected by news-api. Please sign in again.");
            return;
          }
          setPolicyError(res.message);
          return;
        }
        setPolicyPreview(res.data.preview);
      });
    }, 250);

    return () => {
      window.clearTimeout(timer);
      if (previewAbortRef.current) {
        previewAbortRef.current.abort();
        previewAbortRef.current = null;
      }
    };
  }, [
    apiKey,
    policyDirty,
    draftMode,
    draftAllowCrisis,
    draftAllowTrending,
    draftMinCorr,
    draftMinSources,
    draftMaxAutoLive,
    clearSession,
  ]);

  const handleApplyPolicy = async (e: React.FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const activeKey = apiKey;
    if (!activeKey) return;
    const minCorr = parseNumberField(draftMinCorr);
    const minSrc = parseNumberField(draftMinSources);
    const maxAuto = parseNumberField(draftMaxAutoLive);
    if (minCorr === null || minCorr < 0 || minCorr > 100) {
      setPolicyError("Min corroboration must be between 0 and 100.");
      return;
    }
    if (minSrc === null || !Number.isInteger(minSrc) || minSrc < 1 || minSrc > 50) {
      setPolicyError("Min sources must be a whole number between 1 and 50.");
      return;
    }
    if (maxAuto === null || !Number.isInteger(maxAuto) || maxAuto < 1 || maxAuto > 50) {
      setPolicyError("Max auto-live must be a whole number between 1 and 50.");
      return;
    }

    setPolicySaving(true);
    setPolicyError(null);
    const res = await patchAdminPolicy(activeKey, {
      mode: draftMode,
      allow_crisis: draftAllowCrisis,
      allow_trending: draftAllowTrending,
      min_corroboration: minCorr,
      min_sources: minSrc,
      max_auto_live: maxAuto,
    });
    if (apiKeyRef.current !== activeKey) return;
    setPolicySaving(false);

    if (!res.ok) {
      if (res.unauthorized) {
        clearSession("Session rejected by news-api. Please sign in again.");
        return;
      }
      setPolicyError(res.message);
      return;
    }

    syncPolicyDraft(res.data.policy);
    setPolicyPreview(null);
    announce(
      `Publishing policy set to ${MODE_LABELS[res.data.policy.mode]} (${res.data.preview.total_live} live: ${res.data.preview.approved_live} approved + ${res.data.preview.auto_live} auto-published).`,
    );
    await loadEvents(activeKey, filtersRef.current);
  };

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
    if (check.data.policy) {
      syncPolicyDraft(check.data.policy);
    }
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
    successLabel: string | ((updated: AdminDevelopingEventItem) => string),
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

    announce(
      typeof successLabel === "function" ? successLabel(res.data) : successLabel,
    );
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

        {/* Publishing Policy Bar */}
        <section
          aria-label="Publishing policy"
          className="rounded-none border border-[var(--border-rule)] border-t-2 border-t-[var(--brand-forest)] bg-[var(--bg-surface)] p-4 space-y-3"
        >
          <form onSubmit={handleApplyPolicy} className="space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-3">
              <fieldset className="space-y-1.5">
                <legend className="text-xs font-bold uppercase tracking-[0.04em] text-[var(--ink-secondary)]">
                  Publishing Mode
                </legend>
                <div className="flex flex-wrap items-center gap-2">
                  {(
                    [
                      {
                        value: "manual",
                        label: "Manual Gate",
                        hint: "Approved only",
                      },
                      {
                        value: "autopilot",
                        label: "Autopilot",
                        hint: "Rules + top-N cap",
                      },
                      {
                        value: "open",
                        label: "Open All",
                        hint: "All non-retired pass",
                      },
                    ] as const
                  ).map((opt) => {
                    const selected = draftMode === opt.value;
                    return (
                      <label
                        key={opt.value}
                        className={`inline-flex items-center gap-2 rounded-[var(--radius-sm)] border px-3 py-1.5 text-xs font-bold cursor-pointer transition-colors has-[:focus-visible]:outline-2 has-[:focus-visible]:outline-offset-2 has-[:focus-visible]:outline-[var(--brand-forest)] ${
                          selected
                            ? "border-[var(--brand-forest)] bg-[var(--brand-forest)] text-[var(--rail-ink-primary)]"
                            : "border-[var(--border-rule)] bg-[var(--bg-canvas)] text-[var(--ink-primary)] hover:border-[var(--brand-forest)]"
                        }`}
                      >
                        <input
                          type="radio"
                          name="publishing_mode"
                          value={opt.value}
                          checked={selected}
                          onChange={() => setDraftMode(opt.value)}
                          className="sr-only"
                        />
                        <span>{opt.label}</span>
                        <span
                          className={`font-mono text-[10px] font-normal ${
                            selected
                              ? "text-[var(--rail-ink-secondary)]"
                              : "text-[var(--ink-secondary)]"
                          }`}
                        >
                          {opt.hint}
                        </span>
                      </label>
                    );
                  })}
                </div>
              </fieldset>

              <div className="flex flex-wrap items-center gap-2 text-xs">
                <span className="rounded-[var(--radius-xs)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2.5 py-1 font-mono text-[11px] font-semibold text-[var(--ink-primary)]">
                  Active: {MODE_LABELS[savedPolicy.mode]}
                  {counts.auto_live > 0 ? ` · ${counts.auto_live} auto-live` : ""}
                </span>

                {draftMode === "autopilot" && !draftAllowCrisis && !draftAllowTrending && (
              <p
                role="alert"
                className="rounded-[var(--radius-sm)] border border-[var(--alert-hazard)]/40 bg-[var(--alert-hazard-tint)] px-3 py-1.5 text-xs font-medium text-[var(--alert-hazard-ink)]"
              >
                No tiers selected — Autopilot will auto-publish 0 events.
              </p>
            )}

            {policyDirty && (
                  <button
                    type="button"
                    disabled={policySaving}
                    onClick={() => {
                      syncPolicyDraft(savedPolicy);
                      setPolicyPreview(null);
                      setPolicyError(null);
                    }}
                    className="rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-surface)] px-3 py-1.5 font-bold text-[var(--ink-secondary)] hover:text-[var(--ink-primary)] cursor-pointer"
                  >
                    Reset
                  </button>
                )}

                <button
                  type="submit"
                  disabled={policySaving || !policyDirty}
                  className="rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-3.5 py-1.5 font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] disabled:opacity-45 cursor-pointer"
                >
                  {policySaving ? "Applying..." : "Apply Policy"}
                </button>
              </div>
            </div>

            {draftMode === "autopilot" && (
              <div className="flex flex-wrap items-end gap-4 border-t border-[var(--border-subtle)] pt-3">
                <fieldset className="space-y-1">
                  <legend className="text-[11px] font-bold uppercase tracking-[0.04em] text-[var(--ink-secondary)]">
                    Auto-pass Tiers
                  </legend>
                  <div className="flex items-center gap-3 min-h-9">
                    <label className="inline-flex items-center gap-1.5 text-xs font-semibold text-[var(--ink-primary)] cursor-pointer">
                      <input
                        type="checkbox"
                        checked={draftAllowCrisis}
                        onChange={(e) => setDraftAllowCrisis(e.target.checked)}
                        className="accent-[var(--brand-forest)]"
                      />
                      <span>Crisis</span>
                    </label>
                    <label className="inline-flex items-center gap-1.5 text-xs font-semibold text-[var(--ink-primary)] cursor-pointer">
                      <input
                        type="checkbox"
                        checked={draftAllowTrending}
                        onChange={(e) => setDraftAllowTrending(e.target.checked)}
                        className="accent-[var(--brand-forest)]"
                      />
                      <span>Trending</span>
                    </label>
                  </div>
                </fieldset>

                <div className="space-y-1">
                  <label
                    htmlFor="policy-min-corr"
                    className="block text-[11px] font-bold uppercase tracking-[0.04em] text-[var(--ink-secondary)]"
                  >
                    Min Corroboration
                  </label>
                  <input
                    id="policy-min-corr"
                    type="number"
                    min={0}
                    max={100}
                    step="any"
                    value={draftMinCorr}
                    onChange={(e) => setDraftMinCorr(e.target.value)}
                    className="h-9 w-24 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2 font-mono text-sm tabular-nums text-[var(--ink-primary)]"
                  />
                </div>

                <div className="space-y-1">
                  <label
                    htmlFor="policy-min-sources"
                    className="block text-[11px] font-bold uppercase tracking-[0.04em] text-[var(--ink-secondary)]"
                  >
                    Min Sources
                  </label>
                  <input
                    id="policy-min-sources"
                    type="number"
                    min={1}
                    max={50}
                    step={1}
                    value={draftMinSources}
                    onChange={(e) => setDraftMinSources(e.target.value)}
                    className="h-9 w-20 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2 font-mono text-sm tabular-nums text-[var(--ink-primary)]"
                  />
                </div>

                <div className="space-y-1">
                  <label
                    htmlFor="policy-max-auto"
                    className="block text-[11px] font-bold uppercase tracking-[0.04em] text-[var(--ink-secondary)]"
                  >
                    Max Auto-Live
                  </label>
                  <input
                    id="policy-max-auto"
                    type="number"
                    min={1}
                    max={50}
                    step={1}
                    value={draftMaxAutoLive}
                    onChange={(e) => setDraftMaxAutoLive(e.target.value)}
                    className="h-9 w-20 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-2 font-mono text-sm tabular-nums text-[var(--ink-primary)]"
                  />
                </div>
              </div>
            )}

            {draftMode === "autopilot" && !draftAllowCrisis && !draftAllowTrending && (
              <p
                role="alert"
                className="rounded-[var(--radius-sm)] border border-[var(--alert-hazard)]/40 bg-[var(--alert-hazard-tint)] px-3 py-1.5 text-xs font-medium text-[var(--alert-hazard-ink)]"
              >
                No tiers selected — Autopilot will auto-publish 0 events.
              </p>
            )}

            {policyDirty && (
              <p className="font-mono text-[11px] text-[var(--ink-secondary)]">
                {policyPreviewLoading
                  ? "Previewing impact..."
                  : policyPreview
                    ? `Preview: ${policyPreview.total_live} live (${policyPreview.approved_live} approved + ${policyPreview.auto_live} auto-published) · ${policyPreview.pending} pending`
                    : "Adjust rules to preview impact."}
              </p>
            )}

            {policyError && (
              <p
                role="alert"
                className="rounded-[var(--radius-sm)] border border-[var(--alert-hazard)]/40 bg-[var(--alert-hazard-tint)] px-3 py-1.5 text-xs font-medium text-[var(--alert-hazard-ink)]"
              >
                {policyError}
              </p>
            )}
          </form>
        </section>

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
              const isRetiredItem =
                ev.is_force_retired ||
                ev.status === "resolved" ||
                ev.status === "archived";
              const isAutoLiveItem =
                ev.is_effective_live && !ev.is_approved && !isRetiredItem;
              const isApprovedLiveItem =
                ev.is_approved && !isRetiredItem;
              const isPendingTabItem =
                !ev.is_effective_live && !ev.is_approved && !isRetiredItem;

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
                            : isAutoLiveItem
                              ? "border-[var(--scope-national)]/40 bg-[var(--scope-national-tint)] text-[var(--scope-national-ink)]"
                              : "border-[var(--border-rule)] bg-[var(--bg-surface-subtle)] text-[var(--ink-secondary)]"
                        }`}
                      >
                        {ev.is_force_retired
                          ? "Force Retired"
                          : ev.is_approved
                            ? "Approved"
                            : isAutoLiveItem
                              ? ev.live_reason === "open"
                                ? "Auto-Live (Open)"
                                : "Auto-Live (Autopilot)"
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

                      {isAutoLiveItem && (
                        <>
                          <button
                            type="button"
                            disabled={isBusy}
                            onClick={() =>
                              void handleMutate(
                                ev,
                                { is_approved: true },
                                `Locked "${cleanDisplayText(ev.title_en)}" as manually approved.`,
                              )
                            }
                            className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] bg-[var(--brand-forest)] px-3 py-2 text-xs font-bold text-[var(--rail-ink-primary)] hover:bg-[var(--brand-forest-accent)] disabled:opacity-60 cursor-pointer"
                          >
                            <Check className="h-3.5 w-3.5" aria-hidden="true" />
                            <span>Lock Approved</span>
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

                      {isApprovedLiveItem && (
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
                                (updated) =>
                                  updated.is_effective_live
                                    ? `Approval lock removed — still live under ${MODE_LABELS[savedPolicy.mode]}.`
                                    : `Unpublished "${cleanDisplayText(ev.title_en)}" back to pending.`,
                              )
                            }
                            className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-3 py-2 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] disabled:opacity-60 cursor-pointer"
                          >
                            <RotateCcw className="h-3.5 w-3.5" aria-hidden="true" />
                            <span>
                              {savedPolicy.mode !== "manual"
                                ? "Remove Approval"
                                : "Unpublish"}
                            </span>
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
                                (updated) =>
                                  updated.is_effective_live
                                    ? `Approval lock removed — still live under ${MODE_LABELS[savedPolicy.mode]}.`
                                    : `Moved "${cleanDisplayText(ev.title_en)}" back to pending review.`,
                              )
                            }
                            className="inline-flex items-center gap-1.5 rounded-[var(--radius-sm)] border border-[var(--border-rule)] bg-[var(--bg-canvas)] px-3 py-2 text-xs font-bold text-[var(--ink-primary)] hover:border-[var(--brand-forest)] disabled:opacity-60 cursor-pointer"
                          >
                            <RotateCcw className="h-3.5 w-3.5" aria-hidden="true" />
                            <span>Move to Pending</span>
                          </button>

                          {!ev.is_force_retired &&
                            (ev.is_approved || savedPolicy.mode === "open") && (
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

                    {ev.is_effective_live && (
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
