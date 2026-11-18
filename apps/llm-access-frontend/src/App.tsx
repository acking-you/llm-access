import {
  ArrowDown,
  ArrowUp,
  Ban,
  Bot,
  CheckCircle2,
  ChevronDown,
  Clock,
  Database,
  Eye,
  EyeOff,
  FileText,
  KeyRound,
  Layers,
  ListChecks,
  LoaderCircle,
  Monitor,
  Moon,
  Pause,
  Pencil,
  Play,
  Plus,
  RefreshCw,
  RotateCcw,
  Save,
  Search,
  Settings2,
  ShieldAlert,
  ShieldCheck,
  ShieldX,
  Sparkles,
  Sun,
  Tag,
  Trash2,
  Upload,
  User,
  X,
  XCircle,
  Zap,
} from "lucide-react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { ReactNode } from "react";
import { api } from "./api";
import { useTheme } from "./theme";
import type { Theme, ThemeOrigin } from "./theme";
import type {
  ExtractedKeyword,
  KeywordCandidate,
  ModelProfile,
  ModelProfileInput,
  ModerationAllowlistKeywordsPage,
  ModerationCategory,
  ModerationGateStats,
  ModerationKeywordsPage,
  ReviewedSession,
  ReviewedSessionsPage,
  ReviewEvent,
  ReviewItemBase,
  ReviewItem,
  ReviewItemSummary,
  ReviewLoopState,
  ReviewPrompt,
  ReviewRun,
  SessionGroup,
  SessionGroupsPage,
} from "./types";

// ---------------------------------------------------------------------------
// Small async-action state machine: every mutating control reports its own
// idle -> pending -> success/error instead of freezing the whole page.
// ---------------------------------------------------------------------------

type Phase = "idle" | "pending" | "success" | "error";

function useAction() {
  const [phase, setPhase] = useState<Phase>("idle");
  const mounted = useRef(true);
  useEffect(() => {
    mounted.current = true;
    return () => void (mounted.current = false);
  }, []);
  const run = useCallback(
    async (fn: () => Promise<void>, opts?: { onError?: (m: string) => void }) => {
      if (!mounted.current) return;
      setPhase("pending");
      try {
        await fn();
        if (!mounted.current) return;
        setPhase("success");
        window.setTimeout(() => mounted.current && setPhase((p) => (p === "success" ? "idle" : p)), 1600);
      } catch (err) {
        if (!mounted.current) return;
        setPhase("error");
        opts?.onError?.(String(err));
        window.setTimeout(() => mounted.current && setPhase((p) => (p === "error" ? "idle" : p)), 2600);
      }
    },
    [],
  );
  return { phase, run };
}

type Toast = { id: number; text: string; tone: "info" | "ok" | "error" };

// ---------------------------------------------------------------------------

export function App() {
  const [loop, setLoop] = useState<ReviewLoopState | null>(null);
  const [profiles, setProfiles] = useState<ModelProfile[]>([]);
  const [runs, setRuns] = useState<ReviewRun[]>([]);
  const [focusedRunId, setFocusedRunId] = useState<string | null>(null);
  const [loadedRunId, setLoadedRunId] = useState<string | null>(null);
  const [runItems, setRunItems] = useState<ReviewItemSummary[]>([]);
  const [runItemsLoading, setRunItemsLoading] = useState(false);
  const [events, setEvents] = useState<ReviewEvent[]>([]);
  const [inspect, setInspect] = useState<ReviewItemSummary | null>(null);
  const [drawer, setDrawer] = useState<null | "models" | "prompts">(null);
  const [showModeration, setShowModeration] = useState(false);
  const [modTab, setModTab] = useState<ModTab>("sessions");
  const [popover, setPopover] = useState<null | "loop" | "run">(null);
  const [error, setError] = useState<string | null>(null);
  const [toasts, setToasts] = useState<Toast[]>([]);
  const [theme, setTheme] = useTheme();

  const lastEventId = useRef(0);
  const runItemsSeq = useRef(0);
  const toastId = useRef(0);

  const activeProfile = useMemo(
    () =>
      profiles.find((p) => p.id === loop?.active_profile_id) ??
      profiles.find((p) => p.is_default) ??
      null,
    [loop?.active_profile_id, profiles],
  );

  // When no run is explicitly pinned, follow the live/most-recent run.
  const effectiveRunId =
    focusedRunId ?? loop?.current_run_id ?? loop?.last_run_id ?? runs[0]?.id ?? null;
  const following = focusedRunId === null;

  const pushToast = useCallback((text: string, tone: Toast["tone"] = "info") => {
    const id = ++toastId.current;
    setToasts((t) => [...t, { id, text, tone }]);
    window.setTimeout(() => setToasts((t) => t.filter((x) => x.id !== id)), 3400);
  }, []);

  const loadProfiles = useCallback(async () => setProfiles(await api.profiles()), []);
  const loadLoop = useCallback(async () => setLoop(await api.loop()), []);
  const loadRuns = useCallback(async () => setRuns(await api.runs()), []);

  const loadRunItems = useCallback(async (id: string) => {
    const seq = ++runItemsSeq.current;
    setRunItemsLoading(true);
    try {
      const items = await api.runItems(id);
      if (seq !== runItemsSeq.current) return;
      setLoadedRunId(id);
      setRunItems(items);
    } finally {
      if (seq === runItemsSeq.current) setRunItemsLoading(false);
    }
  }, []);

  const clearLoadedRun = useCallback(() => {
    runItemsSeq.current += 1;
    setLoadedRunId(null);
    setRunItems([]);
    setRunItemsLoading(false);
    setInspect(null);
  }, []);

  const openRun = useCallback(
    async (id: string) => {
      setFocusedRunId(id);
      setInspect(null);
      await loadRunItems(id);
    },
    [loadRunItems],
  );

  const refresh = useCallback(async () => {
    try {
      setError(null);
      await Promise.all([loadLoop(), loadProfiles(), loadRuns()]);
    } catch (err) {
      setError(String(err));
    }
  }, [loadLoop, loadProfiles, loadRuns]);

  // initial load
  useEffect(() => void refresh(), [refresh]);

  // Reset the event feed whenever the focused/live run changes.
  useEffect(() => {
    if (!effectiveRunId) {
      setEvents([]);
      return;
    }
    lastEventId.current = 0;
    setEvents([]);
  }, [effectiveRunId]);

  // Steady poll: only lightweight home-state data by default.
  useEffect(() => {
    let running = false;
    const id = window.setInterval(() => {
      if (running) return;
      running = true;
      Promise.all([loadLoop(), loadRuns()])
        .catch((err) => setError(String(err)))
        .finally(() => void (running = false));
    }, 2500);
    return () => window.clearInterval(id);
  }, [loadLoop, loadRuns]);

  // Once a run is explicitly opened, keep its lightweight summaries fresh.
  useEffect(() => {
    if (!loadedRunId) return;
    let running = false;
    const id = window.setInterval(() => {
      if (running) return;
      running = true;
      loadRunItems(loadedRunId)
        .catch((err) => setError(String(err)))
        .finally(() => void (running = false));
    }, 2500);
    return () => window.clearInterval(id);
  }, [loadRunItems, loadedRunId]);

  // incremental event feed for the focused run
  useEffect(() => {
    if (!effectiveRunId) return;
    let cancelled = false;
    let running = false;
    const tick = async () => {
      if (running) return;
      running = true;
      try {
        const next = await api.events(effectiveRunId, lastEventId.current);
        if (cancelled || !next.length) return;
        lastEventId.current = next[next.length - 1].id;
        setEvents((cur) => [...cur, ...next].slice(-150));
      } finally {
        running = false;
      }
    };
    const id = window.setInterval(() => tick().catch((err) => setError(String(err))), 1500);
    tick().catch((err) => setError(String(err)));
    return () => {
      cancelled = true;
      window.clearInterval(id);
    };
  }, [effectiveRunId]);

  // Keep the open inspector item in sync with the freshest run-item summary.
  useEffect(() => {
    setInspect((cur) => (cur ? runItems.find((i) => i.id === cur.id) ?? cur : cur));
  }, [runItems]);

  const stageRun = useMemo(
    () => runs.find((run) => run.id === effectiveRunId) ?? null,
    [effectiveRunId, runs],
  );
  const stageItemsLoaded = loadedRunId !== null && loadedRunId === effectiveRunId;
  const stageItemsLoading = stageItemsLoaded && runItemsLoading;
  const stageItems = stageItemsLoaded ? runItems : [];

  const onImport = useCallback(
    async (item: ReviewItemSummary, candidates: KeywordCandidate[]) => {
      const updated = await api.importKeywords(item.id, candidates);
      await loadRunItems(item.run_id);
      const n = Array.isArray(updated.inserted_keywords) ? updated.inserted_keywords.length : 0;
      pushToast(updated.action_summary || `Imported ${n} keyword(s)`, "ok");
    },
    [loadRunItems, pushToast],
  );

  const onRollback = useCallback(
    async (item: ReviewItemSummary) => {
      await api.rollbackItem(item.id);
      await loadRunItems(item.run_id);
      pushToast("Action rolled back", "ok");
    },
    [loadRunItems, pushToast],
  );

  return (
    <div className="cockpit">
      <CommandBar
        loop={loop}
        profiles={profiles}
        activeProfile={activeProfile}
        popover={popover}
        setPopover={setPopover}
        theme={theme}
        setTheme={setTheme}
        moderationActive={showModeration}
        onToggleModeration={() => setShowModeration((v) => !v)}
        onOpenModels={() => setDrawer("models")}
        onOpenSessions={() => {
          setModTab("sessions");
          setShowModeration(true);
        }}
        onOpenPrompts={() => setDrawer("prompts")}
        onRefresh={refresh}
        onStartLoop={async (patch) => {
          setLoop(await api.startLoop(patch));
          await loadRuns();
          pushToast("Review loop started", "ok");
        }}
        onStopLoop={async () => {
          setLoop(await api.stopLoop());
          pushToast("Review loop stopped", "info");
        }}
        onSaveLoop={async (patch) => {
          setLoop(await api.patchLoop(patch));
          pushToast("Loop settings saved", "ok");
        }}
        onRunOnce={async () => {
          const result = await api.runLoopOnce();
          await Promise.all([loadLoop(), loadRuns()]);
          if (result.run) await openRun(result.run.id);
          pushToast(result.run ? "Loop tick dispatched" : "No actionable hits right now", "info");
        }}
        onStartRun={async (req) => {
          const run = await api.startRun(req);
          await Promise.all([loadLoop(), loadRuns()]);
          await openRun(run.id);
          pushToast("Review run started", "ok");
        }}
        onError={setError}
      />

      {showModeration ? (
        <ModerationView
          tab={modTab}
          setTab={setModTab}
          profiles={profiles}
          pushToast={pushToast}
          onError={setError}
        />
      ) : (
        <div className="hero">
          {error && (
            <div className="errorline">
              <ShieldX size={15} />
              <span>{error}</span>
              <span className="spacer" />
              <button className="icon-btn ghost" onClick={() => setError(null)} title="Dismiss">
                <X size={14} />
              </button>
            </div>
          )}

          <RunStage
            run={stageRun}
            items={stageItems}
            itemsLoaded={stageItemsLoaded}
            itemsLoading={stageItemsLoading}
            selectedItem={inspect}
            following={following}
            onLoadItems={() => {
              if (!effectiveRunId) return Promise.resolve();
              return openRun(effectiveRunId);
            }}
            onOpenItem={setInspect}
            onCancel={async () => {
              if (!stageRun) return;
              await api.cancelRun(stageRun.id);
              await Promise.all([loadLoop(), loadRuns()]);
              if (loadedRunId === stageRun.id) {
                await loadRunItems(stageRun.id);
              }
            }}
            onError={setError}
          />

          <TimelineRail
            events={events.filter((e) => e.run_id === effectiveRunId)}
            runs={runs}
            focusedRunId={effectiveRunId}
            following={following}
            loopCurrentRunId={loop?.current_run_id ?? null}
            onPick={(id) => void openRun(id).catch((err) => setError(String(err)))}
            onFollow={() => {
              setFocusedRunId(null);
              clearLoadedRun();
            }}
          />
        </div>
      )}

      {inspect && (
        <InspectorSheet
          item={inspect}
          onClose={() => setInspect(null)}
          onRollback={onRollback}
          onImport={onImport}
          pushToast={pushToast}
        />
      )}

      {drawer === "models" && (
        <ModelsDrawer
          profiles={profiles}
          loop={loop}
          reload={refresh}
          pushToast={pushToast}
          onClose={() => setDrawer(null)}
        />
      )}
      {drawer === "prompts" && (
        <PromptsDrawer onClose={() => setDrawer(null)} pushToast={pushToast} />
      )}

      <Toasts toasts={toasts} />
    </div>
  );
}

// ---------------------------------------------------------------------------
// Command bar
// ---------------------------------------------------------------------------

type RunReq = {
  model_profile_id: number | null;
  status: string;
  search: string;
  limit: number;
  dry_run: boolean;
  rerun_reviewed: boolean;
};

function CommandBar({
  loop,
  profiles,
  activeProfile,
  popover,
  setPopover,
  theme,
  setTheme,
  moderationActive,
  onToggleModeration,
  onOpenModels,
  onOpenSessions,
  onOpenPrompts,
  onRefresh,
  onStartLoop,
  onStopLoop,
  onSaveLoop,
  onRunOnce,
  onStartRun,
  onError,
}: {
  loop: ReviewLoopState | null;
  profiles: ModelProfile[];
  activeProfile: ModelProfile | null;
  popover: null | "loop" | "run";
  setPopover: (p: null | "loop" | "run") => void;
  theme: Theme;
  setTheme: (t: Theme) => void;
  moderationActive: boolean;
  onToggleModeration: () => void;
  onOpenModels: () => void;
  onOpenSessions: () => void;
  onOpenPrompts: () => void;
  onRefresh: () => Promise<void>;
  onStartLoop: (patch: LoopDraft) => Promise<void>;
  onStopLoop: () => Promise<void>;
  onSaveLoop: (patch: LoopDraft) => Promise<void>;
  onRunOnce: () => Promise<void>;
  onStartRun: (req: RunReq) => Promise<void>;
  onError: (m: string) => void;
}) {
  const running = !!loop?.enabled;
  const startA = useAction();
  const stopA = useAction();
  const onceA = useAction();

  const [loopDraft, setLoopDraft] = useState<LoopDraft>({
    interval_seconds: 60,
    batch_limit: 20,
    active_profile_id: null,
  });
  useEffect(() => {
    if (!loop) return;
    setLoopDraft({
      interval_seconds: loop.interval_seconds,
      batch_limit: loop.batch_limit,
      active_profile_id: loop.active_profile_id,
    });
  }, [loop?.interval_seconds, loop?.batch_limit, loop?.active_profile_id]);

  return (
    <header className="commandbar">
      <div className="brand">
        <Bot size={20} className="spark" />
        <span>AI Review</span>
      </div>

      <button
        className={running ? "statepill on" : "statepill"}
        onClick={() => setPopover(popover === "loop" ? null : "loop")}
        title="Loop settings"
      >
        <span className="dot" />
        <b>{running ? "Loop running" : "Loop idle"}</b>
        {loop && (
          <small>
            · every {loop.interval_seconds}s · batch {loop.batch_limit}
          </small>
        )}
      </button>

      <button className="modelchip" onClick={onOpenModels} title="Model profiles">
        <Zap size={13} />
        {activeProfile ? (
          <span>
            <b>{activeProfile.name}</b> · {activeProfile.model}
          </span>
        ) : (
          <span>no active profile</span>
        )}
      </button>

      <span className="spacer" />

      <div className="bar-actions">
        {running ? (
          <ActionButton
            phase={stopA.phase}
            className="ghost"
            icon={<Pause size={15} />}
            label="Stop"
            pendingLabel="Stopping…"
            successLabel="Stopped"
            onClick={() => stopA.run(onStopLoop, { onError })}
          />
        ) : (
          <ActionButton
            phase={startA.phase}
            className="primary"
            icon={<Play size={15} />}
            label="Start loop"
            pendingLabel="Starting…"
            successLabel="Running"
            onClick={() => startA.run(() => onStartLoop(loopDraft), { onError })}
          />
        )}

        <ActionButton
          phase={onceA.phase}
          icon={<Zap size={15} />}
          label="Run once"
          pendingLabel="Dispatching…"
          successLabel="Dispatched"
          onClick={() => onceA.run(onRunOnce, { onError })}
        />

        <div className="pop-anchor">
          <button onClick={() => setPopover(popover === "run" ? null : "run")}>
            <Play size={14} /> Run…
            <ChevronDown size={13} />
          </button>
          {popover === "run" && (
            <>
              <div className="pop-backdrop" onClick={() => setPopover(null)} />
              <RunPopover
                profiles={profiles}
                onSubmit={async (req) => {
                  setPopover(null);
                  await onStartRun(req);
                }}
                onError={onError}
              />
            </>
          )}
        </div>

        <button
          className={moderationActive ? "primary" : ""}
          onClick={onToggleModeration}
          title="Moderation — keywords, categories, AI extraction"
        >
          <ShieldAlert size={15} /> Moderation
        </button>
        <button className="icon-btn" onClick={onOpenPrompts} title="Prompts">
          <FileText size={16} />
        </button>
        <button className="icon-btn" onClick={onOpenModels} title="Model profiles">
          <Settings2 size={16} />
        </button>
        <button className="icon-btn" onClick={onOpenSessions} title="Banned sessions">
          <Database size={16} />
        </button>
        <ThemeToggle theme={theme} setTheme={setTheme} />
        <button className="icon-btn" onClick={() => void onRefresh()} title="Refresh">
          <RefreshCw size={15} />
        </button>

        {popover === "loop" && (
          <>
            <div className="pop-backdrop" onClick={() => setPopover(null)} />
            <LoopPopover
              draft={loopDraft}
              setDraft={setLoopDraft}
              profiles={profiles}
              onSave={async () => {
                await onSaveLoop(loopDraft);
                setPopover(null);
              }}
              onError={onError}
            />
          </>
        )}
      </div>
    </header>
  );
}

function ThemeToggle({ theme, setTheme }: { theme: Theme; setTheme: (t: Theme, origin?: ThemeOrigin) => void }) {
  return (
    <div className="seg" role="group" aria-label="Theme">
      <button className={theme === "system" ? "on" : ""} onClick={(event) => setTheme("system", event)} title="System theme">
        <Monitor size={14} />
      </button>
      <button className={theme === "light" ? "on" : ""} onClick={(event) => setTheme("light", event)} title="Light theme">
        <Sun size={14} />
      </button>
      <button className={theme === "dark" ? "on" : ""} onClick={(event) => setTheme("dark", event)} title="Dark theme">
        <Moon size={14} />
      </button>
    </div>
  );
}

type LoopDraft = { interval_seconds: number; batch_limit: number; active_profile_id: number | null };

function LoopPopover({
  draft,
  setDraft,
  profiles,
  onSave,
  onError,
}: {
  draft: LoopDraft;
  setDraft: (d: LoopDraft) => void;
  profiles: ModelProfile[];
  onSave: () => Promise<void>;
  onError: (m: string) => void;
}) {
  const save = useAction();
  return (
    <div className="popover">
      <h4>Loop cadence</h4>
      <label className="eyebrow">
        Active profile
        <select
          value={draft.active_profile_id ?? ""}
          onChange={(e) =>
            setDraft({ ...draft, active_profile_id: e.target.value ? Number(e.target.value) : null })
          }
        >
          <option value="">Default active profile</option>
          {profiles.map((p) => (
            <option key={p.id} value={p.id}>
              {p.name} · {p.model}
            </option>
          ))}
        </select>
      </label>
      <div className="form-grid">
        <label>
          Interval (s)
          <input
            type="number"
            min={5}
            max={3600}
            value={draft.interval_seconds}
            onChange={(e) => setDraft({ ...draft, interval_seconds: Number(e.target.value) })}
          />
        </label>
        <label>
          Batch limit
          <input
            type="number"
            min={1}
            max={200}
            value={draft.batch_limit}
            onChange={(e) => setDraft({ ...draft, batch_limit: Number(e.target.value) })}
          />
        </label>
      </div>
      <ActionButton
        phase={save.phase}
        className="primary"
        icon={<Save size={15} />}
        label="Save cadence"
        pendingLabel="Saving…"
        successLabel="Saved"
        onClick={() => save.run(onSave, { onError })}
      />
    </div>
  );
}

function RunPopover({
  profiles,
  onSubmit,
  onError,
}: {
  profiles: ModelProfile[];
  onSubmit: (req: RunReq) => Promise<void>;
  onError: (m: string) => void;
}) {
  const [modelId, setModelId] = useState<number | null>(null);
  const [limit, setLimit] = useState(20);
  const [search, setSearch] = useState("");
  const [rerun, setRerun] = useState(false);
  const go = useAction();
  return (
    <div className="popover">
      <h4>One-off review run</h4>
      <label className="eyebrow">
        Model
        <select value={modelId ?? ""} onChange={(e) => setModelId(e.target.value ? Number(e.target.value) : null)}>
          <option value="">Default active profile</option>
          {profiles.map((p) => (
            <option key={p.id} value={p.id}>
              {p.name} · {p.model}
            </option>
          ))}
        </select>
      </label>
      <div className="form-grid">
        <label>
          Limit
          <input type="number" min={1} max={200} value={limit} onChange={(e) => setLimit(Number(e.target.value))} />
        </label>
        <label className="check" style={{ alignSelf: "end" }}>
          <input type="checkbox" checked={rerun} onChange={(e) => setRerun(e.target.checked)} />
          Re-review done
        </label>
        <label className="wide">
          Search
          <input value={search} onChange={(e) => setSearch(e.target.value)} placeholder="optional banned-session filter" />
        </label>
      </div>
      <ActionButton
        phase={go.phase}
        className="primary"
        icon={<Play size={15} />}
        label="Start run"
        pendingLabel="Starting…"
        successLabel="Started"
        onClick={() =>
          go.run(
            () =>
              onSubmit({
                model_profile_id: modelId,
                status: "banned",
                search,
                limit,
                dry_run: false,
                rerun_reviewed: rerun,
              }),
            { onError },
          )
        }
      />
    </div>
  );
}

// ---------------------------------------------------------------------------
// Run stage (hero left)
// ---------------------------------------------------------------------------

function RunStage({
  run,
  items,
  itemsLoaded,
  itemsLoading,
  selectedItem,
  following,
  onLoadItems,
  onOpenItem,
  onCancel,
  onError,
}: {
  run: ReviewRun | null;
  items: ReviewItemSummary[];
  itemsLoaded: boolean;
  itemsLoading: boolean;
  selectedItem: ReviewItemSummary | null;
  following: boolean;
  onLoadItems: () => Promise<void>;
  onOpenItem: (item: ReviewItemSummary) => void;
  onCancel: () => Promise<void>;
  onError: (m: string) => void;
}) {
  const cancel = useAction();
  const load = useAction();

  if (!run) {
    return (
      <section className="panel stage">
        <div className="stage-head">
          <span className="eyebrow">Live run</span>
        </div>
        <Empty icon={<Sparkles size={22} />} label="No run yet — start the loop or dispatch a one-off run." />
      </section>
    );
  }

  const r = run;
  const total = Math.max(r.total_sessions, r.reviewed_sessions);
  const pct = total ? Math.round((r.reviewed_sessions / total) * 100) : r.status === "completed" ? 100 : 0;

  return (
    <section className="panel stage">
      <div className="stage-head">
        <div className="stage-title">
          <div className="runid">
            <span className="eyebrow">{following ? "Live run" : "Run"}</span>
            <RunStatus status={r.status} />
            <span className="mono">{r.id.slice(0, 8)}</span>
          </div>
          <div className="row">
            <span className="mono" style={{ color: "var(--faint)" }}>
              {r.started_at_ms ? ago(r.started_at_ms) : "queued"}
            </span>
            {r.status === "running" && (
              <ActionButton
                phase={cancel.phase}
                className="ghost"
                icon={<Pause size={14} />}
                label="Cancel"
                pendingLabel="Cancelling…"
                successLabel="Cancelled"
                onClick={() => cancel.run(onCancel, { onError })}
              />
            )}
          </div>
        </div>
        <div className="progress">
          <i style={{ width: `${pct}%` }} />
        </div>
      </div>

      <div className="stat-strip">
        <StatCell label="Unbanned" value={r.unbanned_sessions} tone="unban" />
        <StatCell label="Kept" value={r.kept_banned_sessions} tone="keep" />
        <StatCell label="Failed" value={r.failure_count} tone="fail" />
        <StatCell label="Total" value={r.total_sessions} />
      </div>

      <div className="stream">
        {!itemsLoaded ? (
          <Empty
            icon={<ListChecks size={20} />}
            label="Run summary loaded. Click below to fetch item summaries only when you need them."
          >
            <ActionButton
              phase={load.phase}
              className="ghost"
              icon={<ArrowDown size={14} />}
              label="Load item summaries"
              pendingLabel="Loading…"
              successLabel="Loaded"
              onClick={() => load.run(onLoadItems, { onError })}
            />
          </Empty>
        ) : itemsLoading && items.length === 0 ? (
          <Skeleton lines={4} />
        ) : items.length === 0 ? (
          <Empty
            icon={<Clock size={20} />}
            label={r.status === "running" ? "Selecting sessions…" : "No items in this run."}
          />
        ) : (
          items.map((item) => (
            <ItemRow
              key={item.id}
              item={item}
              selected={selectedItem?.id === item.id}
              onClick={() => onOpenItem(item)}
            />
          ))
        )}
      </div>
    </section>
  );
}

function ItemRow({
  item,
  selected,
  onClick,
}: {
  item: ReviewItemSummary;
  selected: boolean;
  onClick: () => void;
}) {
  const phase = itemPhase(item);
  return (
    <button className={`item ${phase} ${selected ? "sel" : ""}`} onClick={onClick}>
      <div className="who">
        <div className="k mono">{item.hit_key}</div>
        <div className="sub">
          {item.matched_keyword || "—"} · {item.session_id || "derived session"}
        </div>
      </div>
      <DecisionBadge key={phase} item={item} />
    </button>
  );
}

function RunStatus({ status }: { status: string }) {
  if (status === "completed") return <CheckCircle2 size={15} style={{ color: "var(--unban)" }} />;
  if (status === "failed") return <XCircle size={15} style={{ color: "var(--fail)" }} />;
  if (status === "cancelled") return <Ban size={15} style={{ color: "var(--faint)" }} />;
  return <LoaderCircle size={15} className="spin" style={{ color: "var(--primary)" }} />;
}

// ---------------------------------------------------------------------------
// Decision badge (shared atom)
// ---------------------------------------------------------------------------

function DecisionBadge({ item, big }: { item: ReviewItemBase; big?: boolean }) {
  const phase = itemPhase(item);
  const rolled = Boolean(item.rolled_back_at_ms);
  const cls = `badge enter ${phase} ${rolled ? "rolled" : ""} ${big ? "big" : ""}`;
  const conf = typeof item.confidence === "number" ? item.confidence : null;

  let icon: ReactNode;
  let label: string;
  if (phase === "reviewing") {
    icon = <LoaderCircle size={13} className="spin" />;
    label = "Reviewing…";
  } else if (phase === "unban") {
    icon = <ShieldCheck size={13} />;
    label = rolled ? "Unbanned · rolled back" : "Unbanned";
  } else if (phase === "keep") {
    icon = <Ban size={13} />;
    label = rolled ? "Kept · rolled back" : "Kept banned";
  } else if (phase === "failed") {
    icon = <XCircle size={13} />;
    label = "Failed";
  } else {
    icon = <Clock size={13} />;
    label = item.item_status;
  }

  return (
    <span className={cls}>
      {icon}
      <span>{label}</span>
      {big && conf !== null && phase !== "failed" && phase !== "reviewing" && (
        <span className="confmeter">
          <i style={{ width: `${Math.round(conf * 100)}%` }} />
        </span>
      )}
    </span>
  );
}

// ---------------------------------------------------------------------------
// Timeline rail (hero right)
// ---------------------------------------------------------------------------

function TimelineRail({
  events,
  runs,
  focusedRunId,
  following,
  loopCurrentRunId,
  onPick,
  onFollow,
}: {
  events: ReviewEvent[];
  runs: ReviewRun[];
  focusedRunId: string | null;
  following: boolean;
  loopCurrentRunId: string | null;
  onPick: (id: string) => void;
  onFollow: () => void;
}) {
  const scroller = useRef<HTMLDivElement>(null);
  const ordered = [...events].reverse(); // newest first

  useEffect(() => {
    const el = scroller.current;
    if (el && el.scrollTop < 60) el.scrollTop = 0; // keep pinned to newest
  }, [events.length]);

  return (
    <section className="panel rail">
      <div className="timeline" ref={scroller}>
        <div className="panel-head" style={{ border: "none", padding: "0 0 8px" }}>
          <span className="eyebrow">Timeline</span>
          {!following && (
            <button className="ghost" style={{ minHeight: 28, padding: "3px 9px" }} onClick={onFollow}>
              <Zap size={12} /> Follow live
            </button>
          )}
        </div>
        {ordered.length === 0 ? (
          <Empty icon={<Clock size={20} />} label="No events yet." />
        ) : (
          ordered.map((e, idx) => <TimelineNode key={e.id} event={e} live={idx === 0} />)
        )}
      </div>

      <div className="history">
        {runs.slice(0, 14).map((run) => (
          <button
            key={run.id}
            className={run.id === focusedRunId ? "runchip on" : "runchip"}
            onClick={() => onPick(run.id)}
            title={`${run.status} · ${run.unbanned_sessions}u / ${run.kept_banned_sessions}k / ${run.failure_count}f`}
          >
            <span className={`rdot ${run.status}`} />
            <span className="mono">{run.id.slice(0, 6)}</span>
          </button>
        ))}
      </div>
    </section>
  );
}

function TimelineNode({ event, live }: { event: ReviewEvent; live: boolean }) {
  const decision = evStr(event.payload, "decision");
  const keyword = evStr(event.payload, "keyword");
  const confidence = evNum(event.payload, "confidence");
  const tone =
    decision === "unban" ? "unban" : decision === "keep_banned" ? "keep" : event.level;
  const isPending = event.event_type === "session_prompted";

  return (
    <div className={`node ${tone} ${live && isPending ? "live" : ""}`}>
      <span className="knob" />
      <span className="type">{prettyEvent(event.event_type)}</span>
      <span className="meta">{clockTime(event.created_at_ms)}</span>
      {event.message && <span className="msg">{event.message}</span>}
      {(keyword || decision || confidence !== null) && (
        <div className="chips">
          {keyword && <span className="chip">“{keyword}”</span>}
          {decision && <span className="chip">{decision === "unban" ? "unban" : "keep"}</span>}
          {confidence !== null && <span className="chip">{Math.round(confidence * 100)}%</span>}
        </div>
      )}
    </div>
  );
}

// ---------------------------------------------------------------------------
// Inspector sheet
// ---------------------------------------------------------------------------

function InspectorSheet({
  item,
  onClose,
  onRollback,
  onImport,
  pushToast,
}: {
  item: ReviewItemSummary;
  onClose: () => void;
  onRollback: (item: ReviewItemSummary) => Promise<void>;
  onImport: (item: ReviewItemSummary, candidates: KeywordCandidate[]) => Promise<void>;
  pushToast: (t: string, tone?: Toast["tone"]) => void;
}) {
  const rollback = useAction();
  const [detail, setDetail] = useState<ReviewItem | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detailError, setDetailError] = useState<string | null>(null);
  const [showReviewedContent, setShowReviewedContent] = useState(false);
  const [showPacketRaw, setShowPacketRaw] = useState(false);
  const [showModelPrompt, setShowModelPrompt] = useState(false);
  const canRollback = item.item_status === "action_applied" && !item.rolled_back_at_ms;

  const phase = itemPhase(item);
  const parsed = item.parsed_response as Partial<{
    reason: string;
    safe_review_summary: string;
    confidence: number;
  }> | null;
  const reason = item.error ?? parsed?.reason ?? item.action_summary ?? "No reason recorded.";
  const summary = parsed?.safe_review_summary ?? "";
  const confidence =
    typeof item.confidence === "number"
      ? item.confidence
      : typeof parsed?.confidence === "number"
        ? parsed.confidence
        : null;
  const matchedKeyword = item.matched_keyword;
  const matchedContext = item.matched_context;
  const categories = item.matched_categories;
  const reviewPacketMeta = summaryPacketReviewMeta(item);
  const phaseColor =
    phase === "unban"
      ? "var(--unban)"
      : phase === "keep"
        ? "var(--keep)"
        : phase === "failed"
          ? "var(--fail)"
          : "var(--pending)";
  const needsDetail = showReviewedContent || showPacketRaw || showModelPrompt;

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => e.key === "Escape" && onClose();
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [onClose]);

  useEffect(() => {
    setShowReviewedContent(false);
    setShowPacketRaw(false);
    setShowModelPrompt(false);
  }, [item.id]);

  useEffect(() => {
    setDetail(null);
    setDetailLoading(false);
    setDetailError(null);
  }, [item.id, item.updated_at_ms]);

  useEffect(() => {
    if (!needsDetail || detail) return;
    let live = true;
    setDetailLoading(true);
    api
      .item(item.id)
      .then((next) => {
        if (!live) return;
        setDetail(next);
        setDetailError(null);
      })
      .catch((err) => {
        if (!live) return;
        setDetailError(String(err));
      })
      .finally(() => {
        if (live) setDetailLoading(false);
      });
    return () => void (live = false);
  }, [detail, item.id, needsDetail]);

  const reviewText =
    pkStr(detail?.review_packet, "review_text") ||
    pkStr(detail?.review_packet, "normalized_request_text");

  return (
    <>
      <div className="scrim" onClick={onClose} />
      <div className="sheet" role="dialog" aria-modal="true">
        <div className="sheet-grip" />
        <div className="sheet-head">
          <div className="row">
            <DecisionBadge item={item} big />
            <span className="kw">{item.matched_keyword || item.hit_key}</span>
          </div>
          <button className="icon-btn ghost" onClick={onClose} title="Close (Esc)">
            <X size={16} />
          </button>
        </div>

        <div className="sheet-body">
          <div className={`verdict ${phase}`}>
            <span className="eyebrow">Why this decision</span>
            <p className="reason">{reason}</p>
            {summary && <p className="summary">{summary}</p>}
            {confidence !== null && (
              <div className="conf-row" style={{ color: phaseColor }}>
                <span className="eyebrow" style={{ color: "var(--faint)" }}>
                  Confidence
                </span>
                <div className="conf-bar">
                  <i style={{ width: `${Math.round(confidence * 100)}%` }} />
                </div>
                <b className="mono">{Math.round(confidence * 100)}%</b>
              </div>
            )}
            <dl className="dl">
              <dt>Hit</dt>
              <dd className="mono">{item.hit_key}</dd>
              <dt>Session</dt>
              <dd className="mono">{item.session_id || "derived"}</dd>
              {item.rollback_note && (
                <>
                  <dt>Rollback</dt>
                  <dd>{item.rollback_note}</dd>
                </>
              )}
            </dl>
            <div className="row">
              <ActionButton
                phase={rollback.phase}
                className="danger"
                icon={<RotateCcw size={14} />}
                label={item.rolled_back_at_ms ? "Rolled back" : "Roll back action"}
                pendingLabel="Rolling back…"
                successLabel="Rolled back"
                disabled={!canRollback}
                title={canRollback ? "Reverse the applied moderation action" : "Only applied, not-yet-rolled-back actions can be reversed"}
                onClick={() => {
                  if (!window.confirm("Reverse this applied moderation action on the live session?")) return;
                  rollback.run(() => onRollback(item), { onError: (m) => pushToast(m, "error") });
                }}
              />
            </div>
          </div>

          {(matchedKeyword || matchedContext) && (
            <div className="viz">
              <div className="viz-head">
                <span className="eyebrow">Keyword hit</span>
                {matchedKeyword && <span className="badge keep">{matchedKeyword}</span>}
              </div>
              <div className="viz-body hit-viewer">
                {categories.length > 0 && (
                  <div className="cats">
                    {categories.map((c) => (
                      <span key={c} className="cat">
                        {c}
                      </span>
                    ))}
                  </div>
                )}
                <p className="hit-context">
                  <Highlight text={matchedContext || matchedKeyword} term={matchedKeyword} />
                </p>
              </div>
            </div>
          )}

          {reviewText && (
            <div className="viz">
              <div className="viz-head">
                <span className="eyebrow">Reviewed content</span>
              </div>
              <div className="viz-body">
                {reviewPacketMeta && <PacketReviewMeta meta={reviewPacketMeta} />}
                <p className="review-text">
                  <Highlight text={reviewText} term={matchedKeyword} />
                </p>
              </div>
            </div>
          )}

          <KeywordCandidates item={item} onImport={onImport} pushToast={pushToast} />

          <details className="disc" onToggle={(e) => setShowReviewedContent(e.currentTarget.open)}>
            <summary>Reviewed content</summary>
            <div className="disc-stack">
              <div className="text">
                {reviewPacketMeta && <PacketReviewMeta meta={reviewPacketMeta} />}
                {detailLoading && !detail ? (
                  <Skeleton lines={5} />
                ) : detailError ? (
                  <p className="muted">{detailError}</p>
                ) : reviewText ? (
                  <p className="review-text">
                    <Highlight text={reviewText} term={matchedKeyword} />
                  </p>
                ) : (
                  <p className="muted">No extracted review text was captured for this item.</p>
                )}
              </div>
            </div>
          </details>
          <details className="disc" onToggle={(e) => setShowPacketRaw(e.currentTarget.open)}>
            <summary>Review packet (raw)</summary>
            {detailLoading && !detail ? (
              <Skeleton lines={5} />
            ) : detailError ? (
              <div className="text">
                <p className="muted">{detailError}</p>
              </div>
            ) : (
              <Json value={detail?.review_packet ?? null} />
            )}
          </details>
          <details className="disc" onToggle={(e) => setShowModelPrompt(e.currentTarget.open)}>
            <summary>Model &amp; prompt</summary>
            <div className="disc-stack">
              <Json title="Parsed response" value={item.parsed_response} />
              {detailLoading && !detail ? (
                <Skeleton lines={4} />
              ) : detailError ? (
                <div className="text">
                  <p className="muted">{detailError}</p>
                </div>
              ) : (
                <>
                  <Text title="Prompt" value={detail?.prompt ?? ""} />
                  <Text title="Raw response" value={detail?.raw_response ?? ""} />
                </>
              )}
            </div>
          </details>
        </div>
      </div>
    </>
  );
}

function KeywordCandidates({
  item,
  onImport,
  pushToast,
}: {
  item: ReviewItemSummary;
  onImport: (item: ReviewItemSummary, candidates: KeywordCandidate[]) => Promise<void>;
  pushToast: (t: string, tone?: Toast["tone"]) => void;
}) {
  const initial = useMemo(() => parseCandidates(item.suggested_keywords), [item.suggested_keywords]);
  const [draft, setDraft] = useState<KeywordCandidate[]>(initial);
  const imp = useAction();
  // Re-seed only when a different item opens, so live polling doesn't clobber edits.
  useEffect(() => setDraft(initial), [item.id]); // eslint-disable-line react-hooks/exhaustive-deps

  if (!initial.length) return null;
  const done = imp.phase === "success";

  return (
    <div className={`candidates ${done ? "done" : ""}`}>
      <div className="panel-head">
        <h2>Keyword candidates ({draft.length})</h2>
        <ActionButton
          phase={imp.phase}
          className="primary"
          icon={<Save size={14} />}
          label="Import"
          pendingLabel="Importing…"
          successLabel="Imported"
          onClick={() => {
            if (!window.confirm("Import these keywords into the live moderation blocklist?")) return;
            imp.run(() => onImport(item, draft), { onError: (m) => pushToast(m, "error") });
          }}
        />
      </div>
      <div className={imp.phase === "pending" ? "cand-locked" : ""}>
        {draft.map((c, i) => (
          <div className="cand-row" key={`${c.keyword}-${i}`}>
            <input
              value={c.keyword}
              onChange={(e) => setDraft(draft.map((x, j) => (j === i ? { ...x, keyword: e.target.value } : x)))}
            />
            <input
              value={c.categories.join(",")}
              placeholder="categories"
              onChange={(e) =>
                setDraft(
                  draft.map((x, j) =>
                    j === i
                      ? { ...x, categories: e.target.value.split(",").map((v) => v.trim()).filter(Boolean) }
                      : x,
                  ),
                )
              }
            />
            {c.rationale && <p className="why">{c.rationale}</p>}
          </div>
        ))}
      </div>
    </div>
  );
}

// ---------------------------------------------------------------------------
// Models drawer
// ---------------------------------------------------------------------------

type ApiKeySource = "environment" | "manual" | "none";

type ProfileDraft = Pick<
  ModelProfile,
  | "name"
  | "provider"
  | "base_url"
  | "model"
  | "api_key_env"
  | "temperature"
  | "max_tokens"
  | "timeout_ms"
  | "is_default"
  | "disabled"
> & {
  api_key_source: ApiKeySource;
  api_key: string;
  has_stored_api_key: boolean;
};

const defaultProfileDraft: ProfileDraft = {
  name: "local-antigravity",
  provider: "openai-compatible",
  base_url: "http://127.0.0.1:8045/v1",
  model: "gemini-3.8-flash-tiered",
  api_key_env: "ANTIGRAVITY_MANAGER_API_KEY",
  api_key_source: "environment",
  api_key: "",
  has_stored_api_key: false,
  temperature: 0,
  max_tokens: 4096,
  timeout_ms: 120000,
  is_default: false,
  disabled: false,
};

function ModelsDrawer({
  profiles,
  loop,
  reload,
  pushToast,
  onClose,
}: {
  profiles: ModelProfile[];
  loop: ReviewLoopState | null;
  reload: () => Promise<void>;
  pushToast: (t: string, tone?: Toast["tone"]) => void;
  onClose: () => void;
}) {
  const [draft, setDraft] = useState<ProfileDraft>(defaultProfileDraft);
  const [editingId, setEditingId] = useState<number | null>(null);
  const [modelList, setModelList] = useState<string[]>([]);
  const save = useAction();
  const probe = useAction();
  const activeId = loop?.active_profile_id ?? profiles.find((p) => p.is_default)?.id ?? null;

  const resetForm = () => {
    setDraft(defaultProfileDraft);
    setEditingId(null);
    setModelList([]);
  };

  return (
    <>
      <div className="scrim" onClick={onClose} />
      <aside className="drawer">
        <div className="drawer-head">
          <h2>{editingId ? "Edit profile" : "Model profiles"}</h2>
          <button className="icon-btn ghost" onClick={onClose} title="Close">
            <X size={16} />
          </button>
        </div>
        <div className="drawer-body">
          <ProfileForm value={draft} modelList={modelList} onChange={setDraft} />
          <div className="row">
            <ActionButton
              phase={save.phase}
              className="primary"
              icon={editingId ? <Save size={14} /> : <Plus size={14} />}
              label={editingId ? "Update" : "Create"}
              pendingLabel="Saving…"
              successLabel="Saved"
              onClick={() =>
                save.run(
                  async () => {
                    validateProfileCredentials(draft);
                    const payload = profilePayload(draft, editingId !== null);
                    if (editingId) await api.patchProfile(editingId, payload);
                    else await api.createProfile(payload);
                    resetForm();
                    await reload();
                    pushToast("Profile saved", "ok");
                  },
                  { onError: (m) => pushToast(m, "error") },
                )
              }
            />
            <ActionButton
              phase={probe.phase}
              icon={<RefreshCw size={14} />}
              label="Load models"
              pendingLabel="Probing…"
              successLabel="Loaded"
              onClick={() =>
                probe.run(
                  async () => {
                    validateProfileCredentials(draft);
                    const useStoredManualKey =
                      editingId !== null &&
                      draft.api_key_source === "manual" &&
                      draft.has_stored_api_key &&
                      !draft.api_key.trim();
                    const models = await api.probeModels({
                      model_profile_id: useStoredManualKey ? editingId : null,
                      provider: draft.provider,
                      base_url: draft.base_url,
                      api_key_env:
                        draft.api_key_source === "environment" ? draft.api_key_env.trim() : "",
                      api_key: draft.api_key_source === "manual" ? draft.api_key.trim() : null,
                    });
                    setModelList(models);
                    if (models[0] && !models.includes(draft.model)) setDraft({ ...draft, model: models[0] });
                  },
                  { onError: (m) => pushToast(m, "error") },
                )
              }
            />
            {editingId && (
              <button className="ghost" onClick={resetForm}>
                <X size={14} /> Cancel
              </button>
            )}
          </div>

          {profiles.map((p) => (
            <ProfileRow
              key={p.id}
              profile={p}
              active={p.id === activeId}
              onEdit={async () => {
                setEditingId(p.id);
                setDraft(profileToDraft(p));
                try {
                  setModelList(await api.providerModels(p.id));
                } catch {
                  setModelList([]);
                }
              }}
              onActivate={async () => {
                await api.patchProfile(p.id, { disabled: false, is_default: true });
                await api.patchLoop({ active_profile_id: p.id });
                await reload();
                pushToast(`Activated ${p.name}`, "ok");
              }}
              onTest={async () => {
                const res = await api.testProfile(p.id);
                await reload();
                pushToast(`${p.name}: ok · ${res.latency_ms}ms`, "ok");
              }}
              onDelete={async () => {
                if (!window.confirm(`Delete profile "${p.name}"? Past runs keep their snapshot.`)) return;
                await api.deleteProfile(p.id);
                if (editingId === p.id) resetForm();
                await reload();
                pushToast("Profile deleted", "info");
              }}
              onError={(m) => pushToast(m, "error")}
            />
          ))}
        </div>
      </aside>
    </>
  );
}

function ProfileRow({
  profile,
  active,
  onEdit,
  onActivate,
  onTest,
  onDelete,
  onError,
}: {
  profile: ModelProfile;
  active: boolean;
  onEdit: () => Promise<void>;
  onActivate: () => Promise<void>;
  onTest: () => Promise<void>;
  onDelete: () => Promise<void>;
  onError: (m: string) => void;
}) {
  const activate = useAction();
  const test = useAction();
  return (
    <div className="profile">
      <div className="meta">
        <strong>{profile.name}</strong>
        {active && <span className="badge ok" style={{ marginLeft: 8 }}>Active</span>}
        {profile.disabled && <span className="badge" style={{ marginLeft: 8 }}>Disabled</span>}
        <p>
          {profile.provider} · {profile.model}
        </p>
        <p className="credential-meta">
          <KeyRound size={12} />
          <span>
            {profile.has_api_key
              ? "Manual key"
              : profile.api_key_env
                ? `Environment · ${profile.api_key_env}`
                : "No authentication"}
          </span>
        </p>
        {profile.last_test_error ? (
          <div className="test-err">{profile.last_test_error}</div>
        ) : profile.last_test_status === "ok" ? (
          <div className="test-ok">tested ok{profile.last_test_latency_ms ? ` · ${profile.last_test_latency_ms}ms` : ""}</div>
        ) : null}
      </div>
      <div className="acts">
        <ActionButton
          phase={activate.phase}
          icon={<Zap size={13} />}
          label="Activate"
          pendingLabel="…"
          successLabel="Active"
          disabled={active}
          onClick={() => activate.run(onActivate, { onError })}
        />
        <ActionButton
          phase={test.phase}
          icon={<ShieldCheck size={13} />}
          label="Test"
          pendingLabel="Testing…"
          successLabel="OK"
          onClick={() => test.run(onTest, { onError })}
        />
        <button onClick={() => void onEdit()}>
          <Pencil size={13} /> Edit
        </button>
        <button
          className="danger"
          disabled={profile.is_default || active}
          onClick={() => void onDelete()}
          title={profile.is_default || active ? "Default/active profiles cannot be deleted" : "Delete"}
        >
          <Trash2 size={13} />
        </button>
      </div>
    </div>
  );
}

function ProfileForm({
  value,
  modelList,
  onChange,
}: {
  value: ProfileDraft;
  modelList: string[];
  onChange: (v: ProfileDraft) => void;
}) {
  return (
    <div className="form-grid">
      <label>
        Name
        <input value={value.name} onChange={(e) => onChange({ ...value, name: e.target.value })} />
      </label>
      <label>
        Provider
        <select
          value={value.provider}
          onChange={(e) => onChange({ ...value, provider: e.target.value as ModelProfile["provider"] })}
        >
          <option value="openai-compatible">OpenAI compatible</option>
          <option value="anthropic">Anthropic</option>
        </select>
      </label>
      <label className="wide">
        Base URL
        <input value={value.base_url} onChange={(e) => onChange({ ...value, base_url: e.target.value })} />
      </label>
      <label>
        Model
        {modelList.length ? (
          <select value={value.model} onChange={(e) => onChange({ ...value, model: e.target.value })}>
            {modelList.map((m) => (
              <option key={m} value={m}>
                {m}
              </option>
            ))}
          </select>
        ) : (
          <input value={value.model} onChange={(e) => onChange({ ...value, model: e.target.value })} />
        )}
      </label>
      <div className="credential-mode wide">
        <span>API key</span>
        <div className="seg" role="group" aria-label="API key source">
          {([
            ["environment", "Environment"],
            ["manual", "Manual"],
            ["none", "None"],
          ] as const).map(([source, label]) => (
            <button
              key={source}
              type="button"
              className={value.api_key_source === source ? "on" : ""}
              onClick={() => onChange({ ...value, api_key_source: source })}
            >
              {label}
            </button>
          ))}
        </div>
      </div>
      {value.api_key_source === "environment" && (
        <label className="wide">
          Environment variable
          <input
            value={value.api_key_env}
            onChange={(e) => onChange({ ...value, api_key_env: e.target.value })}
          />
        </label>
      )}
      {value.api_key_source === "manual" && (
        <label className="wide">
          API key
          <SecretInput
            value={value.api_key}
            placeholder={value.has_stored_api_key ? "Stored API key" : "Enter API key"}
            onChange={(api_key) => onChange({ ...value, api_key })}
          />
        </label>
      )}
      <label>
        Temperature
        <input
          type="number"
          min="0"
          max="2"
          step="0.1"
          value={value.temperature ?? ""}
          onChange={(e) => onChange({ ...value, temperature: optNum(e.target.value) })}
        />
      </label>
      <label>
        Max tokens
        <input
          type="number"
          min="1"
          value={value.max_tokens ?? ""}
          onChange={(e) => onChange({ ...value, max_tokens: optInt(e.target.value) })}
        />
      </label>
      <label>
        Timeout ms
        <input
          type="number"
          min="1"
          step="1000"
          value={value.timeout_ms}
          onChange={(e) => onChange({ ...value, timeout_ms: Math.max(1, optInt(e.target.value) ?? 120000) })}
        />
      </label>
      <label className="check">
        <input
          type="checkbox"
          checked={value.is_default}
          onChange={(e) => onChange({ ...value, is_default: e.target.checked, disabled: e.target.checked ? false : value.disabled })}
        />
        Default
      </label>
      <label className="check">
        <input
          type="checkbox"
          checked={value.disabled}
          disabled={value.is_default}
          onChange={(e) => onChange({ ...value, disabled: e.target.checked })}
        />
        Disabled
      </label>
    </div>
  );
}

function SecretInput({
  value,
  placeholder,
  onChange,
}: {
  value: string;
  placeholder: string;
  onChange: (value: string) => void;
}) {
  const [visible, setVisible] = useState(false);
  return (
    <div className="secret-input">
      <input
        type={visible ? "text" : "password"}
        autoComplete="new-password"
        value={value}
        placeholder={placeholder}
        onChange={(event) => onChange(event.target.value)}
      />
      <button
        type="button"
        className="icon-btn ghost"
        title={visible ? "Hide API key" : "Show API key"}
        aria-label={visible ? "Hide API key" : "Show API key"}
        onClick={() => setVisible((current) => !current)}
      >
        {visible ? <EyeOff size={14} /> : <Eye size={14} />}
      </button>
    </div>
  );
}

// ---------------------------------------------------------------------------
// Sessions drawer
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Sessions panel: the full banned-session workbench (list + detail + manual
// review) that replaces the admin moderation "banned sessions" screen.
// ---------------------------------------------------------------------------

type ReviewedFacet = "all" | "ai" | "human" | "none";

type SessionFilters = {
  status: string;
  reviewed: ReviewedFacet;
  order: "asc" | "desc";
  query: string;
};

function SessionsPanel({
  profiles,
  categories,
  catMap,
  onChanged,
  pushToast,
  onError,
}: {
  profiles: ModelProfile[];
  categories: ModerationCategory[];
  catMap: Map<string, ModerationCategory>;
  onChanged: () => void;
  pushToast: (t: string, tone?: Toast["tone"]) => void;
  onError: (m: string) => void;
}) {
  // Group-first by default: duplicate conversations (different session ids,
  // identical dialogue) collapse into one row that reviews as a unit.
  const [mode, setMode] = useState<"groups" | "sessions">("groups");
  const [status, setStatus] = useState("banned");
  const [reviewed, setReviewed] = useState<ReviewedFacet>("all");
  const [order, setOrder] = useState<"asc" | "desc">("desc");
  const [search, setSearch] = useState("");
  const [query, setQuery] = useState("");
  const [refreshKey, setRefreshKey] = useState(0);

  const reload = () => setRefreshKey((k) => k + 1);
  const filters: SessionFilters = { status, reviewed, order, query };

  // "All" statuses read best oldest-first (chronological history); a single
  // status reads best newest-first (most recent bans on top).
  const changeStatus = (v: string) => {
    setStatus(v);
    setOrder(v === "all" ? "asc" : "desc");
  };

  const runSearch = () => setQuery(search);

  return (
    <div className="mod-panel sess-panel">
      <div className="sess-controls">
        <div className="mode-toggle" role="tablist" aria-label="Browse mode">
          <button
            className={mode === "groups" ? "on" : ""}
            onClick={() => setMode("groups")}
            title="Group duplicate conversations"
          >
            <Layers size={14} /> Groups
          </button>
          <button
            className={mode === "sessions" ? "on" : ""}
            onClick={() => setMode("sessions")}
            title="Every individual session"
          >
            <Database size={14} /> Sessions
          </button>
        </div>
        <label className="ctl">
          <span>Status</span>
          <select value={status} onChange={(e) => changeStatus(e.target.value)}>
            <option value="banned">Banned</option>
            <option value="unbanned">Unbanned</option>
            <option value="all">All</option>
          </select>
        </label>
        <label className="ctl">
          <span>Review</span>
          <select value={reviewed} onChange={(e) => setReviewed(e.target.value as ReviewedFacet)}>
            <option value="all">Any</option>
            <option value="ai">AI reviewed</option>
            <option value="human">Human reviewed</option>
            <option value="none">Not reviewed</option>
          </select>
        </label>
        <button
          className="ghost order-btn"
          title="Sort order"
          onClick={() => setOrder((o) => (o === "asc" ? "desc" : "asc"))}
        >
          {order === "asc" ? <ArrowUp size={14} /> : <ArrowDown size={14} />}
          {order === "asc" ? "Oldest" : "Newest"}
        </button>
        <div className="search-row grow">
          <Search size={16} />
          <input
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            onKeyDown={(e) => e.key === "Enter" && runSearch()}
            placeholder="hit key, session id, keyword"
          />
          <button onClick={runSearch}>Search</button>
        </div>
      </div>

      {mode === "groups" ? (
        <GroupBrowser
          filters={filters}
          refreshKey={refreshKey}
          profiles={profiles}
          categories={categories}
          catMap={catMap}
          onChanged={() => {
            reload();
            onChanged();
          }}
          pushToast={pushToast}
          onError={onError}
        />
      ) : (
        <SessionBrowser
          filters={filters}
          refreshKey={refreshKey}
          profiles={profiles}
          categories={categories}
          catMap={catMap}
          onChanged={() => {
            reload();
            onChanged();
          }}
          pushToast={pushToast}
          onError={onError}
        />
      )}
    </div>
  );
}

type PagedResponse = { total: number; offset: number; has_more: boolean };

/**
 * Shared paged-list state machine for the two browsers: page fetch on
 * filter/offset/refresh change, first-page reset on filter change, a sequence
 * guard against stale async responses, and selection reconciliation against the
 * freshly-loaded rows. Callbacks are read from a ref so passing them inline does
 * not re-trigger the fetch.
 */
function usePagedList<P extends PagedResponse, T>(opts: {
  filters: SessionFilters;
  refreshKey: number;
  fetchPage: (params: {
    status: string;
    search: string;
    reviewed: ReviewedFacet;
    order: "asc" | "desc";
    limit: number;
    offset: number;
  }) => Promise<P>;
  itemsOf: (page: P) => T[];
  idOf: (item: T) => string | number;
  onError: (m: string) => void;
}) {
  const PAGE = 50;
  const { status, reviewed, order, query } = opts.filters;
  const [offset, setOffset] = useState(0);
  const [page, setPage] = useState<P | null>(null);
  const [loading, setLoading] = useState(false);
  const [selected, setSelected] = useState<T | null>(null);
  const seq = useRef(0);
  const cb = useRef(opts);
  cb.current = opts;

  // Reset to the first page whenever a filter changes.
  useEffect(() => setOffset(0), [status, reviewed, order, query]);

  useEffect(() => {
    const { fetchPage, itemsOf, idOf, onError } = cb.current;
    const s = ++seq.current;
    setLoading(true);
    fetchPage({ status, search: query, reviewed, order, limit: PAGE, offset })
      .then((p) => {
        if (s !== seq.current) return;
        setPage(p);
        setSelected((cur) =>
          cur ? itemsOf(p).find((x) => idOf(x) === idOf(cur)) ?? null : null,
        );
      })
      .catch((err) => cb.current.onError(String(err)))
      .finally(() => {
        if (s === seq.current) setLoading(false);
      });
    // Callbacks are read from `cb` so they are intentionally not deps.
  }, [status, reviewed, order, query, offset, opts.refreshKey]);

  return {
    page,
    loading,
    selected,
    setSelected,
    prev: () => setOffset((o) => Math.max(0, o - PAGE)),
    next: () => setOffset((o) => o + PAGE),
  };
}

/** Two-pane list + detail shell shared by the session and group browsers. */
function BrowserSplit<T>({
  loaded,
  loading,
  items,
  total,
  offset,
  hasMore,
  metaNoun,
  emptyIcon,
  emptyLabel,
  selected,
  idOf,
  onSelect,
  renderRow,
  onPrev,
  onNext,
  detail,
}: {
  loaded: boolean;
  loading: boolean;
  items: T[];
  total: number;
  offset: number;
  hasMore: boolean;
  metaNoun?: string;
  emptyIcon: ReactNode;
  emptyLabel: string;
  selected: T | null;
  idOf: (item: T) => string | number;
  onSelect: (item: T) => void;
  renderRow: (item: T) => ReactNode;
  onPrev: () => void;
  onNext: () => void;
  detail: ReactNode;
}) {
  return (
    <div className="sess-split">
      <div className="sess-list-col">
        <div className="list-meta">
          {loaded ? (
            <span>
              {total === 0 ? "0" : `${offset + 1}–${offset + items.length}`} of {total}
              {metaNoun ? ` ${metaNoun}` : ""}
            </span>
          ) : (
            <span>…</span>
          )}
          {loading && <LoaderCircle size={13} className="spin" />}
        </div>
        {loading && !loaded ? (
          <Skeleton lines={8} />
        ) : !loaded || items.length === 0 ? (
          <Empty icon={emptyIcon} label={emptyLabel} />
        ) : (
          <div className="sess-list">
            {items.map((item) => (
              <button
                key={idOf(item)}
                className={`item ${selected && idOf(selected) === idOf(item) ? "sel" : ""}`}
                onClick={() => onSelect(item)}
              >
                {renderRow(item)}
              </button>
            ))}
          </div>
        )}
        {loaded && (hasMore || offset > 0) && (
          <Pager
            offset={offset}
            total={total}
            count={items.length}
            hasMore={hasMore}
            onPrev={onPrev}
            onNext={onNext}
          />
        )}
      </div>
      <div className="sess-detail-col">{detail}</div>
    </div>
  );
}

type BrowserProps = {
  filters: SessionFilters;
  refreshKey: number;
  profiles: ModelProfile[];
  categories: ModerationCategory[];
  catMap: Map<string, ModerationCategory>;
  onChanged: () => void;
  pushToast: (t: string, tone?: Toast["tone"]) => void;
  onError: (m: string) => void;
};

function SessionBrowser(props: BrowserProps) {
  const { filters, refreshKey, profiles, categories, catMap, onChanged, pushToast, onError } = props;
  const list = usePagedList<ReviewedSessionsPage, ReviewedSession>({
    filters,
    refreshKey,
    onError,
    fetchPage: (params) => api.bannedSessions(params),
    itemsOf: (p) => p.sessions,
    idOf: (s) => s.id,
  });
  const items = list.page?.sessions ?? [];
  return (
    <BrowserSplit
      loaded={!!list.page}
      loading={list.loading}
      items={items}
      total={list.page?.total ?? 0}
      offset={list.page?.offset ?? 0}
      hasMore={list.page?.has_more ?? false}
      emptyIcon={<Database size={20} />}
      emptyLabel="No sessions match."
      selected={list.selected}
      idOf={(s) => s.id}
      onSelect={list.setSelected}
      onPrev={list.prev}
      onNext={list.next}
      renderRow={(s) => (
        <>
          <div className="who">
            <div className="k mono">{s.matched_keyword || s.hit_key}</div>
            <div className="sub">
              {s.session_id || "derived"} · {fullDate(s.banned_at_ms)}
            </div>
          </div>
          <div className="sess-badges">
            <StatusPill status={s.status} />
            {sessionReviewBadge(s)}
          </div>
        </>
      )}
      detail={
        list.selected ? (
          <SessionDetail
            key={list.selected.id}
            session={list.selected}
            profiles={profiles}
            categories={categories}
            catMap={catMap}
            onReviewed={onChanged}
            pushToast={pushToast}
            onError={onError}
          />
        ) : (
          <Empty icon={<ShieldAlert size={22} />} label="Select a session to inspect and review." />
        )
      }
    />
  );
}

function GroupBrowser(props: BrowserProps) {
  const { filters, refreshKey, profiles, categories, catMap, onChanged, pushToast, onError } = props;
  const list = usePagedList<SessionGroupsPage, SessionGroup>({
    filters,
    refreshKey,
    onError,
    fetchPage: (params) => api.sessionGroups(params),
    itemsOf: (p) => p.groups,
    idOf: (g) => g.group_key,
  });
  const items = list.page?.groups ?? [];
  return (
    <BrowserSplit
      loaded={!!list.page}
      loading={list.loading}
      items={items}
      total={list.page?.total ?? 0}
      offset={list.page?.offset ?? 0}
      hasMore={list.page?.has_more ?? false}
      metaNoun="groups"
      emptyIcon={<Layers size={20} />}
      emptyLabel="No groups match."
      selected={list.selected}
      idOf={(g) => g.group_key}
      onSelect={list.setSelected}
      onPrev={list.prev}
      onNext={list.next}
      renderRow={(g) => (
        <>
          <div className="who">
            <div className="k mono">{g.matched_keyword || g.session_id || "derived"}</div>
            <div className="sub">
              {g.member_count > 1 ? `${g.member_count} sessions` : "1 session"} ·{" "}
              {fullDate(g.latest_banned_at_ms)}
            </div>
          </div>
          <div className="sess-badges">
            {g.member_count > 1 && (
              <span className="count-pill" title={`${g.member_count} sessions in this group`}>
                ×{g.member_count}
              </span>
            )}
            {groupReviewBadge(g)}
          </div>
        </>
      )}
      detail={
        list.selected ? (
          <GroupDetail
            key={list.selected.group_key}
            group={list.selected}
            profiles={profiles}
            categories={categories}
            catMap={catMap}
            onReviewed={onChanged}
            pushToast={pushToast}
            onError={onError}
          />
        ) : (
          <Empty icon={<Layers size={22} />} label="Select a group to inspect and review as a unit." />
        )
      }
    />
  );
}

/**
 * Review-status pill(s) shared by the session and group rows. Surfaces the AI
 * verdict AND a human-review marker when both exist, so a human override is
 * never hidden behind a stale AI decision.
 */
function ReviewBadge({
  decision,
  reviewed,
  humanReviewed,
  rolledBack,
  failed,
  reviewingLabel = "Reviewing…",
}: {
  decision?: string | null;
  reviewed?: boolean;
  humanReviewed?: boolean;
  rolledBack?: boolean;
  failed?: boolean;
  reviewingLabel?: string;
}) {
  const suffix = rolledBack ? " · rolled back" : "";
  const rolledCls = rolledBack ? " rolled" : "";
  const aiPill = failed ? (
    <span className="badge failed">AI failed</span>
  ) : decision === "unban" ? (
    <span className={`badge unban${rolledCls}`}>AI unbanned{suffix}</span>
  ) : decision === "keep_banned" ? (
    <span className={`badge keep${rolledCls}`}>AI kept{suffix}</span>
  ) : reviewed ? (
    <span className="badge reviewing">{reviewingLabel}</span>
  ) : null;
  const humanPill = humanReviewed ? (
    <span className="badge human">
      <User size={10} /> Human
    </span>
  ) : null;
  if (aiPill && humanPill) {
    return (
      <>
        {aiPill}
        {humanPill}
      </>
    );
  }
  if (humanPill) return humanPill;
  if (aiPill) return aiPill;
  return <span className="badge muted">not reviewed</span>;
}

function groupReviewBadge(g: SessionGroup) {
  return (
    <ReviewBadge
      decision={g.ai_decision}
      reviewed={g.ai_reviewed}
      humanReviewed={g.human_reviewed}
      reviewingLabel="AI reviewed"
    />
  );
}

function GroupDetail({
  group,
  profiles,
  categories,
  catMap,
  onReviewed,
  pushToast,
  onError,
}: {
  group: SessionGroup;
  profiles: ModelProfile[];
  categories: ModerationCategory[];
  catMap: Map<string, ModerationCategory>;
  onReviewed: () => void;
  pushToast: (t: string, tone?: Toast["tone"]) => void;
  onError: (m: string) => void;
}) {
  const [membersPage, setMembersPage] = useState<ReviewedSessionsPage | null>(null);
  const [membersLoading, setMembersLoading] = useState(true);
  const [membersOffset, setMembersOffset] = useState(0);
  const [selectedId, setSelectedId] = useState<number | null>(null);
  const [note, setNote] = useState("");
  const review = useAction();
  const seq = useRef(0);
  const members = membersPage?.sessions ?? [];
  const selected = useMemo(
    () => members.find((member) => member.id === selectedId) ?? null,
    [members, selectedId],
  );

  const loadMembers = useCallback((offset: number) => {
    const s = ++seq.current;
    setMembersLoading(true);
    api
      .bannedSessions({
        status: "all",
        group: group.group_key,
        order: "desc",
        limit: 50,
        offset,
      })
      .then((p) => {
        if (s !== seq.current) return;
        setMembersPage(p);
      })
      .catch((err) => onError(String(err)))
      .finally(() => {
        if (s === seq.current) setMembersLoading(false);
      });
  }, [group.group_key, onError]);

  useEffect(() => {
    setMembersOffset(0);
    setSelectedId(null);
  }, [group.group_key]);

  useEffect(() => {
    loadMembers(membersOffset);
  }, [loadMembers, membersOffset]);

  const bannedMembers = group.banned_count;
  const unbannedMembers = group.member_count - group.banned_count;
  // A real content group has a hashed key; a `session:<id>` (or empty) key is an
  // ungrouped singleton that must be reviewed via the per-session path — the
  // store only fans out across real content keys.
  const isRealGroup = !!group.content_group_key && !group.content_group_key.startsWith("session:");

  const doGroupReview = (toBanned: boolean) => {
    const verb = toBanned ? "re-ban" : "unban";
    const scope = isRealGroup
      ? `all ${bannedMembers} banned session(s) in this group`
      : "this session";
    if (!window.confirm(`Manually ${verb} ${scope} on the live gate?`)) {
      return;
    }
    review.run(
      async () => {
        if (isRealGroup) {
          const res = await api.reviewContentGroup(
            group.content_group_key,
            toBanned,
            note.trim() || undefined,
          );
          pushToast(`${toBanned ? "Re-banned" : "Unbanned"} ${res.updated} session(s) in the group`, "ok");
        } else {
          await api.reviewSession(group.representative_id, toBanned, note.trim() || undefined);
          pushToast(`${toBanned ? "Re-banned" : "Unbanned"} session`, "ok");
        }
        setNote("");
        loadMembers(membersOffset);
        onReviewed();
      },
      { onError: (m) => pushToast(m, "error") },
    );
  };

  return (
    <div className="sess-detail group-detail">
      <div className="sd-head">
        <div className="sd-title">
          <span className="kw mono">{group.matched_keyword || "derived"}</span>
          <div className="sd-badges">
            <span className="count-pill">
              {group.member_count} session{group.member_count === 1 ? "" : "s"}
            </span>
            {groupReviewBadge(group)}
          </div>
        </div>
      </div>

      <dl className="sd-facts">
        <dt>Provider</dt>
        <dd>{group.provider || "—"}</dd>
        <dt>Members</dt>
        <dd>
          {group.member_count} total · {bannedMembers} still banned
        </dd>
        <dt>First banned</dt>
        <dd>{fullDate(group.earliest_banned_at_ms)}</dd>
        <dt>Last banned</dt>
        <dd>{fullDate(group.latest_banned_at_ms)}</dd>
      </dl>

      {group.matched_categories.length > 0 && (
        <div className="sd-cats">
          {group.matched_categories.map((c) => (
            <CategoryBadge key={c} code={c} cat={catMap.get(c)} />
          ))}
        </div>
      )}

      <div className="sd-actions">
        <div className="group-review-hint">
          Review once — the decision applies to every session in this group.
        </div>
        <input
          className="note-input"
          value={note}
          onChange={(e) => setNote(e.target.value)}
          placeholder="Group review note (optional)"
        />
        <div className="row">
          <ActionButton
            phase={review.phase}
            className="primary"
            icon={<ShieldCheck size={14} />}
            label={`Unban group (${bannedMembers})`}
            pendingLabel="Unbanning…"
            successLabel="Unbanned"
            disabled={bannedMembers === 0}
            onClick={() => doGroupReview(false)}
          />
          <ActionButton
            phase={review.phase}
            className="danger"
            icon={<Ban size={14} />}
            label={`Re-ban group (${unbannedMembers})`}
            pendingLabel="Banning…"
            successLabel="Banned"
            disabled={unbannedMembers === 0}
            onClick={() => doGroupReview(true)}
          />
        </div>
      </div>

      <div className="viz group-members">
        <div className="viz-head">
          <span className="eyebrow">Sessions in this group</span>
        </div>
        <div className="viz-body">
          {membersLoading ? (
            <Skeleton lines={3} />
          ) : members.length === 0 ? (
            <Empty icon={<Database size={18} />} label="No sessions found in this group." />
          ) : (
            <>
              <div className="member-list">
                {members.map((m) => (
                  <button
                    key={m.id}
                    className={`member ${selected?.id === m.id ? "sel" : ""}`}
                    onClick={() => setSelectedId(m.id)}
                  >
                    <span className="mono ellip">{m.session_id || m.hit_key}</span>
                    <span className="member-meta">
                      <StatusPill status={m.status} />
                      {fullDate(m.banned_at_ms)}
                    </span>
                  </button>
                ))}
              </div>
              {membersPage && (membersPage.has_more || membersPage.offset > 0) && (
                <Pager
                  offset={membersPage.offset}
                  total={membersPage.total}
                  count={members.length}
                  hasMore={membersPage.has_more}
                  onPrev={() => setMembersOffset((o) => Math.max(0, o - 50))}
                  onNext={() => setMembersOffset((o) => o + 50)}
                />
              )}
            </>
          )}
        </div>
      </div>

      {selected && (
        <SessionDetail
          key={selected.id}
          session={selected}
          profiles={profiles}
          categories={categories}
          catMap={catMap}
          onReviewed={() => {
            loadMembers(membersOffset);
            onReviewed();
          }}
          pushToast={pushToast}
          onError={onError}
        />
      )}
    </div>
  );
}

function StatusPill({ status }: { status: string }) {
  const banned = status === "banned";
  return (
    <span className={`status-pill ${banned ? "banned" : "cleared"}`}>
      {banned ? <Ban size={11} /> : <ShieldCheck size={11} />}
      {banned ? "Banned" : "Unbanned"}
    </span>
  );
}

function sessionReviewBadge(s: ReviewedSession) {
  const failed = s.review_status === "model_failed" || s.review_status === "action_failed";
  return (
    <ReviewBadge
      decision={s.review_decision}
      reviewed={Boolean(s.review_status)}
      humanReviewed={s.human_reviewed}
      rolledBack={s.review_rolled_back}
      failed={failed}
    />
  );
}

// ---------------------------------------------------------------------------
// Session detail: structured fields, highlighted matched content, the latest
// AI verdict + reasoning, human note, manual ban/unban, and inline AI mining.
// ---------------------------------------------------------------------------

function SessionDetail({
  session,
  profiles,
  categories,
  catMap,
  onReviewed,
  pushToast,
  onError,
}: {
  session: ReviewedSession;
  profiles: ModelProfile[];
  categories: ModerationCategory[];
  catMap: Map<string, ModerationCategory>;
  onReviewed: () => void;
  pushToast: (t: string, tone?: Toast["tone"]) => void;
  onError: (m: string) => void;
}) {
  const [packet, setPacket] = useState<unknown>(null);
  const [packetLoading, setPacketLoading] = useState(false);
  const [packetError, setPacketError] = useState<string | null>(null);
  const [aiItem, setAiItem] = useState<ReviewItemSummary | null>(null);
  const [aiLoading, setAiLoading] = useState(true);
  const [showReviewedContent, setShowReviewedContent] = useState(false);
  const [showPacketRaw, setShowPacketRaw] = useState(false);
  const [note, setNote] = useState("");
  const [mining, setMining] = useState(false);
  const review = useAction();
  const banned = session.status === "banned";

  useEffect(() => {
    setPacket(null);
    setPacketLoading(false);
    setPacketError(null);
    setShowReviewedContent(false);
    setShowPacketRaw(false);
  }, [session.id]);

  useEffect(() => {
    let live = true;
    setAiLoading(true);
    api
      .sessionReviewSummary(session.id)
      .then((it) => live && setAiItem(it))
      .catch(() => live && setAiItem(null))
      .finally(() => live && setAiLoading(false));
    return () => void (live = false);
  }, [session.id]);

  useEffect(() => {
    if (!(showReviewedContent || showPacketRaw) || packet) return;
    let live = true;
    setPacketLoading(true);
    api
      .packet(session.id)
      .then((next) => {
        if (!live) return;
        setPacket(next);
        setPacketError(null);
      })
      .catch((err) => {
        if (!live) return;
        setPacketError(String(err));
      })
      .finally(() => {
        if (live) setPacketLoading(false);
      });
    return () => void (live = false);
  }, [packet, session.id, showReviewedContent, showPacketRaw]);

  const matchedKeyword = session.matched_keyword || aiItem?.matched_keyword || pkStr(packet, "matched_keyword");
  const matchedContext = aiItem?.matched_context || pkStr(packet, "matched_context");
  const reviewText = pkStr(packet, "review_text") || pkStr(packet, "normalized_request_text");
  const reviewPacketMeta = aiItem ? summaryPacketReviewMeta(aiItem) : packetReviewMeta(packet);
  const cats = session.matched_categories.length
    ? session.matched_categories
    : aiItem?.matched_categories.length
      ? aiItem.matched_categories
      : pkArr(packet, "matched_categories");

  const doReview = (toBanned: boolean) => {
    const verb = toBanned ? "re-ban" : "unban";
    if (!window.confirm(`Manually ${verb} this session on the live gate?`)) return;
    review.run(
      async () => {
        await api.reviewSession(session.id, toBanned, note.trim() || undefined);
        pushToast(`Session ${toBanned ? "re-banned" : "unbanned"}`, "ok");
        setNote("");
        onReviewed();
      },
      { onError: (m) => pushToast(m, "error") },
    );
  };

  return (
    <div className="sess-detail">
      <div className="sd-head">
        <div className="sd-title">
          <span className="kw mono">{matchedKeyword || session.hit_key}</span>
          <div className="sd-badges">
            <StatusPill status={session.status} />
            {sessionReviewBadge(session)}
          </div>
        </div>
      </div>

      <dl className="sd-facts">
        <dt>Provider</dt>
        <dd>{session.provider || "—"}</dd>
        <dt>Key</dt>
        <dd className="mono">{session.key_name || "—"}</dd>
        <dt>Session</dt>
        <dd className="mono">{session.session_id || "derived"}</dd>
        <dt>Banned</dt>
        <dd>{fullDate(session.banned_at_ms)}</dd>
        {session.reviewed_at_ms && (
          <>
            <dt>Reviewed</dt>
            <dd>{fullDate(session.reviewed_at_ms)}</dd>
          </>
        )}
      </dl>

      {cats.length > 0 && (
        <div className="sd-cats">
          {cats.map((c) => (
            <CategoryBadge key={c} code={c} cat={catMap.get(c)} />
          ))}
        </div>
      )}

      {(matchedContext || matchedKeyword) && (
        <div className="viz">
          <div className="viz-head">
            <span className="eyebrow">Keyword hit</span>
            {matchedKeyword && <span className="badge keep">{matchedKeyword}</span>}
          </div>
          <div className="viz-body">
            <p className="hit-context">
              <Highlight text={matchedContext || matchedKeyword} term={matchedKeyword} />
            </p>
          </div>
        </div>
      )}

      <AiVerdict item={aiItem} loading={aiLoading} />

      {session.human_reviewed && session.review_note && (
        <div className="viz human-note">
          <div className="viz-head">
            <span className="eyebrow">
              <User size={11} /> Human review
            </span>
          </div>
          <div className="viz-body">
            <p>{session.review_note.replace(/^manual:\s*/, "")}</p>
          </div>
        </div>
      )}

      <div className="sd-actions">
        <input
          className="note-input"
          value={note}
          onChange={(e) => setNote(e.target.value)}
          placeholder="Review note (optional)"
        />
        <div className="row">
          {banned ? (
            <ActionButton
              phase={review.phase}
              className="primary"
              icon={<ShieldCheck size={14} />}
              label="Unban"
              pendingLabel="Unbanning…"
              successLabel="Unbanned"
              onClick={() => doReview(false)}
            />
          ) : (
            <ActionButton
              phase={review.phase}
              className="danger"
              icon={<Ban size={14} />}
              label="Re-ban"
              pendingLabel="Banning…"
              successLabel="Banned"
              onClick={() => doReview(true)}
            />
          )}
          <button className="ghost" onClick={() => setMining((v) => !v)}>
            <Sparkles size={14} /> {mining ? "Hide AI mining" : "Mine keywords with AI"}
          </button>
        </div>
      </div>

      {mining && (
        <InlineExtract
          bannedSessionId={session.id}
          profiles={profiles}
          categories={categories}
          pushToast={pushToast}
          onError={onError}
        />
      )}

      <details className="disc" onToggle={(e) => setShowReviewedContent(e.currentTarget.open)}>
        <summary>Reviewed content</summary>
        <div className="disc-stack">
          <div className="text">
            {reviewPacketMeta && <PacketReviewMeta meta={reviewPacketMeta} />}
            {packetLoading && !packet ? (
              <Skeleton lines={5} />
            ) : packetError ? (
              <p className="muted">{packetError}</p>
            ) : reviewText ? (
              <p className="review-text">
                <Highlight text={reviewText} term={matchedKeyword} />
              </p>
            ) : (
              <p className="muted">Expand this section to load the captured request text.</p>
            )}
          </div>
        </div>
      </details>

      <details className="disc" onToggle={(e) => setShowPacketRaw(e.currentTarget.open)}>
        <summary>Review packet (raw)</summary>
        {packetLoading && !packet ? (
          <Skeleton lines={5} />
        ) : packetError ? (
          <div className="text">
            <p className="muted">{packetError}</p>
          </div>
        ) : (
          <Json value={packet} />
        )}
      </details>
    </div>
  );
}

/** The latest AI review verdict for a session — reasoning, confidence, action. */
function AiVerdict({ item, loading }: { item: ReviewItemSummary | null; loading: boolean }) {
  if (loading) return <Skeleton lines={3} />;
  if (!item) {
    return (
      <div className="viz ai-verdict none">
        <div className="viz-head">
          <span className="eyebrow">
            <Bot size={11} /> AI review
          </span>
        </div>
        <div className="viz-body">
          <p className="muted">This session has not been reviewed by the AI yet.</p>
        </div>
      </div>
    );
  }
  const phase = itemPhase(item);
  const parsed = item.parsed_response as Partial<{
    reason: string;
    safe_review_summary: string;
    confidence: number;
  }> | null;
  const reason = item.error ?? parsed?.reason ?? item.action_summary ?? "No reasoning recorded.";
  const summary = parsed?.safe_review_summary ?? "";
  const confidence =
    typeof item.confidence === "number"
      ? item.confidence
      : typeof parsed?.confidence === "number"
        ? parsed.confidence
        : null;
  return (
    <div className={`viz ai-verdict ${phase}`}>
      <div className="viz-head">
        <span className="eyebrow">
          <Bot size={11} /> AI review
        </span>
        <DecisionBadge item={item} />
      </div>
      <div className="viz-body">
        <p className="reason">{reason}</p>
        {summary && <p className="summary">{summary}</p>}
        {confidence !== null && (
          <div className="conf-row">
            <span className="eyebrow">Confidence</span>
            <div className="conf-bar">
              <i style={{ width: `${Math.round(confidence * 100)}%` }} />
            </div>
            <b className="mono">{Math.round(confidence * 100)}%</b>
          </div>
        )}
        {item.action_summary && item.action_summary !== reason && (
          <p className="muted">{item.action_summary}</p>
        )}
      </div>
    </div>
  );
}

/** Inline AI keyword-mining bound to a specific banned session. */
function InlineExtract({
  bannedSessionId,
  profiles,
  categories,
  pushToast,
  onError,
}: {
  bannedSessionId: number;
  profiles: ModelProfile[];
  categories: ModerationCategory[];
  pushToast: (t: string, tone?: Toast["tone"]) => void;
  onError: (m: string) => void;
}) {
  const [modelId, setModelId] = useState<number | null>(null);
  const [candidates, setCandidates] = useState<Candidate[] | null>(null);
  const [modelName, setModelName] = useState("");
  const extract = useAction();

  return (
    <div className="inline-extract">
      <div className="ie-controls">
        <select value={modelId ?? ""} onChange={(e) => setModelId(e.target.value ? Number(e.target.value) : null)}>
          <option value="">Default active profile</option>
          {profiles.map((p) => (
            <option key={p.id} value={p.id}>
              {p.name} · {p.model}
            </option>
          ))}
        </select>
        <ActionButton
          phase={extract.phase}
          className="primary"
          icon={<Sparkles size={14} />}
          label="Extract from this session"
          pendingLabel="Analyzing…"
          successLabel="Done"
          onClick={() =>
            extract.run(
              async () => {
                const res = await api.extractKeywords({
                  banned_session_id: bannedSessionId,
                  model_profile_id: modelId ?? undefined,
                });
                setCandidates(res.candidates.map((c) => ({ ...c, include: true })));
                setModelName(res.model);
                if (res.candidates.length === 0) pushToast("No high-risk keywords found", "info");
              },
              { onError },
            )
          }
        />
      </div>
      {candidates && candidates.length > 0 && (
        <CandidateEditor
          candidates={candidates}
          setCandidates={setCandidates}
          modelName={modelName}
          categories={categories}
          onWritten={() => setCandidates(null)}
          pushToast={pushToast}
        />
      )}
    </div>
  );
}

// ---------------------------------------------------------------------------
// Prompts drawer
// ---------------------------------------------------------------------------

function PromptsDrawer({
  onClose,
  pushToast,
}: {
  onClose: () => void;
  pushToast: (t: string, tone?: Toast["tone"]) => void;
}) {
  const [prompts, setPrompts] = useState<ReviewPrompt[]>([]);
  const [loaded, setLoaded] = useState(false);

  useEffect(() => {
    api
      .prompts()
      .then((p) => {
        setPrompts(p);
        setLoaded(true);
      })
      .catch((err) => pushToast(String(err), "error"));
  }, [pushToast]);

  const onSaved = (updated: ReviewPrompt) =>
    setPrompts((cur) => cur.map((p) => (p.slot === updated.slot ? updated : p)));

  return (
    <>
      <div className="scrim" onClick={onClose} />
      <aside className="drawer">
        <div className="drawer-head">
          <h2>Prompts</h2>
          <button className="icon-btn ghost" onClick={onClose} title="Close">
            <X size={16} />
          </button>
        </div>
        <div className="drawer-body">
          {!loaded ? (
            <Skeleton lines={6} />
          ) : prompts.length === 0 ? (
            <Empty icon={<FileText size={20} />} label="No prompts found." />
          ) : (
            prompts.map((p) => (
              <PromptEditor key={p.slot} prompt={p} onSaved={onSaved} pushToast={pushToast} />
            ))
          )}
        </div>
      </aside>
    </>
  );
}

function PromptEditor({
  prompt,
  onSaved,
  pushToast,
}: {
  prompt: ReviewPrompt;
  onSaved: (p: ReviewPrompt) => void;
  pushToast: (t: string, tone?: Toast["tone"]) => void;
}) {
  const [content, setContent] = useState(prompt.content);
  const save = useAction();
  const serverContent = useRef(prompt.content);
  // Re-seed from the server only when the editor has no unsynced edits, so a
  // save round-trip (or external change) never clobbers keystrokes the user
  // typed while a request was in flight.
  useEffect(() => {
    setContent((cur) => (cur === serverContent.current ? prompt.content : cur));
    serverContent.current = prompt.content;
  }, [prompt.content]);
  const dirty = content !== prompt.content;

  return (
    <div className="prompt">
      <div className="meta">
        <strong>{prompt.name}</strong>
        {prompt.updated_by !== "default" && <span className="edited"> · edited</span>}
        <p>{prompt.description}</p>
      </div>
      <textarea value={content} onChange={(e) => setContent(e.target.value)} spellCheck={false} />
      <div className="row">
        <ActionButton
          phase={save.phase}
          className="primary"
          icon={<Save size={14} />}
          label="Save"
          pendingLabel="Saving…"
          successLabel="Saved"
          disabled={!dirty}
          onClick={() =>
            save.run(
              async () => {
                const updated = await api.patchPrompt(prompt.slot, content);
                onSaved(updated);
                pushToast(`Saved "${prompt.name}"`, "ok");
              },
              { onError: (m) => pushToast(m, "error") },
            )
          }
        />
        <button className="ghost" disabled={content === prompt.content} onClick={() => setContent(prompt.content)}>
          <RotateCcw size={13} /> Revert
        </button>
      </div>
    </div>
  );
}

// ---------------------------------------------------------------------------
// Moderation view (keywords · categories · AI extraction)
// ---------------------------------------------------------------------------

type ModTab = "sessions" | "keywords" | "allowlist" | "categories" | "extract";

function ModerationView({
  tab,
  setTab,
  profiles,
  pushToast,
  onError,
}: {
  tab: ModTab;
  setTab: (t: ModTab) => void;
  profiles: ModelProfile[];
  pushToast: (t: string, tone?: Toast["tone"]) => void;
  onError: (m: string) => void;
}) {
  const [categories, setCategories] = useState<ModerationCategory[]>([]);
  const [stats, setStats] = useState<ModerationGateStats | null>(null);
  const [refreshKey, setRefreshKey] = useState(0);

  const loadShared = useCallback(async () => {
    try {
      const [cats, page] = await Promise.all([
        api.moderationCategories(),
        // A minimal keywords query just to pull the live gate stats, so the
        // header counters stay populated no matter which tab is open.
        api.moderationKeywords(1, 0, ""),
      ]);
      setCategories(cats.categories);
      setStats(page.stats);
    } catch (err) {
      onError(String(err));
    }
  }, [onError]);

  useEffect(() => void loadShared(), [loadShared, refreshKey]);

  const catMap = useMemo(() => {
    const m = new Map<string, ModerationCategory>();
    categories.forEach((c) => m.set(c.code, c));
    return m;
  }, [categories]);

  const bump = () => setRefreshKey((k) => k + 1);

  return (
    <section className="modview">
      <div className="mod-head">
        <div className="mod-stats">
          <StatCell label="Blocklist" value={stats?.keyword_count ?? 0} />
          <StatCell label="Allowlist" value={stats?.allowlist_keyword_count ?? 0} />
          <StatCell label="Banned" value={stats?.banned_session_count ?? 0} />
          <StatCell label="Suppressed" value={stats?.suppressed_hit_count ?? 0} />
          <StatCell label="Blocked" value={stats?.blocked_requests_total ?? 0} />
        </div>
        <div className="mod-tabs">
          <button className={tab === "sessions" ? "on" : ""} onClick={() => setTab("sessions")}>
            <Database size={14} /> Sessions
          </button>
          <button className={tab === "keywords" ? "on" : ""} onClick={() => setTab("keywords")}>
            <ListChecks size={14} /> Blocklist
          </button>
          <button className={tab === "allowlist" ? "on" : ""} onClick={() => setTab("allowlist")}>
            <ShieldCheck size={14} /> Allowlist
          </button>
          <button className={tab === "categories" ? "on" : ""} onClick={() => setTab("categories")}>
            <Tag size={14} /> Categories
          </button>
          <button className={tab === "extract" ? "on" : ""} onClick={() => setTab("extract")}>
            <Sparkles size={14} /> AI Extract
          </button>
          <span className="spacer" />
          <button className="icon-btn ghost" onClick={bump} title="Refresh">
            <RefreshCw size={15} />
          </button>
        </div>
      </div>
      <div className="mod-body">
        {tab === "sessions" && (
          <SessionsPanel
            profiles={profiles}
            categories={categories}
            catMap={catMap}
            onChanged={bump}
            pushToast={pushToast}
            onError={onError}
          />
        )}
        {tab === "keywords" && (
          <KeywordsPanel
            refreshKey={refreshKey}
            categories={categories}
            catMap={catMap}
            onStats={setStats}
            onChanged={bump}
            pushToast={pushToast}
            onError={onError}
          />
        )}
        {tab === "allowlist" && (
          <AllowlistPanel
            refreshKey={refreshKey}
            onStats={setStats}
            onChanged={bump}
            pushToast={pushToast}
            onError={onError}
          />
        )}
        {tab === "categories" && (
          <CategoriesPanel
            categories={categories}
            onChanged={() => {
              bump();
              void loadShared();
            }}
            pushToast={pushToast}
            onError={onError}
          />
        )}
        {tab === "extract" && (
          <ExtractPanel
            profiles={profiles}
            categories={categories}
            onWritten={bump}
            pushToast={pushToast}
            onError={onError}
          />
        )}
      </div>
    </section>
  );
}

function AllowlistPanel({
  refreshKey,
  onStats,
  onChanged,
  pushToast,
  onError,
}: {
  refreshKey: number;
  onStats: (s: ModerationGateStats) => void;
  onChanged: () => void;
  pushToast: (t: string, tone?: Toast["tone"]) => void;
  onError: (m: string) => void;
}) {
  const PAGE = 50;
  const [page, setPage] = useState<ModerationAllowlistKeywordsPage | null>(null);
  const [search, setSearch] = useState("");
  const [offset, setOffset] = useState(0);
  const [showImport, setShowImport] = useState(false);
  const seq = useRef(0);

  useEffect(() => {
    const current = ++seq.current;
    api
      .moderationAllowlist(PAGE, offset, search)
      .then((next) => {
        if (current !== seq.current) return;
        setPage(next);
        onStats(next.stats);
      })
      .catch((err) => onError(String(err)));
  }, [offset, search, refreshKey, onStats, onError]);

  return (
    <div className="mod-panel">
      <div className="mod-toolbar">
        <div className="search-row" style={{ flex: 1 }}>
          <Search size={16} />
          <input
            value={search}
            onChange={(event) => {
              setSearch(event.target.value);
              setOffset(0);
            }}
            placeholder="Search allowlist phrase, source, or note"
          />
          <span />
        </div>
        <button className={showImport ? "primary" : ""} onClick={() => setShowImport((value) => !value)}>
          <Upload size={14} /> Import
        </button>
      </div>
      <p className="sub">
        An allowlist phrase suppresses only blocklist hits fully contained by that same matched
        phrase. Other hits in the request still block; existing bans still require review.
      </p>
      {showImport && (
        <AllowlistImportPanel
          onDone={() => {
            setShowImport(false);
            onChanged();
          }}
          pushToast={pushToast}
          onError={onError}
        />
      )}
      {!page ? (
        <Skeleton lines={8} />
      ) : page.allowlist_keywords.length === 0 ? (
        <Empty icon={<ShieldCheck size={20} />} label="No allowlist phrases match." />
      ) : (
        <>
          <table>
            <thead>
              <tr>
                <th>Phrase</th>
                <th>Source</th>
                <th>Added</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {page.allowlist_keywords.map((keyword) => (
                <tr key={keyword.id} style={{ cursor: "default" }}>
                  <td>
                    <div className="mono">{keyword.keyword}</div>
                    {keyword.note && <div className="sub">{keyword.note}</div>}
                  </td>
                  <td style={{ color: "var(--muted-foreground)" }}>{keyword.source}</td>
                  <td style={{ color: "var(--muted-foreground)", fontSize: 12 }}>
                    {ago(keyword.created_at_ms)}
                  </td>
                  <td>
                    <DeleteButton
                      confirm={`Delete allowlist phrase "${keyword.keyword}"?`}
                      onDelete={async () => {
                        await api.deleteAllowlistKeyword(keyword.id);
                        onChanged();
                        pushToast("Allowlist phrase deleted", "info");
                      }}
                      onError={onError}
                    />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          <Pager
            offset={page.offset}
            total={page.total}
            count={page.allowlist_keywords.length}
            hasMore={page.has_more}
            onPrev={() => setOffset(Math.max(0, offset - PAGE))}
            onNext={() => setOffset(offset + PAGE)}
          />
        </>
      )}
    </div>
  );
}

function AllowlistImportPanel({
  onDone,
  pushToast,
  onError,
}: {
  onDone: () => void;
  pushToast: (t: string, tone?: Toast["tone"]) => void;
  onError: (m: string) => void;
}) {
  const [content, setContent] = useState("");
  const [format, setFormat] = useState<"txt" | "json">("txt");
  const [note, setNote] = useState("");
  const action = useAction();

  return (
    <div className="import-panel">
      <textarea
        value={content}
        onChange={(event) => setContent(event.target.value)}
        placeholder="One safe phrase per line (txt), or a JSON array of strings"
      />
      <div className="import-controls">
        <select
          value={format}
          onChange={(event) => setFormat(event.target.value as "txt" | "json")}
        >
          <option value="txt">Plain text</option>
          <option value="json">JSON</option>
        </select>
        <input
          value={note}
          onChange={(event) => setNote(event.target.value)}
          placeholder="safe-context note (optional)"
        />
        <ActionButton
          phase={action.phase}
          className="primary"
          icon={<Upload size={14} />}
          label="Import"
          pendingLabel="Importing…"
          successLabel="Imported"
          disabled={!content.trim()}
          onClick={() =>
            action.run(
              async () => {
                const result = await api.importAllowlist({
                  content,
                  format,
                  note: note.trim() || undefined,
                });
                setContent("");
                onDone();
                pushToast(
                  `Inserted ${result.inserted}, ${result.duplicates} duplicate(s) (parsed ${result.parsed})`,
                  "ok",
                );
              },
              { onError },
            )
          }
        />
      </div>
    </div>
  );
}

function KeywordsPanel({
  refreshKey,
  categories,
  catMap,
  onStats,
  onChanged,
  pushToast,
  onError,
}: {
  refreshKey: number;
  categories: ModerationCategory[];
  catMap: Map<string, ModerationCategory>;
  onStats: (s: ModerationGateStats) => void;
  onChanged: () => void;
  pushToast: (t: string, tone?: Toast["tone"]) => void;
  onError: (m: string) => void;
}) {
  const PAGE = 50;
  const [page, setPage] = useState<ModerationKeywordsPage | null>(null);
  const [search, setSearch] = useState("");
  const [offset, setOffset] = useState(0);
  const [showImport, setShowImport] = useState(false);
  const seq = useRef(0);

  useEffect(() => {
    const s = ++seq.current;
    api
      .moderationKeywords(PAGE, offset, search)
      .then((p) => {
        if (s !== seq.current) return;
        setPage(p);
        onStats(p.stats);
      })
      .catch((err) => onError(String(err)));
  }, [offset, search, refreshKey, onStats, onError]);

  return (
    <div className="mod-panel">
      <div className="mod-toolbar">
        <div className="search-row" style={{ flex: 1 }}>
          <Search size={16} />
          <input
            value={search}
            onChange={(e) => {
              setSearch(e.target.value);
              setOffset(0);
            }}
            placeholder="Search keyword, category, source, or note"
          />
          <span />
        </div>
        <button className={showImport ? "primary" : ""} onClick={() => setShowImport((v) => !v)}>
          <Upload size={14} /> Import
        </button>
      </div>
      {showImport && (
        <ImportPanel
          categories={categories}
          onDone={() => {
            setShowImport(false);
            onChanged();
          }}
          pushToast={pushToast}
          onError={onError}
        />
      )}
      {!page ? (
        <Skeleton lines={8} />
      ) : page.keywords.length === 0 ? (
        <Empty icon={<ListChecks size={20} />} label="No keywords match." />
      ) : (
        <>
          <table>
            <thead>
              <tr>
                <th>Keyword</th>
                <th>Categories</th>
                <th>Source</th>
                <th>Added</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {page.keywords.map((k) => (
                <tr key={k.id} style={{ cursor: "default" }}>
                  <td>
                    <div className="mono">{k.keyword}</div>
                    {k.note && <div className="sub">{k.note}</div>}
                  </td>
                  <td>
                    <div className="cats">
                      {k.categories.map((c) => (
                        <CategoryBadge key={c} code={c} cat={catMap.get(c)} />
                      ))}
                    </div>
                  </td>
                  <td style={{ color: "var(--muted-foreground)" }}>{k.source}</td>
                  <td style={{ color: "var(--muted-foreground)", fontSize: 12 }}>{ago(k.created_at_ms)}</td>
                  <td>
                    <DeleteButton
                      confirm={`Delete keyword "${k.keyword}"?`}
                      onDelete={async () => {
                        await api.deleteKeyword(k.id);
                        onChanged();
                        pushToast("Keyword deleted", "info");
                      }}
                      onError={onError}
                    />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          <Pager
            offset={page.offset}
            total={page.total}
            count={page.keywords.length}
            hasMore={page.has_more}
            onPrev={() => setOffset(Math.max(0, offset - PAGE))}
            onNext={() => setOffset(offset + PAGE)}
          />
        </>
      )}
    </div>
  );
}

function ImportPanel({
  categories,
  onDone,
  pushToast,
  onError,
}: {
  categories: ModerationCategory[];
  onDone: () => void;
  pushToast: (t: string, tone?: Toast["tone"]) => void;
  onError: (m: string) => void;
}) {
  const [content, setContent] = useState("");
  const [format, setFormat] = useState<"txt" | "json">("txt");
  const [note, setNote] = useState("");
  const [cats, setCats] = useState<string[]>([]);
  const imp = useAction();
  return (
    <div className="import-panel">
      <textarea
        value={content}
        onChange={(e) => setContent(e.target.value)}
        placeholder="One keyword per line (txt), or a JSON array of strings"
      />
      <div className="import-controls">
        <select value={format} onChange={(e) => setFormat(e.target.value as "txt" | "json")}>
          <option value="txt">Plain text</option>
          <option value="json">JSON</option>
        </select>
        <input value={note} onChange={(e) => setNote(e.target.value)} placeholder="note (optional)" />
        <ActionButton
          phase={imp.phase}
          className="primary"
          icon={<Upload size={14} />}
          label="Import"
          pendingLabel="Importing…"
          successLabel="Imported"
          disabled={!content.trim()}
          onClick={() =>
            imp.run(
              async () => {
                const res = await api.importKeywords2({
                  content,
                  format,
                  note: note.trim() || undefined,
                  categories: cats,
                });
                setContent("");
                onDone();
                pushToast(
                  `Inserted ${res.inserted}, ${res.duplicates} duplicate(s)${typeof res.parsed === "number" ? ` (parsed ${res.parsed})` : ""}`,
                  "ok",
                );
              },
              { onError },
            )
          }
        />
      </div>
      {categories.length > 0 && (
        <div className="cat-picker">
          {categories.map((c) => (
            <label key={c.code} className={cats.includes(c.code) ? "on" : ""}>
              <input
                type="checkbox"
                checked={cats.includes(c.code)}
                onChange={(e) =>
                  setCats((cur) => (e.target.checked ? [...cur, c.code] : cur.filter((x) => x !== c.code)))
                }
              />
              <span className={`sev sev-${c.severity}`}>{c.label}</span>
            </label>
          ))}
        </div>
      )}
    </div>
  );
}

function CategoriesPanel({
  categories,
  onChanged,
  pushToast,
  onError,
}: {
  categories: ModerationCategory[];
  onChanged: () => void;
  pushToast: (t: string, tone?: Toast["tone"]) => void;
  onError: (m: string) => void;
}) {
  const [code, setCode] = useState("");
  const [label, setLabel] = useState("");
  const [severity, setSeverity] = useState("medium");
  const add = useAction();
  return (
    <div className="mod-panel">
      <div className="cat-add">
        <input
          value={code}
          onChange={(e) => setCode(e.target.value)}
          placeholder="code (a-z0-9_)"
          style={{ fontFamily: "var(--mono)" }}
        />
        <input value={label} onChange={(e) => setLabel(e.target.value)} placeholder="label" style={{ flex: 1 }} />
        <select value={severity} onChange={(e) => setSeverity(e.target.value)}>
          {["critical", "high", "medium", "low"].map((s) => (
            <option key={s} value={s}>
              {s}
            </option>
          ))}
        </select>
        <ActionButton
          phase={add.phase}
          className="primary"
          icon={<Plus size={14} />}
          label="Add"
          pendingLabel="…"
          successLabel="Added"
          disabled={!code.trim() || !label.trim()}
          onClick={() =>
            add.run(
              async () => {
                await api.addCategories([{ code: code.trim(), label: label.trim(), severity }]);
                setCode("");
                setLabel("");
                onChanged();
                pushToast("Category added", "ok");
              },
              { onError },
            )
          }
        />
      </div>
      {categories.length === 0 ? (
        <Empty icon={<Tag size={20} />} label="No categories yet." />
      ) : (
        <table>
          <thead>
            <tr>
              <th>Category</th>
              <th>Code</th>
              <th>Severity</th>
              <th>Description</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {categories.map((c) => (
              <tr key={c.code} style={{ cursor: "default" }}>
                <td>
                  <span className={`sev sev-${c.severity}`}>{c.label}</span>
                </td>
                <td className="mono">{c.code}</td>
                <td style={{ color: "var(--muted-foreground)" }}>{c.severity}</td>
                <td style={{ color: "var(--muted-foreground)" }}>{c.description || "—"}</td>
                <td>
                  <DeleteButton
                    confirm={`Delete category "${c.code}"?`}
                    onDelete={async () => {
                      await api.deleteCategory(c.code);
                      onChanged();
                      pushToast("Category deleted", "info");
                    }}
                    onError={onError}
                  />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

type Candidate = ExtractedKeyword & { include: boolean };

function ExtractPanel({
  profiles,
  categories,
  onWritten,
  pushToast,
  onError,
}: {
  profiles: ModelProfile[];
  categories: ModerationCategory[];
  onWritten: () => void;
  pushToast: (t: string, tone?: Toast["tone"]) => void;
  onError: (m: string) => void;
}) {
  const [text, setText] = useState("");
  const [sessionId, setSessionId] = useState("");
  const [modelId, setModelId] = useState<number | null>(null);
  const [candidates, setCandidates] = useState<Candidate[] | null>(null);
  const [modelName, setModelName] = useState("");
  const extract = useAction();

  return (
    <div className="mod-panel extract">
      <div className="extract-input">
        <textarea
          value={text}
          onChange={(e) => setText(e.target.value)}
          placeholder="Paste suspicious content to mine for high-risk keywords, or reference a banned session below…"
        />
        <div className="extract-controls">
          <label>
            Model
            <select value={modelId ?? ""} onChange={(e) => setModelId(e.target.value ? Number(e.target.value) : null)}>
              <option value="">Default active profile</option>
              {profiles.map((p) => (
                <option key={p.id} value={p.id}>
                  {p.name} · {p.model}
                </option>
              ))}
            </select>
          </label>
          <label>
            Banned session id
            <input value={sessionId} onChange={(e) => setSessionId(e.target.value)} placeholder="optional" />
          </label>
          <ActionButton
            phase={extract.phase}
            className="primary"
            icon={<Sparkles size={14} />}
            label="Extract with AI"
            pendingLabel="Analyzing…"
            successLabel="Done"
            disabled={!text.trim() && !sessionId.trim()}
            onClick={() =>
              extract.run(
                async () => {
                  const res = await api.extractKeywords({
                    text: text.trim() || undefined,
                    banned_session_id: sessionId.trim() ? Number(sessionId) : undefined,
                    model_profile_id: modelId ?? undefined,
                  });
                  setCandidates(res.candidates.map((c) => ({ ...c, include: true })));
                  setModelName(res.model);
                  if (res.candidates.length === 0) pushToast("No high-risk keywords found", "info");
                },
                { onError },
              )
            }
          />
        </div>
      </div>

      {candidates && candidates.length > 0 && (
        <CandidateEditor
          candidates={candidates}
          setCandidates={setCandidates}
          modelName={modelName}
          categories={categories}
          onWritten={() => {
            setCandidates(null);
            setText("");
            onWritten();
          }}
          pushToast={pushToast}
        />
      )}
    </div>
  );
}

/**
 * Group selected candidates by their (known) category set and write each group
 * into the live blocklist. Returns the number of keywords actually inserted.
 */
async function writeCandidates(
  candidates: Candidate[],
  categories: ModerationCategory[],
): Promise<number> {
  const known = new Set(categories.map((c) => c.code));
  const selected = candidates.filter((c) => c.include && c.keyword.trim());
  const groups = new Map<string, string[]>();
  for (const c of selected) {
    const key = [...new Set(c.categories.filter((x) => known.has(x)))].sort().join(",");
    const arr = groups.get(key) ?? [];
    arr.push(c.keyword.trim());
    groups.set(key, arr);
  }
  let inserted = 0;
  for (const [key, keywords] of groups) {
    const res = await api.importKeywords2({
      content: JSON.stringify(keywords),
      format: "json",
      note: "ai-extracted",
      categories: key ? key.split(",") : [],
    });
    inserted += res.inserted;
  }
  return inserted;
}

/** Editable list of AI-suggested keywords with a "write selected" action. */
function CandidateEditor({
  candidates,
  setCandidates,
  modelName,
  categories,
  onWritten,
  pushToast,
}: {
  candidates: Candidate[];
  setCandidates: (fn: (cur: Candidate[] | null) => Candidate[] | null) => void;
  modelName: string;
  categories: ModerationCategory[];
  onWritten: () => void;
  pushToast: (t: string, tone?: Toast["tone"]) => void;
}) {
  const write = useAction();
  const selectedCount = candidates.filter((c) => c.include && c.keyword.trim()).length;

  const update = (i: number, patch: Partial<Candidate>) =>
    setCandidates((cur) => (cur ? cur.map((c, j) => (j === i ? { ...c, ...patch } : c)) : cur));

  return (
    <div className="candidates">
      <div className="panel-head">
        <h3>AI candidates · {modelName}</h3>
        <ActionButton
          phase={write.phase}
          className="primary"
          icon={<Save size={14} />}
          label={`Write ${selectedCount} selected`}
          pendingLabel="Writing…"
          successLabel="Written"
          disabled={selectedCount === 0}
          onClick={() => {
            if (!window.confirm(`Write ${selectedCount} keyword(s) into the live blocklist?`)) return;
            write.run(
              async () => {
                const inserted = await writeCandidates(candidates, categories);
                onWritten();
                pushToast(`Wrote ${inserted} keyword(s) to the blocklist`, "ok");
              },
              { onError: (m) => pushToast(m, "error") },
            );
          }}
        />
      </div>
      {candidates.map((c, i) => (
        <div className={`cand ${c.include ? "" : "off"}`} key={`${c.keyword}-${i}`}>
          <input type="checkbox" checked={c.include} onChange={(e) => update(i, { include: e.target.checked })} />
          <div className="cand-body">
            <input className="mono" value={c.keyword} onChange={(e) => update(i, { keyword: e.target.value })} />
            <div className="cand-meta">
              <span className={`sev sev-${c.severity}`}>{c.severity}</span>
              <input
                value={c.categories.join(",")}
                placeholder="categories"
                onChange={(e) =>
                  update(i, { categories: e.target.value.split(",").map((s) => s.trim()).filter(Boolean) })
                }
              />
            </div>
            {c.rationale && <p className="why">{c.rationale}</p>}
          </div>
        </div>
      ))}
    </div>
  );
}

function CategoryBadge({ code, cat }: { code: string; cat?: ModerationCategory }) {
  return (
    <span className={`sev sev-${cat?.severity ?? "medium"}`} title={cat?.description || code}>
      {cat?.label ?? code}
    </span>
  );
}

function DeleteButton({
  confirm,
  onDelete,
  onError,
}: {
  confirm: string;
  onDelete: () => Promise<void>;
  onError: (m: string) => void;
}) {
  const a = useAction();
  return (
    <ActionButton
      phase={a.phase}
      className="danger"
      icon={<Trash2 size={13} />}
      label="Delete"
      pendingLabel="…"
      successLabel="✓"
      onClick={() => {
        if (!window.confirm(confirm)) return;
        a.run(onDelete, { onError });
      }}
    />
  );
}

function Pager({
  offset,
  total,
  count,
  hasMore,
  onPrev,
  onNext,
}: {
  offset: number;
  total: number;
  count: number;
  hasMore: boolean;
  onPrev: () => void;
  onNext: () => void;
}) {
  return (
    <div className="pager">
      <span>
        {total === 0 ? "0" : `${offset + 1}–${offset + count}`} of {total}
      </span>
      <span className="spacer" />
      <button disabled={offset === 0} onClick={onPrev}>
        ‹ Prev
      </button>
      <button disabled={!hasMore} onClick={onNext}>
        Next ›
      </button>
    </div>
  );
}

// ---------------------------------------------------------------------------
// Shared primitives
// ---------------------------------------------------------------------------

function ActionButton({
  phase,
  onClick,
  icon,
  label,
  pendingLabel,
  successLabel,
  className,
  disabled,
  title,
}: {
  phase: Phase;
  onClick: () => void;
  icon?: ReactNode;
  label: string;
  pendingLabel?: string;
  successLabel?: string;
  className?: string;
  disabled?: boolean;
  title?: string;
}) {
  const showIcon =
    phase === "pending" ? (
      <LoaderCircle size={15} className="spin" />
    ) : phase === "success" ? (
      <CheckCircle2 size={15} />
    ) : phase === "error" ? (
      <XCircle size={15} />
    ) : (
      icon
    );
  const showLabel =
    phase === "pending"
      ? pendingLabel ?? "Working…"
      : phase === "success"
        ? successLabel ?? "Done"
        : phase === "error"
          ? "Retry"
          : label;
  return (
    <button
      className={`${className ?? ""} ${phase === "error" ? "shake" : ""}`}
      disabled={disabled || phase === "pending"}
      onClick={onClick}
      title={title}
    >
      {showIcon}
      <span>{showLabel}</span>
    </button>
  );
}

function StatCell({ label, value, tone }: { label: string; value: number; tone?: string }) {
  const prev = useRef(value);
  const [flash, setFlash] = useState(false);
  useEffect(() => {
    if (prev.current !== value) {
      prev.current = value;
      setFlash(true);
      const t = window.setTimeout(() => setFlash(false), 600);
      return () => window.clearTimeout(t);
    }
  }, [value]);
  return (
    <div className={`stat ${tone ?? ""} ${flash ? "flash" : ""}`}>
      <span>{label}</span>
      <b>{value}</b>
    </div>
  );
}

function Toasts({ toasts }: { toasts: Toast[] }) {
  return (
    <div className="toasts">
      {toasts.map((t) => (
        <div key={t.id} className={`toast ${t.tone}`}>
          {t.tone === "ok" ? <CheckCircle2 size={15} /> : t.tone === "error" ? <XCircle size={15} /> : <Sparkles size={15} />}
          <span>{t.text}</span>
        </div>
      ))}
    </div>
  );
}

function Json({ title, value }: { title?: string; value: unknown }) {
  return (
    <div className="json">
      {title && <h3>{title}</h3>}
      <pre>{value ? JSON.stringify(value, null, 2) : "—"}</pre>
    </div>
  );
}

function Text({ title, value }: { title: string; value: string }) {
  return (
    <div className="text">
      <h3>{title}</h3>
      <pre>{value || "—"}</pre>
    </div>
  );
}

function Skeleton({ lines }: { lines: number }) {
  return (
    <div className="skeleton" style={{ padding: 12 }}>
      {Array.from({ length: lines }).map((_, i) => (
        <i key={i} style={{ width: `${90 - i * 10}%` }} />
      ))}
    </div>
  );
}

function Empty({
  icon,
  label,
  children,
}: {
  icon?: ReactNode;
  label: string;
  children?: ReactNode;
}) {
  return (
    <div className="empty">
      {icon}
      <span>{label}</span>
      {children}
    </div>
  );
}

/** Render `text` with every (case-insensitive) occurrence of `term` marked. */
function Highlight({ text, term }: { text: string; term: string }) {
  const needle = term.trim().toLowerCase();
  if (!needle) return <>{text}</>;
  const lower = text.toLowerCase();
  // toLowerCase can change length (e.g. Turkish "İ" -> "i̇"), which desyncs
  // `lower` offsets from `text` and would mis-slice; fall back to plain text.
  if (lower.length !== text.length) return <>{text}</>;
  const parts: ReactNode[] = [];
  let i = 0;
  let key = 0;
  while (i < text.length) {
    const idx = lower.indexOf(needle, i);
    if (idx === -1) {
      parts.push(text.slice(i));
      break;
    }
    if (idx > i) parts.push(text.slice(i, idx));
    parts.push(<mark key={key++}>{text.slice(idx, idx + needle.length)}</mark>);
    i = idx + needle.length;
  }
  return <>{parts}</>;
}

// ---------------------------------------------------------------------------
// Pure helpers
// ---------------------------------------------------------------------------

function itemPhase(item: ReviewItemBase): "reviewing" | "unban" | "keep" | "failed" | "other" {
  if (item.item_status === "model_failed" || item.item_status === "action_failed") return "failed";
  if (item.decision === "unban") return "unban";
  if (item.decision === "keep_banned") return "keep";
  if (item.item_status === "queued" || item.item_status === "prompted") return "reviewing";
  return "other";
}

function pkStr(packet: unknown, key: string): string {
  if (packet && typeof packet === "object" && key in packet) {
    const v = (packet as Record<string, unknown>)[key];
    return typeof v === "string" ? v : "";
  }
  return "";
}

function pkNum(packet: unknown, key: string): number | null {
  if (packet && typeof packet === "object" && key in packet) {
    const v = (packet as Record<string, unknown>)[key];
    return typeof v === "number" && Number.isFinite(v) ? v : null;
  }
  return null;
}

function pkArr(packet: unknown, key: string): string[] {
  if (packet && typeof packet === "object" && key in packet) {
    const v = (packet as Record<string, unknown>)[key];
    return Array.isArray(v) ? v.map(String) : [];
  }
  return [];
}

interface PacketReviewMetaView {
  mode: string;
  reason: string;
  originalChars: number | null;
  keptChars: number | null;
  omittedPreviewItems: string[];
}

function packetReviewMeta(packet: unknown): PacketReviewMetaView | null {
  const mode = pkStr(packet, "packet_mode");
  const reason = pkStr(packet, "truncation_reason");
  const originalChars = pkNum(packet, "original_review_text_chars");
  const keptChars = pkNum(packet, "kept_review_text_chars");
  const omittedPreviewItems = pkArr(packet, "omitted_preview_items");
  if (!mode && !reason && originalChars === null && keptChars === null && omittedPreviewItems.length === 0) {
    return null;
  }
  return {
    mode,
    reason,
    originalChars,
    keptChars,
    omittedPreviewItems,
  };
}

function summaryPacketReviewMeta(item: Pick<
  ReviewItemSummary,
  | "packet_mode"
  | "truncation_reason"
  | "original_review_text_chars"
  | "kept_review_text_chars"
  | "omitted_preview_items"
>): PacketReviewMetaView | null {
  if (
    !item.packet_mode &&
    !item.truncation_reason &&
    item.original_review_text_chars === null &&
    item.kept_review_text_chars === null &&
    item.omitted_preview_items.length === 0
  ) {
    return null;
  }
  return {
    mode: item.packet_mode,
    reason: item.truncation_reason ?? "",
    originalChars: item.original_review_text_chars,
    keptChars: item.kept_review_text_chars,
    omittedPreviewItems: item.omitted_preview_items,
  };
}

function PacketReviewMeta({ meta }: { meta: PacketReviewMetaView }) {
  const chars =
    meta.originalChars !== null && meta.keptChars !== null
      ? `${meta.keptChars.toLocaleString()} / ${meta.originalChars.toLocaleString()} chars`
      : "";
  return (
    <div className="packet-meta">
      {meta.mode && <span className="chip">{meta.mode.replaceAll("_", " ")}</span>}
      {chars && <span className="chip">{chars}</span>}
      {meta.reason && <span className="chip warn">{meta.reason}</span>}
      {meta.omittedPreviewItems.length > 0 && (
        <span className="chip">{meta.omittedPreviewItems.length} preview omission(s)</span>
      )}
    </div>
  );
}

function parseCandidates(value: unknown): KeywordCandidate[] {
  if (!Array.isArray(value)) return [];
  return value
    .map((raw) => {
      const c = raw as Partial<KeywordCandidate>;
      return {
        keyword: String(c.keyword ?? ""),
        categories: Array.isArray(c.categories) ? c.categories.map(String) : [],
        rationale: String(c.rationale ?? ""),
        confidence: Number(c.confidence ?? 0),
      };
    })
    .filter((c) => c.keyword.trim());
}

function profileToDraft(p: ModelProfile): ProfileDraft {
  return {
    name: p.name,
    provider: p.provider,
    base_url: p.base_url,
    model: p.model,
    api_key_env: p.api_key_env,
    api_key_source: p.has_api_key ? "manual" : p.api_key_env ? "environment" : "none",
    api_key: "",
    has_stored_api_key: p.has_api_key,
    temperature: p.temperature,
    max_tokens: p.max_tokens,
    timeout_ms: p.timeout_ms,
    is_default: p.is_default,
    disabled: p.disabled,
  };
}

function validateProfileCredentials(draft: ProfileDraft) {
  if (draft.api_key_source === "environment" && !draft.api_key_env.trim()) {
    throw new Error("Enter an API key environment variable");
  }
  if (
    draft.api_key_source === "manual" &&
    !draft.api_key.trim() &&
    !draft.has_stored_api_key
  ) {
    throw new Error("Enter an API key");
  }
}

function profilePayload(draft: ProfileDraft, editing: boolean): ModelProfileInput {
  const payload: ModelProfileInput = {
    name: draft.name.trim(),
    provider: draft.provider,
    base_url: draft.base_url.trim(),
    model: draft.model.trim(),
    api_key_env: draft.api_key_source === "environment" ? draft.api_key_env.trim() : "",
    temperature: draft.temperature,
    max_tokens: draft.max_tokens,
    timeout_ms: Math.max(1, draft.timeout_ms),
    is_default: draft.is_default,
    disabled: draft.is_default ? false : draft.disabled,
  };
  if (draft.api_key_source !== "manual") {
    payload.api_key = null;
  } else if (draft.api_key.trim()) {
    payload.api_key = draft.api_key.trim();
  } else if (!editing || !draft.has_stored_api_key) {
    payload.api_key = null;
  }
  return payload;
}

function optNum(value: string): number | null {
  if (!value.trim()) return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function optInt(value: string): number | null {
  const n = optNum(value);
  return n === null ? null : Math.trunc(n);
}

function evStr(payload: unknown, key: string): string {
  if (payload && typeof payload === "object" && key in payload) {
    const v = (payload as Record<string, unknown>)[key];
    return typeof v === "string" ? v : "";
  }
  return "";
}

function evNum(payload: unknown, key: string): number | null {
  if (payload && typeof payload === "object" && key in payload) {
    const v = (payload as Record<string, unknown>)[key];
    return typeof v === "number" ? v : null;
  }
  return null;
}

function prettyEvent(type: string): string {
  return type.replace(/_/g, " ").replace(/^\w/, (c) => c.toUpperCase());
}

function ago(ms: number): string {
  const d = Date.now() - ms;
  if (d < 1500) return "just now";
  const s = Math.floor(d / 1000);
  if (s < 60) return `${s}s ago`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m ago`;
  const h = Math.floor(m / 60);
  if (h < 24) return `${h}h ago`;
  return new Date(ms).toLocaleString();
}

function clockTime(ms: number): string {
  return new Date(ms).toLocaleTimeString();
}

/** Full calendar date + time (`YYYY-MM-DD HH:mm`) for session timestamps. */
function fullDate(ms: number): string {
  const d = new Date(ms);
  const p = (n: number) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}`;
}
