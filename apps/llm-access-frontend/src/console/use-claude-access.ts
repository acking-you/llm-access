import { useCallback, useEffect, useRef, useState } from "react";
import { type AccountView, type Check, type Inventory, applyChecks, loadInventory } from "./claude-access";
import { gatewayApi } from "./gateway-api";

export type Progress = { total: number; done: number; stopped: boolean; outcomes: Map<string, Check["outcome"]> };

export function useClaudeAccess() {
  const [view, setView] = useState<Inventory | null>(null);
  const [busy, setBusy] = useState<"read" | "check" | null>(null);
  const [progress, setProgress] = useState<Progress | null>(null);
  const [error, setError] = useState("");
  const [automatic, setAutomatic] = useState(true);
  const [clock, setClock] = useState(Date.now);
  const active = useRef<AbortController | null>(null);

  const read = useCallback(async () => {
    if (active.current) return;
    const controller = new AbortController();
    active.current = controller;
    setBusy("read");
    try {
      const data = await loadInventory(gatewayApi.claudeAccess, controller.signal);
      if (controller.signal.aborted) return;
      setView(data);
      setClock(Date.now());
      setError("");
    } catch {
      if (!controller.signal.aborted) setError("无法完整读取账号列表。请检查管理连接或重新刷新。");
    } finally {
      if (active.current === controller) {
        active.current = null;
        setBusy(null);
      }
    }
  }, []);

  useEffect(() => {
    void read();
    const clockId = window.setInterval(() => setClock(Date.now()), 5000);
    return () => {
      window.clearInterval(clockId);
      active.current?.abort();
      active.current = null;
    };
  }, [read]);

  useEffect(() => {
    if (!automatic) return;
    const refresh = () => {
      if (document.visibilityState === "visible") void read();
    };
    const timer = window.setInterval(refresh, 30_000);
    document.addEventListener("visibilitychange", refresh);
    return () => {
      window.clearInterval(timer);
      document.removeEventListener("visibilitychange", refresh);
    };
  }, [automatic, read]);

  // Freeze the filtered selection for one run. Never rescan a failure in a
  // loop or turn the read-only refresh timer into upstream model discovery.
  async function check(selection: AccountView[]) {
    if (!view || active.current) return;
    const names = selection.filter(row => row.canCheck).map(row => row.name);
    if (!names.length) return;
    const controller = new AbortController();
    active.current = controller;
    const signal = controller.signal;
    setBusy("check");
    setError("");
    const outcomes = new Map<string, Check["outcome"]>();
    const report = (stopped: boolean) => setProgress({ total: names.length, done: outcomes.size, stopped, outcomes: new Map(outcomes) });
    report(false);
    let data = view;
    let failed = false;
    try {
      for (let offset = 0; offset < names.length; offset += view.batch) {
        const batch = names.slice(offset, offset + view.batch);
        signal.throwIfAborted();
        const result = await gatewayApi.checkClaudeAccess(batch, signal);
        signal.throwIfAborted();
        data = applyChecks(data, batch, result);
        for (const item of result.results) outcomes.set(item.name, item.outcome);
        setView(data);
        setClock(Date.now());
        report(false);
      }
    } catch {
      if (active.current !== controller) return;
      failed = !signal.aborted;
      report(true);
    } finally {
      if (active.current === controller) {
        active.current = null;
        // Reconcile RPM, status and account changes even after cancellation.
        await read();
        if (failed) setError("核验中断，已保留完成的批次。可再次核验未更新的账号。");
      }
    }
  }

  const now = view ? view.serverTime + Math.max(0, clock - view.receivedAt) : clock;
  return {
    view, busy, progress, error, automatic, setAutomatic, now, read, check,
    stop: () => active.current?.abort(), dismiss: () => setProgress(null),
  };
}
