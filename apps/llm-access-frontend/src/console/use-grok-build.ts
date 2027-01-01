import { useCallback, useEffect, useRef, useState } from "react";
import { gatewayApi } from "./gateway-api";
import { activityPath, inventoryChanged, inventoryPath, operation, verified,
  type Activity, type Change, type Inventory } from "./grok-build";
import { openOAuthManagerWindow } from "./oauth-manager";

type Notice = { error: boolean; text: string };
const sampleMs = 5_000;

async function readActivity(signal: AbortSignal) {
  const activity = await gatewayApi.request<Activity>(activityPath, { signal },
    { readBody: true, timeoutMs: 8_000 });
  if (!Array.isArray(activity?.accounts) || !activity.schedule) throw new Error("Missing activity");
  return activity;
}

async function readInventory(signal: AbortSignal) {
  const inventory = await gatewayApi.request<Inventory>(inventoryPath, { signal }, { readBody: true, timeoutMs: 15_000 });
  if (!Array.isArray(inventory?.accounts) || !Array.isArray(inventory?.logins)) throw new Error("Missing accounts");
  return inventory;
}

function writeMessage(change: Change, error: unknown) {
  const message = error instanceof Error ? error.message : "";
  if (/changed|exists|unbound|not found|invalid login/i.test(message)) {
    return "账号或登录已变更。请关闭编辑窗口，核对最新列表后重试。";
  }
  if (change.kind === "sync") return "额度同步失败，已保留最近一次有效记录。请检查登录或稍后重试。";
  return "未能确认变更结果，请先刷新列表核对，避免重复操作。";
}

export function useGrokBuild() {
  const [inventory, setInventory] = useState<Inventory>();
  const [activity, setActivity] = useState<Activity>();
  const [notice, setNotice] = useState<Notice>();
  const [inventoryError, setInventoryError] = useState(false);
  const [activityError, setActivityError] = useState(false);
  const [busy, setBusy] = useState("");
  const [reading, setReading] = useState(false);
  const [opening, setOpening] = useState(false);
  const [awaitingLogin, setAwaitingLogin] = useState(false);
  const reload = useRef<() => void>(() => {});
  const resume = useRef<() => void>(() => {});
  const saving = useRef(false);
  const guard = useRef<AbortController | null>(null);
  const previous = useRef<Activity | undefined>(undefined);
  const current = useRef<Inventory | undefined>(undefined);
  const oauth = useRef(false);
  const timer = useRef<number | undefined>(undefined);
  const mounted = useRef(false);

  const receive = useCallback((data: Inventory) => {
    current.current = data;
    setInventory(data);
    setInventoryError(false);
  }, []);

  useEffect(() => {
    mounted.current = true;
    let failures = 0;
    let dirty = true;
    const next = (delay: number) => {
      window.clearTimeout(timer.current);
      if (!document.hidden && mounted.current) timer.current = window.setTimeout(() => void poll(false), delay);
    };
    const poll = async (force: boolean) => {
      if (saving.current || document.hidden || !mounted.current) return;
      window.clearTimeout(timer.current);
      if (force) dirty = true;
      guard.current?.abort();
      const reader = new AbortController();
      guard.current = reader;
      const { signal } = reader;
      if (force) setReading(true);
      let sample: Activity | undefined;
      try {
        const initial = dirty || !current.current;
        const [live, stored] = await Promise.allSettled([
          readActivity(signal), initial ? readInventory(signal) : undefined,
        ]);
        if (signal.aborted) return;
        if (live.status === "fulfilled") {
          sample = live.value;
          setActivity(sample);
          setActivityError(false);
          if (previous.current && !initial && inventoryChanged(previous.current, sample, current.current?.accounts ?? [])) dirty = true;
          previous.current = sample;
        } else {
          setActivity(undefined);
          setActivityError(true);
        }
        if (initial || dirty) {
          if (stored.status === "rejected") throw stored.reason;
          const data = stored.value ?? await readInventory(signal);
          if (signal.aborted) return;
          receive(data);
          dirty = false;
        }
        failures = sample ? 0 : failures + 1;
      } catch {
        if (!signal.aborted) {
          setInventoryError(true);
          failures++;
          dirty = true;
        }
      } finally {
        if (!signal.aborted) {
          setReading(false);
          next(failures ? Math.min(60_000, 5_000 * 2 ** failures) : sampleMs);
        }
      }
    };
    reload.current = () => { void poll(true); };
    resume.current = () => next(sampleMs);
    const visibility = () => {
      if (document.hidden) {
        window.clearTimeout(timer.current);
        if (!saving.current) guard.current?.abort();
        return;
      }
      void poll(true);
    };
    const focus = () => {
      if (!oauth.current || document.hidden) return;
      oauth.current = false;
      void poll(true);
    };
    void poll(true);
    document.addEventListener("visibilitychange", visibility);
    window.addEventListener("focus", focus);
    return () => {
      mounted.current = false;
      guard.current?.abort();
      window.clearTimeout(timer.current);
      document.removeEventListener("visibilitychange", visibility);
      window.removeEventListener("focus", focus);
    };
  }, [receive]);

  const login = async (add = false, account?: string) => {
    if (opening || saving.current) return;
    setNotice(undefined);
    setOpening(true);
    try {
      await openOAuthManagerWindow("grok", account, add);
      oauth.current = true;
      if (add) setAwaitingLogin(true);
    } catch {
      setNotice({ error: true, text: "打开 OAuth 管理失败。请检查弹窗权限、管理令牌和 Grok 网关连接。" });
    } finally {
      setOpening(false);
    }
  };

  const save = async (change: Change) => {
    if (saving.current) return false;
    saving.current = true;
    const name = change.kind === "bind" ? change.settings.name : change.account.name;
    setBusy(name);
    setReading(false);
    setNotice(undefined);
    guard.current?.abort();
    window.clearTimeout(timer.current);
    const writer = new AbortController();
    guard.current = writer;
    const { signal } = writer;
    let confirmed = false;
    try {
      const { path, init } = operation(change);
      await gatewayApi.request(path, { ...init, signal }, { readBody: true, timeoutMs: change.kind === "sync" ? 120_000 : 30_000 });
      const [data, sample] = await Promise.all([readInventory(signal), readActivity(signal)]);
      if (signal.aborted) return false;
      receive(data);
      previous.current = sample;
      setActivity(sample);
      setActivityError(false);
      if (!verified(change, data, sample)) throw new Error("Unconfirmed");
      confirmed = true;
      if (change.kind === "bind") setAwaitingLogin(false);
      const message = { rpm: "RPM 上限已更新", status: change.kind === "status" && change.status === "active" ? "账号已启用" : "账号已停用",
        bind: "已加入账号池，请核对可用路由", sync: "已同步上游额度" }[change.kind];
      setNotice({ error: false, text: name + " · " + message });
      return true;
    } catch (error) {
      if (!signal.aborted) setNotice({ error: true, text: writeMessage(change, error) });
      return false;
    } finally {
      saving.current = false;
      if (mounted.current) {
        setBusy("");
        if (confirmed) {
          // A read-back already supplied both snapshots. Resume light sampling.
          resume.current();
        } else reload.current();
      }
    }
  };

  return { inventory, activity, inventoryError, activityError, busy, reading, opening, notice, login, save,
    awaitingLogin, dismissLogin: () => setAwaitingLogin(false),
    dismiss: () => setNotice(undefined), refresh: () => reload.current() };
}
