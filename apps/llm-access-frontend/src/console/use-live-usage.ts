import { useEffect, useMemo, useState } from "react";
import { gatewayApi, type UsageQuery } from "./gateway-api";
import { liveRows } from "./live-usage";
import { listAt, type JsonObject } from "./model";

interface Slice {
  query: UsageQuery;
  rows: JsonObject[];
  more: boolean;
}

export function useLiveUsage(query: UsageQuery, snapshot: JsonObject, reload: () => Promise<void>) {
  const enabled = !query.offset && query.source !== "archive" && (!query.end_ms || query.end_ms >= Date.now() - 600_000);
  const [paused, setPaused] = useState(false);
  const [expanded, setExpanded] = useState(false);
  const [slice, setSlice] = useState<Slice>();
  const [offline, setOffline] = useState(false);

  useEffect(() => {
    if (!enabled || paused) return;
    let revision = "";
    let timer: number | undefined;
    let request: AbortController | undefined;
    let nextIndexCheck = Date.now() + 60_000;
    let latest: JsonObject[] = [];
    const cancel = () => {
      window.clearTimeout(timer);
      request?.abort();
    };
    const poll = async () => {
      cancel();
      if (document.hidden) return;
      const current = new AbortController();
      request = current;
      let delay = 2500;
      try {
        const page = await gatewayApi.liveUsage(query, expanded ? 50 : 10, revision, current.signal);
        if (current.signal.aborted) return;
        // A gateway from before the live API may ignore view=live and run a
        // normal query. Stop here instead of polling that worker repeatedly.
        if (typeof page.version !== "string" || !Array.isArray(page.events)) {
          setOffline(true);
          return;
        }
        setOffline(false);
        revision = page.version;
        if (page.unchanged !== true) {
          latest = listAt(page, "events");
          setSlice({ query, rows: latest, more: page.more === true });
        }
        if (query.source === "hot" && Date.now() >= nextIndexCheck && latest.some(row => row.live_state === "completed")) {
          nextIndexCheck = Date.now() + 60_000;
          void reload();
        }
      } catch {
        if (current.signal.aborted) return;
        setOffline(true);
        delay = 10_000;
      }
      if (!current.signal.aborted) timer = window.setTimeout(poll, delay);
    };
    const visibility = () => { if (document.hidden) cancel(); else void poll(); };
    void poll();
    document.addEventListener("visibilitychange", visibility);
    return () => {
      cancel();
      document.removeEventListener("visibilitychange", visibility);
    };
  }, [query, enabled, paused, expanded, reload]);

  const active = enabled && slice?.query === query ? slice : undefined;
  const events = useMemo(() => {
    const indexed = listAt(snapshot, "events");
    return active ? liveRows(indexed, active.rows) : indexed;
  }, [active, snapshot]);
  const running = events.filter(row => row.live_state === "running").length;
  const pending = events.filter(row => row.live_state === "completed").length;
  return { enabled, paused, setPaused, expanded, setExpanded, events, pending, running, offline, more: active?.more };
}
