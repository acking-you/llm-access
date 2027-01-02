import type { RefusalSample } from "./kiro-refusals";
import type { SecurityEvent } from "./kiro-security";

const day = 86_400_000;
const restriction = (s: RefusalSample) => s.reason === "excessive_refusals" || s.reason === "model_restricted";

/** Correlate observations, never derive account access from a refusal. */
export function refusalSignals(samples: RefusalSample[], events: SecurityEvent[], at: number) {
  const history = new Map<string, RefusalSample[]>();
  const sessions = new Map<string, Set<string>>();
  const tools = new Map<string, Set<string>>();
  const restrictions = new Set<string>();
  for (const sample of samples) {
    if (sample.observed_at_ms > at || sample.scope !== "inference") continue;
    const name = sample.account_name;
    const rows = history.get(name) ?? [];
    rows.push(sample);
    history.set(name, rows);
    if (sample.observed_at_ms < at - day) continue;
    if (restriction(sample)) restrictions.add(name);
    add(sessions, sample.session_tag, name, 16);
    add(tools, sample.tool_signature, name, 24);
  }
  const changes = events.filter(e => e.observed_at_ms <= at &&
    (e.kind === "claude_lost" || e.kind === "claude_recovered" || e.kind === "claude_restricted"))
    .map(event => {
      const prior = (history.get(event.account_name) ?? []).filter(s =>
        s.observed_at_ms <= event.observed_at_ms && s.observed_at_ms > event.observed_at_ms - day);
      return { event, count: prior.length, restrictions: prior.filter(restriction).length };
    });
  return { changes, restrictions: Array.from(restrictions), sessions: repeated(sessions), tools: repeated(tools) };
}

function add(map: Map<string, Set<string>>, tag: string | undefined, name: string, size: number) {
  if (!tag || tag.length !== size || !/^[a-f0-9]+$/.test(tag)) return;
  const group = map.get(tag) ?? new Set<string>();
  group.add(name);
  map.set(tag, group);
}
function repeated(map: Map<string, Set<string>>) {
  return Array.from(map, ([tag, names]) => ({tag, accounts: names.size}))
    .filter(d => d.accounts > 1).sort((a,b) => b.accounts - a.accounts);
}
