import type { JsonObject } from "./model";
import type { RouteNode } from "./fallback-graph";

export const liftgate = "liftgate-claude-code";
export const claudeFamilies = ["opus", "haiku", "fable", "sonnet"];
const gptTiers = ["pro", "codex", "sol", "luna", "terra", "astra"];
export type Mapping = { destination: string; family: string; target: string };
export type Catalog = {
  models: string[];
  defaults: Record<string, string>;
  latest: Record<string, string>;
  otherwise: string;
  source: string;
  sources?: Record<string, string>;
};
export type MappingInventory = {
  families: string[];
  model_mappings: Mapping[];
  services: { id: string; name: string }[];
  liftgate: { enabled: boolean; catalog: Catalog };
};

// Do not replace a missing or malformed snapshot with empty rules on save.
export function inventoryOf(data: JsonObject): MappingInventory | null {
  const inv = data as unknown as MappingInventory;
  const catalog = inv.liftgate?.catalog;
  if (!catalog || !Array.isArray(catalog.models) || !catalog.models.every(id => typeof id === "string")
    || !Array.isArray(inv.services) || !inv.services.every(s => typeof s?.id === "string" && typeof s.name === "string")
    || !Array.isArray(inv.families) || !inv.families.length || !inv.families.every(f => typeof f === "string")
    || !Array.isArray(inv.model_mappings) || !inv.model_mappings.every(m => typeof m?.destination === "string"
      && inv.families.includes(m.family) && typeof m.target === "string")
    || typeof catalog.otherwise !== "string"
    || !catalog.latest || !Object.keys(catalog.latest).length
    || !Object.entries(catalog.latest).every(([f, id]) => claudeFamilies.includes(f) && typeof id === "string")
    || !claudeFamilies.every(f => typeof catalog.defaults?.[f] === "string")) return null;
  return inv;
}

// Keep the read-only preview aligned with ModelFamily::of. The router always
// resolves the original ID itself, never a client-supplied family.
export function familyOf(model: string): string {
  if (model.length > 256 || /[^\x00-\x7f]/.test(model)) return "";
  const name = model.trim().toLowerCase().replace(/:0$/, "").split(/[/:]/).at(-1) || "";
  const [head, ...tokens] = name.slice(name.includes("anthropic.") ? name.indexOf("anthropic.") + 10 : 0)
    .split(/[-_. \[\]]/).filter(Boolean);
  if (/^gpt(?:$|\d)/.test(head)) {
    let tier = "gpt";
    for (const token of tokens) {
      if (token === "mini" || token === "nano") return "gpt-" + token;
      if (gptTiers.includes(token)) tier = "gpt-" + token;
    }
    return tier;
  }
  const tier = (["claude", "5", "55", "56"].includes(head) ? tokens.find(token => !/^\d+$/.test(token)) : head)
    ?.replace(/^claude/, "").replace(/\d+$/, "");
  return tier && claudeFamilies.includes(tier) ? tier : "";
}

export function familyLabel(family: string): string {
  if (!family) return "其他系列";
  if (family === "gpt") return "GPT 常规";
  const tier = family.replace(/^gpt-/, "");
  return (family.startsWith("gpt-") ? "GPT " : "") + tier[0].toUpperCase() + tier.slice(1);
}

export function sourceLabel(source: string): string {
  switch (source) {
    case "instance": return "实例目录";
    case "bundled": return "内置目录";
    case "last_good": return "上次有效目录";
    case "fixed": return "固定版本";
    default: return "";
  }
}

export function validTarget(destination: string, target: string, catalog?: Catalog): boolean {
  if (!/^[A-Za-z0-9._:\[\]\/-]{1,200}$/.test(target) || target.includes("://") || target.includes("..")) return false;
  if (destination !== liftgate) return !target.startsWith("latest:");
  if (target.startsWith("latest:")) return claudeFamilies.includes(target.slice(7))
    && (!catalog || Boolean(catalog.latest[target.slice(7)]));
  if (catalog && !catalog.models.includes(target)) return false;
  if (target.length > 80 || !/^claude-(opus|haiku|sonnet|fable)-\d+(?:[.-]\d+){0,2}$/.test(target)) return false;
  const numbers = target.split(/[-.]/).slice(2).map(Number);
  return numbers[0] > 0 && numbers.every(n => n <= 4294967295);
}

export function mappedTarget(catalog: Catalog, rules: Mapping[], destination: string, family: string, original = "") {
  const target = rules.find(r => r.destination === destination && r.family === family)?.target;
  const baseline = destination === liftgate ? catalog.defaults[family] ?? catalog.otherwise : "";
  const selector = target ?? baseline;
  const follow = selector.startsWith("latest:") ? selector.slice(7) : "";
  const model = follow ? catalog.latest[follow] ?? "" : selector || original;
  const source = follow ? catalog.sources?.[follow] ?? catalog.source : selector ? "fixed" : "";
  return { target, baseline, selector, model, source };
}

export function changeTarget(rows: Mapping[], destination: string, family: string, target?: string): Mapping[] {
  const key = (r: Mapping) => r.destination === destination && r.family === family;
  if (target === undefined) return rows.filter(r => !key(r));
  return rows.some(key) ? rows.map(r => key(r) ? { ...r, target } : r) : [...rows, { destination, family, target }];
}

export function sameMappings(a: Mapping[], b: Mapping[]) {
  return a.length === b.length && a.every(row => b.some(r => r.destination === row.destination && r.family === row.family && r.target === row.target));
}

export function previewAlias(inventory: MappingInventory | null, model: string) {
  const family = familyOf(model);
  const aliases = new Map(inventory?.model_mappings.filter(r => r.family === family).map(r => [r.destination, r.target]));
  return (node: RouteNode) => node.provider_type === "kiro" || node.managed_routing
    ? undefined : aliases.get(node.service_id ? "custom:" + node.service_id : node.provider_type);
}
