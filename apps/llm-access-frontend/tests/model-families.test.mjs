import assert from "node:assert/strict";
import test from "node:test";
import {
  changeTarget, familyOf, inventoryOf, liftgate, mappedTarget, previewAlias, sameMappings, validTarget,
} from "../src/console/model-families.ts";
import { previewStage } from "../src/console/fallback-graph.ts";

const catalog = {
  defaults: { opus: "latest:opus", fable: "latest:opus", sonnet: "latest:sonnet", haiku: "latest:haiku" },
  latest: { opus: "claude-opus-5-10", sonnet: "claude-sonnet-5-6", haiku: "claude-haiku-5-5" },
  otherwise: "latest:sonnet", models: [], source: "instance", sources: { haiku: "bundled" },
};

test("preview recognizes whole Claude and GPT family tokens across version spellings", () => {
  for (const [name, expected] of [
    ["5-6-opus", "opus"], ["56-sonnet", "sonnet"], ["Opus5.6", "opus"], ["ClaudeOpus56", "opus"], ["claude-opus5.6[1m]", "opus"],
    ["sonnet5.6", "sonnet"], ["Claude Opus 4.8", "opus"], ["anthropic/claude-3-5-haiku-20241022", "haiku"],
    ["us.anthropic.claude-sonnet-4-5-v1:0", "sonnet"], ["fable-5.2[1m]", "fable"],
    ["openai/gpt-5.5", "gpt"], ["GPT5.5-pro", "gpt-pro"], ["gpt-5-codex-mini", "gpt-mini"],
    ["gpt-4.1-nano", "gpt-nano"], ["gpt-5.6-codex", "gpt-codex"], ["gpt-5.6-sol", "gpt-sol"],
    ["gpt_5.6_terra", "gpt-terra"], ["GPT-5.6-luna", "gpt-luna"], ["gpt-5-astra", "gpt-astra"],
    ["compound-opus", ""], ["gptx", ""], ["claude-opuslike-5", ""], ["", ""], ["gpt" + "5".repeat(254), ""],
  ]) assert.equal(familyOf(name), expected, name);
});

test("defaults are destination-local, non-recursive, reversible and can follow a family or pin an ID", () => {
  assert.equal(validTarget(liftgate, "latest:fable", catalog), false);
  assert.equal(validTarget(liftgate, "claude-fable-5-2", catalog), false);
  assert.equal(validTarget(liftgate, "latest:opus", catalog), true);
  const opus = changeTarget([], liftgate, "opus", "claude-opus-4-6");
  const rules = changeTarget(opus, liftgate, "gpt", "latest:haiku");
  assert.equal(mappedTarget(catalog, rules, liftgate, "fable").model, catalog.latest.opus);
  assert.equal(mappedTarget(catalog, rules, liftgate, "opus").model, "claude-opus-4-6");
  assert.equal(mappedTarget(catalog, rules, liftgate, "gpt").source, "bundled");
  assert.equal(mappedTarget(catalog, rules, liftgate, "gpt-sol").model, catalog.latest.sonnet);
  assert.equal(mappedTarget(catalog, rules, "cursor", "gpt", "gpt-5").model, "gpt-5");
  assert.ok(sameMappings(opus, changeTarget(rules, liftgate, "gpt")));
  assert.ok(sameMappings(rules, [...rules].reverse()));
  assert.equal(inventoryOf({ services: [], liftgate: { catalog }, families: ["opus"] }), null);
  assert.ok(inventoryOf({ services: [], liftgate: { catalog }, families: ["opus"], model_mappings: opus }));
});

test("routing preview preserves explicit aliases, disabled rules and native routing", () => {
  const rules = [ { destination: "cursor", family: "opus", target: "gpt-5-mini" },
    { destination: "custom:s1", family: "opus", target: "gpt-5" } ];
  const model = "claude-opus-5-6";
  const alias = previewAlias({ model_mappings: rules }, model);
  const node = { enabled: true, provider_type: "cursor", priority: 1, weight: 10, models: [{ enabled: true, model: "*" }] };
  const stages = { nodes: [
    { ...node, id: "a" }, { ...node, id: "b", provider_type: "custom", service_id: "s1" },
    { ...node, id: "c", models: [{ enabled: true, model, upstream_model: "exact" }] },
    { ...node, id: "d", enabled: false }, { ...node, id: "e", provider_type: "kiro" },
  ] };
  const rows = previewStage(stages, model, alias);
  assert.deepEqual(rows.map(r => r.upstream), ["gpt-5-mini", "gpt-5", "exact", model, model]);
  assert.equal(rows[3].eligible, false);
  assert.equal(alias({ ...node, managed_routing: {} }), undefined);
});

test("invalid IDs, URLs and arbitrary protected models cannot be saved", () => {
  for (const name of ["latest:opus", "claude-haiku-4-5-20251001", "claude-sonnet-5.5"]) assert.ok(validTarget(liftgate, name));
  for (const name of ["latest:gpt", "", "gpt-5", "claude-opus-0", "claude-haiku-5-preview", "claude-opus-55555555555",
    "claude-haiku-5-5-1-1", "https://host", "../model"]) assert.equal(validTarget(liftgate, name), false);
  assert.equal(validTarget("cursor", "latest:sonnet"), false);
  assert.ok(validTarget("custom:a", "openai/gpt-5.6-sol"));
});
