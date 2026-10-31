import assert from "node:assert/strict";
import test from "node:test";
import { editableEntries, FALLBACK_SECRET, fieldError, fieldMetadata, KEYWORDS_KEY, matchesSearch, sectionFor, SECTIONS, settingsPatch } from "../src/console/runtime-settings.ts";

test("all editable fields have one group, including unknown future fields", () => {
  const config = { [FALLBACK_SECRET]: "fixture-key", moderation_fallback_api_key_configured: true, future_setting: 3 };
  assert.deepEqual(editableEntries(config).map(([key]) => key), [FALLBACK_SECRET, "future_setting"]);
  for (const key of [FALLBACK_SECRET, "kiro_thinking_guard_refusal_response_en", "codex_client_version", "kiro_stream_idle_timeout_ms", "kiro_cache_snapshot_enabled", "usage_query_base_url", "future_setting"]) {
    assert.equal(SECTIONS.filter(section => section.id === sectionFor(key)).length, 1);
  }
  assert.equal(sectionFor("kiro_thinking_guard_refusal_response_en"), "review");
  assert.equal(sectionFor("kiro_cache_snapshot_enabled"), "cache");
});

test("search supports Chinese, field keys, and multiple case-insensitive words", () => {
  assert.equal(matchesSearch(FALLBACK_SECRET, "API key"), true);
  assert.equal(matchesSearch("kiro_stream_idle_timeout_ms", "kiro timeout"), true);
  assert.equal(matchesSearch(KEYWORDS_KEY, "提示词泄露"), true);
  assert.equal(matchesSearch("codex_client_version", "流式"), false);
  assert.equal(fieldMetadata(FALLBACK_SECRET).label, "Fallback API Key");
});

test("unrelated sparse edits do not resubmit secrets or read-only status flags", () => {
  const source = { [FALLBACK_SECRET]: "fixture-key", moderation_fallback_api_key_configured: true, codex_client_version: "0.153.0" };
  assert.deepEqual(settingsPatch(source, source), {});
  assert.deepEqual(settingsPatch(source, { ...source, codex_client_version: "0.154.0" }), { codex_client_version: "0.154.0" });
  assert.deepEqual(settingsPatch(source, { ...source, [FALLBACK_SECRET]: "" }), { [FALLBACK_SECRET]: "" });
  assert.deepEqual(settingsPatch(source, { ...source, [FALLBACK_SECRET]: "new-fixture-key" }), { [FALLBACK_SECRET]: "new-fixture-key" });
});

test("keyword normalization removes blank lines without hiding unsupported data", () => {
  const source = { [KEYWORDS_KEY]: { identity_probe: ["模型身份"], kiro_environment_probe: [], prompt_exfiltration: [] } };
  const draft = { [KEYWORDS_KEY]: { ...source[KEYWORDS_KEY], identity_probe: [" 模型身份 ", "", "   ", "模型名称"] } };
  const value = settingsPatch(source, draft)[KEYWORDS_KEY];
  assert.deepEqual(value.identity_probe, ["模型身份", "模型名称"]);
  assert.equal(fieldError(KEYWORDS_KEY, value, source[KEYWORDS_KEY]), null);
  assert.ok(fieldError(KEYWORDS_KEY, { ...value, unknown: ["保留数据"] }, source[KEYWORDS_KEY]));
  assert.ok(fieldError(KEYWORDS_KEY, { identity_probe: [42] }, source[KEYWORDS_KEY]));
  assert.ok(fieldError(KEYWORDS_KEY, { identity_probe: ["a"] }, source[KEYWORDS_KEY]));
  assert.ok(fieldError(KEYWORDS_KEY, { identity_probe: [] }, source[KEYWORDS_KEY]));
});

test("invalid numbers remain errors instead of silently becoming zero", () => {
  const key = "kiro_stream_idle_timeout_ms";
  for (const value of ["", "abc", Number.NaN, Infinity, 1.5, 999, 300001]) assert.ok(fieldError(key, value, 90000));
  assert.equal(fieldError(key, 1000, 90000), null);
  assert.equal(fieldError(key, 300000, 90000), null);
  assert.equal(fieldError("codex_usage_pre_subtraction_tokens", 0, 3560), null);
});

test("malformed JSON is rejected and structured JSON is accepted", () => {
  assert.ok(fieldError("kiro_cache_policy_json", "{bad", "{}"));
  assert.equal(fieldError("kiro_cache_policy_json", '{"mode":"formula"}', "{}"), null);
});

test("ordered fallback targets preserve credentials on unrelated edits and validate each destination", () => {
  const key = "moderation_fallback_additional_targets";
  const targets = ["gemini-3.8-flash-tiered", "claude-sonnet-4-6"].map(model => ({ provider_type: "antigravity", base_url: "http://127.0.0.1:19095", api_key: "fixture-secret", model }));
  const source = { [key]: targets, codex_client_version: "old" };
  assert.equal(fieldError(key, targets, targets), null);
  assert.deepEqual(settingsPatch(source, { ...source, codex_client_version: "new" }), { codex_client_version: "new" });
  assert.deepEqual(settingsPatch(source, { ...source, [key]: [...targets].reverse() })[key].map(x => x.model), ["claude-sonnet-4-6", "gemini-3.8-flash-tiered"]);
  for (const patch of [{ model: "" }, { api_key: "" }, { provider_type: "invalid" }, { base_url: "http://host/v1" }, { base_url: "http://user:pass@host" }]) {
    assert.ok(fieldError(key, [{ ...targets[0], ...patch }], targets));
  }
});

test("Kiro account cooldown is editable in seconds with bounded sparse updates", () => {
  const key = "kiro_rate_limit_cooldown_seconds";
  const source = { [key]: 30, kiro_stream_idle_timeout_ms: 300000 };
  assert.equal(matchesSearch(key, "冷却"), true);
  for (const value of [1, 30, 61, 900]) assert.equal(fieldError(key, value, 30), null);
  for (const value of [0, 901, 1.5, "", Number.NaN]) assert.ok(fieldError(key, value, 30));
  assert.deepEqual(settingsPatch(source, { ...source, [key]: 61 }), { [key]: 61 });
});
