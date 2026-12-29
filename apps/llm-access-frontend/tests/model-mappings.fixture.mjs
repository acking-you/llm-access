import assert from "node:assert/strict";

const claude = ["opus", "haiku", "fable", "sonnet"];
const latest = { opus: "claude-opus-5-6", haiku: "claude-haiku-5-5", sonnet: "claude-sonnet-5-6" };
export const mappings = {
  services: [{ id: "test", name: "自建节点" }],
  families: [...claude, "gpt", "gpt-pro", "gpt-mini", "gpt-nano", "gpt-codex", "gpt-sol", "gpt-luna", "gpt-terra", "gpt-astra"],
  model_mappings: [],
  liftgate: { enabled: true, rpm: 20, window_seconds: 60, model: latest.sonnet, content_only: true, review_trigger: "keyword_hit",
    catalog: { models: Object.values(latest), latest, source: "instance", otherwise: "latest:sonnet",
      defaults: { opus: "latest:opus", fable: "latest:opus", haiku: "latest:haiku", sonnet: "latest:sonnet" } } },
};

export function saveMappings(body) {
  const update = JSON.parse(body);
  assert.deepEqual(Object.keys(update).sort(), ["mappings", "previous"]);
  assert.deepEqual(update.previous, mappings.model_mappings);
  mappings.model_mappings = update.mappings;
  return mappings;
}

export async function verifyMappings(page, address, shot) {
  const at = address + "/policy/model-mappings";
  await page.goto(address + "/policy/fallback");
  await page.getByRole("link", { name: /管理系列映射/ }).click();
  await page.waitForURL(at);
  const preview = page.locator(".family-preview output code");
  const rule = name => page.getByLabel(name + " 映射规则", { exact: true });
  const button = name => page.getByRole("button", { name, exact: true });
  const save = button("保存全部映射");
  const saved = page.getByText(/已保存全部映射/);
  await preview.getByText(latest.opus).waitFor();
  assert.equal(await save.isDisabled(), true);
  await shot("mappings");
  await rule("Opus").selectOption("latest:haiku");
  assert.equal(await preview.textContent(), latest.opus);
  await button("恢复 Opus 默认规则").click();
  assert.equal(await rule("Fable").locator('option[value="latest:fable"]').count(), 0);
  await rule("Fable").selectOption("latest:sonnet");
  assert.equal(await preview.textContent(), latest.sonnet);
  await button("GPT 9").click();
  await rule("GPT Sol").selectOption("fixed");
  const fixed = page.getByLabel("GPT Sol 固定模型");
  await fixed.fill("gpt-5");
  assert.equal(await save.isDisabled(), true);
  await fixed.fill("claude-fable-5-2");
  assert.equal(await save.isDisabled(), true);
  await fixed.fill("claude-haiku-5-5");
  assert.equal(await preview.textContent(), "claude-haiku-5-5");
  await page.getByLabel("目标节点", { exact: false }).selectOption("custom:test");
  await rule("GPT Sol").selectOption("fixed");
  await fixed.fill("gpt-5-mini");
  await shot("mappings-gpt");
  await save.click();
  await saved.waitFor();
  assert.deepEqual(mappings.model_mappings, [
    { destination: "liftgate-claude-code", family: "fable", target: "latest:sonnet" },
    { destination: "liftgate-claude-code", family: "gpt-sol", target: "claude-haiku-5-5" },
    { destination: "custom:test", family: "gpt-sol", target: "gpt-5-mini" },
  ]);
  await page.reload();
  await preview.getByText(latest.sonnet).waitFor();
  await button("恢复 Fable 默认规则").click();
  await button("GPT 9").click();
  assert.equal(await fixed.inputValue(), "claude-haiku-5-5");
  await button("恢复 GPT Sol 默认规则").click();
  await page.getByLabel("目标节点", { exact: false }).selectOption("custom:test");
  await button("恢复 GPT Sol 默认规则").click();
  await save.click();
  await saved.waitFor();
  assert.deepEqual(mappings.model_mappings, []);
}

export async function verifyNarrowMappings(page, address, shot) {
  await page.goto(address + "/policy/model-mappings");
  await page.getByLabel("Fable 映射规则").waitFor();
  await shot("mobile-mappings");
  await page.getByRole("button", { name: "GPT 9", exact: true }).click();
  await page.getByLabel("GPT Sol 映射规则").selectOption("fixed");
  await shot("mobile-mappings-gpt");
  await page.getByRole("button", { name: "撤销修改" }).click();
}
