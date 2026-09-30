// Run against an isolated Vite dev server. Every admin request is intercepted.
// FALLBACK_TEST_ORIGIN defaults to http://127.0.0.1:19291.
const { chromium } = await import(
  process.env.PLAYWRIGHT_MODULE ?? "playwright"
);
import assert from "node:assert/strict";
const provider = process.env.FALLBACK_TEST_PROVIDER ?? "codex";
const providerLabel = provider === "kiro" ? "Kiro" : "Codex";
const browser = await chromium.launch({
  headless: true,
  ...(process.env.PLAYWRIGHT_EXECUTABLE
    ? { executablePath: process.env.PLAYWRIGHT_EXECUTABLE }
    : {}),
});
const page = await browser.newPage({ viewport: { width: 1500, height: 1000 } });
const errors = [];
page.on("pageerror", (e) => {
  errors.push(e.message);
  console.log("PAGE ERROR", e.message);
});
page.on("console", (m) => {
  if (m.type() === "error") console.log("CONSOLE ERROR", m.text());
});
await page.route("**/admin/**", async (route) => {
  const path = new URL(route.request().url()).pathname;
  const data = path.endsWith("/models")
    ? {
        models: Array.from(
          { length: 100 },
          (_, i) => `model-${String(i).padStart(3, "0")}-long-model-name`,
        ),
      }
    : {
        services: [
          {
            id: "s",
            name: "Fixture service",
            base_url: "https://fixture.invalid/v1",
            protocol: "responses",
            has_api_key: true,
          },
        ],
      };
  await route.fulfill({ json: data });
});
await page.route("**/__fallback_test", (route) =>
  route.fulfill({
    contentType: "text/html",
    body: `<!doctype html><html><body><div id="root"></div><script type="module">
import RefreshRuntime from '/@react-refresh'; RefreshRuntime.injectIntoGlobalHook(window); window.$RefreshReg$=()=>{}; window.$RefreshSig$=()=>type=>type; window.__vite_plugin_react_preamble_installed__=true;
await import('/@vite/client');
const reactModule=await import('/node_modules/.vite/deps/react.js'); const React=reactModule.default??reactModule;
const dom=await import('/node_modules/.vite/deps/react-dom_client.js'); const createRoot=dom.createRoot??dom.default.createRoot;
const {default:Editor}=await import('/src/console/fallback-editor.tsx');
const {newNode}=await import('/src/console/fallback-graph.ts');
await import('/src/styles.css'); await import('/src/console/console.css'); await import('/src/console/fallback-graph.css');
const a=newNode('custom');a.id='custom';a.name='Custom A';a.service_id='s';a.models=Array.from({length:40},(_,i)=>({model:'selected-'+i,upstream_model:null,enabled:true,weight:null}));
const b=newNode('cursor'); b.id='cursor';b.name='Managed B';
const graph={entry:'a',continue_after_stream_failure:true,stages:[{id:'a',name:'Custom first',strategy:'ordered',next:'b',nodes:[a]},{id:'b',name:'Managed next',strategy:'ordered',next:null,nodes:[b]}]};
createRoot(document.getElementById('root')).render(React.createElement(Editor,{provider:${JSON.stringify(provider)},initial:graph,legacy:false,onClose:()=>window.editorClosed=true,onApply:g=>window.applied=g}));
</script></body></html>`,
  }),
);
await page.goto(
  `${process.env.FALLBACK_TEST_ORIGIN ?? "http://127.0.0.1:19291"}/__fallback_test`,
);
await page.getByRole("button", { name: "从服务读取可选模型" }).click();
const options = page.getByLabel("可选模型列表");
await options.waitFor();
let box = await options.boundingBox();
assert.ok(box.height >= 180, `catalog height ${box.height}`);
await page.getByLabel("筛选可选模型").fill("model-099");
assert.equal(await options.getByRole("checkbox").count(), 1);
await options.getByRole("checkbox").check();
await page.getByLabel("筛选可选模型").fill("model-09");
await page.getByRole("button", { name: "选择筛选结果", exact: true }).click();
await page.getByRole("button", { name: "移除筛选结果", exact: true }).click();
await page.getByLabel("筛选可选模型").fill("model-099");
await options.getByRole("checkbox").check();
await page.screenshot({ path: `/tmp/fallback-${provider}-interaction-desktop.png` });
// Drag API output directly to custom input. The native pool must be retained after it.
const source = page.getByLabel(`连接 ${providerLabel} API`, { exact: true });
const target = page.getByLabel("连接到 Custom first", { exact: true });
await page.locator(".fb-canvas").evaluate((e) => (e.scrollTop = 0));
const from = await source.boundingBox(),
  to = await target.boundingBox();
await page.mouse.move(from.x + from.width / 2, from.y + from.height / 2);
await page.mouse.down();
await page.mouse.move(from.x + 80, from.y + 80, { steps: 4 });
await page.keyboard.press("Escape");
await page.mouse.up();
assert.equal(await page.locator(".fb-draft-wire").count(), 0);
assert.equal(await page.locator(".fb-port.active").count(), 0);
assert.equal(await page.evaluate(() => !!window.editorClosed), false);
await page.mouse.move(from.x + from.width / 2, from.y + from.height / 2);
await page.mouse.down();
await page.mouse.move(to.x + to.width / 2, to.y + to.height / 2, { steps: 16 });
await page.mouse.up();
await page.getByRole("button", { name: "应用到 Key 草稿" }).click();
let result = await page.evaluate(() => window.applied);
assert.equal(result.entry, "a");
assert.equal(result.stages[1].nodes[0].provider_type, provider);
assert.equal(result.stages[2].id, "b");
assert.ok(
  result.stages[0].nodes[0].models.some(
    (m) => m.model === "model-099-long-model-name",
  ),
);
assert.equal(result.stages[0].nodes[0].models.length, 41);
await page.setViewportSize({ width: 390, height: 844 });
await page.reload();
await page.getByRole("button", { name: "从服务读取可选模型" }).click();
await options.waitFor();
box = await options.boundingBox();
assert.ok(box.height >= 180);
await page.getByLabel("筛选可选模型").fill("model-099");
await options.getByRole("checkbox").check();
const overflow = await page.evaluate(
  () => document.documentElement.scrollWidth > window.innerWidth,
);
assert.equal(overflow, false);
await page.screenshot({ path: `/tmp/fallback-${provider}-interaction-mobile.png` });
assert.deepEqual(errors, []);
console.log(
  JSON.stringify({
    desktopCatalogHeight: 250,
    mobileCatalogHeight: box.height,
    entry: result.entry,
    nativePosition: 1,
    models: 41,
    errors,
  }),
);
await browser.close();
