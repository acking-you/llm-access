// Run against an isolated Vite server. Every admin request is intercepted.
import assert from "node:assert/strict";
const { chromium } = await import(process.env.PLAYWRIGHT_MODULE ?? "playwright");
const browser = await chromium.launch({
  headless: true,
  ...(process.env.PLAYWRIGHT_EXECUTABLE ? { executablePath: process.env.PLAYWRIGHT_EXECUTABLE } : {}),
});
try {
  const page = await browser.newPage({ viewport: { width: 1500, height: 1000 } });
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  let key = { id: "image-pruning-fixture", name: "Image pruning fixture", status: "active", provider_type: "kiro", quota_billable_limit: 1000 };
  const patches = [];
  await page.route("**/admin/**", async (route) => {
    if (route.request().method() === "PATCH") {
      const body = route.request().postDataJSON();
      patches.push(body);
      key = { ...key, ...body };
      await route.fulfill({ json: key });
    } else {
      await route.fulfill({ json: { models: [], services: [] } });
    }
  });
  await page.route("**/__key_image_pruning**", async (route) => {
    const provider = new URL(route.request().url()).searchParams.get("provider") ?? "kiro";
    await route.fulfill({ contentType: "text/html", body: `<!doctype html><html><body><div id="root"></div><script type="module">
import RefreshRuntime from '/@react-refresh';RefreshRuntime.injectIntoGlobalHook(window);window.$RefreshReg$=()=>{};window.$RefreshSig$=()=>type=>type;window.__vite_plugin_react_preamble_installed__=true;
await import('/@vite/client');
const reactModule=await import('/node_modules/.vite/deps/react.js');const React=reactModule.default??reactModule;
const dom=await import('/node_modules/.vite/deps/react-dom_client.js');const createRoot=dom.createRoot??dom.default.createRoot;
const {KeyEditor}=await import('/src/console/key-editor.tsx');
await import('/src/styles.css');await import('/src/console/console.css');
createRoot(document.getElementById('root')).render(React.createElement(KeyEditor,{provider:${JSON.stringify(provider)},keyItem:${JSON.stringify(key)},accounts:[],groups:[],models:[],upstreams:[],accountSummary:{},onUpdated:()=>{},onReload:async()=>{}}));
</script></body></html>` });
  });
  const origin = process.env.KEY_PRUNING_TEST_ORIGIN ?? "http://127.0.0.1:19293";
  await page.goto(`${origin}/__key_image_pruning`);
  const toggle = page.getByRole("checkbox", { name: /自动裁剪旧图片/ });
  await toggle.waitFor();
  assert.equal(await toggle.isChecked(), false, "older keys default off");
  const example = page.locator(".kiro-example");
  await example.locator("summary").click();
  const command = example.locator("code");
  assert.match(await command.innerText(), /KIRO_BASE_URL\/responses/);
  await example.getByLabel("流式输出").check();
  assert.match(await command.innerText(), /"stream": true/);
  await example.getByRole("button", { name: "Messages" }).click();
  assert.match(await command.innerText(), /KIRO_BASE_URL\/messages/);
  assert.equal(patches.length, 0, "protocol previews do not mutate key policy");
  await toggle.check();
  await page.getByRole("button", { name: "保存全部配置" }).click();
  await page.getByText("Key 配置已保存，服务端返回值已经重新载入。").waitFor();
  assert.deepEqual(patches.at(-1), { kiro_image_pruning_enabled: true });
  await page.reload();
  await toggle.waitFor();
  assert.equal(await toggle.isChecked(), true, "saved policy survives reload");
  await toggle.scrollIntoViewIfNeeded();
  await page.screenshot({ path: "/tmp/kiro-image-pruning-toggle.png" });
  await toggle.uncheck();
  await page.getByRole("button", { name: "保存全部配置" }).click();
  await page.getByText("Key 配置已保存，服务端返回值已经重新载入。").waitFor();
  assert.deepEqual(patches.at(-1), { kiro_image_pruning_enabled: false });
  await page.reload();
  await toggle.waitFor();
  assert.equal(await toggle.isChecked(), false);
  await page.goto(`${origin}/__key_image_pruning?provider=cursor`);
  await page.getByRole("button", { name: "保存全部配置" }).waitFor();
  assert.equal(await example.count(), 0);
  assert.equal(await toggle.count(), 0, "Kiro-only policy stays out of the Cursor editor");
  assert.deepEqual(errors, []);
  console.log("Key image-pruning switch: default, save, reload, disable and provider scope passed");
} finally {
  await browser.close();
}
