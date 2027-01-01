import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer, get } from "node:http";
import { test } from "node:test";
import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { resolve } from "node:path";
import { tmpdir } from "node:os";

async function listen(t, server) {
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => { server.close(); server.closeAllConnections(); });
  return "http://127.0.0.1:" + server.address().port;
}

test("local console separates embedded routes, private peers and failed upstreams", async t => {
  const calls = [];
  const peer = name => createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    calls.push([name, req.method, req.url, body, req.headers["x-admin-token"], req.headers.cookie]);
    res.writeHead(422, { "content-type": "application/json" });
    res.end('{"error":"validation"}');
  });
  const admin = peer("admin");
  const binary = resolve(process.env.LLM_ACCESS_BIN || "../../target/release/llm-access");
  const child = spawn(binary, ["console", "--port", "0"], {
    cwd: tmpdir(),
    stdio: ["ignore", "pipe", "inherit"],
    timeout: 20000,
    env: {
      PATH: "",
      LLM_ACCESS_ADMIN_TARGET: await listen(t, admin),
      LLM_ACCESS_CURSOR_TARGET: await listen(t, peer("cursor")),
      AI_REVIEW_TARGET: await listen(t, peer("review")),
      LLM_ACCESS_MONITOR_TARGET: await listen(t, peer("monitor")),
      LLM_ACCESS_TARGET: await listen(t, peer("gateway")),
    },
  });
  const exit = once(child, "exit");
  const lines = createInterface({ input: child.stdout });
  t.after(async () => { lines.close(); child.kill(); await exit; });
  const [address] = await Promise.race([
    once(lines, "line"),
    exit.then(() => { throw Error("CLI exited before startup"); }),
  ]);
  const base = new URL(address).origin;
  assert.match(base, /^http:\/\/127\.0\.0\.1:\d+$/);
  for (const path of ["/", "/console/policy/fallback", "/console/policy/ai-review?run=2"]) {
    const response = await fetch(base + path);
    const html = await response.text();
    const script = html.match(/<script[^>]+src="(\/assets\/[^"]+\.js)"/);
    assert.ok(script);
    const js = await fetch(base + script[1]);
    assert.match(js.headers.get("content-type"), /javascript/);
    assert.ok((await js.text()).length);
    assert.match(response.headers.get("content-security-policy"), /frame-ancestors 'none'/);
  }
  for (const mark of ["codex", "claude", "opencode", "pi", "omp", "dsh"]) {
    const response = await fetch(base + "/harness/" + mark + ".svg");
    assert.equal(response.status, 200);
    assert.match(response.headers.get("content-type"), /image\/svg\+xml/);
    assert.match(await response.text(), /<svg viewBox=/);
  }
  for (const path of ["/assets/missing.js", "/admin/cursor-gateway/accounts", "/api/missing"]) {
    assert.equal((await fetch(base + path)).status, 404);
  }
  const url = base + "/admin/kiro-gateway/keys/key-1?q=a%20b";
  assert.equal((await fetch(url, { headers: { origin: "https://example.invalid" } })).status, 403);
  const badHost = await new Promise((resolve, reject) => {
    get(url, { headers: { host: "example.invalid" } }, res => {
      res.resume();
      resolve(res.statusCode);
    }).on("error", reject);
  });
  assert.equal(badHost, 403);
  const headers = { "x-admin-token": "fixture", cookie: "ignored=1" };
  const result = await fetch(url, { method: "PATCH", headers, body: "{}" });
  assert.equal(result.status, 422);
  assert.deepEqual(await result.json(), { error: "validation" });
  for (const path of ["/api/ai-review/loop", "/admin/host-monitor/snapshot", "/healthz"]) {
    await (await fetch(base + path, { headers })).text();
  }
  const usage = "/admin/llm-gateway/usage?source=all&harness=unknown&harness_signature=0123456789abcdef01234567";
  await (await fetch(base + usage, { headers })).text();
  const cursor = "/admin/cursor-gateway";
  const grok = [
    ["/grok/accounts", "GET"], ["/grok/activity", "GET"],
    ["/grok/accounts/grok-a", "PATCH"], ["/grok/accounts/grok-a/sync", "POST"],
    ["/grok/logins/fixture/bind", "POST"], ["/oauth/browser-session", "POST"],
  ];
  for (const [path, method] of grok) {
    assert.equal((await fetch(base + cursor + path, { method, headers })).status, 422);
  }
  for (const path of ["/oauth/browser-session", "/oauth/sessions", "/oauth/bindings/grok-a", "/accounts"]) {
    assert.equal((await fetch(base + cursor + path, { headers })).status, 404);
  }
  for (const path of ["/oauth/browser-session/consume", "/oauth/sessions", "/accounts"]) {
    assert.equal((await fetch(base + cursor + path, { headers, method: "POST" })).status, 405);
  }
  assert.deepEqual(calls, [
    ["admin", "PATCH", "/admin/kiro-gateway/keys/key-1?q=a%20b", "{}", "fixture", undefined],
    ["review", "GET", "/api/ai-review/loop", "", undefined, undefined],
    ["monitor", "GET", "/admin/host-monitor/snapshot", "", "fixture", undefined],
    ["gateway", "GET", "/healthz", "", undefined, undefined],
    ["admin", "GET", usage, "", "fixture", undefined],
    ...grok.map(([path, method]) => ["cursor", method, cursor + path, "", "fixture", undefined]),
  ]);
  admin.close();
  admin.closeAllConnections();
  assert.equal((await fetch(url)).status, 502);
});
