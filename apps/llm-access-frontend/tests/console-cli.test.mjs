import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer, get } from "node:http";
import { test } from "node:test";
import { gzipSync } from "node:zlib";
import { createConsole } from "../cli/server.cjs";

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
  const base = await listen(t, createConsole({
    "/index.html": ["text/html", gzipSync("console").toString("base64")],
  }, {
    LLM_ACCESS_ADMIN_TARGET: await listen(t, admin),
    AI_REVIEW_TARGET: await listen(t, peer("review")),
    LLM_ACCESS_MONITOR_TARGET: await listen(t, peer("monitor")),
    LLM_ACCESS_TARGET: await listen(t, peer("gateway")),
  }));
  for (const path of ["/", "/console/policy/fallback", "/console/policy/ai-review?run=2"]) {
    const response = await fetch(base + path);
    assert.equal(await response.text(), "console");
    assert.match(response.headers.get("content-security-policy"), /frame-ancestors 'none'/);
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
  assert.deepEqual(calls, [
    ["admin", "PATCH", "/admin/kiro-gateway/keys/key-1?q=a%20b", "{}", "fixture", undefined],
    ["review", "GET", "/api/ai-review/loop", "", undefined, undefined],
    ["monitor", "GET", "/admin/host-monitor/snapshot", "", "fixture", undefined],
    ["gateway", "GET", "/healthz", "", undefined, undefined],
  ]);
  admin.close();
  admin.closeAllConnections();
  assert.equal((await fetch(url)).status, 502);
});
