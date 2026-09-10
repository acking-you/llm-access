import test from "node:test";
import assert from "node:assert/strict";
import { createServer, request } from "node:http";
import { EventEmitter, once } from "node:events";
import { fileURLToPath } from "node:url";
import { gunzipSync } from "node:zlib";
import { loadConfigFromFile } from "vite";

const loaded = await loadConfigFromFile(
  { command: "serve", mode: "test", isPreview: true },
  fileURLToPath(new URL("../vite.config.ts", import.meta.url)),
);
async function proxyServer(t, handler) {
  const upstream = createServer(handler);
  upstream.listen(0, "127.0.0.1"); await once(upstream, "listening");
  const proxy = new EventEmitter();
  loaded.config.preview.proxy["/admin"].configure(proxy);
  const front = createServer((req, res) => {
    const call = request({ hostname: "127.0.0.1", port: upstream.address().port,
      path: req.url, headers: req.headers }, body => proxy.emit("proxyRes", body, req, res));
    call.on("error", () => res.destroy()); call.end();
  });
  front.listen(0, "127.0.0.1"); await once(front, "listening");
  t.after(() => { front.closeAllConnections(); upstream.closeAllConnections(); front.close(); upstream.close(); });
  return front.address().port;
}
function get(port, encoding = "gzip") {
  return new Promise((resolve, reject) => {
    const call = request({ hostname: "127.0.0.1", port, path: "/admin/test",
      headers: { "accept-encoding": encoding } }, resolve);
    call.on("error", reject); call.end();
  });
}
async function collect(response) {
  const chunks = []; for await (const chunk of response) chunks.push(chunk);
  return Buffer.concat(chunks);
}
function within(promise) {
  let timer;
  return Promise.race([promise, new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error("stream stalled")), 1000);
  })]).finally(() => clearTimeout(timer));
}

test("usage JSON streams before upstream completes and preserves gzip content", async t => {
  let release; const gate = new Promise(resolve => { release = resolve; });
  const payload = JSON.stringify({ body: "large request ".repeat(4096) });
  const port = await proxyServer(t, async (_req, res) => {
    res.setHeader("content-type", "application/json"); res.setHeader("etag", "uncompressed");
    res.write(payload.slice(0, 2000)); await gate; res.end(payload.slice(2000));
  });
  try {
    const response = await within(get(port));
    assert.equal(response.headers["content-encoding"], "gzip");
    assert.match(response.headers.vary, /Accept-Encoding/i);
    assert.equal(response.headers.etag, undefined);
    const completed = collect(response); release();
    assert.equal(gunzipSync(await completed).toString(), payload);
  } finally { release(); }
});

test("gzip q=0 preserves the original body and validators", async t => {
  const payload = JSON.stringify({ body: "x".repeat(4096) });
  const port = await proxyServer(t, (_req, res) => {
    res.setHeader("content-type", "application/json"); res.setHeader("content-length", Buffer.byteLength(payload));
    res.setHeader("etag", "original"); res.end(payload);
  });
  const response = await get(port, "gzip;q=0, *;q=1");
  assert.equal(response.headers["content-encoding"], undefined);
  assert.equal(response.headers.etag, "original");
  assert.match(response.headers.vary, /Accept-Encoding/i);
  assert.equal((await collect(response)).toString(), payload);
});

test("SSE arrives immediately and browser disconnect closes upstream", async t => {
  let closed; const upstreamClosed = new Promise(resolve => { closed = resolve; });
  const port = await proxyServer(t, (_req, res) => {
    res.setHeader("content-type", "text/event-stream"); res.write("data: first\n\n"); res.on("close", closed);
  });
  const response = await within(get(port));
  assert.equal(response.headers["content-encoding"], undefined);
  const [chunk] = await within(once(response, "data"));
  assert.equal(chunk.toString(), "data: first\n\n"); response.destroy();
  await within(upstreamClosed);
});
