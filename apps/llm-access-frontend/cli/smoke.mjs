// Exercise the packaged entry point without contacting a control plane.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";

const child = spawn(process.execPath, ["dist/llm-access-console.cjs", "--port", "0"], {
  stdio: ["ignore", "pipe", "inherit"],
  env: {},
  timeout: 15000,
});
const exit = once(child, "exit");
const lines = createInterface({ input: child.stdout });
try {
  const [address] = await Promise.race([
    once(lines, "line"),
    exit.then(() => { throw Error("Packaged console exited before startup"); }),
  ]);
  const url = new URL(address);
  assert.equal(url.hostname, "127.0.0.1");
  const get = path => fetch(new URL(path, url), { signal: AbortSignal.timeout(3000) });
  const index = await (await get("/console/policy/fallback")).text();
  const scripts = [...index.matchAll(/<script[^>]+src="([^"]+)"/g)];
  assert.ok(scripts.length);
  for (const [, path] of scripts) {
    assert.ok(path.startsWith("/assets/"));
    const response = await get(path);
    assert.match(response.headers.get("content-type"), /javascript/);
    assert.ok((await response.text()).length);
  }
  assert.equal((await get("/assets/missing.js")).status, 404);
} finally {
  lines.close();
  child.kill();
  await exit;
}
