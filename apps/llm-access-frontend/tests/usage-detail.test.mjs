import assert from "node:assert/strict";
import test from "node:test";
import { abortPendingRouteRequests, fetchAndReadWithLifecycle } from "../src/request-lifecycle.ts";

// Simulate an upstream that has sent HTTP 200 but is still streaming the
// original message. No network request or user payload is involved.
for (const action of ["close", "navigate", "deadline"]) {
  test(`usage detail releases a slow body after headers on ${action}`, async (t) => {
    const previous = globalThis.window;
    globalThis.window = { setTimeout, clearTimeout };
    t.after(() => {
      if (previous === undefined) delete globalThis.window;
      else globalThis.window = previous;
    });
    let stopped = 0;
    t.mock.method(globalThis, "fetch", async (_, init) => new Response(new ReadableStream({
      start(stream) {
        stream.enqueue(new TextEncoder().encode('{"id":"fixture"'));
        init.signal.addEventListener("abort", () => {
          stopped += 1;
          stream.error(init.signal.reason);
        }, { once: true });
      },
    })));
    const controller = new AbortController();
    const started = Promise.withResolvers();
    const body = fetchAndReadWithLifecycle("/usage/fixture", { signal: controller.signal },
      { timeoutMs: action === "deadline" ? 30 : 2000 }, (response) => {
        started.resolve();
        return response.json();
      });
    await started.promise;
    if (action === "navigate") abortPendingRouteRequests();
    if (action === "close") controller.abort();
    await assert.rejects(body, action === "deadline" ? /超过/ : { name: "AbortError" });
    abortPendingRouteRequests();
    assert.equal(stopped, 1);
  });
}
