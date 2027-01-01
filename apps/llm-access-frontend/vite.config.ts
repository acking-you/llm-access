import { createRequire } from "node:module";
const { streamResponse } = createRequire(import.meta.url)("./dev-proxy.cjs");
import { defineConfig, type ProxyOptions } from "vite";
import react from "@vitejs/plugin-react";

const llmAccessTarget = process.env.LLM_ACCESS_TARGET || "http://127.0.0.1:19182";
const llmAccessAdminTarget =
  process.env.LLM_ACCESS_ADMIN_TARGET || llmAccessTarget;
const cursorTarget = process.env.LLM_ACCESS_CURSOR_TARGET || "http://127.0.0.1:19183";
const aiReviewTarget = process.env.AI_REVIEW_TARGET || "http://127.0.0.1:19190";
const monitorTarget = process.env.LLM_ACCESS_MONITOR_TARGET || "http://127.0.0.1:19092";
// Full-chain proxy checks wait up to 120s in llm-access.
const ADMIN_PROXY_TIMEOUT_MS = 180_000;

function streamingProxy(target: string): ProxyOptions {
  return {
    target,
    timeout: ADMIN_PROXY_TIMEOUT_MS,
    proxyTimeout: ADMIN_PROXY_TIMEOUT_MS,
    selfHandleResponse: true,
    configure(proxy) {
      proxy.on("proxyRes", streamResponse);
    },
  };
}

const proxy = {
  "/api/ai-review": streamingProxy(aiReviewTarget),
  "/admin/host-monitor": streamingProxy(monitorTarget),
  "/admin/cursor-gateway/grok/": streamingProxy(cursorTarget),
  "^/admin/cursor-gateway/oauth/browser-session$": streamingProxy(cursorTarget),
  "/admin": streamingProxy(llmAccessAdminTarget),
  "/healthz": llmAccessTarget,
  "/version": llmAccessTarget,
};

export default defineConfig({
  plugins: [react()],
  base: "/",
  ...(process.env.LLM_ACCESS_EMBED === "1" ? {
    envDir: false,
    define: { "import.meta.env.VITE_LLM_ACCESS_ADMIN_BASE": JSON.stringify("") },
  } : {}),
  server: {
    port: Number(process.env.PORT) || 19191,
    proxy,
  },
  preview: {
    port: Number(process.env.PORT) || 19191,
    proxy,
  },
});
