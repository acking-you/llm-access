import type { IncomingHttpHeaders } from "node:http";
import { pipeline } from "node:stream";
import { createGzip } from "node:zlib";
import { defineConfig, type ProxyOptions } from "vite";
import react from "@vitejs/plugin-react";

const llmAccessTarget = process.env.LLM_ACCESS_TARGET || "http://127.0.0.1:19182";
const llmAccessAdminTarget =
  process.env.LLM_ACCESS_ADMIN_TARGET || llmAccessTarget;
const cursorAdminTarget =
  process.env.LLM_ACCESS_CURSOR_ADMIN_TARGET || "http://127.0.0.1:19183";
// Antigravity has its own data-plane process and OAuth registry. Keeping this
// route explicit prevents the generic /admin proxy from sending requests to
// the main Codex service, which returns a misleading 404.
const antigravityAdminTarget =
  process.env.LLM_ACCESS_ANTIGRAVITY_ADMIN_TARGET || "http://127.0.0.1:19195";
const opencodeAdminTarget =
  process.env.LLM_ACCESS_OPENCODE_ADMIN_TARGET || "http://127.0.0.1:19196";
const aiReviewTarget = process.env.AI_REVIEW_TARGET || "http://127.0.0.1:19190";
const monitorTarget = process.env.LLM_ACCESS_MONITOR_TARGET || "http://127.0.0.1:19092";
const MIN_GZIP_BYTES = 1_024;

const HOP_BY_HOP_HEADERS = new Set([
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
]);

function acceptsGzip(headers: IncomingHttpHeaders): boolean {
  const header = headers["accept-encoding"];
  const value = Array.isArray(header) ? header.join(",") : header ?? "";
  const encodings = value.split(",").map((entry) => {
    const [encoding, ...parameters] = entry.trim().toLowerCase().split(";");
    const quality = parameters
      .map((parameter) => parameter.trim())
      .find((parameter) => parameter.startsWith("q="));
    const parsedQuality = quality === undefined ? 1 : Number(quality.slice(2));
    return { encoding, quality: Number.isFinite(parsedQuality) ? parsedQuality : 0 };
  });
  const gzip = encodings.find((entry) => entry.encoding === "gzip");
  if (gzip) return gzip.quality > 0;
  return (encodings.find((entry) => entry.encoding === "*")?.quality ?? 0) > 0;
}

function addVaryAcceptEncoding(value: string | string[] | undefined): string {
  const current = Array.isArray(value) ? value.join(",") : value ?? "";
  if (current.trim() === "*") return "*";
  const names = current.split(",").map((name) => name.trim()).filter(Boolean);
  if (!names.some((name) => name.toLowerCase() === "accept-encoding")) {
    names.push("Accept-Encoding");
  }
  return names.join(", ");
}

// Full-chain proxy checks wait up to 120s in llm-access.
const ADMIN_PROXY_TIMEOUT_MS = 180_000;

function streamingProxy(target: string): ProxyOptions {
  return {
    target,
    timeout: ADMIN_PROXY_TIMEOUT_MS,
    proxyTimeout: ADMIN_PROXY_TIMEOUT_MS,
    selfHandleResponse: true,
    configure(proxy) {
      proxy.on("proxyRes", (proxyResponse, request, response) => {
        const headers = { ...proxyResponse.headers };
        const contentType = String(headers["content-type"] ?? "");
        const contentLength = Number(headers["content-length"]);
        const status = proxyResponse.statusCode ?? 502;
        const hasBody = request.method !== "HEAD" && status !== 204 && status !== 304;
        const canCompress = hasBody && contentType.includes("application/json") &&
          headers["content-encoding"] === undefined &&
          (!Number.isFinite(contentLength) || contentLength >= MIN_GZIP_BYTES);
        const gzip = canCompress && acceptsGzip(request.headers);
        if (canCompress) headers.vary = addVaryAcceptEncoding(headers.vary);
        if (gzip) {
          headers["content-encoding"] = "gzip";
          delete headers["content-length"];
          delete headers.etag;
          delete headers["content-md5"];
          delete headers.digest;
        }
        response.statusCode = status;
        for (const [name, value] of Object.entries(headers)) {
          if (value !== undefined && !HOP_BY_HOP_HEADERS.has(name.toLowerCase())) {
            response.setHeader(name, value);
          }
        }
        // pipeline propagates backpressure and destroys the upstream when the
        // browser disconnects. Compression uses zlib workers, not the event loop.
        const complete = (error: NodeJS.ErrnoException | null) => {
          if (error && !response.destroyed) response.destroy(error);
        };
        if (gzip) {
          pipeline(proxyResponse, createGzip({ level: 6 }), response, complete);
        } else {
          pipeline(proxyResponse, response, complete);
        }
      });
    },
  };
}

const proxy = {
  "/api/ai-review": streamingProxy(aiReviewTarget),
  "/admin/host-monitor": streamingProxy(monitorTarget),
  "/admin/cursor-gateway": streamingProxy(cursorAdminTarget),
  "/admin/antigravity-gateway": streamingProxy(antigravityAdminTarget),
  "/admin/opencode-gateway": streamingProxy(opencodeAdminTarget),
  "/admin": streamingProxy(llmAccessAdminTarget),
  "/healthz": llmAccessTarget,
  "/version": llmAccessTarget,
};

export default defineConfig({
  plugins: [react()],
  base: "/",
  server: {
    port: Number(process.env.PORT) || 19191,
    proxy,
  },
  preview: {
    port: Number(process.env.PORT) || 19191,
    proxy,
  },
});
