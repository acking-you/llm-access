import type { IncomingHttpHeaders, ServerResponse } from "node:http";
import { gzipSync } from "node:zlib";
import { defineConfig, type ProxyOptions } from "vite";
import react from "@vitejs/plugin-react";

const llmAccessTarget = process.env.LLM_ACCESS_TARGET || "http://127.0.0.1:19182";
const llmAccessAdminTarget =
  process.env.LLM_ACCESS_ADMIN_TARGET || "http://127.0.0.1:39180";
const aiReviewTarget = process.env.AI_REVIEW_TARGET || "http://127.0.0.1:19190";
const cursorGatewayTarget =
  process.env.CURSOR_GATEWAY_TARGET || "http://127.0.0.1:19090";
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

function writeBufferedResponse(
  response: ServerResponse,
  statusCode: number,
  headers: IncomingHttpHeaders,
  body: Buffer,
) {
  response.statusCode = statusCode;
  for (const [name, value] of Object.entries(headers)) {
    if (
      value !== undefined &&
      name !== "content-length" &&
      !HOP_BY_HOP_HEADERS.has(name.toLowerCase())
    ) {
      response.setHeader(name, value);
    }
  }
  response.setHeader("content-length", String(body.byteLength));
  response.end(body);
}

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

function compressJsonResponse(
  requestHeaders: IncomingHttpHeaders,
  responseHeaders: IncomingHttpHeaders,
  body: Buffer,
): { headers: IncomingHttpHeaders; body: Buffer } {
  const contentTypeHeader = responseHeaders["content-type"];
  const contentType = Array.isArray(contentTypeHeader)
    ? contentTypeHeader.join(",")
    : contentTypeHeader ?? "";
  const isJson = contentType.includes("application/json");
  if (
    body.byteLength < MIN_GZIP_BYTES ||
    responseHeaders["content-encoding"] !== undefined ||
    !isJson ||
    !acceptsGzip(requestHeaders)
  ) {
    return { headers: responseHeaders, body };
  }

  const headers = { ...responseHeaders };
  headers["content-encoding"] = "gzip";
  headers.vary = addVaryAcceptEncoding(headers.vary);
  delete headers.etag;
  delete headers["content-md5"];
  delete headers.digest;
  try {
    return { headers, body: gzipSync(body, { level: 6 }) };
  } catch {
    return { headers: responseHeaders, body };
  }
}

// Full-chain proxy checks wait up to 120s in llm-access; keep the preview
// proxy above that plus gzip/buffering overhead.
const ADMIN_PROXY_TIMEOUT_MS = 180_000;

function bufferedProxy(target: string): ProxyOptions {
  return {
    target,
    timeout: ADMIN_PROXY_TIMEOUT_MS,
    proxyTimeout: ADMIN_PROXY_TIMEOUT_MS,
    selfHandleResponse: true,
    configure(proxy) {
      proxy.on("proxyRes", (proxyResponse, request, response) => {
        const chunks: Buffer[] = [];
        let settled = false;

        const fail = () => {
          if (settled) return;
          settled = true;
          const body = Buffer.from(
            JSON.stringify({ error: "upstream proxy response interrupted" }),
          );
          writeBufferedResponse(
            response,
            502,
            { "content-type": "application/json; charset=utf-8" },
            body,
          );
        };

        proxyResponse.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
        proxyResponse.on("end", () => {
          if (settled) return;
          settled = true;
          const body = Buffer.concat(chunks);
          const compressed = compressJsonResponse(
            request.headers,
            proxyResponse.headers,
            body,
          );
          writeBufferedResponse(
            response,
            proxyResponse.statusCode ?? 502,
            compressed.headers,
            compressed.body,
          );
        });
        proxyResponse.on("aborted", fail);
        proxyResponse.on("error", fail);
      });
    },
  };
}

const proxy = {
  "/api/ai-review": bufferedProxy(aiReviewTarget),
  "/admin/cursor-gateway": {
    target: cursorGatewayTarget,
    changeOrigin: true,
  },
  "/admin": bufferedProxy(llmAccessAdminTarget),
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
