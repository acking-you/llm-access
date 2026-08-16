import type { IncomingHttpHeaders, ServerResponse } from "node:http";
import { defineConfig, type ProxyOptions } from "vite";
import react from "@vitejs/plugin-react";

const llmAccessTarget = process.env.LLM_ACCESS_TARGET || "http://127.0.0.1:19182";
const llmAccessAdminTarget =
  process.env.LLM_ACCESS_ADMIN_TARGET || "http://127.0.0.1:39180";
const aiReviewTarget = process.env.AI_REVIEW_TARGET || "http://127.0.0.1:19190";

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

function bufferedProxy(target: string): ProxyOptions {
  return {
    target,
    selfHandleResponse: true,
    configure(proxy) {
      proxy.on("proxyRes", (proxyResponse, _request, response) => {
        const chunks: Buffer[] = [];
        let settled = false;

        const fail = () => {
          if (settled) return;
          settled = true;
          const body = Buffer.from(
            JSON.stringify({ error: "admin proxy response interrupted" }),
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
          writeBufferedResponse(
            response,
            proxyResponse.statusCode ?? 502,
            proxyResponse.headers,
            body,
          );
        });
        proxyResponse.on("aborted", fail);
        proxyResponse.on("error", fail);
      });
    },
  };
}

const proxy = {
  "/api/ai-review": aiReviewTarget,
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
