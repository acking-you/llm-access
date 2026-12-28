const http = require("node:http");
const https = require("node:https");
const { pipeline } = require("node:stream");
const { createGzip, gunzipSync } = require("node:zlib");

function acceptsGzip(headers) {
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

function streamResponse(reply, req, res) {
  const status = reply.statusCode ?? 502;
  const type = reply.headers["content-type"] ?? "application/octet-stream";
  const length = Number(reply.headers["content-length"]);
  const compress = req.method !== "HEAD" && status !== 204 && status !== 304 &&
    type.includes("application/json") && !reply.headers["content-encoding"] &&
    (!Number.isFinite(length) || length >= 1024);
  const gzip = compress && acceptsGzip(req.headers);
  const headers = { "content-type": type };
  if (compress) headers.vary = "Accept-Encoding";
  if (gzip) headers["content-encoding"] = "gzip";
  else for (const name of ["content-encoding", "content-length", "etag", "last-modified"]) {
    if (reply.headers[name] !== undefined) headers[name] = reply.headers[name];
  }
  res.writeHead(status, headers);
  const complete = error => { if (error && !res.destroyed) res.destroy(error); };
  if (gzip) pipeline(reply, createGzip(), res, complete);
  else pipeline(reply, res, complete);
}

function targets(env) {
  function origin(value) {
    const url = new URL(value);
    if (!["http:", "https:"].includes(url.protocol) || url.username || url.password ||
        url.pathname !== "/" || url.search || url.hash) throw Error("Expected an HTTP origin without credentials");
    return url;
  }
  const gateway = origin(env.LLM_ACCESS_TARGET || "http://127.0.0.1:19182");
  return {
    gateway,
    admin: origin(env.LLM_ACCESS_ADMIN_TARGET || gateway),
    monitor: origin(env.LLM_ACCESS_MONITOR_TARGET || "http://127.0.0.1:19092"),
    review: origin(env.AI_REVIEW_TARGET || "http://127.0.0.1:19190"),
  };
}

function createConsole(assets, env = process.env) {
  const peers = targets(env);
  return http.createServer((req, res) => {
    const host = "127.0.0.1:" + req.socket.localPort;
    const fail = (status) => { res.writeHead(status); res.end(http.STATUS_CODES[status]); };
    res.setHeader("X-Content-Type-Options", "nosniff");
    res.setHeader("Cache-Control", "no-store");
    res.setHeader("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; frame-ancestors 'none'; base-uri 'none'; object-src 'none'");
    const path = req.url.split("?", 1)[0];
    const page = /^\/(?:console(?:\/.*)?)?$/.test(path);
    if (req.headers.host !== host || (req.headers.origin && req.headers.origin !== "http://" + host) ||
        (!page && ![undefined, "same-origin", "none"].includes(req.headers["sec-fetch-site"]))) return fail(403);
    if (!path.startsWith("/") || /\\|(?:^|\/)\.{1,2}(?:\/|$)/.test(path.replace(/%2e/ig, "."))) return fail(400);
    const peer = ["/healthz", "/version"].includes(path) ? peers.gateway
      : path.startsWith("/api/ai-review/") ? peers.review
      : path.startsWith("/admin/host-monitor/") ? peers.monitor
      : /^\/admin\/(kiro-gateway|llm-gateway|llm-access)\//.test(path) ? peers.admin : null;
    if (!peer) {
      if (!["GET", "HEAD"].includes(req.method)) return fail(405);
      const key = page ? "/index.html" : path;
      if (!Object.hasOwn(assets, key)) return fail(404);
      const [type, data] = assets[key];
      const bytes = Buffer.from(data, "base64");
      res.setHeader("Content-Type", type);
      if (acceptsGzip(req.headers)) {
        res.setHeader("Content-Encoding", "gzip");
        res.end(bytes);
      } else res.end(gunzipSync(bytes));
      return;
    }
    const headers = {};
    for (const name of ["accept", "content-type", "content-length", "x-admin-token"]) {
      if (req.headers[name] && (name !== "x-admin-token" || path.startsWith("/admin/")))
        headers[name] = req.headers[name];
    }
    const upstream = (peer.protocol === "https:" ? https : http).request(peer, {
      path: req.url, method: req.method, headers, timeout: 310_000,
    }, (reply) => {
      streamResponse(reply, req, res);
    });
    upstream.on("timeout", () => upstream.destroy());
    upstream.on("error", () => {
      if (!res.headersSent && !res.destroyed) fail(502);
      else res.destroy();
    });
    res.on("close", () => upstream.destroy());
    req.on("error", () => upstream.destroy());
    req.pipe(upstream);
  });
}

function start(assets) {
  const { values } = require("node:util").parseArgs({ options: {
    port: { type: "string", default: "19191" }, help: { type: "boolean", short: "h" },
  } });
  if (values.help) return console.log("llm-access-console [--port 19191]   Serve the embedded Kiro console on 127.0.0.1");
  const port = Number(values.port);
  if (!Number.isInteger(port) || port < 0 || port > 65535) throw Error("Invalid port");
  const server = createConsole(assets);
  server.listen(port, "127.0.0.1", () => console.log("http://127.0.0.1:" + server.address().port + "/console"));
}

module.exports = { createConsole, start, streamResponse };
