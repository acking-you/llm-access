const { pipeline } = require("node:stream");
const { createGzip } = require("node:zlib");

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

module.exports = { streamResponse };
