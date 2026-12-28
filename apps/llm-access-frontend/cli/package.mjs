import { build } from "vite";
import { gzipSync } from "node:zlib";
import { readFile, mkdir, writeFile, readdir, rename, rm } from "node:fs/promises";
import { extname } from "node:path";

const mime = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css",
  ".js": "text/javascript",
  ".woff2": "font/woff2",
  ".svg": "image/svg+xml",
};
const assets = {};
function add(name, data) {
  const type = mime[extname(name)];
  if (!type) throw Error("Unknown asset type: " + name);
  assets["/" + name] = [type, gzipSync(data).toString("base64")];
}

// Only the fresh Rollup output enters the executable. Never read a live dist.
const bundle = await build({
  build: { write: false },
  envFile: false,
  define: { "import.meta.env.VITE_LLM_ACCESS_ADMIN_BASE": JSON.stringify("") },
});
for (const item of bundle.output) {
  add(item.fileName, item.type === "asset" ? item.source : item.code);
}
for (const name of await readdir("public")) add(name, await readFile("public/" + name));
if (!assets["/index.html"]) throw Error("Missing console entry point");

const server = await readFile("cli/server.cjs", "utf8");
const script = "#!/usr/bin/env node\n" + server + "\nstart(" + JSON.stringify(assets) + ");\n";
await mkdir("dist", { recursive: true });
const dest = "dist/llm-access-console.cjs";
const temp = dest + "." + process.pid;
try {
  await writeFile(temp, script, { mode: 0o755, flag: "wx" });
  await rename(temp, dest);
} finally {
  await rm(temp, { force: true });
}
console.log("Embedded " + Object.keys(assets).length + " assets in " + dest);
