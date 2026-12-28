//! Build the web application into this compilation's private output directory.
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::Command,
};

fn collect(root: &Path, dir: &Path, files: &mut Vec<String>) -> anyhow::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            collect(root, &path, files)?;
        } else {
            anyhow::ensure!(entry.file_type()?.is_file(), "unexpected web asset");
            let name = path
                .strip_prefix(root)?
                .to_str()
                .ok_or_else(|| anyhow::anyhow!("invalid asset path"))?
                .replace('\\', "/");
            files.push(name);
        }
    }
    Ok(())
}

fn main() -> anyhow::Result<()> {
    let web = Path::new("../../apps/llm-access-frontend");
    for input in [
        "src",
        "public",
        "index.html",
        "vite.config.ts",
        "package.json",
        "pnpm-lock.yaml",
        "dev-proxy.cjs",
    ] {
        println!("cargo:rerun-if-changed={}", web.join(input).display());
    }
    let out = PathBuf::from(env::var("OUT_DIR")?);
    let dir = out.join("web");
    let status = Command::new(if cfg!(windows) { "pnpm.cmd" } else { "pnpm" })
        .current_dir(web)
        .args(["exec", "vite", "build", "--emptyOutDir", "--outDir"])
        .arg(&dir)
        .env("LLM_ACCESS_EMBED", "1")
        .status()?;
    anyhow::ensure!(
        status.success() && dir.join("index.html").is_file(),
        "console build failed; run pnpm install --frozen-lockfile in apps/llm-access-frontend"
    );
    let mut files = Vec::new();
    collect(&dir, &dir, &mut files)?;
    files.sort();
    let mut source = String::from("&[\n");
    for name in files {
        let mime = match name.rsplit('.').next() {
            Some("js") => "text/javascript",
            Some("css") => "text/css",
            Some("html") => "text/html; charset=utf-8",
            Some("svg") => "image/svg+xml",
            Some("woff2") => "font/woff2",
            _ => anyhow::bail!("unsupported web asset {name}"),
        };
        let file = format!("web/{name}");
        let url = format!("/{name}");
        source.push_str(&format!("({url:?}, {mime:?}, include_bytes!({file:?})),\n"));
    }
    source.push(']');
    fs::write(out.join("assets.rs"), source)?;
    Ok(())
}
