"""Small, read-only CI helpers for an independent Cargo workspace."""

import json
import os
from pathlib import Path
import re
import subprocess
import tomllib


ROOT = Path(__file__).resolve().parents[1]
SHA = re.compile(r"[a-fA-F0-9]{40}")


def git(*args):
    return subprocess.run(
        ["git", *args], cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False
    )


def revisions_available(base, head):
    """Fetch only the event base on a shallow runner. Never fetch arbitrary refs."""
    if not base or not head or base == head or set(base) <= {"0"}:
        return False
    if os.environ.get("GITHUB_ACTIONS") == "true":
        if not (SHA.fullmatch(base) and SHA.fullmatch(head)):
            return False
        if git("cat-file", "-e", f"{base}^{{commit}}").returncode:
            print("Fetching the comparison commit only.", flush=True)
            if git("fetch", "--no-tags", "--no-recurse-submodules", "--depth=1", "origin", base).returncode:
                return False
    return True


def changed_files(base, head):
    """NUL-delimited paths retain spaces and Unicode. A move selects both owners."""
    if not revisions_available(base, head):
        return None
    result = git("diff", "--no-renames", "--name-only", "-z", base, head, "--")
    if result.returncode:
        return None
    return [os.fsdecode(name) for name in result.stdout.split(b"\0") if name]


def member_dependencies(workspace, member, manifest):
    """Resolve direct, target-specific and inherited path dependencies."""
    for section in [manifest, *manifest.get("target", {}).values()]:
        for key in ("dependencies", "build-dependencies", "dev-dependencies"):
            for name, spec in section.get(key, {}).items():
                if not isinstance(spec, dict):
                    continue
                directory = ROOT / member
                if spec.get("workspace"):
                    directory = ROOT
                    spec = workspace.get("dependencies", {}).get(name)
                if isinstance(spec, dict) and "path" in spec:
                    yield (directory / spec["path"]).resolve()


def changed_ranges(base, head, path):
    """Positive ranges on the new side of a diff, suitable for rustfmt."""
    diff = git("diff", "--no-ext-diff", "--no-textconv", "--no-renames", "-U0", base, head, "--", path)
    diff.check_returncode()
    for line in diff.stdout.splitlines():
        match = re.match(rb"^@@ -[0-9,]+ \+(\d+)(?:,(\d+))? @@", line)
        if match:
            start, count = int(match[1]), int(match[2] or 1)
            if count:
                yield {"file": path, "range": [start, start + count - 1]}


def check_format():
    """Check only edited first-party Rust lines. Never walk module children."""
    base, head = os.getenv("BASE_SHA", ""), os.getenv("HEAD_SHA", "")
    paths = changed_files(base, head)
    if paths is None:
        print("No comparison available. Run the full Rust plan without formatting unrelated files.")
        return
    workspace = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))["workspace"]
    checks = []
    for path in paths:
        file = ROOT / path
        if file.suffix != ".rs" or not file.is_file() or file.is_symlink():
            continue
        owners = [m for m in workspace["members"] if path.startswith(m + "/")]
        if not owners:
            continue
        owner = ROOT / max(owners, key=len)
        if not file.resolve().is_relative_to(owner.resolve()) or owner.is_symlink():
            raise ValueError(f"Rust file outside its crate: {path!r}")
        package = tomllib.loads((owner / "Cargo.toml").read_text(encoding="utf-8"))["package"]
        edition = package.get("edition", "2015")
        if isinstance(edition, dict):
            edition = workspace["package"]["edition"]
        ranges = list(changed_ranges(base, head, path))
        if ranges:
            checks.append((path, edition, ranges))
    if not checks:
        return
    channel = (ROOT / "rustfmt-toolchain").read_text(encoding="ascii").strip()
    if not re.fullmatch(r"nightly-\d{4}-\d{2}-\d{2}", channel):
        raise ValueError("Expected a pinned rustfmt nightly")
    if os.environ.get("GITHUB_ACTIONS") == "true":
        subprocess.run(
            ["rustup", "toolchain", "install", channel, "--profile", "minimal",
             "--component", "rustfmt", "--no-self-update"], check=True
        )
    for path, edition, ranges in checks:
        print(f"Checking {path!r} with {channel}", flush=True)
        subprocess.run(
            ["rustup", "run", channel, "rustfmt", "--check", "--edition", edition,
             "--config", "skip_children=true", "--unstable-features", "--file-lines", json.dumps(ranges), path],
            cwd=ROOT, check=True,
        )


if __name__ == "__main__":
    check_format()
