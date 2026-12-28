#!/usr/bin/env python3
"""Select the llm-access workspace crates affected by one Git diff.

The detector uses only Python's standard library plus Git, so documentation-only
changes can skip Rust and Node setup entirely. Rust tests include the changed
crates and their reverse-dependency closure; Clippy checks only crates whose own
files changed. Cross-cutting build inputs retain full-workspace coverage.

Set ``CI_AFFECTED_DRY_RUN=1`` to print selected Cargo commands without running
them.
"""

from __future__ import annotations

import os
import subprocess
import sys
import tomllib
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

from ci_changes import member_dependencies, revisions_available


REPO = Path(__file__).resolve().parent.parent
UI_PREFIX = "apps/llm-access-frontend"
CROSS_CUTTING_FILES = {
    ".github/workflows/ci.yml",
    "Cargo.lock",
    "Cargo.toml",
    "scripts/ci_affected.py",
    "scripts/ci_changes.py",
    "scripts/ci_rust_toolchain_channel.sh",
    "rustfmt-toolchain",
    "rustfmt.toml",
    "clippy.toml",
    ".clippy.toml",
}
CROSS_CUTTING_PREFIXES = (".cargo/",)


@dataclass(frozen=True)
class Plan:
    """CI work selected for a set of changed paths."""

    mode: str
    test_crates: frozenset[str]
    clippy_crates: frozenset[str]
    ui_changed: bool


def git(*args: str) -> subprocess.CompletedProcess[str]:
    """Run one read-only Git command from the repository root."""

    return subprocess.run(
        ["git", *args],
        cwd=REPO,
        text=True,
        capture_output=True,
        check=False,
    )


def workspace_graph() -> tuple[dict[str, str], dict[str, set[str]]]:
    """Return member-directory names and intra-workspace dependency edges."""

    root = tomllib.load((REPO / "Cargo.toml").open("rb"))
    members = root["workspace"]["members"]
    directory_to_name = {
        member: tomllib.load((REPO / member / "Cargo.toml").open("rb"))["package"]["name"]
        for member in members
    }
    dependencies: dict[str, set[str]] = defaultdict(set)
    for member in members:
        manifest = tomllib.load((REPO / member / "Cargo.toml").open("rb"))
        for target in member_dependencies(root["workspace"], member, manifest):
            if target.is_relative_to(REPO):
                relative = target.relative_to(REPO).as_posix()
                if relative in directory_to_name:
                    dependencies[directory_to_name[member]].add(directory_to_name[relative])
    return directory_to_name, dependencies


def parse_name_status(raw: str) -> list[str]:
    """Parse NUL-delimited ``git diff --name-status`` output.

    Rename and copy records contain both a source and destination path; both
    sides can own workspace crates and therefore both must seed CI coverage.
    """

    fields = raw.split("\0")
    paths: list[str] = []
    index = 0
    while index < len(fields):
        status = fields[index]
        index += 1
        if not status:
            break
        path_count = 2 if status.startswith(("R", "C")) else 1
        if index + path_count > len(fields):
            raise ValueError(f"truncated git name-status record for {status!r}")
        paths.extend(fields[index : index + path_count])
        index += path_count
    return paths


def changed_files(base: str, head: str) -> list[str] | None:
    """Return rename-aware paths changed from base, or None when unavailable."""

    if not revisions_available(base, head):
        return None
    result = git("diff", "--name-status", "-z", base, head, "--")
    if result.returncode != 0:
        return None
    try:
        return parse_name_status(result.stdout)
    except ValueError as error:
        print(f"[detect] {error}")
        return None


def owning_crate(path: str, directory_to_name: dict[str, str]) -> str | None:
    """Resolve one changed path to the deepest containing workspace member."""

    matches = [
        directory
        for directory in directory_to_name
        if path == directory or path.startswith(f"{directory}/")
    ]
    if not matches:
        return None
    return directory_to_name[max(matches, key=len)]


def dependents_closure(seeds: set[str], dependencies: dict[str, set[str]]) -> set[str]:
    """Return seeds plus every workspace crate that transitively depends on them."""

    reverse: dict[str, set[str]] = defaultdict(set)
    for package, package_dependencies in dependencies.items():
        for dependency in package_dependencies:
            reverse[dependency].add(package)
    affected = set(seeds)
    pending = list(seeds)
    while pending:
        for dependent in reverse.get(pending.pop(), set()):
            if dependent not in affected:
                affected.add(dependent)
                pending.append(dependent)
    return affected


def is_cross_cutting(path: str) -> bool:
    """Whether one path can change every workspace member's build."""

    return (
        path in CROSS_CUTTING_FILES
        or path.startswith(CROSS_CUTTING_PREFIXES)
        or Path(path).name.startswith("rust-toolchain")
    )


def classify(paths: list[str]) -> Plan:
    """Build the CI plan for already-resolved changed paths."""

    directory_to_name, dependencies = workspace_graph()
    ui_changed = any(path == UI_PREFIX or path.startswith(f"{UI_PREFIX}/") for path in paths)
    ui_changed = ui_changed or any(
        path.startswith("crates/llm-access-oauth/web/")
        or path == "crates/llm-access-oauth/tests/inventory.test.mjs"
        for path in paths
    )
    ui_changed = ui_changed or ".github/workflows/ci.yml" in paths
    if any(is_cross_cutting(path) or (
        path.startswith("crates/") and owning_crate(path, directory_to_name) is None
    ) for path in paths):
        return Plan("all", frozenset(), frozenset(), ui_changed)

    rust_paths = [
        path
        for path in paths
        if path != UI_PREFIX and not path.startswith(f"{UI_PREFIX}/")
    ]
    seeds = {
        package
        for package in (owning_crate(path, directory_to_name) for path in rust_paths)
        if package is not None
    }
    if any(path == UI_PREFIX or path.startswith(f"{UI_PREFIX}/") for path in paths):
        seeds.add("llm-access-console")
    if not seeds:
        return Plan("none", frozenset(), frozenset(), ui_changed)
    return Plan(
        "subset",
        frozenset(dependents_closure(seeds, dependencies)),
        frozenset(seeds),
        ui_changed,
    )


def emit(plan: Plan) -> None:
    """Print and export one CI plan."""

    test_crates = " ".join(sorted(plan.test_crates))
    clippy_crates = " ".join(sorted(plan.clippy_crates))
    ui_changed = str(plan.ui_changed).lower()
    print(f"[detect] mode={plan.mode}")
    print(f"[detect] test_crates=[{test_crates}]")
    print(f"[detect] clippy_crates=[{clippy_crates}]")
    print(f"[detect] ui_changed={ui_changed}")
    if output := os.environ.get("GITHUB_OUTPUT"):
        with open(output, "a", encoding="utf-8") as file:
            file.write(
                f"mode={plan.mode}\n"
                f"test_crates={test_crates}\n"
                f"clippy_crates={clippy_crates}\n"
                f"ui_changed={ui_changed}\n"
            )


def detect() -> None:
    """Detect changes from environment-provided base and head revisions."""

    paths = changed_files(os.environ.get("BASE_SHA", ""), os.environ.get("HEAD_SHA", ""))
    if paths is None:
        print("[detect] revisions unavailable; using the full workspace")
        emit(Plan("all", frozenset(), frozenset(), True))
        return
    emit(classify(paths))


def cargo(command: str) -> int:
    """Run Cargo for the plan exported by the detection job."""

    mode = os.environ.get("MODE", "")
    crates = os.environ.get("CRATES", "").split()
    if mode == "none":
        print(f"No Rust crates require {command}.")
        return 0
    args = ["cargo", command]
    if command == "clippy":
        args.append("--no-deps")
    if mode == "all":
        args.append("--workspace")
    elif mode == "subset" and crates:
        for package in crates:
            args.extend(["-p", package])
    else:
        raise SystemExit(f"invalid affected-crate plan: mode={mode!r}, crates={crates!r}")
    if command == "clippy":
        args.extend(["--all-targets", "--locked", "--jobs", "4", "--", "-D", "warnings"])
    else:
        args.extend(["--locked", "--jobs", "4"])
    print("+", " ".join(args))
    if os.environ.get("CI_AFFECTED_DRY_RUN", "").lower() in {"1", "true"}:
        return 0
    return subprocess.run(args, cwd=REPO, check=False).returncode


def self_test() -> None:
    """Exercise the selector's safety boundaries and reverse dependency graph."""

    assert parse_name_status(
        "M\0AGENTS.md\0R100\0crates/llm-access-core/src/old.rs\0"
        "crates/llm-access-store/src/new.rs\0C75\0old.txt\0new.txt\0"
    ) == [
        "AGENTS.md",
        "crates/llm-access-core/src/old.rs",
        "crates/llm-access-store/src/new.rs",
        "old.txt",
        "new.txt",
    ]
    renamed = classify(
        parse_name_status(
            "R100\0crates/llm-access-core/src/old.rs\0"
            "crates/llm-access-store/src/new.rs\0"
        )
    )
    assert renamed.clippy_crates == frozenset({"llm-access-core", "llm-access-store"})
    assert classify(["AGENTS.md", "docs/RUST.md"]).mode == "none"
    for shared in ["rust-toolchain.toml", "rustfmt-toolchain", "scripts/ci_changes.py",
                   "scripts/ci_rust_toolchain_channel.sh", "crates/removed/src/lib.rs"]:
        assert classify([shared]).mode == "all", shared
    assert changed_files("", "HEAD") is None
    ui = classify([f"{UI_PREFIX}/src/App.tsx"])
    assert ui.mode == "subset" and ui.ui_changed
    assert {"llm-access-console", "llm-access"} <= ui.test_crates
    oauth_ui = classify(["crates/llm-access-oauth/web/app.js"])
    assert oauth_ui.mode == "subset" and oauth_ui.ui_changed
    assert oauth_ui.test_crates == frozenset({"llm-access-oauth"})
    workflow = classify([".github/workflows/ci.yml"])
    assert workflow.mode == "all" and workflow.ui_changed
    store = classify(["crates/llm-access-store/src/request_cache.rs"])
    assert store.mode == "subset"
    assert store.clippy_crates == frozenset({"llm-access-store"})
    assert {"llm-access", "llm-access-store", "llm-access-ai-review"} <= store.test_crates
    assert "llm-access-kiro-wire" not in store.test_crates
    for package, callers in [
        ("llm-access-kiro-responses", {"llm-access"}),
        ("llm-access-kiro-wire", {"llm-access-kiro", "llm-access-kiro-cache"}),
        ("llm-usage-wire", {"llm-access-store", "llm-usage-journal"}),
    ]:
        plan = classify([f"crates/{package}/src/lib.rs"])
        assert plan.mode == "subset" and plan.clippy_crates == {package}
        assert {package, *callers} <= plan.test_crates
    print("affected-crate selector self-test passed")


def main() -> None:
    """Dispatch the requested selector command."""

    command = sys.argv[1] if len(sys.argv) > 1 else ""
    if command == "detect":
        detect()
    elif command == "run-clippy":
        raise SystemExit(cargo("clippy"))
    elif command == "run-test":
        raise SystemExit(cargo("test"))
    elif command == "self-test":
        self_test()
    else:
        raise SystemExit(f"usage: {sys.argv[0]} {{detect|run-clippy|run-test|self-test}}")


if __name__ == "__main__":
    main()
