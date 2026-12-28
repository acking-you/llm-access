# Development and review

Run commands from this repository root. Install Rustup, Python 3.11+, protoc
and the platform build tools. [rust-toolchain.toml](../rust-toolchain.toml)
pins the stable compiler and Clippy.

Before default or workspace builds, install the console dependencies once
with `(cd apps/llm-access-frontend && pnpm install --frozen-lockfile)`.
The [native console](../apps/llm-access-frontend/README.md) is embedded during
compilation. UI changes also select the console crate and gateway in CI.

## Build budget

On the shared Mac, check that `cargo -V` identifies
[huacnlee/cargo](https://github.com/huacnlee/cargo). Invoke Cargo from PATH
in this checkout so Rustup selects the pinned compiler. Leave
`CARGO_TARGET_DIR` unset and omit `--target-dir`. The fork manages shared
dependencies and worktree caches. Executables still appear under
`./target/debug` or `./target/release`. Standalone users and Linux CI can
use stock Cargo.

Before every build, run `df -h . "${CARGO_HOME:-$HOME/.cargo}"` and
`pgrep -af 'cargo|rustc|trunk|ld|lld|mold'`. On macOS inspect
`ps -axo pid,comm` as well. Wait for other builds across StaticFlow and its
checkouts. Keep at least 30 GB free on the Mac. From StaticFlow's
`deps/llm-access` directory, prefix the Cargo commands below with
`../../scripts/local_build.sh` for the fork check and disk monitor.

## DuckDB on macOS

The fork separates intermediate files from the workspace. The native DuckDB
downloader assumes a single directory and can leave the linker looking in
the wrong place. StaticFlow's launcher runs [the Mac setup](../scripts/setup_macos_duckdb.py)
automatically in this checkout. For direct Cargo commands with the fork,
run this once per checkout and again after a DuckDB upgrade.

```bash
python3 -B scripts/setup_macos_duckdb.py
```

The setup verifies DuckDB's universal archive against the pinned SHA-256,
shares the library under `~/Library/Caches/llm-access/duckdb/<version>`
and writes an optional, ignored `.local/duckdb.toml` with link and loader
paths. For offline setup pass `--archive /path/to/libduckdb-osx-universal.zip`.
When changing `libduckdb-sys` in [Cargo.lock](../Cargo.lock), check the native
version and digest against the [DuckDB release](https://github.com/duckdb/duckdb/releases).
Set `DUCKDB_LIB_DIR` to supply an existing installation instead. Linux CI
provides its own library. Stock Cargo retains the built-in download path.

## Formatting and lint policy

Read [the Rust guide](RUST.md). List modified and new files with
`git status --short`. Use the edition of each package. The separate
[rustfmt pin](../rustfmt-toolchain) is needed for import grouping, comment
wrapping and changed-line checks in [rustfmt.toml](../rustfmt.toml).

```bash
channel="$(cat rustfmt-toolchain)"
rustup toolchain install "$channel" --profile minimal --component rustfmt
# Replace the edition and path with the actual package and edited file.
rustup run "$channel" rustfmt --edition 2021 --config skip_children=true path/to/file.rs
```

Repeat with `--check`. Keep unrelated formatting out of the diff. For legacy
files, use `--unstable-features --file-lines` on just the edited ranges.
CI checks changed lines with `scripts/ci_changes.py`.

New members inherit `[workspace.lints]`. The managed and Cursor protocol
packages retain local rules for their historical fixtures. Preserve every
active lint and explain the safety contract at every new unsafe boundary.

## Rust checks

Verify that `TEST_POSTGRES_URL` names a disposable database. Never use the live control database or print a connection
string. If a database is unavailable, report the missing coverage. On machines
with a system proxy, set `NO_PROXY=localhost,127.0.0.1,::1` and the matching
`no_proxy` for the test process to keep local fake peers on loopback.

```bash
python3 -B scripts/ci_affected.py self-test
cargo clippy --workspace --all-targets --locked --no-deps --jobs 4 -- -D warnings
cargo clippy --locked -p llm-access --no-default-features --all-targets --no-deps --jobs 4 -- -D warnings
test -n "$TEST_POSTGRES_URL" && cargo test --workspace --locked --jobs 4
```

For focused work use `-p <package>` for each affected crate. Include reverse
dependents in tests. Use the whole workspace for shared inputs or contracts.

## Console

Use the pnpm version declared by the console package. Keep build output away
from the active preview when checking a live machine.

```bash
node --test crates/llm-access-oauth/tests/inventory.test.mjs
cd apps/llm-access-frontend
pnpm install --frozen-lockfile
pnpm typecheck && pnpm test && pnpm build
```

## CI

[The workflow](../.github/workflows/ci.yml) first runs selector self-tests.
The event base and checked-out commit select changed packages for Clippy and
all callers for tests. Shared inputs and missing history select all packages.
Console and OAuth web edits also select UI checks. Documentation-only changes
skip toolchain setup and database provisioning. Only the default branch saves
Rust caches. Only superseded pull request runs are cancelled.

Use `BASE_SHA=HEAD^ HEAD_SHA=HEAD python3 -B scripts/ci_affected.py detect`
to inspect the plan locally. GitHub-hosted Linux jobs start an empty PostgreSQL
cluster in the runner's temporary directory. It accepts only local socket
connections and is stopped at job exit. Public pull requests need no cloud
database, credentials or production schema.

## Integration

Review and commit here first. Fetch `origin/main` and confirm the history has
not diverged. For authorized direct pushes, verify both the remote SHA and the
Linux checks for that SHA before updating StaticFlow's gitlink. For pull
requests, merge after review and CI pass and verify the merge commit is on
`origin/main`. Keep unrelated gitlinks unchanged.
See [operations](operations.md) for the separate production workflow.
