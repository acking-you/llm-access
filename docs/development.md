# Development and review

Run commands from this repository root. Install Rustup, Python 3.11+, protoc
and the platform build tools. [rust-toolchain.toml](../rust-toolchain.toml)
pins the stable compiler, Cargo and Clippy. The workspace enables DuckDB's prebuilt library download.
Use the version matching `libduckdb-sys` in [Cargo.lock](../Cargo.lock). On
macOS, if the loader cannot find the downloaded library, add its directory
under `$CARGO_TARGET_DIR/duckdb-download/<target>/<version>` to
`DYLD_LIBRARY_PATH` for the test process.

## Build budget

Only one local Rust build or check may run across StaticFlow and all its
checkouts. Before each invocation run `pgrep -af 'cargo|rustc|trunk|ld|lld|mold'`.
On macOS inspect `ps -axo pid,comm` as well. Wait for any active compiler or
linker. Keep this workspace's artifacts separate.

```bash
# macOS
df -h "$HOME/static-flow-data"
export CARGO_TARGET_DIR="$HOME/static-flow-data/cargo-target/llm-access"

# WSL, in place of the two lines above
# df -h /mnt/wsl/data4tb
# export CARGO_TARGET_DIR=/mnt/wsl/data4tb/static-flow-data/cargo-target/llm-access
```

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

New members inherit `[workspace.lints]`. Three older protocol packages have
explicit local Clippy rules while their public documentation and historical
test code are brought up to the workspace standard. The managed and Antigravity
protocols also enforce documented unsafe blocks. Cursor protocol's existing test
fixtures still need that audit. Preserve every active lint and require a safety
argument at each new unsafe boundary.

## Rust checks

Verify that `TEST_POSTGRES_URL` names a disposable database or temporary
schema-only branch. Never use the live control database or print a connection
string. If a database is unavailable, report the missing coverage. On machines
with a system proxy, set `NO_PROXY=localhost,127.0.0.1,::1` and the matching
`no_proxy` for the test process to keep local fake peers on loopback.

```bash
python3 -B scripts/ci_affected.py self-test
cargo clippy --workspace --all-targets --locked --no-deps --jobs 4 -- -D warnings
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
pnpm typecheck && pnpm test:runtime && pnpm test:usage && pnpm build
```

## CI

[The workflow](../.github/workflows/ci.yml) first runs selector self-tests.
The event base and checked-out commit select changed packages for Clippy and
all callers for tests. Shared inputs and missing history select all packages.
Console and OAuth web edits also select UI checks. Documentation-only changes
skip toolchain setup and database provisioning. Only the default branch saves
Rust caches. Only superseded pull request runs are cancelled.

Use `BASE_SHA=HEAD^ HEAD_SHA=HEAD python3 -B scripts/ci_affected.py detect`
to inspect the plan locally. Every hosted Rust plan requires a temporary Neon
branch. Configure the `NEON_API_KEY` repository secret and `NEON_PROJECT_ID`
variable for the project with database `llm_access_control` and role
`llm_access_owner`. CI requires both a branch ID and masked URL, initializes
an empty schema on that disposable branch, runs migrations and tests, then
deletes the branch. The one-day expiry covers interrupted cleanup.

## Integration

Review and commit here first. In local-only mode, fetch `origin/main`, confirm
the history has not diverged, publish authorized commits with `[skip ci]` and
compare the fetched tip with `HEAD`. Do not open a PR to start private Actions.

After the owner restores hosted capacity, a PR must pass review and CI and land
on the default branch before any parent PR, even a draft. In both modes verify
`git merge-base --is-ancestor <child-commit> origin/main` after fetching.
Only then may StaticFlow update the gitlink for coordinated changes. Preserve
unrelated work and keep the gitlink fixed for unrelated parent documentation.
See [operations](operations.md) for the separate production workflow.
