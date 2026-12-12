# Rust engineering guide

This is the shared Rust standard adapted from Liftgate's 2026-11-09 guide.
Apply it to new and changed code. Follow the requested behavior, repository
boundaries, package edition, declared minimum Rust version and local lint
policy. Report unrelated debt separately. Keep working code, public module
paths, binary names and existing tests intact during standards work.

## Crates and dependencies

- Start a new subsystem, adapter, coordinator or large UI in a focused crate.
  Keep a module for small details that belong with their caller. Dependencies
  flow from consumers to lower layers. A small shared type belongs below both
  users. Break a potential cycle with a lower-layer trait wired by the binary.
- Give new binaries thin, bin-only packages. Keep feature choices, allocators
  and revision stamps in the executable. Compile shared code once in a library.
  When moving existing items in an approved refactor, preserve public paths.
- Keep transport, runtimes and I/O out of data-only crates. Convert transport
  failures into owned domain errors at the boundary. Isolate heavy dependencies
  and optional integrations in their actual consumers.
- Declare shared dependencies in `[workspace.dependencies]`. Disable defaults
  there when needed and let members add features. Reserve optional features for
  add-ons. Share cross-crate fixtures through a non-default `test-support`
  feature enabled only by dev-dependencies. A dependency's `cfg(test)` items
  are invisible to its consumers.

## Types and cost

- Represent invariants once. Use `NonZero<T>` or a private-field type with a
  fallible constructor. Route deserialization through the same checks, for
  example with `#[serde(try_from = "Raw")]`.
- Use exhaustive enums for closed choices, static dispatch by default and
  `dyn` only at an open registry, heterogeneous callback or required test seam.
  Prefer `fn op(&self) -> impl Future<Output = T> + Send` for async traits.
  Erase futures only at a dynamic boundary. Do not introduce `#[async_trait]`.
- Make each new variant or field require a decision in hand-written equality,
  hashing, merging and error classification. Check constant relationships at
  compile time.
- Share immutable payloads with `Arc<str>`, `Arc<[T]>` or `Bytes` when ownership
  warrants it. Use `Cow` for mostly unchanged transforms. Reuse buffers on hot
  paths, stream large bodies and key caches by all inputs affecting the answer.
  Prefer borrowed fields, `RawValue`, `IgnoredAny` or a counting writer over a
  full JSON tree when only peeking, validating or measuring.

## Errors and retries

- When a caller branches on an error, return a typed error with the relevant
  path, ID, status or retry delay and preserve its source. Avoid stringifying
  causes or branching on display text. At an external boundary return a stable
  kind and a useful message. Redact cause chains before logging.
- Classify every failure explicitly. Retry only idempotent operations with
  capped jitter, a bounded `Retry-After`, per-attempt timeouts and one overall
  deadline. Never replay committed output or a write with uncertain outcome.
- Use checked access and slice patterns on external data. Keep `unwrap`,
  `expect`, raw unchecked indexing and panics out of fallible paths. A true
  internal invariant needs an explanation of why it holds.

## Async work and resources

- Assume cancellation at every `.await` and early return at every `?`. Establish
  cleanup guards before suspending. Race cancel-safe operations in `select!`,
  put cancellation first when using `biased;` and preserve incremental read or
  write state across iterations.
- Own spawned work with `JoinSet` or a task tracker and cancellation token.
  Use a token drop guard. Give blocking work its own stop condition because a
  timeout only stops the waiter. Avoid `block_in_place` on single-thread runtimes.
- Bound external input, channels, subprocess output, caches and fan-out. Decide
  whether saturation waits, drops or fails. Resynchronize on broadcast lag,
  use `watch` for latest state and keep slow consumers independent.
- Supervise child groups, including descendants, with process groups or Windows
  Job Objects. Close unused stdin, disable prompts and pagers, and bound waits.
  Keep `Drop` synchronous, nonblocking and panic-free. Provide an explicit
  fallible close operation when needed. Under abort-on-panic, plan mandatory
  cleanup separately and chain existing panic hooks.
- Bound unsafe code at the interface and document the actual safety argument
  next to every unsafe block. Never send credentials through command arguments,
  diagnostics, test fixtures or public responses.

## Files and wire formats

- Stage replacement state alongside its destination, write completely, sync,
  then rename. Preserve permissions, unrelated keys and user-owned content.
  Respect no-overwrite contracts. On Windows use a tool-compatible canonical
  path where verbatim prefixes would break downstream consumers.
- Default newly added fields on older input. Preserve unknown keys on config
  rewrites, tolerate unknown external variants where the protocol permits and
  reject unexpected fields on strict same-version internal messages.
  `#[non_exhaustive]` alone does not provide wire compatibility.

## Tests and lints

- Limit tests to the repository's [core behaviors](../AGENTS.md#core-tests).
  Extend a representative scenario before adding another. Use fake peers,
  deterministic clocks or paused Tokio time. Avoid real sleeps, snapshots of
  help text or layout and one test per incidental implementation detail.
  Remove helpers left unused by an intentional test change.
- Keep warnings fatal at the documented gates. Fix the cause first. A justified
  exception uses `#[expect(lint, reason = "...")]` on the narrowest item.
  Avoid broad suppressions. Only add dependencies, lint configuration or
  wrappers required by the change.
