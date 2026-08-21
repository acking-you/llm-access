# llm-access library layers

This repository is a workspace of libraries plus a batteries-included product
host. StaticFlow consumes the git submodule to build binaries. Other hosts
should path-depend on the crates they need.

## Planes

```text
product host (optional)
  llm-access binary + usage-worker + frontend + cluster
           │
  ┌────────┼────────┬──────────────┐
  ▼        ▼        ▼              ▼
 wire    control  telemetry     official adapters
 proto   ports    UsageEvent    Postgres / Valkey
 proxy            UsageEventSink  journal / DuckDB
```

Stable DTOs for a custom Codex store: `AuthenticatedKey`, `ProviderCodexRoute`,
`UsageEvent`.

## Crate DAG (library vs product)

| Crate | Role | Codex-only host |
|---|---|---|
| `llm-access-core` | DTOs + fat product traits + narrow ports | required |
| `llm-access-codex` | request/response rewrite | required once the proxy crate exists |
| `llm-access-kiro` | Kiro protocol | omit |
| `llm-access-store` | official Postgres + optional Valkey + DuckDB | omit; implement ports yourself |
| `llm-usage-journal` | local usage WAL | omit; implement `UsageEventSink` |
| `llm-access` | product HTTP shell, admin, cluster | omit |

## Narrow control ports

Codex-only hosts implement:

- `Authenticator` — bearer hash → `AuthenticatedKey` (quota fields included)
- `UsageRollupStore` — apply key/account quota after an accepted event
- `CodexRouteSource` — account pool + auth JSON + proxy + RPM
- `UsageEventSink` — event details; may be no-op

Convenience bundle: `CodexControlStore = Authenticator + UsageRollupStore + CodexRouteSource`.

Do not implement `ProviderRouteStore` / `ControlStore` unless you want the
product Kiro/admin surface. Fat-trait impls already satisfy the narrow ports
via blanket impls.

Selection, cooldown, and RPM stay in the proxy. The store only returns
candidates and persists auth/quota.

## Valkey / Redis request cache

Redis here is **not** usage storage and **not** a proxy port.

The official Postgres adapter (`llm-access-store::RequestCache`) is an optional
read-through cache in front of Neon:

- authenticated keys
- runtime config
- proxy configs / bindings
- Codex/Kiro request snapshots (resolved route)
- account views and Codex principal lookups
- Codex rate-limit status
- Anthropic upstream channel lists
- usage proxy attribution
- DuckDB catalog lookups (when DuckDB is enabled)

If `RequestCache` is `None`, every read goes to Postgres. Cache misses and
Redis errors fall back to Postgres. Invalidation uses generation keys, not
proxy logic.

A custom store does **not** need Redis. If it wants a cache, it can wrap its
own backend; the proxy never talks to Valkey.

A second Redis use lives in the **product** crate (`llm-access::cluster`):
node heartbeat, primary election, edge usage-query routing. That is a
multi-node host concern, not part of the embeddable Codex control ports.

## Usage vs cache vs control

```text
hot path
  Authenticator / CodexRouteSource   (optionally behind Valkey in official store)
  → upstream call
  → UsageEvent
       ├─ UsageRollupStore     (quota counters; official: Postgres)
       └─ UsageEventSink       (details; official: journal → worker → DuckDB)
```

Journal, DuckDB, pack files, and Valkey catalog keys are official adapters.
Custom hosts replace them by implementing the ports.

## First embed shape

```toml
llm-access-core = { path = "deps/llm-access/crates/llm-access-core" }
# later: llm-access-proxy + llm-access-proxy-codex
# do not depend on llm-access, llm-access-store, or llm-access-kiro
```
