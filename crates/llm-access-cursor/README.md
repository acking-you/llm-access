# llm-access Cursor/Grok data plane

This binary owns the Cursor/Grok HTTP boundary: both the provider data plane
and `/admin/cursor-gateway/*`. It does not own a second persistence or policy
implementation; the administration surface and request path use the same
shared store traits and Neon control repository as llm-access.

```mermaid
flowchart TD
    Client[Anthropic or Responses client] --> Gate[Shared key, quota, moderation gate]
    Gate --> Route[Shared key route, group, account policy and proxy resolution]
    Route --> Cursor[Cursor-specific selection and AgentService/Run]
    Route --> Grok[Grok-specific selection and xAI Responses request]
    Cursor --> Monitor[Terminal request monitor]
    Grok --> Monitor
    Monitor --> Journal[Shared usage journal]
    Journal --> Worker[llm-access usage worker]
    Console[llm-access operator console] --> Admin[Cursor admin HTTP]
    Admin --> Control[(Shared Neon control plane)]
    Control --> Gate
    Control --> Route
```

The shared `cursor` provider type is the control-plane and usage identity. Each
account also has an `upstream_provider` (`cursor` or `grok`) so the two adapters
can filter candidates and implement their own rotation, refresh, retry, and
wire protocol. A retryable Grok transport failure switches to another account;
the only same-account replay is a request after a successful OAuth token
rotation.

Proxy policy follows the existing llm-access path end to end: the shared store
resolves each account's `inherit`, `none`, or `fixed` mode into a
`ProviderProxyConfig`, and the shared reqwest helper applies that resolved
value. The Cursor process has no provider-specific proxy environment switch or
second proxy configuration format.

The process exposes `/v1/messages`, `/v1/messages/count_tokens`,
`/v1/responses`, `/v1/models`, and the local-only
`/admin/cursor-gateway/*` management surface. Production Caddy publishes only
the data-plane routes under `/api/cursor-gateway/v1/*` and strips the gateway
prefix before forwarding to the loopback listener. The admin routes remain
reachable only through the dedicated local pb-mapper subscription.

## Shared request and stream primitives

```mermaid
sequenceDiagram
    participant Client
    participant Gate as shared policy gate
    participant Adapter as Cursor/Grok adapter
    participant Upstream
    Client->>Gate: headers + JSON body
    Gate->>Gate: shared credential/status/route/quota validation
    Gate->>Gate: parse once + moderation
    Gate->>Adapter: PreparedJsonRequest
    Adapter->>Upstream: provider-specific wire request
    Upstream-->>Adapter: Connect frames or Responses SSE
    Adapter->>Adapter: shared bounded SSE decoder/encoder
    Adapter-->>Client: Anthropic or Responses SSE
```

`llm-access-support` owns the provider-neutral pieces used by the primary
Codex/Kiro service and this process: credential parsing and key authorization,
proxy application, and bounded SSE framing. The Cursor boundary stores the
already validated bytes and JSON value in a request extension, so its protocol
router does not buffer and parse the same client body again. Protocol-specific
event reduction, retry classification, Cursor live-run state, and Grok OAuth
remain in `llm-access-cursor-protocol` because their semantics are not shared.

Protocol logs use the same `tracing` subscriber, hourly rotation, and retention
as the other llm-access binaries. The imported standalone `proxy.log` writer
and its separate rotation/configuration knobs have been removed.
