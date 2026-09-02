# llm-access Cursor/Grok data plane

This binary keeps only the request behavior that must differ between Cursor
AgentService/Run and Grok's Responses transport. It does not own a second
administration system.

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
    Console[llm-access operator console] --> Control[(Shared Neon control plane)]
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
`/v1/responses`, and `/v1/models`. The production Caddy integration publishes
these under `/api/cursor-gateway/v1/*` and strips the gateway prefix before
forwarding to the loopback listener.
