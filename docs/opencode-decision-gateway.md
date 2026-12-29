# OpenCode decision gateway and Kiro review

The standalone `llm-access-opencode-gateway` serves typed decision requests on
`127.0.0.1:19085` and exposes its scoped account, group, and key administration
under `/admin/opencode-gateway/*`. It uses the shared control store, admission
rules, account concurrency and RPM limits, proxy configuration, usage journal,
and account/key rollups. The operator console connects to its local admin
tunnel on `127.0.0.1:19196`.

The supported managed model is `jev-1.13-free`, using OpenCode's documented
System One decisions API. The upstream's general model-list endpoint can omit
Jev even while decisions work; the gateway therefore advertises its configured
decision capability without treating that list as an account entitlement.
Free availability is controlled by OpenCode and can change. Upstream-reported
tokens and USD cost are retained when present; the configured zero price is an
estimate, not a guarantee about future upstream billing. See the official
[inference API](https://opencode.ai/docs/console/api/inference) and
[Jev model documentation](https://opencode.ai/docs/console/models/#jev).

## Review routing

The optional `fallback.review_opencode_key_id` on the private Kiro review key
selects the first Thinking Guard reviewer in the original chain. When the
[review pool](kiro-review-pool.md) is enabled, the pool runs before this chain. The linked key must pass the
server’s eligibility checks. Set the global `kiro_review_key_id` to the Kiro
key. Use the Kiro key editor to add, change or remove the OpenCode step.

An explicit decision is final. An unavailable reviewer can advance to Kiro
only under the configured review policy. A missing or invalid final decision
blocks the request. Public errors do not include the private classifier input.


The gateway makes up to three attempts on the same account for transient
upstream failures before switching accounts, with at most ten upstream
attempts and a 25-second total deadline. Authentication failures move to the
next account; long Retry-After values are respected instead of retried early.
The caller's review-node deadline is independent and can be shorter. Accepted
upstream work finishes in a detached,
tracked task after a client disconnect; graceful shutdown drains those tasks
before flushing usage. Public errors contain a generic message and retain only
applicable HTTP status, Retry-After, and Usage ID headers.

## Observability

The OpenCode provider is available in the shared Usage, monitoring, account
usage, pricing and proxy views. The reviewer record lists the OpenCode and
Kiro attempts in order and links their independent Usage records; a planned
Usage ID on timeout is explicitly marked as unconfirmed. The provider event
includes the review/key association, selected account, ordered account
admission/upstream attempts, status, duration, token counts, and reported
cost. The reviewer event contributes no duplicate provider tokens. Requests
and response payloads are not retained by this decision gateway. Aggregate
charts count provider and reviewer events as separate records; use the review
association to avoid counting them as separate source requests.

The request crate also contains a local OpenCode server client and a small
loopback bridge for typed decision and text calls (default `127.0.0.1:19197`). Managed review uses the
direct documented inference endpoint and a personal API credential supplied
through the account control plane, rather than relying on an interactive IDE
process in production.
