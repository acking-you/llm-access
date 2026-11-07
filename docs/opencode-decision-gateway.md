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

Set `review_opencode_key_id` on the existing Codex review key to an active,
private OpenCode key with moderation and both full-request logging switches
disabled. Only Kiro Thinking Guard uses this first node. A valid answer is
mapped into the existing four outcomes and passed through the same typed policy
finalizer. Jev does not supply an explanatory rationale; the gateway records
that fact instead of inventing one. Failure, timeout, missing usage correlation,
or invalid output proceeds to `review_kiro_key_id`, then the previous Codex
review graph. Codex content review remains on its existing policy path.

The operator console displays the Thinking Guard review chain separately from
the source Key's inference fallback graph, both in the Key editor and in its
route canvas. For a Kiro Key, it reads the currently configured shared Codex
review Key and its review selectors; disabling Thinking Guard on that source
Key disables the review chain. The display represents configuration, not a
live availability check, and the reviewer is called only when the guard's rules
match. The Codex review Key's canvas shows the same chain as a conditional
preview; editing its inference graph does not change the review selectors.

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
