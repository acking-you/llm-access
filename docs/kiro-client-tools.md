# Client tools on Kiro routes

The API can use a common set of client function names in Kiro requests.
The eight names and their relevant fields were checked against the packaged
[desktop Agent 1.1.1534 in IDE 1.7.54](kiro-ide-protocol-2026-09-27.md)
and Agent 1.1.1565 in [IDE 1.7.76](https://kiro.dev/changelog/ide/1-7-76/).
This comparison used the signed desktop builds. Only names and top-level
parameters correspond to that vocabulary. This feature does not install the
IDE, grant local access, change the caller's identity, or execute functions.

## Request lifecycle

1. Classify the original, bounded catalog before any transport conversion.
   A system prompt or product header cannot supply a tool binding. Admission
   and the neutral role template use the original client and requested model.
2. After lowering, match each live declaration by family, exact name, field
   types and required arguments. Resolve the Responses adapter's own name
   table and the Kiro transport's safe identifiers in order. A namespace
   supplied in a Messages request is never stripped. Historical placeholders
   cannot grant tools.
3. Apply the plan to the Kiro copy before budgeting and compiling Generate or
   Responses. Rename the declaration, required keys, and historical inputs
   together. Keep tool IDs, tool outputs, errors, values, units, descriptions,
   client-specific fields and nested data. Preserve the original request
   for review, other providers and request logging.
4. Both decoders feed the same inverse adapter. Accumulate arguments by
   call ID and hold mapped calls until the complete JSON object validates.
   Pass through unrelated tools at the front of the queue. Release parallel
   calls in their original order. Restore the transport and client names
   before producing Messages or Responses JSON and SSE.
5. Policy retries recheck the same catalog. Hosted search uses the same
   bindings when rebuilding history. No alias or in-progress call can be
   reused by a different client request. Client approval remains mandatory
   wherever required by the client.

On Responses, a final `response.completed` with status `requires_action`
can hand off one group of functions. Each call needs a public ID, a
completed item and unambiguous JSON arguments. An error, refusal, incomplete
item or disagreement between snapshots prevents handoff of the entire
group. The internal structured-output function returns JSON to the caller
without asking the client to run a tool.

When mappings are active, the adapter validates the entire Responses
group before emitting a client call, including unchanged functions in
that group. A conflict in the last alias withholds the preceding calls
and commits no restoration counters. On a local binding error the gateway
still records token and credit receipts already decoded in the same batch.
It never waits for another network read to obtain them. Generate retains
its incremental delivery contract across separate frames.

## Unknown clients

When the unknown-client restriction and native mappings are both enabled,
the Kiro gateway checks the complete nonempty client catalog before rejecting
a request with system instructions. Even a single declared function qualifies
if it has one unambiguous, reversible mapping. A compatible Kiro name can
qualify with the same schema checks. This does not establish client identity
or authorize any harness-specific prompt rewrite. Unrecognized clients stay
in the unknown-source list.

The check runs on the existing parsed request. It verifies direct client
declarations on the original protocol, the adapter's own names, top-level
types, required operands, unique targets and existing calls. Explicit
selection, hosted tools, opaque custom formats, namespaced declarations
and contract conflicts cannot establish a complete mapping.

A direct function with no matching built-in operation can use a client-owned
Kiro tool specification. Validate its object schema offline, reject references
and reserved names, and require a unique source, adapter and wire name. Limit
each such schema to 64 KiB and their combined size to 2 MiB. The model may
return only declared arguments satisfying the original schema. An invalid
built-in mapping cannot fall through to custom handling. The gateway
validates completed call arguments before delivery and exposes no executor.

For an eligible catalog that uses custom functions the gateway applies the
neutral requested-model template to the first system block. Check the
original boundary before editing joined Responses instructions. Keep
protected project appendices, later system blocks, developer content and
skills. Decline the exception when that boundary cannot be verified.
Fully native directories retain their existing instruction behavior.

The compiler verifies the contract again after normalization before changing
any declaration. A changed contract stops the run. No new execution
permission, tool or fallback route is added. As before, availability probes
and requests without a system slot are evaluated independently.

## Claude business pool

With native tools enabled the gateway compiles every declaration for the
Kiro Claude business request. It uses checked built-in contracts first.
Under automatic selection it can remove an unused, closed, zero-argument
tool panel toggle or a redundant tool_search entry with the same schema and
nonempty description as ToolSearch. Claude Code's deferred loading marker
can also be dropped only with its original flag, exact reserved description,
empty object schema and a companion ToolSearch. Forced and historical calls
remain.

Other eligible functions use MCP-compatible names. A client declaration
of the form `mcp__server__operation` supplies its own namespace. For regular
functions the gateway uses `mcp_client_operation`. It validates arguments,
restores names and preserves call IDs. Execution and approval stay with the
client. This mapping does not connect to an MCP server. History placeholders
cannot be called.

On streaming Claude attempts with callable client tools and a remaining
fallback, the relay holds only an initial public summary for up to 150 ms,
64 KiB or 128 events. A normal text or tool frame releases it immediately.
A confirmed local tool-argument failure during this window can discard the
unpublished summary and use the existing fallback policy. Once public output
has been forwarded, the relay cannot switch providers. Usage records the
duration and disposition without saving summary content in the receipt.

A contract conflict stops this leg before inference. Existing fallback nodes
receive their original tools. The local failure incurs no account penalty.
Sol, internal review, admission and rate controls keep their existing rules.

## Supported vocabulary

| Kiro name | Eligible client operations | Common field translations |
|---|---|---|
| `read_file` | Read, read, readFile | file_path or filePath → path |
| `fs_write` | Write, write, writeFile, write_file, fsWrite | file_path or filePath → path, content → text |
| `str_replace` | Edit, edit, strReplace with a single literal replacement | old_string → oldStr, new_string → newStr, replaceAll → replace_all |
| `run_command` | Bash, bash, shell, exec_command, runCommand, shell_command | cmd → command, workdir → cwd, run_in_background → start_in_background |
| `file_search` | Glob, glob, fileSearch | pattern → query |
| `grep_search` | Grep, grep, grepSearch | pattern → query, glob or include → includePattern |
| `list_directory` | list, ls, list_dir, listDirectory | path |
| `web_fetch` | WebFetch, webfetch, webFetch | url |

The added spellings are direct, case-sensitive client functions.
`readFile`, `writeFile` and `write_file` accept one path field named
`path`, `filePath` or `file_path`. The two write variants require
`content`. Other added spellings require the corresponding Kiro operands.
For read-only functions a required native `path` can coexist with one
optional `filePath` or `file_path` string. Both names stay unchanged.
Two required paths, two optional paths, a rename over an existing key or an
incompatible type fail the mapping. A plugin prefix or a renamed function
with a similar schema cannot establish an alias. Each mapping retains the
client's required fields, history, argument values and original return name.

The [family rules](../crates/llm-access-kiro-ir/src/native_tools/rules.rs)
cover Claude Code, Codex, OpenCode, Pi, Oh My Pi and DeepSeek Harness.
Operations that require different permissions or semantics keep their
original interfaces. These include MCP plugins, hosted search, multi-edit,
patches, delegation, and follow-up input to running processes. Ambiguous
aliases, incompatible schemas or history, and explicit function selection
also keep the original interface. The gateway never translates a batch to
several side effects.

DeepSeek Harness can use the same glob and grep aliases, with optional
paths and include filters. Its PowerShell function keeps its own name
and interpreter contract. Outside the strict Claude pool, a name already in the Kiro vocabulary, such as
`web_fetch`, stays untouched. Usage counts these literal matches under
`skipped.same_name` without claiming any translation or execution.

Directory listings retain the client's optional current-directory default.
The adapter never inserts a path. Other operations need explicit required
operands for their aliases. If a declaration relies on a private default
for a command, path or replacement, the original tool stays in place.
Changing a required field invalidates the old mapping on a retry.

## Limits and rollout

The [switch](operations.md#request-admission) is opt-in. Up to 1,024 tool
declarations and 64 top-level arguments per mapped schema are supported.
The response adapter limits each stream to 1,024 calls and 64 outstanding
IDs. Buffered arguments have a 4 MiB limit per call and 8 MiB in total.
Incomplete JSON, duplicate top-level fields, incompatible arguments,
undeclared names and repeated IDs cause an explicit failure before that
mapped call is delivered. The error does not penalize the account.

Use [request receipts](usage-request-records.md#client-harnesses) to
compare declaration coverage, historical conversions, returned calls and
errors. Inspect actual sends separately from conversions. If problems
appear, disable the switch, drain the API and retain the original guards.
Verify the actual route and tool result on the authorized live rollout.
