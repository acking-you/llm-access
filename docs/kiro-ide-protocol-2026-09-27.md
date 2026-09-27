# Kiro IDE 1.1.70 request alignment

Inspected the official stable Linux x64 IDE on 2026-09-27 and compared its
bundled JavaScript with the previously extracted 1.0.437 release. The older
archive and extraction were preserved.

## Artifact evidence

- Discovery: <https://kiro.dev/downloads/>
- Archive: <https://prod.download.desktop.kiro.dev/releases/stable/linux-x64/signed/1.1.70/tar/kiro-ide-1.1.70-stable-linux-x64.tar.gz>
- Archive size: 264,674,550 bytes.
- Archive SHA-256: `7afe74589b71f4c9cf171e2e2a1f7012ba05cae1584f136072e9b1cca1847f54`.
- Embedded application version: `1.1.70` in both `package.json` and `product.json`.
- Application commit: `8ce1870416c7dc7e51fffb01765d93ef7ad55102`.
- Agent extension: `1.1.158`; agent runtime (KAS): `0.66.7`.
- Embedded runtime: Node `24.18.0`, Electron `42.7.0`, verified by running the
  extracted executable with `ELECTRON_RUN_AS_NODE=1`.
- The extracted `bin/kiro --version` also returned the expected version, commit,
  and `x64` architecture, with `DONT_PROMPT_WSL_INSTALL=1` on this WSL host.
- Inspected bundle:
  `resources/app/extensions/kiro.kiro-agent/dist/extension.js`.
- Bundle SHA-256: `cf6a5124f2fed75144b9d4236e0ffff85a5b22732d739807070783323c071b87`.

Local artifacts are under
`/home/ts_user/Downloads/kiro-ide-1.1.70-stable-linux-x64/`, with the archive
and download metadata alongside that directory. No desktop installation or
account credentials were replaced.

## Protocol findings

The embedded Smithy shapes were compared after resolving minified constant
and shape references. All 88 `com.amazon.kiro.runtimeservice` shapes and all
54 `com.amazon.kiro.controlplane` shapes matched the 1.0.437 bundle. The
runtime SDK version remains `1.0.0`; the desktop SSO OIDC SDK remains `3.980.0`.

The relevant endpoints and request envelopes remain:

| Operation | Endpoint / fields |
| --- | --- |
| Generation | `POST https://runtime.<region>.kiro.dev/generateAssistantResponse`; `conversationState`, optional `profileArn`, `additionalModelRequestFields`, feature-gated `systemPrompt` |
| Model catalog | `POST https://management.<region>.kiro.dev/List-Available-Models`; per-model JSON schema remains authoritative for effort and thinking controls |
| Feature discovery | `GET /featureConfiguration?origin=AI_EDITOR&version=1.1.70`; profile ARN remains a header |
| MCP | `POST /mcp` and `POST /mcp/stream` on the runtime host |
| Social refresh | `POST https://prod.us-east-1.auth.desktop.kiro.dev/refreshToken`; JSON `refreshToken` |
| IdC refresh | `POST https://oidc.<region>.amazonaws.com/token`; existing client credentials and refresh-token grant |

Bearer authentication, auth-method `TokenType`, opt-out, client attribution,
agent mode, SDK invocation ID, and attempt headers keep their existing roles.
New BFF-specific identity headers and hosted-agent session fields belong to
other clients and are not added to generation requests.

## Implemented changes

`auth_file.rs`, `kiro_headers.rs`, and `kiro_refresh.rs` now identify the current
IDE, Node, and KAS versions. The header builders also follow the actual SDK
escaping and client boundaries. Reference custom user-agent suffixes, with
`test-machine` as a placeholder, are:

| Client | Serialized custom suffix |
| --- | --- |
| Legacy agent generation / model catalog | `KiroIDE-1.1.70-test-machine-KAS/0.66.7` |
| Feature-enabled refactored agent | `KiroIDE/1.1.70 KAS/0.66.7 os/linux md/appVersion-1.1.70` |
| Desktop usage / profiles | `KiroIDE-1.1.70-test-machine` |
| Social refresh | `KiroIDE-1.1.70-test-machine` |
| SSO OIDC refresh | `KiroIDE` |

AWS SDK API identifiers are lowercased, including `kiroruntime`,
`kirocontrolplanebearer`, and `sso-oidc`. The desktop usage/profile and refresh
clients do not receive the agent's KAS suffix. Source anchors in this exact
bundle are `BRo`, `bLe`, `cdt`, `Ewr`, `xoe`, `jEe`, and `yoe`.

`kiro_capabilities.rs` now detects the native thinking toggle only when
`properties.thinking.properties.type.enum` includes both `disabled` and
`adaptive`. Both the ordinary dispatcher and policy fallback send the selected
type in `additionalModelRequestFields.thinking.type`. Previously, explicit
disabled thinking could disappear before reaching the runtime.

When thinking is disabled, an explicit `max` or `xhigh` effort is capped to
the last advertised non-`max`/non-`xhigh` level, or omitted when none exists.
This matches the extracted request-builder helpers `Swr` and `xft`; schema
detection follows `lOl`. Effort still uses the model-advertised `output_config`
or `reasoning` path. Both object and JSON-string schemas are accepted.

The gateway preserves its API policy rather than copying the editor's UI
defaults into every request: omitted client controls remain omitted in
passthrough mode; key defaults respect explicit client choices; force mode
still overrides them. Existing budget-driven thinking and models without a
native toggle retain their prior behavior. A native adaptive toggle without
an effort schema is sent without inventing an unsupported effort field.

## Verification

The relevant pure JavaScript helpers were extracted from the pinned bundle
with Babel and executed in an isolated Node VM. Their serialized user-agent
suffixes and thinking/effort objects were checked against the Rust tests.
No extension startup, login, telemetry, or provider traffic was needed for
that comparison.

Regression coverage includes buffered and streaming request capture, native
adaptive/disabled controls, capped effort, key default/force/passthrough
policies, legacy budget requests, schema gating, feature discovery, auth
headers, and a real dispatcher policy fallback between two mock upstream
models. Postgres-dependent tests use a fresh local temporary database.

Local gates:

```sh
cargo test -p llm-access -p llm-access-kiro -p llm-access-store \
  -p llm-access-codex-image --locked --jobs 4
cargo clippy -p llm-access -p llm-access-kiro --all-targets \
  --locked --jobs 4 -- -D warnings
```

Result: 1,536 tests passed. Three existing tests remained ignored (two require
Valkey, one is a manual allocation benchmark). All-target Clippy passed with
`-D warnings`; Cargo separately reported the existing future-incompatibility
notice for the third-party `redis 1.6.0` dependency. Exact changed Rust files
were formatted, and the final diff was reviewed for capability gating,
client/key precedence, fallback behavior, and credential exposure.

These establish local protocol and regression coverage. They do not establish
live account eligibility or server-side feature rollout. This source-alignment
change has not been deployed to production.
