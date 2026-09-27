# Antigravity schema rejection investigation

The production Usage audit separated malformed transport schemas from genuine
model context overflows. A 24-hour sample contained Claude boolean-enum and
`propertyNames` rejections, a Gemini recursive-reference rejection, and inputs
over the models' approximately one-million-token limits. Account rotation does
not fix these request errors; no account health or quota policy was changed.

Claude uses Google's typed Schema, whose `enum` wire values are strings even
for numeric types. Boolean and numeric enums with a compatible scalar type now
use that wire representation while retaining their type. Live streaming tests
returned a boolean `true`, not the string `"true"`. Untyped/mixed scalar enums
that cannot be encoded safely are rejected locally. Unconstrained
`propertyNames` annotations (`true`, `{}`, or `{"type":"string"}`) are redundant
because JSON object keys are strings; only these annotations are removed.
Restrictive key schemas remain unsupported and fail before upstream admission.
Literal defaults, examples, and property names are not rewritten.

Gemini rejects a recursive JSON-value union through `additionalProperties` as
if it were a required reference cycle. When a definition is exactly the union
of all six JSON value types, that recursive object-value constraint is
identical to `additionalProperties: true`. The adapter applies only this
semantics-preserving reduction. Restricted recursive schemas remain unchanged;
it does not unfold reference graphs or truncate schemas. A live test accepted
nested object/array values after this change.

The same valid Claude tool requests repeatedly ended with `OTHER` on Cloud
Code's unary `generateContent` endpoint but succeeded through
`streamGenerateContent`. Claude now uses the streaming upstream transport in
both client modes. Non-streaming callers receive the accumulated JSON message
only after a valid terminal event, with tool arguments and usage preserved.
Truncation and error events remain failures, never partial successes.

Actual context overflows remain request failures. One inspected request carried
4.7 MB of history and the upstream reported 2,733,040 tokens against a 1,000,000
token limit. This change neither drops user context nor invents token estimates
for early rejection; such conversations need compaction or a provider capable
of the full input.

Wire schema reference:
[Google Schema](https://cloud.google.com/vertex-ai/generative-ai/docs/reference/rest/v1/Schema).
