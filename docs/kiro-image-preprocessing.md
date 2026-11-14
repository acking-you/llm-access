# Kiro image preprocessing

## Per-Key image pruning

Kiro keys expose `kiro_image_pruning_enabled` in the create and patch APIs and
the console's **自动裁剪旧图片** switch. It defaults to `false` for existing
and new keys; migration 0127 persists the policy. Disabled keys retain the
existing attachment-count and request-size behavior described below.

When enabled, the gateway keeps at most the newest ten images across user
messages in the complete conversation, including historical and current
tool-result content and recognized stringified tool results. If the serialized
request still exceeds the smaller of the configured body limit and 32 MiB, it
removes more images, oldest first. Text, system instructions, documents, tool
arguments, message order and tool-result identities are preserved. An otherwise
empty image-only content block receives a short omission notice.

Pruning runs at ingress before provider selection and fallback body capture.
Every subsequent attempt receives the same pruned request. The opt-in ingress
read is bounded at 64 MiB; larger requests retain the existing rejection path.
If protected non-image content alone exceeds the forwarding limit, the request
is still rejected. This policy cannot recover requests rejected by a client or
proxy before reaching this gateway.

Usage `routing_diagnostics_json.kiro_image_pruning` records image counts,
before/after byte counts, limits and whether the resulting request fits the
budget. Original request bodies follow the existing Usage retention policy;
the switch does not enable full request logging.

## Native image fitting

Native Kiro now fits inline images to the resolved model's Kiro IDE 1.2.56
limits. Direct Anthropic dispatch retains its existing fixed 2000-pixel policy.
Native Kiro resolves permitted remote image URLs through its existing media
resolver before preflight; direct Anthropic URL forwarding keeps its behavior.

| Native model family | Long edge | Base64 byte ceiling |
| --- | ---: | ---: |
| Claude 4.7 and newer | 2576; 2000 above 20 images | 5,242,880 |
| Older Claude | 1568 | 5,242,880 |
| GPT | 8000 | 11,582,828 |
| Kimi | 8000 | 6,730,572 |
| Grok | 1568 | 6,730,572 |
| Other models | 8000; 2000 above 20 images | 5,242,880 |

Known non-vision models receive the IDE's explicit image-omission placeholder.
Aspect ratio is retained without enlargement or cropping. The native byte-size
ladder uses JPEG qualities 85/70/55, then reduces the long edge by 0.8, stopping
before 1024 pixels. Decode/allocation failures still return a local validation
error with a content path. The gateway uses its available Rust codecs; encoded
bytes need not equal Sharp output. The inspected IDE bundle has Sharp disabled
and uses its decoder-unavailable branch when that codec cannot be loaded.

- Direct Anthropic images use the stable 2000-pixel bound from the first turn.
  Native Kiro uses the model/count policy above, so changing models or crossing
  its many-image boundary can change historical image bytes and cache hits.
- The same traversal covers current and historical image blocks, nested
  `tool_result` content, and stringified tool-result blocks recognized by the
  existing converter. Tool arguments, document bodies, and arbitrary JSON text
  are left intact. This does not change the existing Kiro attachment-count
  policy.
- Direct Anthropic JPEG images use quality 90 after applying EXIF orientation.
  Oversized PNG,
  GIF, and WebP images become PNG, preserving transparency without palette
  quantization. For animated sources, the first frame is used, matching the
  upstream image behavior. Resizing reduces the detail in oversized images;
  coordinate-based tools must use coordinates for the processed image size.
- Transformation output is deterministic. A process-local LRU keyed by content
  and image policy retains at most 128 entries and 32 MiB of encoded output. No original
  image or transform is written to disk. History-based session recovery uses
  the same normalized image bytes as the actual upstream request.
- Image preflight runs on a blocking worker with a single shared processing
  permit, held through completion even if its requester disconnects. Text-only
  messages bypass this permit; stringified tool results are inspected on the
  worker because the existing converter may interpret them as image blocks.
  Decoders have a 128 MiB allocation budget and
  a 32768-pixel per-axis input bound; oversized decoded buffers are rejected
  locally with a content path. These guards bound image decoding, not the
  memory usage of the entire HTTP request.

Usage `routing_diagnostics_json.kiro_image_preprocessing` records the policy
version, image/resize/omission counts, transform-cache hits, input/output byte
counts and maximum dimensions. Up to 128 resize details include the normalized
Anthropic content path, dimensions, byte counts, and output media type. It never
contains image bytes, URLs, or credentials. Native model retries reuse the
processed payload; cache/account selection sees the same image representation.

Regression coverage includes ordinary and streaming native requests with 21
images across history and tool results, inline/URL parity after resolution,
shared direct-Anthropic preflight, all four formats, the 2000-pixel boundary,
orientation, deterministic output, idempotence, and decoder/cache bounds.

Upstream reference: [Claude image request limits](https://platform.claude.com/docs/en/build-with-claude/vision#request-limits).

## Allocation check

Preflight borrows JSON image fields and decodes Base64 once, reusing the
decoded buffer for validation, hashing, and resizing. Standard padded Base64
needs no compacting buffer. The normalized request moves into the blocking
worker; retained message blocks are copied once instead of rebuilding and
then discarding their copies. JPEG encoding uses a bounded RGB buffer.
Owned JSON output and the bounded transform cache still need separate strings.

Run the reproducible warm-cache probe with:

```bash
CARGO_TARGET_DIR=/mnt/wsl/data4tb/static-flow-data/cargo-target/llm-access \
  cargo run -p llm-access-kiro --release --locked --example image_preprocessing_allocations
```

The three-image fixtures below compare commit `33ca8c2` with the optimized
preflight on the same local machine (12 iterations, release profile). The
complete normalized-request SHA-256 matched in both cases. These are cumulative
allocation bytes per request, not peak memory/RSS or end-to-end API latency.

| Fixture | Allocated bytes before | After | Preflight time before | After |
| --- | ---: | ---: | ---: | ---: |
| within_limit | 43,495,319 | 8,324,149 | 7,021 us | 4,043 us |
| resize_cached | 182,889,187 | 46,104,828 | 29,951 us | 16,266 us |
