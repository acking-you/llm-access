# Kiro image preprocessing

The shared Anthropic request preflight sizes inline images before native Kiro
wire conversion or direct Anthropic dispatch. This prevents the upstream
`many-image requests: 2000 pixels` validation error as image history grows.
Native Kiro resolves permitted remote image URLs through its existing media
resolver before this final preflight. Direct Anthropic URL forwarding keeps its
existing behavior; this policy applies to image bytes available to the gateway.

- The long edge is capped at 2000 pixels from the first request, regardless of
  image count or account. Aspect ratio is retained; images are not enlarged or
  cropped. Images already within the bound retain their original bytes.
- The same traversal covers current and historical image blocks, nested
  `tool_result` content, and stringified tool-result blocks recognized by the
  existing converter. Tool arguments, document bodies, and arbitrary JSON text
  are left intact. This does not change the existing Kiro attachment-count
  policy.
- JPEG images use quality 90 after applying EXIF orientation. Oversized PNG,
  GIF, and WebP images become PNG, preserving transparency without palette
  quantization. For animated sources, the first frame is used, matching the
  upstream image behavior. Resizing reduces the detail in oversized images;
  coordinate-based tools must use coordinates for the processed image size.
- Transformation output is deterministic. A process-local, content-addressed
  LRU retains at most 128 entries and 32 MiB of encoded output. No original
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
version, image and resize counts, transform-cache hits, input/output byte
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
then discarding their copies. JPEG encoding consumes an existing RGB buffer.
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
