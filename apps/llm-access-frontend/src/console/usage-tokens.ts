type ObjectValue = Record<string, unknown>;

function object(value: unknown): ObjectValue {
  if (typeof value === "string") {
    try { return object(JSON.parse(value)); } catch { return {}; }
  }
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as ObjectValue : {};
}

function counter(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : null;
}

/** Read explicit accounting metadata, not model/account name heuristics. */
export function cursorUsageTokens(row: ObjectValue) {
  const diagnostics = object(row.routing_diagnostics_json);
  if (diagnostics.protocol !== "cursor-agent-run" && diagnostics.protocol !== "antigravity-cloud-code") return null;
  const observation = object(diagnostics.cursor_usage);
  const hasObservation = Object.keys(observation).length > 0;
  const input = counter(observation.input_tokens);
  const output = counter(observation.output_tokens);
  const read = counter(diagnostics.cache_read_tokens);
  const write = counter(diagnostics.cache_write_tokens);
  const uncached = input !== null && read !== null && write !== null && read + write <= input ? input - read - write : null;
  const complete = uncached !== null && output !== null;
  const partial = input !== null || output !== null || read !== null || write !== null;
  const historicalInput = counter(row.input_uncached_tokens);
  const historicalCached = counter(row.input_cached_tokens);
  return {
    read,
    write,
    input: hasObservation ? input : historicalInput === null || historicalCached === null ? null : historicalInput + historicalCached,
    output: hasObservation ? output : counter(row.output_tokens),
    uncached: hasObservation ? uncached : historicalInput,
    estimatedInput: hasObservation && input === null ? counter(observation.estimated_input_tokens) : null,
    estimatedOutput: hasObservation && output === null ? counter(observation.estimated_output_tokens) : null,
    complete: hasObservation ? complete : row.usage_missing !== true,
    source: !hasObservation ? "未记录来源" : complete ? "上游报告" : partial ? "上游部分报告" : "估算 · 上游未报告",
  };
}
