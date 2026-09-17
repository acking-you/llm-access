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
  if (diagnostics.protocol !== "cursor-agent-run" && diagnostics.protocol !== "antigravity-cloud-code") {
    const fallback = object(diagnostics.moderation_fallback);
    const details = object(fallback.provider_usage_body);
    const samples = Array.isArray(details.samples) ? details.samples : [];
    const usage = object(object(samples.at(-1)).usage);
    const estimation = object(usage.estimation);
    if (typeof estimation.cache_hit_rate_bps !== "number") return null;
    const read = counter(object(usage.input_tokens_details).cached_tokens) ?? counter(usage.cache_read_input_tokens);
    const write = counter(object(usage.input_tokens_details).cache_write_tokens) ?? counter(usage.cache_creation_input_tokens);
    const rawInput = counter(usage.input_tokens);
    const input = rawInput !== null && !usage.input_tokens_details ? rawInput + (read ?? 0) + (write ?? 0) : rawInput;
    const output = counter(usage.output_tokens);
    const uncached = input !== null && read !== null && write !== null && read + write <= input ? input - read - write : null;
    const estimated = ["input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens"].some(key => estimation[key] === true);
    return { read, write, input, output, uncached, estimatedInput: estimation.input_tokens ? input : null, estimatedOutput: estimation.output_tokens ? output : null,
      complete: uncached !== null && output !== null,
      source: estimated ? `含估算 · Cursor 缓存比例 ${estimation.cache_hit_rate_bps / 100}%` : "上游报告" };
  }
  const observation = object(diagnostics.cursor_usage);
  const hasObservation = Object.keys(observation).length > 0;
  const accounting = object(diagnostics.cursor_usage_accounting);
  const estimation = object(diagnostics.cursor_usage_estimation);
  const hasEstimate = ["input_tokens", "output_tokens", "cache_read_tokens", "cache_write_tokens"].some(key => estimation[key] === true);
  const counts = Object.keys(accounting).length ? accounting : observation;
  const input = counter(counts.input_tokens);
  const output = counter(counts.output_tokens);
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
    estimatedInput: hasObservation && counter(observation.input_tokens) === null ? counter(observation.estimated_input_tokens) : null,
    estimatedOutput: hasObservation && counter(observation.output_tokens) === null ? counter(observation.estimated_output_tokens) : null,
    complete: hasObservation ? complete : row.usage_missing !== true,
    source: !hasObservation ? "未记录来源" : hasEstimate ? `含估算 · Cursor 缓存比例 ${Number(estimation.cache_hit_rate_bps ?? 0) / 100}%` : complete ? "上游报告" : partial ? "上游部分报告" : "估算 · 上游未报告",
  };
}
