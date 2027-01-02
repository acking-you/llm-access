import type { JsonObject, Tone } from "./model";

// Claude Code reports cache reads and writes separately from ordinary
// input. A partial or empty receipt is not a measured cache miss.
export function nativeCacheHitRate(sample: JsonObject): string {
  const values = [sample.inputTokens, sample.cachedReadTokens, sample.cachedWriteTokens];
  if (!values.every((value): value is number => typeof value === "number" &&
      Number.isSafeInteger(value) && value >= 0)) return "—";
  const [ordinary, read, write] = values;
  const total = ordinary + read + write;
  return total > 0 && Number.isSafeInteger(total) ? `${(read / total * 100).toFixed(1)}%` : "—";
}

const stageNames = {
  P0: "P0 · 原会话续接", P1: "P1 · 增量恢复", P2: "P2 · 历史导入", P3: "P3 · 交回原链", fresh: "新会话",
};
const sources = { client: "客户端", grok: "Grok", kiro: "Kiro", liftgate: "Liftgate", other: "其他上游", unknown: "来源未核实" };
const statuses = {
  loading: "加载中", running: "已接收", waiting: "等待工具结果", completed: "本轮完成",
  failed: "本轮失败", cancelled: "已取消", unknown: "缺少可验证回执",
};
const triggers = {
  ordinary: "新会话", live: "原生会话增量", resume: "已验证原生会话，发送增量",
  large_history: "长对话", large_tool_history: "长对话含外部工具结果",
  external_tools: "跨上游接续工具结果", input_limit: "规范化输入超限", both: "跨上游工具结果且输入超限",
};
const methods = {
  direct: "直接提交", live_tool: "原会话接收工具结果", live_prefix: "复用在线会话", native_resume: "从原生检查点恢复",
  transcript_fork: "从历史副本启动新会话", inline_history: "短历史随请求提交", reader: "分段只读导入",
};
const reuseReasons = {
  first_turn: "首次请求", awaiting_tool: "匹配等待中的工具调用", exact_prefix: "历史前缀一致",
  verified_checkpoint: "已核验检查点", no_checkpoint: "无匹配检查点", ambiguous: "分支不唯一",
  foreign_results: "工具来自其他上游", no_text_boundary: "没有已完成的文字回复", large_delta: "新增内容超过直贴阈值",
  expired_tool_results: "原会话已释放，核验迟到的工具结果后恢复",
  compacted_tool: "客户端已压缩历史，核验原调用后接回等待会话",
  auxiliary_history: "旁路任务只读历史，保留主会话的工具等待",
};
const files = {
  none: "无临时文件", staging: "写入中", present: "待回收", reclaimed: "已回收", cleanup_failed: "回收失败",
};
const reasons = {
  invalid_batch: "工具调用与结果无法一一匹配", attachment_limit: "当前消息的图片超过上限",
  input_limit: "规范化输入超限", incomplete_read: "历史分段未全部确认", reader_unavailable: "只读导入服务不可用",
  scope_conflict: "会话或工具归属无法验证", mixed_source: "工具结果来自不同请求", unverified_login: "登录身份未核实",
  history_too_large: "单次历史超过文件上限", context_limit: "超出模型上下文窗口",
  storage_unavailable: "恢复存储不可用", capacity: "恢复存储空间不足", integrity: "历史校验失败",
  input_unconfirmed: "未收到精确输入确认", prepare_timeout: "回车前准备超时", paste_timeout: "粘贴超时",
  suffix_timeout: "等待输入尾部超时", ack_timeout: "回车后确认超时", image_prefix: "附件标签不匹配",
  text_mismatch: "文本不匹配", missing_expectation: "重复或意外提交", session_mismatch: "会话不匹配",
  prompt_mismatch: "轮次不匹配", invalid_callback: "回调格式异常", unexpected_callback: "意外回调",
  hook_size: "回调超限", hook_queue: "回调队列异常",
  not_acknowledged: "CLI 未确认加载", rejected: "历史未获接收", interrupted: "恢复中断",
  cancelled: "恢复已取消", upstream: "上游未完成本轮", upstream_failed: "上游返回错误",
  five_hour_limit: "5 小时额度已耗尽，未提交", seven_day_limit: "7 天额度已耗尽，未提交",
  expired: "原生会话已过期", invalid_reference: "恢复引用无效", replay: "检测到重复执行",
  receipt_missing: "未收到可验证的恢复回执", receipt_invalid: "回执与本次请求不匹配",
  liftgate_rpm_exceeded: "共享窗口已满", liftgate_limiter_unavailable: "限流服务不可用",
  unverified_fork: "CLI 未确认文件恢复，未提交增量", instance_busy: "实例忙", tool_turn_missing: "未匹配活动会话", legacy_buffer_limit: "旧版缓冲区超限",
  output_buffer_limit: "显示输出超限", event_queue_limit: "事件队列超限", terminal_limit: "终端未读数据超限",
  tool_id_limit: "工具调用标识过多", probe_limit: "CLI 探测输出超限", headers_timeout: "等待响应头超时，提交状态未知",
  transport_uncertain: "连接中断，提交状态未知", incomplete_body: "上游响应未完整读取",
};

function object(value: unknown): JsonObject {
  return value && typeof value === "object" && !Array.isArray(value) ? value as JsonObject : {};
}

function named(data: Record<string, string>, key: unknown, fallback = "未记录") {
  return typeof key === "string" && Object.hasOwn(data, key) ? data[key] : fallback;
}

function usageId(value: unknown) {
  return typeof value === "string" && /^llm-usage-[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}(?:-\d{1,4})?$/.test(value) ? value : "";
}

function label(value: unknown) {
  return typeof value === "string" && /^[\w./:+@ -]{1,128}$/.test(value) ? value : "";
}

const gatewayMismatches = {
  invalid_batch_shape: "历史里有重复、缺失或无法验证的工具调用",
  ledger_unavailable: "工具归属记录暂时无法读取",
  issuer_conflict: "同一调用标识存在冲突记录",
  principal_mismatch: "密钥、项目或会话归属发生变化",
  anchor_changed: "首条用户消息与发起工具调用时不一致",
  arguments_changed: "工具名或参数与实际发出时不一致",
  directory_echo_unverified: "无法按原工作目录核对 Bash 历史，未发给 Liftgate",
  missing_call: "当前历史缺少配对的工具调用",
  mixed_batch: "工具结果来自不同批次，或部分归属未确认",
};
const peerMismatches = {
  no_waiter: "当前会话没有匹配的待回传工具",
  already_received: "这批工具结果已经接收，请从最新回复继续",
  model_changed: "目标模型已变化",
  instructions_changed: "会话指令已变化",
  response_mismatch: "上一条响应未匹配",
  prefix_changed: "会话历史前缀不一致",
  proof_missing: "缺少裁剪前的历史校验信息",
  issuer_mismatch: "未验证原工具调用的来源",
  parent_mismatch: "来源请求或裁剪前的历史指纹不一致",
  history_length: "历史轮数或新增消息数不符",
  batch_changed: "工具名称、参数或调用 ID 不符",
  not_results_only: "工具回传混入了其他内容",
  image_count: "图片数量与裁剪记录不符",
  duplicate_result: "同一个工具结果重复回传",
  incomplete_batch: "工具结果与待回传批次不完整匹配",
  ambiguous_turn: "多个等待中的会话同时匹配",
};

const measured = (v: unknown): v is number => typeof v === "number" && Number.isSafeInteger(v) && v >= 0;
const measure = (v: number) => v.toLocaleString("en-US") + " ms";

function publicDelivery(t: JsonObject) {
  // Only compare clocks with the same Liftgate attempt as their origin.
  const parts = [
    ["公开摘要", t.relay_summary_ms, t.sse_summary_ms],
    ["正文", t.relay_text_ms, t.sse_text_ms],
    ["工具调用", t.relay_tool_ms, t.sse_tool_ms],
  ] as const;
  const events = parts.flatMap(([kind, received, sent]) => {
    if (!measured(received) && !measured(sent)) return [];
    return [{
      kind, at: measured(received) ? received : Number(sent),
      received: measured(received) ? measure(received) : "",
      sent: measured(sent) ? measure(sent) : "",
    }];
  }).sort((a, b) => a.at - b.at);
  const received = t.relay_summary_chars;
  const sent = t.sse_summary_chars;
  const mismatch = measured(received) && measured(sent) && received !== sent;
  const summary = mismatch ? '摘要长度不同，网关收到 ' + received.toLocaleString("en-US") + ' 字符，SSE 发出 ' + sent.toLocaleString("en-US") + ' 字符'
    : measured(sent) && sent > 0 ? 'SSE 已发出公开摘要 ' + sent.toLocaleString("en-US") + ' 字符'
    : measured(received) && received > 0 ? '网关已收到公开摘要 ' + received.toLocaleString("en-US") + ' 字符'
    : received === 0 && events.length ? "本轮未收到公开摘要" : "";
  return { events, summary, mismatch };
}

export function recoveryInfo(value: unknown) {
  const row = object(value);
  if (row.instance !== "claude-code" || typeof row.id !== "string" || !/^[a-f0-9]{32}$/.test(row.id)) return null;
  const usage = usageId(row.usage_id);
  const sourceId = usageId(row.source_usage_id);
  const transfer = object(row.transfer);
  const failed = row.stage === "P3" || row.status === "failed" || row.status === "cancelled";
  const via = named(stageNames, row.failed_stage, "");
  const stage = named(stageNames, row.stage, "恢复阶段未知");
  const sent = row.sent_to_liftgate === true || row.receipt_verified === true;
  const verified = row.receipt_verified === true;
  const submitted = verified && Number(transfer.submitted_ms) > 0;
  const acknowledged = verified && Number(row.acknowledged_ms) > 0;
  const reading = Number(transfer.reader_parts) > 0;
  const confirmed = acknowledged && (!reading || transfer.reader_parts === transfer.confirmed_parts);
  const imported = row.stage === "P2" || row.failed_stage === "P2";
  const status = sent ? named(statuses, row.status, "状态未知") : "未发送";
  const trigger = named(triggers, transfer.trigger, "");
  const method = verified ? named(methods, transfer.method, "") : "";
  const reuse = method ? named(reuseReasons, transfer.reuse, "") : "";
  const session = verified && typeof row.session_ref === "string" && /^[0-9a-f]{24}$/.test(row.session_ref) ? row.session_ref : "";
  const bodySource = named({ display: "MessageDisplay", stop: "Stop", transcript: "记录补全" }, transfer.text_source, "正文");
  const latency = (label: string, ms: unknown, fallback: unknown) => {
    if (!verified) return "";
    if (typeof ms === "number" && Number.isSafeInteger(ms) && ms >= 0) return label + " · " + ms.toLocaleString("en-US") + " ms";
    if (typeof fallback === "number" && Number.isSafeInteger(fallback) && fallback >= 0) return "网关收到 · " + fallback.toLocaleString("en-US") + " ms";
    return "";
  };
  const summaryTime = latency("公开摘要", transfer.first_summary_ms, transfer.relay_summary_ms);
  const textTime = latency(bodySource, transfer.first_text_ms, transfer.relay_text_ms);
  const toolTime = latency("工具调用", transfer.first_tool_ms, transfer.relay_tool_ms);
  const delivery = verified ? publicDelivery(transfer) : null;
  const publicSummary = summaryTime || (verified && method && (row.status === "completed" || transfer.relay_summary_chars === 0)
    ? "未收到公开摘要" : row.stream_finished && verified ? "本轮未记录摘要时间" : "—");
  const recapFrom = verified && row.model === "claude-haiku-5-5" ? label(row.recap_for_model) : "";
  const mismatch = !failed ? "" : verified && row.failure === "invalid_batch"
    ? named(peerMismatches, transfer.tool_match_failure, "")
    : !sent ? named(gatewayMismatches, row.tool_match_failure, "") : "";
  const failure = mismatch || named(reasons, row.fallback_reason, "") || named(reasons, row.failure, "");
  const tone: Tone = failed ? "warning" : !verified || row.status === "loading" || (imported && !confirmed)
    ? "neutral" : row.status === "completed" ? "success" : "info";
  const source = [named(sources, row.source), label(row.source_model)].filter(Boolean).join(" · ");
  const target = ["claude-code", label(row.model)].filter(Boolean).join(" · ");
  const trimCause = [transfer.count_exceeded === true && "数量", transfer.bytes_exceeded === true && "体积"].filter(Boolean).join("和");
  const fileState = named(files, row.files);
  const terminal = verified ? object(transfer.terminal) : {};
  const issue = named(reasons, terminal.issue, "");
  // A typed waiter rejection happens before input preparation. Default
  // zero counters in this receipt say nothing about the caller’s images.
  const beforePreparation = verified && !!mismatch && !submitted && !acknowledged &&
    terminal.enter_sent !== true && !(Number(transfer.normalized_bytes) > 0);
  const cli = verified && transfer.method === "live_tool" && acknowledged ? "工具结果已交付" : submitted ? "已提交" : terminal.enter_sent === true ? "已回车，确认缺失"
    : beforePreparation || !sent || (verified && failed && (terminal.enter_sent === false || Number(transfer.prompt_bytes) === 0)) ? "未提交" : "提交未确认";
  const detailPath = sent && usage ? "/admin/llm-gateway/liftgate-recoveries/" + row.id + "?usage_id=" + usage : "";
  const loading = !imported ? "" : confirmed ? "完整加载" : failed ? "未完整加载" : "加载待确认";
  const count = row.restored_directory_echoes;
  const directoryEchoes = typeof count === "number" && Number.isInteger(count) && count > 0 && count <= 512 ? count : 0;
  return { id: row.id, usage, sourceId, detailPath, stage, via, failed, status, trigger, failure, mismatch, tone, source, target, trimCause, directoryEchoes,
    beforePreparation, method, reuse, session, publicSummary, textTime, toolTime, delivery, recapFrom, terminal, issue, sent, submitted, verified, confirmed, reading, imported, loading, fileState, cli, row, transfer };
}

// Attach a late sample only to its original verified pair. Do not mutate the
// journal snapshot or expose the counters to the cost aggregator.
export function withNativeUsage(diagnostics: JsonObject, value: unknown): JsonObject {
  if (!value) return diagnostics;
  const sample = object(value);
  const visit = recoveryInfo(diagnostics.liftgate_recovery);
  if (!visit?.verified || visit.failed || !visit.usage || visit.transfer.native_usage ||
      visit.id !== sample.id || visit.usage !== sample.usage_id ||
      typeof sample.usage_shared !== "boolean") return diagnostics;
  const counts = object(sample.native_usage);
  const values = [counts.inputTokens, counts.cachedReadTokens, counts.cachedWriteTokens, counts.outputTokens];
  if (!values.every((n): n is number => typeof n === "number" && Number.isSafeInteger(n) && n >= 0) ||
      !values.some(n => n > 0)) return diagnostics;
  return { ...diagnostics, liftgate_recovery: { ...visit.row, transfer: {
    ...visit.transfer, native_usage: counts, usage_shared: sample.usage_shared,
  } } };
}

// A tool continuation may share an assistant message already accounted by an
// earlier request. Present its sample separately, never as additional spend.
export function continuationUsage(row: JsonObject, diagnostics: JsonObject) {
  const status = Number(row.status_code);
  if (!(status >= 200 && status < 300) || [row.input_uncached_tokens, row.input_cached_tokens, row.output_tokens]
    .some(n => n != null && n !== 0)) return null;
  const attempts = object(diagnostics.request_chain).attempts;
  const final = Array.isArray(attempts) && attempts.length ? object(attempts.at(-1)) : null;
  const terminal = final ? object(final.routing_diagnostics_json) : diagnostics;
  const provider = object(terminal.moderation_fallback).target_provider ??
    object(diagnostics.moderation_fallback).target_provider;
  if (provider && provider !== "liftgate-claude-code") return null;
  // The page projection strips repeated attempt diagnostics, leaving the
  // final receipt on the root. An empty last attempt alone proves nothing.
  const owner = terminal.liftgate_recovery || provider !== "liftgate-claude-code" ? terminal : diagnostics;
  const visit = recoveryInfo(withNativeUsage(owner, row.liftgate_usage).liftgate_recovery);
  if (!visit?.verified || visit.failed || !visit.usage || (visit.usage !== row.id && visit.usage !== final?.id)) return null;
  const sample = object(visit.transfer.native_usage);
  const counts = [sample.inputTokens, sample.cachedReadTokens, sample.cachedWriteTokens, sample.outputTokens];
  if (!counts.every((n): n is number => typeof n === "number" && Number.isSafeInteger(n) && n >= 0) || !counts.some(n => n > 0)) {
    const projection = object(row.liftgate_usage);
    if (projection.state === "pending" && projection.id === visit.id && projection.usage_id === visit.usage) {
      return { kind: "unknown", label: "回执待核对，请稍后刷新" } as const;
    }
    return { kind: "unknown", label: "未收到独立用量回执" } as const;
  }
  return {
    kind: visit.transfer.usage_shared === true ? "shared" : "sample",
    label: visit.transfer.usage_shared === true ? "共享回复 · 不重复计费" : "Claude Code 回执",
    input: counts[0], read: counts[1], write: counts[2], output: counts[3],
  } as const;
}

// A successful final Grok call does not erase a preceding P3 handoff.
// Use per-attempt data, never duplicate the consolidated final attempt.
export function recoverySummary(diagnostics: JsonObject) {
  const rows = object(diagnostics.request_chain).attempts;
  const records = Array.isArray(rows) ? rows.map(item => object(object(item).routing_diagnostics_json).liftgate_recovery) : [];
  const all = records.map(recoveryInfo).filter(r => r !== null);
  const last = all.at(-1) ?? recoveryInfo(diagnostics.liftgate_recovery);
  if (!last) return null;
  const removed = Number(last.transfer.removed) || 0;
  return { label: last.stage + (all.length > 1 ? " × " + all.length : ""), tone: last.tone,
    title: [last.via, last.method, last.trigger, last.status, last.failure, removed > 0 && ("裁剪 " + removed + " 张历史图片")].filter(Boolean).join(" · ") };
}
