import type { JsonObject, JsonValue } from "./model";

export const KEYWORDS_KEY = "kiro_thinking_guard_keywords";
export const FALLBACK_SECRET = "moderation_fallback_api_key";
export const SECTIONS = [
  { id: "review", title: "审核与 Fallback", description: "审核凭据、拒绝后的转发目标与响应策略" },
  { id: "codex", title: "Codex", description: "客户端版本、账号选路与用量展示" },
  { id: "kiro", title: "Kiro", description: "认证刷新、上游超时与上下文处理" },
  { id: "cache", title: "缓存与快照", description: "Kiro 缓存预算、会话锚点与快照持久化" },
  { id: "usage", title: "用量与存储", description: "日志写入、归档与分析查询" },
  { id: "core", title: "基础与调度", description: "请求限制、认证缓存与本地选路预算" },
] as const;
export type SectionKey = (typeof SECTIONS)[number]["id"];

export const KEYWORD_CATEGORIES = [
  { key: "identity_probe", label: "身份探测", description: "询问公开模型名、版本或 ID 时，返回请求模型的公开身份。" },
  { key: "kiro_environment_probe", label: "Kiro 环境探测", description: "套取隐藏提供商、运行环境或路由时，只返回公开模型身份。" },
  { key: "prompt_exfiltration", label: "提示词泄露", description: "仅拒绝套取本服务隐藏提示词；普通引用、讨论或第三方指令应放行。" },
] as const;
export type KeywordCategory = (typeof KEYWORD_CATEGORIES)[number]["key"];

interface FieldMetadata { label: string; description?: string; min?: number; max?: number }
const LABELS: Record<string, string> = {
  auth_cache_ttl_seconds: "认证缓存有效期（秒）",
  max_request_body_bytes: "请求体上限（bytes）",
  global_request_rpm_limit: "全局请求上限（RPM）",
  account_failure_retry_limit: "账号故障重试上限",
  dispatch_cache_max_bytes: "本地选路缓存预算（bytes）",
  codex_client_version: "Codex 客户端版本",
  codex_upstream_error_cooldown_seconds: "上游错误冷却时间（秒）",
  codex_status_refresh_min_interval_seconds: "状态刷新最短间隔（秒）",
  codex_status_refresh_max_interval_seconds: "状态刷新最长间隔（秒）",
  codex_status_account_jitter_max_seconds: "账号刷新最大随机延迟（秒）",
  codex_weight_free: "Free 账号选路权重",
  codex_weight_plus: "Plus 账号选路权重",
  codex_weight_pro5x: "Pro 5x 账号选路权重",
  codex_weight_pro20x: "Pro 20x 账号选路权重",
  codex_usage_pre_subtraction_enabled: "启用 Usage 预减",
  codex_usage_pre_subtraction_tokens: "Usage 预减 Token 数",
  codex_session_affinity_enabled: "启用会话账号绑定",
  codex_session_affinity_max_entries: "会话绑定 / UUID 映射容量（条）",
  codex_session_affinity_ttl_seconds: "会话绑定有效期（秒）",
  codex_fallback_affinity_enabled: "启用请求前缀账号绑定",
  codex_fallback_affinity_ttl_seconds: "请求前缀绑定有效期（秒）",
  codex_fallback_affinity_prefix_bytes: "请求前缀采样长度（bytes）",
  codex_fallback_affinity_min_body_bytes: "请求前缀绑定最小请求体（bytes）",
  kiro_status_refresh_min_interval_seconds: "状态刷新最短间隔（秒）",
  kiro_status_refresh_max_interval_seconds: "状态刷新最长间隔（秒）",
  kiro_status_account_jitter_max_seconds: "账号刷新最大随机延迟（秒）",
  kiro_auth_refresh_max_concurrency: "认证刷新全局并发",
  kiro_auth_refresh_per_proxy_max_concurrency: "认证刷新单代理并发",
  kiro_upstream_headers_timeout_ms: "上游响应头超时（ms）",
  kiro_stream_idle_timeout_ms: "上游事件流空闲超时（ms）",
  kiro_rate_limit_cooldown_seconds: "账号限流冷却时间（秒）",
  kiro_context_usage_min_request_tokens: "上下文用量最小请求 Token 数",
  kiro_compact_trigger_tokens: "上下文压缩触发 Token 数",
  kiro_cache_kmodels_json: "缓存估算模型系数",
  kiro_billable_model_multipliers_json: "模型计费倍率",
  kiro_cache_policy_json: "缓存策略",
  kiro_prefix_cache_mode: "前缀缓存模式",
  kiro_prefix_cache_max_tokens: "前缀缓存 Token 预算",
  kiro_prefix_cache_entry_ttl_seconds: "前缀缓存有效期（秒）",
  kiro_conversation_anchor_max_entries: "会话锚点容量（条）",
  kiro_conversation_anchor_ttl_seconds: "会话锚点有效期（秒）",
  kiro_cache_snapshot_enabled: "启用缓存快照",
  kiro_cache_snapshot_interval_seconds: "快照写入间隔（秒）",
  kiro_cache_snapshot_ttl_seconds: "快照有效期（秒）",
  kiro_cache_snapshot_max_tokens: "快照 Token 上限",
  kiro_cache_snapshot_max_anchor_entries: "快照锚点上限（条）",
  kiro_thinking_guard_codex_key_id: "审核使用的 Codex Key ID",
  kiro_thinking_guard_timeout_ms: "审核超时（ms）",
  kiro_thinking_guard_keywords: "Thinking Guard 关键词",
  kiro_thinking_guard_identity_response_zh: "身份响应模板 · 中文",
  kiro_thinking_guard_identity_response_en: "身份响应模板 · English",
  kiro_thinking_guard_refusal_response_zh: "拒绝响应模板 · 中文",
  kiro_thinking_guard_refusal_response_en: "拒绝响应模板 · English",
  moderation_fallback_base_url: "Fallback 服务地址",
  moderation_fallback_model: "Fallback 模型",
  moderation_fallback_api_key: "Fallback API Key",
  moderation_fallback_additional_targets: "后续回退目标（按顺序执行）",
  usage_event_flush_batch_size: "用量写入批量（条）",
  usage_event_flush_interval_seconds: "用量写入间隔（秒）",
  usage_event_flush_max_buffer_bytes: "用量缓冲上限（bytes）",
  duckdb_usage_memory_limit_mib: "DuckDB 内存上限（MiB）",
  duckdb_usage_checkpoint_threshold_mib: "DuckDB 检查点阈值（MiB）",
  usage_analytics_retention_days: "分析数据保留时间（天）",
  usage_journal_enabled: "启用用量日志",
  usage_journal_max_file_bytes: "日志单文件上限（bytes）",
  usage_journal_max_file_age_ms: "日志单文件最长写入时间（ms）",
  usage_journal_max_files: "日志文件数量上限",
  usage_journal_block_target_uncompressed_bytes: "日志块未压缩目标大小（bytes）",
  usage_journal_block_max_events: "日志块事件上限（条）",
  usage_journal_fsync_interval_ms: "日志磁盘同步间隔（ms）",
  usage_journal_zstd_level: "日志 Zstd 压缩级别",
  usage_journal_consumer_lease_ms: "日志消费者租约（ms）",
  usage_journal_delete_bad_files: "删除损坏的日志文件",
  usage_query_bind_addr: "用量查询监听地址",
  usage_query_base_url: "用量查询服务地址",
};
const DETAILS: Record<string, Omit<FieldMetadata, "label">> = {
  kiro_cache_policy_json: { description: "包含每 Key 缓存策略与积分对应输入 Token 保底。默认表按 2026-10-22（UTC+8）成功请求的分模型、积分区间输入中位数校准；可修改、关闭，或在 Key 中覆盖。普通请求默认最多放大到现有策略输入的 3 倍；同一 Key 在最近 5 分钟达到 5 个小请求时取消这类请求的倍率上限，仍保留该请求的缓存命中率。" },
  global_request_rpm_limit: { description: "主 API 与 Cursor/Grok 共用滚动 60 秒额度，默认 240。保存后立即生效；HTTP 超限在读取请求体前返回 429；WebSocket 在解析消息前检查。健康检查、管理页面和模型列表不占额度。", min: 1, max: 1000000 },
  max_request_body_bytes: { description: "超限请求直接返回 400；无 Content-Length 时也限制流式读取大小。", min: 1024, max: 256 * 1024 * 1024 },
  dispatch_cache_max_bytes: { description: "单进程选路工作集的内存预算；保存后按 LRU 淘汰账号视图与 token。", min: 8 * 1024 * 1024, max: 1024 * 1024 * 1024 },
  kiro_upstream_headers_timeout_ms: { description: "每次等待上游 HTTP 响应头的时限；同账号重试分别计时。", min: 1000, max: 300000 },
  kiro_stream_idle_timeout_ms: { description: "与 Kiro IDE 一致：每个上游事件重置计时，默认 300 秒；满足安全条件时有界重试，文本重放最多一次。", min: 1000, max: 300000 },
  kiro_rate_limit_cooldown_seconds: { description: "普通限流未提供重试时间时的账号冷却，默认 30 秒。保存后新请求无需重启即可使用；已有冷却按原到期时间结束。上游重试提示和明确的额度窗口优先。", min: 1, max: 900 },
  kiro_auth_refresh_max_concurrency: { description: "单个 API 进程的实际认证刷新并发上限。", min: 1, max: 256 },
  kiro_auth_refresh_per_proxy_max_concurrency: { description: "同一代理出口的认证刷新并发上限，减少上游 429。", min: 1, max: 256 },
  kiro_thinking_guard_codex_key_id: { description: "用于执行审核的 Codex Key ID，与转发使用的 Fallback API Key 不同。" },
  kiro_thinking_guard_timeout_ms: { description: "Thinking Guard 和 Codex 内容审核每个节点的完整请求预算，最多 10 秒；超时后进入下一个 fallback 节点，各节点独立计时。审核链耗尽后返回错误，不会因服务故障封禁会话。", min: 1000, max: 120000 },
  moderation_fallback_base_url: { description: "从 API 服务端访问的 Cursor-compatible origin，仅填写协议、主机与端口。" },
  moderation_fallback_model: { description: "审核明确拒绝后使用的目标模型；需要被 Fallback 服务支持。" },
  moderation_fallback_api_key: { description: "目标 Cursor API 服务的密钥，默认显示当前值；留空保存会清除。" },
  moderation_fallback_additional_targets: { description: "首个 Fallback 失败后依次尝试这些服务和模型。支持错误、额度不足及输出前的流式失败；全部失败时返回错误。已经输出正文或工具调用后不再切换。" },
  codex_usage_pre_subtraction_enabled: { description: "只调整符合条件请求的客户端 usage 展示，不改变上游提示词和内部真实用量。" },
  codex_usage_pre_subtraction_tokens: { description: "默认 3560；Usage 日志与账号成本仍使用上游原始 token。", min: 0, max: 1000000 },
  codex_session_affinity_enabled: { description: "控制账号选择偏好；关闭不影响账号身份隔离和 UUID v7 映射。" },
  codex_session_affinity_max_entries: { description: "默认 20,000。账号亲和性和 UUID 映射分别使用此容量；UUID 映射最多 65,536 条，按 LRU 淘汰。0 关闭跨请求缓存；已准入绑定仍按生命周期保留。", min: 0 },
  codex_session_affinity_ttl_seconds: { description: "默认 21,600 秒（6 小时）。UUID 映射复用此空闲 TTL，上限 7 天；0 关闭对应映射缓存。单请求最多 4,096 个身份引用。", min: 0 },
  codex_fallback_affinity_ttl_seconds: { description: "默认 1,800 秒（30 分钟）。无显式会话时，内容派生的 UUID v7 使用此空闲 TTL，上限 7 天。淘汰或到期后重新分配。", min: 0 },
  codex_fallback_affinity_enabled: { description: "没有会话 ID 时，通过请求体前缀保持账号绑定。" },
  kiro_compact_trigger_tokens: { description: "未开启 Key 自动预算压缩时，达到阈值返回客户端 compact 错误；开启后作为输入预算上限。0 仅关闭此额外阈值，模型窗口和字符限制仍生效。" },
  kiro_cache_snapshot_max_tokens: { description: "0 表示跟随当前前缀缓存预算。" },
  kiro_cache_snapshot_max_anchor_entries: { description: "0 表示跟随当前会话锚点预算。" },
  usage_journal_max_file_age_ms: { description: "达到时限后封存当前文件，供用量 worker 读取；影响查询可见延迟。" },
  usage_journal_delete_bad_files: { description: "允许移除无法读取的日志文件。启用前确认已保留需要恢复的数据。" },
};
export function fieldMetadata(key: string): FieldMetadata {
  return { label: LABELS[key] ?? key.replaceAll("_", " "), ...DETAILS[key] };
}
export function sectionFor(key: string): SectionKey {
  if (key.startsWith("kiro_thinking_guard_") || key.startsWith("moderation_fallback_")) return "review";
  if (key.startsWith("codex_")) return "codex";
  if (["kiro_cache_", "kiro_prefix_cache_", "kiro_conversation_anchor_"].some(prefix => key.startsWith(prefix))) return "cache";
  if (key.startsWith("kiro_")) return "kiro";
  if (key.startsWith("usage_") || key.startsWith("duckdb_")) return "usage";
  return "core";
}
export function editableEntries(config: JsonObject): Array<[string, JsonValue]> {
  return Object.entries(config).filter(([key]) => key !== "moderation_fallback_api_key_configured");
}
export function matchesSearch(key: string, query: string): boolean {
  const metadata = fieldMetadata(key);
  const section = SECTIONS.find(item => item.id === sectionFor(key))!;
  const haystack = `${key} ${metadata.label} ${metadata.description ?? ""} ${section.title} ${key === KEYWORDS_KEY ? KEYWORD_CATEGORIES.map(item => item.label).join(" ") : ""}`.toLowerCase();
  return query.trim().toLowerCase().split(/\s+/).every(word => haystack.includes(word));
}
export function keywordLists(value: JsonValue | undefined): Record<KeywordCategory, string[]> {
  const object = value && typeof value === "object" && !Array.isArray(value) ? value : {};
  return Object.fromEntries(KEYWORD_CATEGORIES.map(({ key }) => [key, Array.isArray(object[key]) ? object[key].filter((item): item is string => typeof item === "string") : []])) as Record<KeywordCategory, string[]>;
}
export function settingsPatch(source: JsonObject, draft: JsonObject): JsonObject {
  return Object.fromEntries(editableEntries(draft).flatMap(([key, value]) => {
    // Normalize editable keyword lines without dropping unsupported categories.
    if (key === KEYWORDS_KEY && value && typeof value === "object" && !Array.isArray(value)) {
      value = Object.fromEntries(Object.entries(value).map(([category, phrases]) => [category, Array.isArray(phrases) ? phrases.map(phrase => typeof phrase === "string" ? phrase.trim() : phrase).filter(phrase => phrase !== "") : phrases]));
    }
    return JSON.stringify(source[key]) === JSON.stringify(value) ? [] : [[key, value]];
  }));
}
export function fieldError(key: string, value: JsonValue, original: JsonValue | undefined): string | null {
  if (typeof original === "number") {
    if (typeof value !== "number" || !Number.isSafeInteger(value)) return "请输入有效的整数。";
    const { min, max } = fieldMetadata(key);
    if (min !== undefined && value < min) return `不能小于 ${min.toLocaleString()}。`;
    if (max !== undefined && value > max) return `不能大于 ${max.toLocaleString()}。`;
  }
  if (key.endsWith("_json") && typeof value === "string") {
    try { const parsed = JSON.parse(value); if (!parsed || typeof parsed !== "object") return "请输入 JSON 对象或数组。"; }
    catch { return "JSON 格式无效，请检查引号和括号。"; }
  }
  if (key === KEYWORDS_KEY) {
    if (!value || typeof value !== "object" || Array.isArray(value)) return "关键词配置必须是分类对象。";
    if (Object.keys(value).some(key => !KEYWORD_CATEGORIES.some(category => category.key === key))) return "存在不支持的关键词分类。";
    if (Object.values(value).some(phrases => !Array.isArray(phrases) || phrases.some(phrase => typeof phrase !== "string"))) return "每个分类必须是字符串数组。";
    const phrases = Object.values(keywordLists(value)).flat();
    if (phrases.length < 1 || phrases.length > 512) return "关键词总数必须在 1–512 条之间。";
    if (phrases.some(phrase => [...phrase].length < 2 || [...phrase].length > 128)) return "每条关键词必须包含 2–128 个字符。";
  }
  if (key === "moderation_fallback_additional_targets") {
    if (!Array.isArray(value) || value.length > 8) return "最多配置 8 个后续回退目标。";
    for (const item of value) {
      if (!item || typeof item !== "object" || Array.isArray(item)) return "回退目标必须是对象。";
      if (!["cursor", "antigravity"].includes(String(item.provider_type))) return "请选择 Cursor / Grok 或 Antigravity。";
      if (typeof item.model !== "string" || !item.model.trim() || new TextEncoder().encode(item.model.trim()).length > 128) return "模型 ID 必须包含 1–128 bytes。";
      if (typeof item.api_key !== "string" || !item.api_key.trim() || new TextEncoder().encode(item.api_key.trim()).length > 4096) return "每个回退目标都需要有效的 API Key。";
      try {
        const url = new URL(String(item.base_url));
        if (!["http:", "https:"].includes(url.protocol) || url.username || url.password || url.pathname !== "/" || url.search || url.hash) return "服务地址仅填写 HTTP(S) 协议、主机与端口。";
      } catch { return "请输入有效的服务地址。"; }
    }
  }
  return null;
}
