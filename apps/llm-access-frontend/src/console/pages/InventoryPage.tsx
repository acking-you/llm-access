import "./editorial-pages.css";
import { defaultCodexFallback } from "../key-fallback";
import { AntigravityQuotaSummary } from "../antigravity-quota";
import { quotaResetTime, quotaWindowLabel, snapshotTime } from "../codex-account-snapshot";
import { CodexCapacityCell, CapacityFreshness, useCodexAccountRuntime } from "../codex-capacity";
// Live Codex/Kiro inventory and create-key UI. StaticFlow Yew
// `/admin/{llm,kiro}-gateway*` pages are handoff-only by default.
import { Activity, ArrowLeft, ListChecks, Pencil, Plus, RefreshCw, RotateCcw, ScanSearch, Trash2, Upload } from "lucide-react";
import { type ReactNode, useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import {
  type Column,
  ConfirmDialog,
  CopyValue,
  DataTable,
  Drawer,
  ErrorNotice,
  InlineNotice,
  TypedActionDialog,
  type MultiSelectOption,
  JsonInspector,
  PageHeader,
  Pager,
  Panel,
  Pill,
  RefreshButton,
  StatStrip,
  ProgressBar,
  StatusCell,
  Toolbar,
} from "../components";
import { gatewayApi, type InventoryProvider } from "../gateway-api";
import { ModelCatalogSyncPanel } from "../model-catalog-sync";
import { openOAuthManagerWindow } from "../oauth-manager";
import { AccountEditor } from "../account-editor";
import { GrokBotQuotaSummary } from "../grok-bot-quota";
import { GrokAccountQuota } from "../grok-account-quota";
import { KeyEditor, keyCandidateAvailability } from "../key-editor";
import type { JsonObject, JsonValue, Tone } from "../model";
import {
  compactNumber,
  formatCredit,
  formatDuration,
  formatPercent,
  formatTime,
  isEmptyObject,
  isObject,
  listAt,
  numberValue,
  pathValue,
  statusTone,
  text,
} from "../model";

export type InventoryKind =
  | "codex-keys"
  | "codex-accounts"
  | "codex-groups"
  | "kiro-keys"
  | "kiro-accounts"
  | "kiro-status"
  | "kiro-groups"
  | "kiro-models"
  | "kiro-upstreams"
  | "cursor-keys"
  | "cursor-accounts"
  | "cursor-groups"
  | "antigravity-keys"
  | "antigravity-groups"
  | "antigravity-accounts"
  | "opencode-keys"
  | "opencode-accounts"
  | "opencode-groups";

interface RowAction {
  label: string;
  tone?: Tone;
  path: (row: JsonObject) => string;
  method: "POST" | "PATCH";
  template: JsonValue;
  description: string;
  icon?: "refresh" | "probe";
}

interface CreateAction {
  label: string;
  path: string;
  template: JsonValue;
  description: string;
  oauthProvider?: InventoryProvider;
}

interface ResourceConfig {
  eyebrow: string;
  title: string;
  description: string;
  basePath: string;
  listKey: string;
  idField: string;
  columns: Column[];
  create?: CreateAction;
  secondaryCreates?: CreateAction[];
  patchable?: boolean;
  deletable?: boolean;
  actions?: RowAction[];
  supportsServerSearch?: boolean;
  readOnly?: boolean;
}

const statusColumn: Column = { key: "status", label: "状态", render: (row) => <StatusCell value={row.status} /> };
const nameColumn: Column = { key: "name", label: "名称", className: "strong" };
const timeColumn: Column = { key: "updated_at", label: "更新时间", render: (row) => <span className="mono small">{formatTime(row.updated_at ?? row.updated_at_ms ?? row.created_at)}</span> };

const keyColumns: Column[] = [
  nameColumn,
  { key: "secret", label: "完整 Key", render: (row) => <CopyValue value={row.secret} label="Key" className="compact" /> },
  statusColumn,
  { key: "remaining_billable", label: "剩余额度", className: "num", render: (row) => compactNumber(row.remaining_billable) },
  { key: "usage_credit_total", label: "Credits", className: "num", render: (row) => numberValue(row.usage_credit_total).toFixed(4) },
  { key: "route_strategy", label: "路由", render: (row) => <Pill tone="info">{text(row.route_strategy, "auto")}</Pill> },
  { key: "request_max_concurrency", label: "并发", className: "num", render: (row) => text(row.request_max_concurrency, "unlimited") },
  { key: "last_used_at", label: "最后使用", render: (row) => <span className="mono small">{formatTime(row.last_used_at)}</span> },
];

function kiroKeyColumns(accounts: JsonObject[], groups: JsonObject[]): Column[] {
  return [
  ...keyColumns.slice(0, 3),
  { key: "kiro_candidate_credit_summary.total_remaining", label: "候选余额", className: "num", render: (row) => <strong className="tabular">{numberValue(pathValue(row, "kiro_candidate_credit_summary.total_remaining")).toFixed(2)}</strong> },
  { key: "kiro_candidate_credit_summary.enabled_candidate_count", label: "启用 / 候选", render: (row) => {
    const enabled = accounts.length || groups.length
      ? keyCandidateAvailability(row, accounts, groups).enabled
      : numberValue(pathValue(row, "kiro_candidate_credit_summary.enabled_candidate_count"));
    const total = numberValue(pathValue(row, "kiro_candidate_credit_summary.candidate_count"));
    return <span className="console-inline-metric"><Pill tone={enabled > 0 ? "success" : "danger"}>{compactNumber(enabled)} 启用</Pill><span className="small">/ {compactNumber(total)}</span></span>;
  } },
  { key: "kiro_candidate_credit_summary.preferred_pool_candidate_count", label: "优先池", className: "num", render: (row) => compactNumber(pathValue(row, "kiro_candidate_credit_summary.preferred_pool_candidate_count")) },
  { key: "kiro_cache_estimation_enabled", label: "缓存估算", render: (row) => <Pill tone={row.kiro_cache_estimation_enabled ? "success" : "neutral"}>{row.kiro_cache_estimation_enabled ? "on" : "off"}</Pill> },
  { key: "kiro_latency_routing_enabled", label: "延迟路由", render: (row) => <Pill tone={row.kiro_latency_routing_enabled ? "success" : "neutral"}>{row.kiro_latency_routing_enabled ? "on" : "off"}</Pill> },
  { key: "last_used_at", label: "最后使用", render: (row) => <span className="mono small">{formatTime(row.last_used_at)}</span> },
  ];
}

function CodexQuotaCell({ account }: { account: JsonObject }) {
  const bucket = listAt(account, "rate_limit_buckets").find((value) => value.is_primary === true);
  const windows = (["primary", "secondary"] as const).flatMap((key) => {
    const window = bucket?.[key];
    const value = isObject(window) ? window.remaining_percent : account[`${key}_remaining_percent`];
    if (typeof value !== "number" || !Number.isFinite(value)) return [];
    return [{ key, value, label: isObject(window) ? quotaWindowLabel(window.window_duration_mins, key === "primary" ? "主窗口" : "次窗口") : key === "primary" ? "主窗口" : "次窗口", reset: isObject(window) ? quotaResetTime(window) : null }];
  });
  return <div className="codex-pool-quota">{windows.length ? windows.map((window) => <div key={window.key}>
    <span>{window.label}<strong>{formatPercent(window.value)}</strong></span>
    <ProgressBar value={window.value} tone={window.value <= 10 ? "danger" : window.value <= 25 ? "warning" : "success"} />
    <small title={snapshotTime(window.reset)}>{window.reset ? `${new Date(window.reset).toLocaleDateString("zh-CN", { month: "2-digit", day: "2-digit" })} 重置` : "重置时间未提供"}</small>
  </div>) : <span className="muted">暂无额度快照</span>}</div>;
}

const configs: Record<InventoryKind, ResourceConfig> = {
  "codex-keys": {
    eyebrow: "CODEX ACCESS",
    title: "Codex Keys",
    description: "管理额度、路由策略、账号组、并发、Responses Lite、图像能力与审核开关。",
    basePath: "/admin/llm-gateway/keys",
    listKey: "keys",
    idField: "id",
    columns: keyColumns,
    supportsServerSearch: true,
    patchable: true,
    deletable: true,
    create: {
      label: "创建 Key",
      path: "/admin/llm-gateway/keys",
      description: "服务端生成 secret；创建结果会直接显示完整 Key 并提供复制按钮。",
      template: { name: "", codex_strip_encrypted_content: false, reasoning_mode: "default", reasoning_effort: "medium", quota_billable_limit: 0, public_visible: false, request_max_concurrency: null, request_min_start_interval_ms: null, codex_fallback: defaultCodexFallback(), cursor_cache_hit_rate_bps: 8000 },
    },
  },
  "codex-accounts": {
    eyebrow: "CODEX POOL",
    title: "Codex 账号池",
    description: "查看套餐、限流窗口、Token 生命周期、健康状态、路由权重、并发与代理策略。",
    basePath: "/admin/llm-gateway/accounts",
    listKey: "accounts",
    idField: "name",
    supportsServerSearch: true,
    patchable: true,
    deletable: true,
    columns: [
      nameColumn,
      statusColumn,
      { key: "plan_type", label: "套餐", render: (row) => <Pill tone="info">{text(row.plan_type)}</Pill> },
      { key: "rate_limit_buckets", label: "剩余额度", render: (row) => <CodexQuotaCell account={row} /> },
      { key: "subscription", label: "订阅有效至", render: (row) => <span className="mono small">{snapshotTime(pathValue(row, "subscription.active_until"))}</span> },
      { key: "route_weight_tier", label: "权重", render: (row) => text(row.route_weight_tier) },
      { key: "runtime", label: "实时容量", render: (row) => <CodexCapacityCell runtime={isObject(row.runtime) ? row.runtime : undefined} /> },
      { key: "effective_proxy_config_name", label: "代理", render: (row) => text(row.effective_proxy_config_name, text(row.effective_proxy_source)) },
      { key: "last_usage_success_at", label: "Usage 刷新", render: (row) => <span className="mono small">{formatTime(row.last_usage_success_at)}</span> },
    ],
    create: {
      label: "导入账号",
      path: "/admin/llm-gateway/accounts",
      description: "支持 tokens 或完整 auth_json；提交字段与服务端响应都在管理端完整展示。",
      template: { name: "", tokens: { access_token: "", refresh_token: "", id_token: "", account_id: "" }, auth_json: null },
    },
    secondaryCreates: [
      {
        label: "批量导入作业",
        path: "/admin/llm-gateway/accounts/import-jobs",
        description: "创建可跟踪的 Codex 批量导入作业。",
        template: { provider_type: "codex", source_type: "local_json", validate_before_import: true, items: [] },
      },
    ],
    actions: [
      { label: "刷新 Auth", path: (row) => `/admin/llm-gateway/accounts/${encodeURIComponent(text(row.name))}/refresh-auth`, method: "POST", template: {}, description: "使用 refresh token 更新上游身份。", icon: "refresh" },
      { label: "刷新 Usage", path: (row) => `/admin/llm-gateway/accounts/${encodeURIComponent(text(row.name))}/refresh-usage`, method: "POST", template: {}, description: "读取上游限流与订阅状态。", icon: "refresh" },
      { label: "同步账号", path: (row) => `/admin/llm-gateway/accounts/${encodeURIComponent(text(row.name))}/refresh`, method: "POST", template: {}, description: "依次刷新账号认证与上游使用状态。", icon: "refresh" },
      { label: "探测模型", path: (row) => `/admin/llm-gateway/accounts/${encodeURIComponent(text(row.name))}/probe-models`, method: "POST", template: {}, description: "对这个账号执行模型能力探测。", icon: "probe" },
      { label: "重建设备 ID", path: (row) => `/admin/llm-gateway/accounts/${encodeURIComponent(text(row.name))}`, method: "PATCH", template: { regenerate_installation_id: true }, description: "为账号生成新的 installation_id。" },
    ],
  },
  "codex-groups": {
    eyebrow: "CODEX ROUTING",
    title: "Codex 账号组",
    description: "以稳定的账号集合承载 Key 路由，避免在 Key 上重复维护账号名单。",
    basePath: "/admin/llm-gateway/account-groups",
    listKey: "groups",
    idField: "id",
    patchable: true,
    deletable: true,
    columns: [
      nameColumn,
      { key: "account_names", label: "成员", className: "num", render: (row) => <span>{Array.isArray(row.account_names) ? row.account_names.length : 0} accounts</span> },
      { key: "provider_type", label: "Provider", render: (row) => <Pill tone="info">{text(row.provider_type)}</Pill> },
      timeColumn,
    ],
    create: { label: "创建账号组", path: "/admin/llm-gateway/account-groups", description: "账号名必须已存在于 Codex 池。", template: { name: "", account_names: [] } },
  },
  "kiro-keys": {
    eyebrow: "KIRO ACCESS",
    title: "Kiro Keys",
    description: "配置 Kiro 缓存估算、延迟路由、验证、模型映射、fallback 与 Anthropic 上游池。",
    basePath: "/admin/kiro-gateway/keys",
    listKey: "keys",
    idField: "id",
    columns: keyColumns,
    supportsServerSearch: false,
    patchable: true,
    deletable: true,
    create: { label: "创建 Key", path: "/admin/kiro-gateway/keys", description: "服务端生成 Kiro Key secret，创建结果会直接显示完整值。", template: { name: "", reasoning_mode: "default", reasoning_effort: "high", quota_billable_limit: 0, public_visible: false, kiro_context_compaction_enabled: false, kiro_image_pruning_enabled: false, kiro_claude_auto_approve_enabled: false, kiro_low_load_routing_enabled: true, codex_fallback: defaultCodexFallback() } },
  },
  "kiro-accounts": {
    eyebrow: "KIRO POOL",
    title: "Kiro 账号池",
    description: "统一管理社会化登录与手工账号、学生额度、通道限流、代理、最小余额和池策略。",
    basePath: "/admin/kiro-gateway/accounts",
    listKey: "accounts",
    idField: "name",
    supportsServerSearch: true,
    patchable: true,
    deletable: true,
    columns: [
      nameColumn,
      { key: "cache.status", label: "状态", render: (row) => <StatusCell value={pathValue(row, "cache.status")} /> },
      { key: "subscription_title", label: "订阅", render: (row) => <Pill tone="info">{text(row.subscription_title, text(pathValue(row, "balance.subscription_title")))}</Pill> },
      { key: "balance.remaining", label: "余额", className: "num", render: (row) => {
        const incomplete = typeof row.manual_usage_limit === "number" && (numberValue(pathValue(row, "balance.local_credit_missing_events")) > 0 || pathValue(row, "balance.local_credit_history_complete") === false);
        return `${incomplete ? "≤ " : ""}${formatCredit(pathValue(row, "balance.remaining"), incomplete ? "upper" : undefined)}`;
      } },
      { key: "limits", label: "并发 / RPM / 间隔", className: "num", render: (row) => <span className="mono small">{text(row.kiro_channel_max_concurrency)} / {text(row.kiro_channel_rpm_limit)} / {formatDuration(row.kiro_channel_min_start_interval_ms)}</span> },
      { key: "pool_strategy", label: "池策略", render: (row) => text(row.pool_strategy) },
      { key: "effective_proxy_config_name", label: "代理", render: (row) => text(row.effective_proxy_config_name, text(row.effective_proxy_source)) },
      { key: "cache.last_success_at", label: "最后成功", render: (row) => <span className="mono small">{formatTime(pathValue(row, "cache.last_success_at"))}</span> },
    ],
    create: {
      label: "创建手工账号",
      path: "/admin/kiro-gateway/accounts",
      description: "用于无法从本地 Kiro SQLite 导入的账号。",
      template: { name: "", access_token: "", refresh_token: "", profile_arn: "", expires_at: "", auth_method: "social", client_id: "", client_secret: "", region: "us-east-1", auth_region: "us-east-1", api_region: "us-east-1", machine_id: "", provider: "Google", email: "", subscription_title: "", kiro_channel_max_concurrency: 1, kiro_channel_rpm_limit: 5, kiro_channel_min_start_interval_ms: 0, minimum_remaining_credits_before_block: 0, manual_usage_limit: null, pool_strategy: "balanced", disabled: false },
    },
    secondaryCreates: [
      { label: "从本地 SQLite 导入", path: "/admin/kiro-gateway/accounts/import-local", description: "由服务端读取本机 Kiro auth SQLite。", template: { name: "", sqlite_path: "", kiro_channel_max_concurrency: 1, kiro_channel_rpm_limit: 5, kiro_channel_min_start_interval_ms: 0 } },
      { label: "导入 Auth JSON", path: "/admin/kiro-gateway/accounts/import-auth", description: "逐项填写已解析的 Kiro Auth 字段。", template: { name: "", access_token: "", refresh_token: "", profile_arn: "", expires_at: "", auth_method: "social", client_id: "", client_secret: "", region: "us-east-1", auth_region: "us-east-1", api_region: "us-east-1", machine_id: "", provider: "Google", email: "", subscription_title: "", kiro_channel_max_concurrency: 1, kiro_channel_rpm_limit: 5, kiro_channel_min_start_interval_ms: 0, minimum_remaining_credits_before_block: 0, manual_usage_limit: null, pool_strategy: "balanced", disabled: false, source_db_path: "", last_imported_at: null } },
    ],
    actions: [
      { label: "刷新余额", path: (row) => `/admin/kiro-gateway/accounts/${encodeURIComponent(text(row.name))}/balance`, method: "POST", template: {}, description: "向 Kiro 上游刷新余额与订阅状态。", icon: "refresh" },
      { label: "探测模型", path: (row) => `/admin/kiro-gateway/accounts/${encodeURIComponent(text(row.name))}/probe-model`, method: "POST", template: { model: "claude-sonnet-4-6" }, description: "使用选定模型验证账号与可选代理。", icon: "probe" },
    ],
  },
  "kiro-status": {
    eyebrow: "KIRO HEALTH",
    title: "Kiro 账号健康",
    description: "只看认证和缓存检查证据；额度、代理与调度配置请回到 Kiro 账号池。",
    basePath: "/admin/kiro-gateway/accounts/statuses",
    listKey: "accounts",
    idField: "name",
    supportsServerSearch: true,
    readOnly: true,
    columns: [
      nameColumn,
      { key: "cache.status", label: "状态", render: (row) => <StatusCell value={pathValue(row, "cache.status")} /> },
      { key: "expires_at", label: "Auth 过期", render: (row) => <span className="mono small">{text(row.expires_at)}</span> },
      { key: "has_refresh_token", label: "Refresh Token", render: (row) => <Pill tone={row.has_refresh_token ? "success" : "danger"}>{row.has_refresh_token ? "present" : "missing"}</Pill> },
      { key: "cache.last_checked_at", label: "最后检查", render: (row) => <span className="mono small">{formatTime(pathValue(row, "cache.last_checked_at"))}</span> },
    ],
  },
  "kiro-groups": {
    eyebrow: "KIRO ROUTING",
    title: "Kiro 账号组",
    description: "为 Kiro Keys 维护稳定的候选账号集合。",
    basePath: "/admin/kiro-gateway/account-groups",
    listKey: "groups",
    idField: "id",
    patchable: true,
    deletable: true,
    columns: configsPlaceholderGroups(),
    create: { label: "创建账号组", path: "/admin/kiro-gateway/account-groups", description: "账号名必须已存在于 Kiro 池。", template: { name: "", account_names: [] } },
  },
  "kiro-models": {
    eyebrow: "KIRO CATALOG",
    title: "Kiro 模型目录",
    description: "同步上游模型目录，管理内置模型覆盖、自定义别名、目标模型与可选 system prompt。",
    basePath: "/admin/kiro-gateway/models",
    listKey: "models",
    idField: "model_id",
    patchable: true,
    deletable: true,
    columns: [
      { key: "model_id", label: "Model ID", className: "strong", render: (row) => <span className="mono">{text(row.model_id)}</span> },
      { key: "display_name", label: "显示名" },
      { key: "target_model_id", label: "目标", render: (row) => <span className="mono small">{text(row.target_model_id)}</span> },
      { key: "enabled", label: "状态", render: (row) => <Pill tone={row.enabled ? "success" : "danger"}>{row.enabled ? "enabled" : "disabled"}</Pill> },
      { key: "builtin", label: "来源", render: (row) => <Pill tone={row.upstream ? "success" : row.builtin ? "neutral" : "info"}>{row.upstream ? "upstream" : row.builtin ? "builtin" : "custom"}</Pill> },
      { key: "system_prompt_bytes", label: "Prompt", className: "num", render: (row) => `${compactNumber(row.system_prompt_bytes)} B` },
      { key: "subtract_system_prompt_tokens", label: "减去 Prompt tokens", render: (row) => <Pill tone={row.subtract_system_prompt_tokens ? "success" : "neutral"}>{row.subtract_system_prompt_tokens ? `-${compactNumber(row.system_prompt_token_offset)}` : "off"}</Pill> },
      timeColumn,
    ],
    create: { label: "创建模型", path: "/admin/kiro-gateway/models", description: "自定义模型必须指向一个内置或上游同步的目标模型。", template: { model_id: "", display_name: "", target_model_id: "claude-sonnet-4-6", system_prompt: null, subtract_system_prompt_tokens: false, system_prompt_token_offset: 5000, enabled: true } },
  },
  "kiro-upstreams": {
    eyebrow: "ANTHROPIC DIRECT",
    title: "Anthropic 上游通道",
    description: "维护直连 Anthropic 通道、模型目录、权重、并发、RPM、代理与实时使用量。",
    basePath: "/admin/kiro-gateway/anthropic-upstreams",
    listKey: "channels",
    idField: "name",
    patchable: true,
    deletable: true,
    columns: [
      nameColumn,
      statusColumn,
      { key: "base_url", label: "Base URL", render: (row) => <span className="mono small">{text(row.base_url)}</span> },
      { key: "weight", label: "权重", className: "num", render: (row) => compactNumber(row.weight) },
      { key: "limits", label: "并发 / RPM / 间隔", className: "num", render: (row) => <span className="mono small">{text(row.max_concurrency)} / {text(row.rpm_limit)} / {formatDuration(row.min_start_interval_ms)}</span> },
      { key: "models", label: "模型", className: "num", render: (row) => `${Array.isArray(row.models) ? row.models.length : 0} models` },
      { key: "usage.billable_tokens", label: "Billable", className: "num", render: (row) => compactNumber(pathValue(row, "usage.billable_tokens")) },
      { key: "last_test_status", label: "最近测试", render: (row) => <Pill tone={statusTone(row.last_test_status)}>{text(row.last_test_status)}</Pill> },
    ],
    create: { label: "创建通道", path: "/admin/kiro-gateway/anthropic-upstreams", description: "配置 Anthropic 通道及其完整 API key。", template: { name: "", base_url: "https://api.anthropic.com", api_key: "", status: "active", weight: 100, max_concurrency: 3, rpm_limit: 5, min_start_interval_ms: 0, cache_hit_rate_limits: [], proxy_mode: "inherit", proxy_config_id: null } },
    actions: [
      { label: "刷新模型", path: (row) => `/admin/kiro-gateway/anthropic-upstreams/${encodeURIComponent(text(row.name))}/refresh-models`, method: "POST", template: {}, description: "从通道刷新可用模型清单。", icon: "refresh" },
      { label: "测试模型", path: (row) => `/admin/kiro-gateway/anthropic-upstreams/${encodeURIComponent(text(row.name))}/test`, method: "POST", template: { model: "claude-sonnet-4-6" }, description: "发送最小模型探测。", icon: "probe" },
    ],
  },
  "cursor-keys": {
    eyebrow: "CURSOR ACCESS",
    title: "Cursor Keys",
    description: "复用 llm-access 的额度、账号组、路由、并发和审核策略。",
    basePath: "/admin/cursor-gateway/keys",
    listKey: "keys",
    idField: "id",
    columns: keyColumns,
    supportsServerSearch: true,
    patchable: true,
    deletable: true,
    create: {
      label: "创建 Key",
      path: "/admin/cursor-gateway/keys",
      description: "服务端生成 Cursor Key secret；该 Key 适用于 Cursor Agent、Grok Build 与 Grok Bot。",
      template: { name: "", reasoning_mode: "default", reasoning_effort: "medium", quota_billable_limit: 0, cursor_cache_hit_rate_bps: 8000, request_max_concurrency: null, request_min_start_interval_ms: null },
    },
  },
  "cursor-accounts": {
    eyebrow: "CURSOR POOL",
    title: "Cursor / Grok 账号池",
    description: "Cursor Agent、Grok Build 与 Grok Bot 共用账号策略、限流和代理，分别请求各自上游。",
    basePath: "/admin/cursor-gateway/accounts",
    listKey: "accounts",
    idField: "name",
    supportsServerSearch: true,
    patchable: true,
    deletable: true,
    columns: [
      nameColumn,
      { key: "upstream_provider", label: "上游", render: (row) => <Pill tone="info">{text(row.upstream_provider, "cursor")}</Pill> },
      statusColumn,
      { key: "email", label: "Email", render: (row) => text(row.email, "—") },
      { key: "upstream_snapshot.usage", label: "剩余额度", render: (row) => {
        if (row.upstream_provider === "grok") return <GrokAccountQuota account={row} />;
        if (row.upstream_provider === "grok_bot") {
          const usage = pathValue(row, "upstream_snapshot.usage");
          return <GrokBotQuotaSummary usage={isObject(usage) ? usage : {}} />;
        }
        const used = numberValue(
          pathValue(row, "upstream_snapshot.usage.total_percent_used"),
          Number.NaN,
        );
        return Number.isFinite(used) ? <strong className="tabular">{formatPercent(Math.max(0, Math.min(100, 100 - used)))}</strong> : "—";
      } },
      { key: "upstream_snapshot.models", label: "模型", className: "num", render: (row) => <span className="tabular">{compactNumber(listAt(row.upstream_snapshot, "models").length)}</span> },
      { key: "upstream_snapshot.usage.total_cost_cents", label: "账期实扣", className: "num", render: (row) => {
        const cents = numberValue(pathValue(row, "upstream_snapshot.usage.total_cost_cents"), Number.NaN);
        return Number.isFinite(cents) ? `$${(cents / 100).toFixed(4)}` : "—";
      } },
      { key: "has_access_token", label: "Access Token", render: (row) => <Pill tone={row.has_access_token ? "success" : "danger"}>{row.has_access_token ? "present" : "missing"}</Pill> },
      { key: "limits", label: "并发 / RPM / 间隔", className: "num", render: (row) => <span className="mono small">{text(row.request_max_concurrency, "∞")} / {text(row.request_rpm_limit)} / {formatDuration(row.request_min_start_interval_ms)}</span> },
      { key: "proxy_mode", label: "代理", render: (row) => text(row.proxy_config_id, text(row.proxy_mode, "inherit")) },
      { key: "updated_at_ms", label: "更新时间", render: (row) => <span className="mono small">{formatTime(row.updated_at_ms)}</span> },
    ],
    create: {
      label: "导入 Cursor",
      path: "/admin/cursor-gateway/accounts",
      description: "凭据保存在共享账号表；列表与日志不会回显 Token。",
      template: { name: "", upstream_provider: "cursor", label: null, email: null, user_id: null, auth_json: { accessToken: "", refreshToken: "", apiKey: "" }, request_max_concurrency: null, request_min_start_interval_ms: null, request_rpm_limit: 30, proxy_mode: "inherit", proxy_config_id: null },
    },
    secondaryCreates: [{
      label: "导入 Grok Bot",
      path: "/admin/cursor-gateway/accounts",
      description: "导入 Grok Bot 的 Cursor OAuth 凭据（包含 selectedTeamId）；通过 grok-bot:模型名选择 Bot 推理。已关联 Grok 订阅的账号使用同一入口。",
      template: { name: "", upstream_provider: "grok_bot", label: null, email: null, user_id: null, auth_json: { accessToken: "", refreshToken: "", oauth_client: "grok_bot", selectedTeamId: null }, request_max_concurrency: null, request_min_start_interval_ms: null, request_rpm_limit: 30, proxy_mode: "inherit", proxy_config_id: null },
    }, {
      label: "导入 Grok Build",
      path: "/admin/cursor-gateway/accounts",
      description: "Grok 与 Cursor 复用账号策略、组、Key 和代理；仅凭据与上游请求实现独立。",
      template: { name: "", upstream_provider: "grok", label: null, email: null, user_id: null, auth_json: { access: "", refresh: "", expires_at_ms: null, issuer: "https://auth.x.ai", client_id: "b1a00492-073a-47ea-816f-4c329264a828" }, request_max_concurrency: null, request_min_start_interval_ms: null, request_rpm_limit: 30, proxy_mode: "inherit", proxy_config_id: null },
    }],
  },
  "antigravity-keys": {
    eyebrow: "ANTIGRAVITY ACCESS", title: "Antigravity Keys",
    description: "管理 Antigravity Key 的配额、账号绑定、并发、审核与完整请求日志。",
    basePath: "/admin/antigravity-gateway/keys", listKey: "keys", idField: "id",
    columns: keyColumns, supportsServerSearch: true, patchable: true, deletable: true,
    create: { label: "创建 Key", path: "/admin/antigravity-gateway/keys",
      description: "服务端生成 Antigravity Key，可用于 Messages 和 Responses；创建后可配置账号绑定。",
      template: { name: "", reasoning_mode: "default", reasoning_effort: "medium", quota_billable_limit: 0, cursor_cache_hit_rate_bps: 8000, request_max_concurrency: null, request_min_start_interval_ms: null } },
  },
  "antigravity-groups": {
    eyebrow: "ANTIGRAVITY ROUTING", title: "Antigravity 账号组",
    description: "将 Antigravity 账号集合绑定到 Key。",
    basePath: "/admin/antigravity-gateway/account-groups", listKey: "groups", idField: "id",
    patchable: true, deletable: true, columns: configsPlaceholderGroups(),
    create: { label: "创建账号组", path: "/admin/antigravity-gateway/account-groups",
      description: "选择 Antigravity 账号池中的账号。", template: { name: "", account_names: [] } },
  },
  "antigravity-accounts": {
    eyebrow: "ANTIGRAVITY POOL",
    title: "Antigravity 账号池",
    description: "统一管理 Google OAuth 账号、Cloud Code 状态、并发、代理与自动路由。",
    basePath: "/admin/antigravity-gateway/accounts",
    listKey: "accounts",
    idField: "name",
    supportsServerSearch: true,
    patchable: true,
    deletable: true,
    columns: [
      nameColumn,
      { key: "upstream_provider", label: "上游", render: (row) => <Pill tone="info">{text(row.upstream_provider, "antigravity")}</Pill> },
      statusColumn,
      { key: "upstream_snapshot.models", label: "上游剩余额度", render: (row) => <AntigravityQuotaSummary account={row} /> },
      { key: "email", label: "Email", render: (row) => text(row.email, "—") },
      { key: "has_access_token", label: "Access Token", render: (row) => <Pill tone={row.has_access_token ? "success" : "danger"}>{row.has_access_token ? "present" : "missing"}</Pill> },
      { key: "upstream_snapshot_at_ms", label: "上游刷新", render: (row) => <span className="mono small">{formatTime(row.upstream_snapshot_at_ms)}</span> },
      { key: "request_max_concurrency", label: "并发", className: "num", render: (row) => text(row.request_max_concurrency, "∞") },
      { key: "proxy_mode", label: "代理", render: (row) => text(row.proxy_config_id, text(row.proxy_mode, "inherit")) },
      { key: "updated_at_ms", label: "更新时间", render: (row) => <span className="mono small">{formatTime(row.updated_at_ms)}</span> },
    ],
    create: {
      label: "Google OAuth 登录",
      path: "/admin/antigravity-gateway/accounts",
      description: "打开 OAuth 管理完成 Google 授权，登录成功后自动保存为 Antigravity 账号。",
      template: {},
      oauthProvider: "antigravity",
    },
    secondaryCreates: [{
      label: "手动导入凭据",
      path: "/admin/antigravity-gateway/accounts",
      description: "仅在已有 Google OAuth 凭据时使用；凭据不会回显在列表中。",
      template: { name: "", upstream_provider: "antigravity", label: null, email: null, user_id: null, auth_json: { access_token: "", refresh_token: "", expires_at_ms: null, project_id: null }, request_max_concurrency: null, request_min_start_interval_ms: null, request_rpm_limit: 30, proxy_mode: "inherit", proxy_config_id: null },
    }],
  },
  "opencode-keys": {
    eyebrow: "OPENCODE ACCESS", title: "OpenCode Keys",
    description: "管理决策请求的 Key、额度、账号绑定和并发。",
    basePath: "/admin/opencode-gateway/keys", listKey: "keys", idField: "id",
    columns: keyColumns, supportsServerSearch: true, patchable: true, deletable: true,
    create: { label: "创建 Key", path: "/admin/opencode-gateway/keys",
      description: "服务端生成专用 Key；创建后可配置账号组和限额。",
      template: { name: "", reasoning_mode: "default", reasoning_effort: "medium", quota_billable_limit: 0, cursor_cache_hit_rate_bps: 0, request_max_concurrency: null, request_min_start_interval_ms: null } },
  },
  "opencode-groups": {
    eyebrow: "OPENCODE ROUTING", title: "OpenCode 账号组",
    description: "选择可供 Key 使用的 OpenCode 账号。",
    basePath: "/admin/opencode-gateway/account-groups", listKey: "groups", idField: "id",
    patchable: true, deletable: true, columns: configsPlaceholderGroups(),
    create: { label: "创建账号组", path: "/admin/opencode-gateway/account-groups",
      description: "选择 OpenCode 账号池中的账号。", template: { name: "", account_names: [] } },
  },
  "opencode-accounts": {
    eyebrow: "OPENCODE POOL", title: "OpenCode 账号池",
    description: "管理 personal API key、并发、RPM 和代理。",
    basePath: "/admin/opencode-gateway/accounts", listKey: "accounts", idField: "name",
    supportsServerSearch: true, patchable: true, deletable: true,
    columns: [nameColumn, statusColumn,
      { key: "has_access_token", label: "凭据", render: (row) => <Pill tone={row.has_access_token ? "success" : "danger"}>{row.has_access_token ? "已配置" : "缺失"}</Pill> },
      { key: "limits", label: "并发 / RPM / 间隔", className: "num", render: (row) => <span className="mono small">{text(row.request_max_concurrency, "∞")} / {text(row.request_rpm_limit)} / {formatDuration(row.request_min_start_interval_ms)}</span> },
      { key: "proxy_mode", label: "代理", render: (row) => text(row.proxy_config_id, text(row.proxy_mode, "inherit")) },
      { key: "updated_at_ms", label: "更新时间", render: (row) => <span className="mono small">{formatTime(row.updated_at_ms)}</span> }],
    create: { label: "导入 personal key", path: "/admin/opencode-gateway/accounts",
      description: "导入 OpenCode Console 的 API key；列表不会回显凭据。",
      template: { name: "", upstream_provider: "opencode", label: null, email: null, user_id: null, auth_json: { access_token: "" }, request_max_concurrency: null, request_min_start_interval_ms: null, request_rpm_limit: 30, proxy_mode: "inherit", proxy_config_id: null } },
  },
  "cursor-groups": {
    eyebrow: "CURSOR ROUTING",
    title: "Cursor 账号组",
    description: "复用共享账号组，将稳定候选集合绑定到 Cursor Keys。",
    basePath: "/admin/cursor-gateway/account-groups",
    listKey: "groups",
    idField: "id",
    patchable: true,
    deletable: true,
    columns: configsPlaceholderGroups(),
    create: { label: "创建账号组", path: "/admin/cursor-gateway/account-groups", description: "账号名必须来自共享 Cursor 账号池。", template: { name: "", account_names: [] } },
  },
};

function configsPlaceholderGroups(): Column[] {
  return [
    nameColumn,
    { key: "account_names", label: "成员", className: "num", render: (row) => <span>{Array.isArray(row.account_names) ? row.account_names.length : 0} accounts</span> },
    { key: "provider_type", label: "Provider", render: (row) => <Pill tone="info">{text(row.provider_type)}</Pill> },
    timeColumn,
  ];
}

function patchTemplate(kind: InventoryKind, row: JsonObject): JsonObject {
  if (kind === "codex-keys" || kind === "kiro-keys" || kind === "cursor-keys" || kind === "antigravity-keys" || kind === "opencode-keys") {
    return {
      name: row.name ?? "",
      status: row.status ?? "active",
      public_visible: row.public_visible ?? false,
      quota_billable_limit: row.quota_billable_limit ?? 0,
      route_strategy: row.route_strategy ?? "auto",
      account_group_id: row.account_group_id ?? null,
      fixed_account_name: row.fixed_account_name ?? null,
      auto_account_names: row.auto_account_names ?? [],
      preferred_pool_strategy: row.preferred_pool_strategy ?? "balanced",
      kiro_anthropic_upstream_pool_mode: row.kiro_anthropic_upstream_pool_mode ?? "disabled",
      model_name_map: row.model_name_map ?? {},
      kiro_model_group_preferences: row.kiro_model_group_preferences ?? {},
      kiro_model_channel_preferences: row.kiro_model_channel_preferences ?? {},
      request_max_concurrency: row.request_max_concurrency ?? null,
      request_min_start_interval_ms: row.request_min_start_interval_ms ?? null,
      request_max_concurrency_unlimited: row.request_max_concurrency === null,
      request_min_start_interval_ms_unlimited: row.request_min_start_interval_ms === null,
      moderation_enabled: row.moderation_enabled ?? false,
      moderation_fallback_enabled: row.moderation_fallback_enabled ?? false,
      reasoning_effort: row.reasoning_effort ?? (kind === "kiro-keys" ? "high" : "medium"),
      reasoning_mode: row.reasoning_mode ?? "default",
      ...(kind === "cursor-keys" || kind === "codex-keys" || kind === "antigravity-keys" || kind === "opencode-keys" ? { cursor_cache_hit_rate_bps: row.cursor_cache_hit_rate_bps ?? 8000 } : {}),
      ...(kind === "codex-keys" || kind === "kiro-keys" ? { codex_fallback: row.codex_fallback ?? defaultCodexFallback() } : {}),
      ...(kind === "codex-keys" ? { codex_fast_mode: row.codex_fast_mode ?? "force_off" } : {}),
      codex_strip_encrypted_content: row.codex_strip_encrypted_content ?? false,
      codex_responses_lite_enabled: row.codex_responses_lite_enabled ?? false,
      codex_full_request_logging_enabled: row.codex_full_request_logging_enabled ?? false,
      ...(kind === "codex-keys" ? { codex_account_rpm_exempt: row.codex_account_rpm_exempt ?? false } : {}),
      codex_strict_session_rejection_enabled: row.codex_strict_session_rejection_enabled ?? false,
      codex_image_generation_enabled: row.codex_image_generation_enabled ?? false,
      codex_image_standalone_generation_enabled: row.codex_image_standalone_generation_enabled ?? false,
      codex_image_direct_generation_enabled: row.codex_image_direct_generation_enabled ?? false,
      kiro_request_validation_enabled: row.kiro_request_validation_enabled ?? false,
      kiro_cache_estimation_enabled: row.kiro_cache_estimation_enabled ?? false,
      kiro_zero_cache_debug_enabled: row.kiro_zero_cache_debug_enabled ?? false,
      kiro_full_request_logging_enabled: row.kiro_full_request_logging_enabled ?? false,
      kiro_policy_fallback_enabled: row.kiro_policy_fallback_enabled ?? false,
      kiro_policy_fallback_model: row.kiro_policy_fallback_model ?? null,
      kiro_remote_media_resolution_enabled: row.kiro_remote_media_resolution_enabled ?? false,
      kiro_latency_routing_enabled: row.kiro_latency_routing_enabled ?? false,
      kiro_thinking_guard_enabled: row.kiro_thinking_guard_enabled ?? false,
      kiro_context_compaction_enabled: row.kiro_context_compaction_enabled ?? false,
      kiro_image_pruning_enabled: row.kiro_image_pruning_enabled ?? false,
      kiro_claude_auto_approve_enabled: row.kiro_claude_auto_approve_enabled ?? false,
      kiro_low_load_routing_enabled: row.kiro_low_load_routing_enabled ?? true,
      kiro_cache_policy_override_json: row.kiro_cache_policy_override_json ?? null,
      kiro_billable_model_multipliers_override_json: row.kiro_billable_model_multipliers_override_json ?? null,
    };
  }
  if (kind === "codex-groups" || kind === "kiro-groups" || kind === "cursor-groups" || kind === "antigravity-groups" || kind === "opencode-groups") {
    return { name: row.name ?? "", account_names: row.account_names ?? [] };
  }
  if (kind === "cursor-accounts" || kind === "antigravity-accounts" || kind === "opencode-accounts") {
    return {
      label: row.label ?? null,
      email: row.email ?? null,
      user_id: row.user_id ?? null,
      status: row.status ?? "active",
      request_max_concurrency: row.request_max_concurrency ?? null,
      request_min_start_interval_ms: row.request_min_start_interval_ms ?? null,
      request_rpm_limit: row.request_rpm_limit ?? 30,
      request_max_concurrency_unlimited: row.request_max_concurrency === null,
      request_min_start_interval_ms_unlimited: row.request_min_start_interval_ms === null,
      proxy_mode: row.proxy_mode ?? "inherit",
      proxy_config_id: row.proxy_config_id ?? null,
    };
  }
  if (kind === "kiro-models") {
    return {
      display_name: row.display_name ?? "",
      target_model_id: row.target_model_id ?? "",
      system_prompt: typeof row.system_prompt === "string" ? row.system_prompt : "",
      clear_system_prompt: false,
      subtract_system_prompt_tokens: row.subtract_system_prompt_tokens ?? false,
      system_prompt_token_offset: numberValue(row.system_prompt_token_offset, 5000),
      enabled: row.enabled ?? true,
    };
  }
  if (kind === "kiro-upstreams") {
    return {
      status: row.status ?? "active",
      base_url: row.base_url ?? "",
      api_key: "",
      weight: row.weight ?? 1,
      max_concurrency: row.max_concurrency ?? 1,
      rpm_limit: row.rpm_limit ?? 1,
      min_start_interval_ms: row.min_start_interval_ms ?? 0,
      cache_hit_rate_limits: row.cache_hit_rate_limits ?? [],
      proxy_mode: row.proxy_mode ?? "inherit",
      proxy_config_id: row.proxy_config_id ?? null,
      clear_last_error: false,
    };
  }
  return {};
}

interface DialogState {
  title: string;
  description: string;
  path: string;
  method: "POST" | "PATCH";
  template: JsonValue;
  sparse?: boolean;
}

async function fetchAllAccountOptions(provider: InventoryProvider): Promise<{ accounts: JsonObject[]; summary: JsonObject }> {
  const accounts: JsonObject[] = [];
  let summary: JsonObject = {};
  let offset = 0;
  for (;;) {
    const page = await gatewayApi.accounts(provider, `?limit=200&offset=${offset}`);
    if (offset === 0) summary = isObject(page.summary) ? page.summary : {};
    const rows = listAt(page, "accounts");
    accounts.push(...rows);
    if (!page.has_more || rows.length === 0) break;
    offset += rows.length;
  }
  return { accounts, summary };
}

async function fetchAllGroups(provider: InventoryProvider): Promise<JsonObject[]> {
  const groups: JsonObject[] = [];
  let offset = 0;
  for (;;) {
    const page = await gatewayApi.groups(provider, `?limit=200&offset=${offset}`);
    const rows = listAt(page, "groups");
    groups.push(...rows);
    if (!page.has_more || rows.length === 0) break;
    offset += rows.length;
  }
  return groups;
}

export function InventoryPage(props: { kind: InventoryKind }) {
  const config = configs[props.kind];
  const pageRef = useRef<HTMLDivElement>(null);
  const listPosition = useRef({ top: 0, account: "" });
  const scrollTarget = useRef<number | null>(null);
  const [snapshot, setSnapshot] = useState<JsonObject>({});
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const linkedAccount = useRef(new URLSearchParams(window.location.search).get("account"));
  const [search, setSearch] = useState(() => {
    const params = new URLSearchParams(window.location.search);
    return params.get("q") ?? ((props.kind === "codex-accounts" || props.kind === "cursor-accounts" || props.kind === "antigravity-accounts" || props.kind === "opencode-accounts") ? linkedAccount.current ?? "" : "");
  });
  const [offset, setOffset] = useState(() => {
    const value = Number(new URLSearchParams(window.location.search).get("offset"));
    return Number.isFinite(value) && value >= 0 ? Math.floor(value) : 0;
  });
  const [selected, setSelected] = useState<JsonObject | null>(null);
  const openSelected = (row: JsonObject) => {
    if (props.kind === "codex-accounts") {
      if (!selected) listPosition.current = { top: pageRef.current?.closest(".console-main")?.scrollTop ?? 0, account: text(row.name) };
      scrollTarget.current = 0;
    }
    setSelected(row);
  };
  const returnToAccounts = () => {
    scrollTarget.current = listPosition.current.top;
    setSelected(null);
  };
  useLayoutEffect(() => {
    if (scrollTarget.current === null) return;
    const scroller = pageRef.current?.closest(".console-main");
    if (scroller) scroller.scrollTop = scrollTarget.current;
    scrollTarget.current = null;
    if (selected) pageRef.current?.querySelector<HTMLElement>(".codex-workspace-head h1")?.focus({ preventScroll: true });
    else {
      const row = [...(pageRef.current?.querySelectorAll<HTMLElement>(".console-table tbody tr") ?? [])].find((row) => row.querySelector("td")?.textContent === listPosition.current.account);
      row?.focus({ preventScroll: true });
    }
  }, [selected?.name]);
  const [dialog, setDialog] = useState<DialogState | null>(null);
  const [dialogPending, setDialogPending] = useState(false);
  const [dialogError, setDialogError] = useState<string | null>(null);
  const [mutationResult, setMutationResult] = useState<JsonValue | null>(null);
  const [deleteRow, setDeleteRow] = useState<JsonObject | null>(null);
  const [deletePending, setDeletePending] = useState(false);
  const [activeOnly, setActiveOnly] = useState(() => {
    const params = new URLSearchParams(window.location.search);
    return params.get("active") === "1" || (props.kind === "codex-accounts" && params.get("active") !== "0");
  });
  const [unhealthyOnly, setUnhealthyOnly] = useState(() => new URLSearchParams(window.location.search).get("unhealthy") === "1");
  const [sort, setSort] = useState(() => new URLSearchParams(window.location.search).get("sort") ?? "");
  const [issue, setIssue] = useState(() => new URLSearchParams(window.location.search).get("issue") ?? "");
  const [importJobs, setImportJobs] = useState<JsonObject>({});
  const [selectedImportJob, setSelectedImportJob] = useState<JsonValue | null>(null);
  const [importJobPending, setImportJobPending] = useState(false);
  const [resetCredits, setResetCredits] = useState<{ accountName: string; basePath: string; details: JsonObject } | null>(null);
  const [resetCreditsPending, setResetCreditsPending] = useState(false);
  const [consumeCredit, setConsumeCredit] = useState<{ accountName: string; basePath: string; idempotencyKey: string; creditId: JsonValue } | null>(null);
  const [proxyConfigs, setProxyConfigs] = useState<JsonObject[]>([]);
  const [keyGroupOptions, setKeyGroupOptions] = useState<JsonObject[]>([]);
  const [keyAccountOptions, setKeyAccountOptions] = useState<JsonObject[]>([]);
  const [keyAccountSummary, setKeyAccountSummary] = useState<JsonObject>({});
  const [keyModelOptions, setKeyModelOptions] = useState<JsonObject[]>([]);
  const [keyUpstreamOptions, setKeyUpstreamOptions] = useState<JsonObject[]>([]);
  const [oauthOpening, setOAuthOpening] = useState(false);
  const [oauthError, setOAuthError] = useState<string | null>(null);
  const limit = 100;

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const query = new URLSearchParams({ limit: String(limit), offset: String(offset) });
      if (config.supportsServerSearch && search.trim()) query.set("q", search.trim());
      if (props.kind === "codex-keys" || props.kind === "codex-accounts") {
        if (activeOnly) query.set("active_only", "true");
        if (sort) query.set("sort", sort);
      }
      if (props.kind === "codex-accounts" && unhealthyOnly) query.set("unhealthy_only", "true");
      if (props.kind === "kiro-status" && issue) query.set("issue", issue);
      const keyProvider = props.kind === "codex-keys" ? "codex" : props.kind === "kiro-keys" ? "kiro" : props.kind === "cursor-keys" ? "cursor" : props.kind === "antigravity-keys" ? "antigravity" : props.kind === "opencode-keys" ? "opencode" : null;
      const resourceRequest = keyProvider
        ? gatewayApi.keys(keyProvider, query.toString())
        : gatewayApi.request<JsonObject>(`${config.basePath}?${query.toString()}`);
      // Key editor options are loaded only after an editor is opened. The list
      // itself only needs the paged Key response and remains fast on large pools.
      if (props.kind === "codex-groups" || props.kind === "kiro-groups" || props.kind === "cursor-groups" || props.kind === "antigravity-groups" || props.kind === "opencode-groups") {
        const provider = props.kind === "codex-groups" ? "codex" : props.kind === "kiro-groups" ? "kiro" : props.kind === "antigravity-groups" ? "antigravity" : props.kind === "opencode-groups" ? "opencode" : "cursor";
        try {
          const accountInventory = await fetchAllAccountOptions(provider);
          setKeyAccountOptions(accountInventory.accounts);
          setKeyAccountSummary(accountInventory.summary);
        } catch (optionError) {
          if (optionError instanceof Error && (optionError.name === "AbortError" || optionError.message.includes("aborted"))) return;
          setKeyAccountOptions([]);
          setKeyAccountSummary({});
          const detail = optionError instanceof Error ? optionError.message : String(optionError);
          setError(`账号组已加载，但账号选项暂时不可用：${detail}`);
        }
      }
      if (props.kind === "codex-accounts" || props.kind === "kiro-accounts" || props.kind === "cursor-accounts" || props.kind === "antigravity-accounts" || props.kind === "opencode-accounts" || props.kind === "kiro-upstreams") {
        try {
          setProxyConfigs(listAt(await gatewayApi.proxyConfigs(), "proxy_configs"));
        } catch (proxyError) {
          if (proxyError instanceof Error && (proxyError.name === "AbortError" || proxyError.message.includes("aborted"))) return;
          setProxyConfigs([]);
          const detail = proxyError instanceof Error ? proxyError.message : String(proxyError);
          setError(`账号库存已加载，但代理槽位暂时不可用：${detail}`);
        }
      }
      if (props.kind === "codex-accounts") {
        setSnapshot(await resourceRequest);
        try {
          setImportJobs(
            await gatewayApi.request<JsonObject>("/admin/llm-gateway/accounts/import-jobs?limit=20"),
          );
        } catch (jobsError) {
          if (jobsError instanceof Error && (jobsError.name === "AbortError" || jobsError.message.includes("aborted"))) return;
          setImportJobs({ jobs: [] });
          const detail = jobsError instanceof Error ? jobsError.message : String(jobsError);
          setError(`账号库存已加载，但批量导入作业暂时不可用：${detail}`);
        }
      } else {
        const next = await resourceRequest;
        setSnapshot(next);
        if (props.kind === "cursor-accounts") {
          setSelected((current) => current
            ? listAt(next, config.listKey).find((account) => account.name === current.name) ?? current
            : null);
        }
      }
    } catch (loadError) {
      if (loadError instanceof Error && (loadError.name === "AbortError" || loadError.message.includes("aborted"))) return;
      setError(loadError instanceof Error ? loadError.message : String(loadError));
    } finally {
      setLoading(false);
    }
  }, [activeOnly, config, issue, offset, props.kind, search, sort, unhealthyOnly]);

  useEffect(() => void load(), [load]);

  useEffect(() => {
    const params = new URLSearchParams();
    if (search.trim()) params.set("q", search.trim());
    if (offset > 0) params.set("offset", String(offset));
    if (activeOnly) params.set("active", "1");
    if (unhealthyOnly) params.set("unhealthy", "1");
    if (sort) params.set("sort", sort);
    if (issue) params.set("issue", issue);
    if (props.kind === "codex-accounts" && selected) params.set("account", text(selected.name));
    const next = params.toString();
    window.history.replaceState({}, "", `${window.location.pathname}${next ? `?${next}` : ""}`);
  }, [activeOnly, issue, offset, search, sort, unhealthyOnly, props.kind, selected?.name]);

  const loadEditorOptions = useCallback(async (provider: InventoryProvider) => {
    try {
      const [groups, accountInventory, models, upstreams] = await Promise.all([
        fetchAllGroups(provider),
        fetchAllAccountOptions(provider),
        provider === "kiro" ? gatewayApi.models() : Promise.resolve({}),
        provider === "kiro" ? gatewayApi.upstreams() : Promise.resolve({}),
      ]);
      setKeyGroupOptions(groups);
      setKeyAccountOptions(accountInventory.accounts);
      setKeyAccountSummary(accountInventory.summary);
      setKeyModelOptions(listAt(models, "models"));
      setKeyUpstreamOptions(listAt(upstreams, "channels"));
    } catch (optionError) {
      setKeyGroupOptions([]);
      setKeyAccountOptions([]);
      setKeyAccountSummary({});
      setKeyModelOptions([]);
      setKeyUpstreamOptions([]);
      const detail = optionError instanceof Error ? optionError.message : String(optionError);
      setError(`编辑选项暂时不可用：${detail}`);
    }
  }, []);

  useEffect(() => {
    const provider = props.kind === "codex-keys" ? "codex" : props.kind === "kiro-keys" ? "kiro" : props.kind === "cursor-keys" ? "cursor" : props.kind === "antigravity-keys" ? "antigravity" : props.kind === "opencode-keys" ? "opencode" : null;
    if (provider && selected) void loadEditorOptions(provider);
  }, [loadEditorOptions, props.kind, selected]);

  const rows = useMemo(() => {
    const all = listAt(snapshot, config.listKey);
    if (config.supportsServerSearch || !search.trim()) return all;
    const query = search.toLowerCase();
    return all.filter((row) => JSON.stringify(row).toLowerCase().includes(query));
  }, [config.listKey, config.supportsServerSearch, search, snapshot]);

  const capacityRuntime = useCodexAccountRuntime(props.kind === "codex-accounts", [...rows.map((row) => text(row.name)), ...(selected ? [text(selected.name)] : [])]);
  const displayRows = props.kind === "codex-accounts" ? rows.map((row) => ({ ...row, runtime: capacityRuntime.accounts[text(row.name)] ?? null })) : rows;
  const total = numberValue(snapshot.total, rows.length);
  useEffect(() => {
    if (!linkedAccount.current || (props.kind !== "codex-accounts" && props.kind !== "cursor-accounts" && props.kind !== "antigravity-accounts" && props.kind !== "opencode-accounts")) return;
    const account = rows.find((row) => text(row.name) === linkedAccount.current);
    if (account) {
      linkedAccount.current = null;
      setSelected(account);
    }
  }, [props.kind, rows]);
  const summary = pathValue(snapshot, "summary") as JsonObject | undefined;
  const dialogFieldOptions = useMemo(() => ({
    upstream_provider: [
      { value: "cursor", label: "Cursor Agent" },
      { value: "grok", label: "Grok Build" },
      { value: "grok_bot", label: "Grok Bot" },
    ],
    account_group_id: [
      { value: "", label: "不绑定账号组" },
      ...keyGroupOptions.map((group) => ({ value: text(group.id), label: `${text(group.name)} · ${compactNumber(group.account_count)} accounts` })),
    ],
    fixed_account_name: [
      { value: "", label: "不绑定固定账号" },
      ...keyAccountOptions.map((account) => ({ value: text(account.name), label: text(account.name) })),
    ],
    proxy_config_id: [
      { value: "", label: "不绑定 / 恢复默认" },
      ...proxyConfigs.map((proxy) => ({ value: text(proxy.id), label: `${text(proxy.name)} · ${text(proxy.proxy_url)}` })),
    ],
  }), [keyAccountOptions, keyGroupOptions, proxyConfigs]);
  const dialogFieldMultiOptions = useMemo<Record<string, MultiSelectOption[]>>(() => ({
    account_names: keyAccountOptions
      .map((account) => {
        const name = text(account.name, "");
        const disabled = Boolean(account.disabled) || text(account.status, "active") !== "active";
        return {
          value: name,
          label: name,
          description: text(account.email, text(account.plan_type, text(account.subscription_title, "暂无账号说明"))),
          status: disabled ? "已停用" : "可用",
          tone: disabled ? "danger" as const : "success" as const,
        };
      })
      .filter((option) => option.value),
  }), [keyAccountOptions]);
  const resetCreditRows = resetCredits ? listAt(resetCredits.details, "credits") : [];
  const mutationPath = (row: JsonObject) => `${config.basePath}/${encodeURIComponent(text(row[config.idField]))}`;
  const accountProvider: InventoryProvider | null = props.kind === "codex-accounts" ? "codex" : props.kind === "kiro-accounts" ? "kiro" : props.kind === "cursor-accounts" ? "cursor" : props.kind === "antigravity-accounts" ? "antigravity" : props.kind === "opencode-accounts" ? "opencode" : null;
  const keyProvider = props.kind === "codex-keys" ? "codex" : props.kind === "kiro-keys" ? "kiro" : props.kind === "cursor-keys" ? "cursor" : props.kind === "antigravity-keys" ? "antigravity" : props.kind === "opencode-keys" ? "opencode" : null;
  const accountWorkspaceOpen = accountProvider !== null && selected !== null;
  const keyWorkspaceOpen = keyProvider !== null && selected !== null;
  const resourceWorkspaceOpen = accountWorkspaceOpen || keyWorkspaceOpen;
  const codexWorkspaceOpen = props.kind === "codex-accounts" && accountWorkspaceOpen;
  const selectedAccountIndex = rows.findIndex((row) => row.name === selected?.name);
  const tableColumns = useMemo(
    () => props.kind === "kiro-keys" ? kiroKeyColumns(keyAccountOptions, keyGroupOptions) : config.columns,
    [config.columns, keyAccountOptions, keyGroupOptions, props.kind],
  );

  const openPatchDialog = async (row: JsonObject) => {
    let templateRow = row;
    if (props.kind === "kiro-models") {
      setError(null);
      try {
        templateRow = await gatewayApi.model(text(row.model_id));
      } catch (loadError) {
        setError(loadError instanceof Error ? loadError.message : String(loadError));
        return;
      }
    }
    setDialog({
      title: `配置 ${text(row[config.idField])}`,
      description: "只提交你改过的字段。留空的密钥 / System Prompt 不会覆盖现有内容。",
      path: mutationPath(row),
      method: "PATCH",
      template: patchTemplate(props.kind, templateRow),
      sparse: true,
    });
  };

  const openCreateDialog = async () => {
    if (keyProvider) await loadEditorOptions(keyProvider);
    const create = config.create;
    if (!create) return;
    setDialog({ title: create.label, description: create.description, path: create.path, method: "POST", template: create.template });
  };

  const openOAuthManager = async (provider: InventoryProvider) => {
    setOAuthError(null);
    setOAuthOpening(true);
    try {
      await openOAuthManagerWindow(provider, undefined, true);
    } catch (openError) {
      setOAuthError(openError instanceof Error ? openError.message : "无法打开 OAuth 管理，请重试。");
    } finally {
      setOAuthOpening(false);
    }
  };

  const executeDialog = async (body: JsonValue) => {
    if (!dialog) return;
    if (dialog.sparse && isEmptyObject(body)) {
      setDialogError("没有修改任何字段，未向服务端提交。");
      return;
    }
    setDialogPending(true);
    setDialogError(null);
    try {
      const result = await gatewayApi.mutate(dialog.path, dialog.method, body);
      setDialog(null);
      setMutationResult(result);
      await load();
    } catch (mutationError) {
      setDialogError(mutationError instanceof Error ? mutationError.message : String(mutationError));
    } finally {
      setDialogPending(false);
    }
  };

  const remove = async () => {
    if (!deleteRow) return;
    setDeletePending(true);
    try {
      await gatewayApi.mutate(mutationPath(deleteRow), "DELETE");
      setDeleteRow(null);
      setSelected(null);
      await load();
    } catch (deleteError) {
      setError(deleteError instanceof Error ? deleteError.message : String(deleteError));
    } finally {
      setDeletePending(false);
    }
  };

  const openImportJob = async (row: JsonObject) => {
    setImportJobPending(true);
    setError(null);
    try {
      setSelectedImportJob(
        await gatewayApi.request<JsonObject>(
          `/admin/llm-gateway/accounts/import-jobs/${encodeURIComponent(text(row.job_id))}`,
        ),
      );
    } catch (loadError) {
      setError(loadError instanceof Error ? loadError.message : String(loadError));
    } finally {
      setImportJobPending(false);
    }
  };

  const openResetCredits = async (row: JsonObject) => {
    const accountName = text(row.name);
    const basePath = `/admin/${props.kind === "cursor-accounts" ? "cursor" : "llm"}-gateway/accounts/${encodeURIComponent(accountName)}/rate-limit-reset-credits`;
    setResetCreditsPending(true);
    setError(null);
    try {
      const details = await gatewayApi.request<JsonObject>(
        basePath,
      );
      setSelected(null);
      setResetCredits({ accountName, basePath, details });
    } catch (loadError) {
      setError(loadError instanceof Error ? loadError.message : String(loadError));
    } finally {
      setResetCreditsPending(false);
    }
  };

  const confirmConsumeCredit = async () => {
    if (!consumeCredit) return;
    setResetCreditsPending(true);
    setError(null);
    try {
      const result = await gatewayApi.mutate(
        `${consumeCredit.basePath}/consume`,
        "POST",
        { idempotency_key: consumeCredit.idempotencyKey, credit_id: consumeCredit.creditId },
      );
      if (result.code === "failed" || result.code === "uncertain") {
        setError(text(result.message, "重置未确认完成，请刷新额度和重置卡状态。"));
        await load();
        setError(text(result.message, "重置未确认完成，请刷新额度和重置卡状态。"));
        return;
      }
      setConsumeCredit(null);
      setResetCredits(null);
      setMutationResult(result);
      await load();
    } catch (consumeError) {
      setError(consumeError instanceof Error ? consumeError.message : String(consumeError));
    } finally {
      setResetCreditsPending(false);
    }
  };

  const actions = (row: JsonObject): ReactNode => (
    <>
      {props.kind === "codex-accounts" || props.kind === "kiro-accounts" || props.kind === "cursor-accounts" || props.kind === "antigravity-accounts" || props.kind === "opencode-accounts" ? (
        <button type="button" className="icon-btn ghost" title="配置账号" aria-label="配置账号" onClick={() => openSelected(row)}>
          <Pencil size={15} />
        </button>
      ) : config.actions?.slice(0, 2).map((action) => (
        <button
          key={action.label}
          type="button"
          className="icon-btn ghost"
          title={action.label}
          aria-label={action.label}
          onClick={() => setDialog({ title: action.label, description: action.description, path: action.path(row), method: action.method, template: action.template })}
        >
          {action.icon === "probe" ? <ScanSearch size={15} /> : <RefreshCw size={15} />}
        </button>
      ))}
      {config.patchable && props.kind !== "codex-accounts" && props.kind !== "kiro-accounts" && props.kind !== "cursor-accounts" && props.kind !== "antigravity-accounts" && props.kind !== "opencode-accounts" ? (
        <button type="button" className="icon-btn ghost" title="配置" aria-label="配置" onClick={() => keyProvider ? setSelected(row) : void openPatchDialog(row)}>
          <Pencil size={15} />
        </button>
      ) : null}
      {config.deletable ? (
        <button type="button" className="icon-btn ghost row-danger" title="删除" aria-label="删除" onClick={() => setDeleteRow(row)}>
          <Trash2 size={15} />
        </button>
      ) : null}
    </>
  );

  return (
    <div ref={pageRef} className={`console-page ${props.kind === "codex-accounts" ? "codex-pool" : ""}`} >
      {!codexWorkspaceOpen ? <PageHeader
        eyebrow={resourceWorkspaceOpen ? `${keyProvider ?? accountProvider} · ${keyWorkspaceOpen ? "Keys" : "账号池"}` : config.eyebrow}
        title={resourceWorkspaceOpen ? text(selected?.[config.idField], config.title) : config.title}
        description={resourceWorkspaceOpen ? (keyWorkspaceOpen ? "Key 的额度、实际启用候选、路由、模型策略与能力配置。" : "账号的完整状态、额度、调度、代理与操作配置。所有区域随页面自然滚动。") : config.description}
        meta={resourceWorkspaceOpen ? <><Pill tone="info">{keyWorkspaceOpen ? "Key 配置工作区" : "账号工作区"}</Pill><span className="mono">{text(selected?.[config.idField])}</span></> : props.kind === "codex-accounts" ? <span>选择账号编辑配置，返回时保留筛选与位置</span> : config.readOnly ? <Pill tone="neutral">read only view</Pill> : <Pill tone="info">server-side validation</Pill>}
        actions={
          resourceWorkspaceOpen ? (
            <>
              <button type="button" className="ghost" onClick={() => setSelected(null)}><ArrowLeft size={15} />{keyWorkspaceOpen ? "返回 Keys" : "返回账号池"}</button>
              <RefreshButton loading={loading} onClick={() => void load()} />
            </>
          ) : (
            <>
              {oauthError && props.kind === "antigravity-accounts" ? <InlineNotice tone="warning">{oauthError}</InlineNotice> : null}
              <RefreshButton loading={loading} onClick={() => void load()} />
            </>
          )
        }
      /> : null}

      {error ? <ErrorNotice error={error} onRetry={() => void load()} /> : null}
      {props.kind === "codex-accounts" && !codexWorkspaceOpen ? <CapacityFreshness generatedAt={capacityRuntime.generatedAt} instanceId={capacityRuntime.instanceId} uptimeMs={capacityRuntime.uptimeMs} error={capacityRuntime.error} /> : null}

      {accountWorkspaceOpen && selected ? (
        <section className="console-account-workspace" aria-label={`${text(selected[config.idField])} 账号配置`}>
          <AccountEditor
            key={`${accountProvider}:${text(selected.name)}`}
            navigation={codexWorkspaceOpen ? {
              onBack: returnToAccounts,
              onPrevious: selectedAccountIndex > 0 ? () => openSelected(rows[selectedAccountIndex - 1]) : undefined,
              onNext: selectedAccountIndex >= 0 && selectedAccountIndex < rows.length - 1 ? () => openSelected(rows[selectedAccountIndex + 1]) : undefined,
              position: selectedAccountIndex + 1,
              total: rows.length,
            } : undefined}
            provider={accountProvider}
            account={selected}
            runtime={capacityRuntime.accounts[text(selected.name)]}
            proxies={proxyConfigs}
            onUpdated={setSelected}
            onReload={load}
            onOpenResetCredits={accountProvider === "codex" || (accountProvider === "cursor" && text(selected.upstream_provider) === "grok") ? (account) => void openResetCredits(account) : undefined}
          />
        </section>
      ) : keyWorkspaceOpen && selected && keyProvider ? (
        <section className="console-account-workspace console-key-workspace" aria-label={`${text(selected[config.idField])} Key 配置`}>
          <KeyEditor
            provider={keyProvider}
            keyItem={selected}
            accounts={keyAccountOptions}
            groups={keyGroupOptions}
            models={keyModelOptions}
            upstreams={keyUpstreamOptions}
            accountSummary={keyAccountSummary}
            onUpdated={setSelected}
            onReload={load}
          />
        </section>
      ) : (
        <>
          <StatStrip
            loading={loading}
            items={props.kind === "kiro-keys" ? [
              { label: "Keys", value: compactNumber(total), hint: `${compactNumber(summary?.active_count)} active`, tone: "info" },
              { label: "启用账号", value: Object.keys(keyAccountSummary).length ? compactNumber(keyAccountSummary.active_count) : "—", hint: Object.keys(keyAccountSummary).length ? `账号池共 ${compactNumber(keyAccountSummary.total)}` : "打开编辑器后加载", tone: "success" },
              { label: "非启用账号", value: Object.keys(keyAccountSummary).length ? compactNumber(keyAccountSummary.disabled_count) : "—", hint: "停用或不可用", tone: numberValue(keyAccountSummary.disabled_count) > 0 ? "warning" : "neutral" },
              { label: "其中不可用", value: Object.keys(keyAccountSummary).length ? compactNumber(keyAccountSummary.unavailable_count) : "—", hint: "需要检查", tone: numberValue(keyAccountSummary.unavailable_count) > 0 ? "danger" : "neutral" },
            ] : [
              { label: "总数", value: compactNumber(total), hint: `${rows.length} loaded`, tone: "info" },
              { label: props.kind === "codex-accounts" ? "已启用" : "Active", value: compactNumber(summary?.active_count), hint: "当前可路由", tone: "success" },
              { label: props.kind === "codex-accounts" ? "已停用" : "Disabled", value: compactNumber(summary?.disabled_count), hint: "已停用", tone: numberValue(summary?.disabled_count) > 0 ? "warning" : "neutral" },
              { label: props.kind === "codex-accounts" ? "不可用" : "Unavailable", value: compactNumber(summary?.unavailable_count), hint: "不可用", tone: numberValue(summary?.unavailable_count) > 0 ? "danger" : "neutral" },
            ]}
          />

          {props.kind === "kiro-models" ? <ModelCatalogSyncPanel provider="kiro" collapsible onSynced={() => void load()} /> : null}

          <Panel flush>
        <Toolbar search={search} searchPlaceholder="搜索名称、状态、模型或账号" onSearch={(value) => { setSearch(value); setOffset(0); }}>
          <div className="console-filter-chips">
            {props.kind === "codex-keys" || props.kind === "codex-accounts" ? (
              <label className={`console-filter-chip ${activeOnly ? "is-active" : ""}`}>
                <input type="checkbox" checked={activeOnly} onChange={(event) => { setActiveOnly(event.target.checked); setOffset(0); }} />
                仅 Active
              </label>
            ) : null}
            {props.kind === "codex-accounts" ? (
              <label className={`console-filter-chip is-warn ${unhealthyOnly ? "is-active" : ""}`}>
                <input type="checkbox" checked={unhealthyOnly} onChange={(event) => { setUnhealthyOnly(event.target.checked); setOffset(0); }} />
                仅异常
              </label>
            ) : null}
            {props.kind === "kiro-status" ? (
              <>
                <button type="button" className={`console-filter-chip ${issue === "" ? "is-active" : ""}`} aria-pressed={issue === ""} onClick={() => { setIssue(""); setOffset(0); }}>
                  全部状态
                </button>
                <button type="button" className={`console-filter-chip is-warn ${issue === "abnormal" ? "is-active" : ""}`} aria-pressed={issue === "abnormal"} onClick={() => { setIssue(issue === "abnormal" ? "" : "abnormal"); setOffset(0); }}>
                  仅异常
                </button>
              </>
            ) : null}
            {props.kind === "codex-keys" ? (
              <label className="console-sort-chip"><span>排序</span><select value={sort} onChange={(event) => { setSort(event.target.value); setOffset(0); }}><option value="">最新</option><option value="quota_asc">额度升序</option><option value="quota_desc">额度降序</option><option value="usage_asc">用量升序</option><option value="usage_desc">用量降序</option></select></label>
            ) : null}
            {props.kind === "codex-accounts" ? (
              <label className="console-sort-chip"><span>限流排序</span><select value={sort} onChange={(event) => { setSort(event.target.value); setOffset(0); }}><option value="">最新</option><option value="primary_asc">主窗口升序</option><option value="primary_desc">主窗口降序</option><option value="secondary_asc">次窗口升序</option><option value="secondary_desc">次窗口降序</option></select></label>
            ) : null}
          </div>
          {config.secondaryCreates?.length || config.create ? (
            <div className="console-toolbar-actions">
              {config.secondaryCreates?.map((action) => (
                <button key={action.label} type="button" className="ghost" onClick={() => setDialog({ title: action.label, description: action.description, path: action.path, method: "POST", template: action.template })}>
                  <Upload size={15} />{action.label}
                </button>
              ))}
              {config.create ? (
                <button type="button" className="primary" disabled={oauthOpening} onClick={() => {
                  if (config.create?.oauthProvider) void openOAuthManager(config.create.oauthProvider);
                  else void openCreateDialog();
                }}>
                  <Plus size={15} />{config.create.label}
                </button>
              ) : null}
            </div>
          ) : null}
        </Toolbar>
        <DataTable rows={displayRows} columns={tableColumns} onSelect={openSelected} rowActions={config.readOnly ? undefined : actions} />
        {total > limit ? <Pager offset={offset} limit={limit} total={total} onChange={setOffset} /> : null}
          </Panel>

          {props.kind === "codex-accounts" ? (
            <Panel
              title="最近批量导入作业"
              actions={<button type="button" className="ghost" disabled={loading || importJobPending} onClick={() => void load()}><ListChecks size={15} />刷新作业</button>}
              flush
            >
              <DataTable
                rows={listAt(importJobs, "jobs")}
                columns={[
                  { key: "job_id", label: "Job ID", className: "strong", render: (row) => <span className="mono small">{text(row.job_id)}</span> },
                  { key: "status", label: "状态", render: (row) => <StatusCell value={row.status} /> },
                  { key: "progress", label: "进度", className: "num", render: (row) => `${compactNumber(row.completed_count)} / ${compactNumber(row.total_count)}` },
                  { key: "succeeded_count", label: "成功", className: "num", render: (row) => compactNumber(row.succeeded_count) },
                  { key: "skipped_count", label: "跳过", className: "num", render: (row) => compactNumber(row.skipped_count) },
                  { key: "failed_count", label: "失败", className: "num", render: (row) => compactNumber(row.failed_count) },
                  { key: "created_at_ms", label: "创建时间", render: (row) => <span className="mono small">{formatTime(row.created_at_ms)}</span> },
                ]}
                onSelect={(row) => void openImportJob(row)}
                emptyTitle="暂无批量导入作业"
                emptyDescription="通过页面顶部的“批量导入作业”创建第一条作业。"
              />
            </Panel>
          ) : null}
        </>
      )}

      <Drawer open={selected !== null && accountProvider === null && keyProvider === null} title={text(selected?.[config.idField], config.title)} description="当前记录的完整服务端视图。" onClose={() => setSelected(null)} wide>
        {selected ? (
          <div className="console-detail-stack">
            {config.actions && config.actions.length > 2 ? (
              <div className="console-inline-actions">
                {config.actions.slice(2).map((action) => (
                  <button key={action.label} type="button" className="ghost" onClick={() => { setSelected(null); setDialog({ title: action.label, description: action.description, path: action.path(selected), method: action.method, template: action.template }); }}>
                    <Activity size={15} />{action.label}
                  </button>
                ))}
              </div>
            ) : null}
            {props.kind === "codex-keys" || props.kind === "kiro-keys" || props.kind === "cursor-keys" || props.kind === "antigravity-keys" || props.kind === "opencode-keys" ? (
              <section className="console-account-section">
                <div className="console-section-head">
                  <h3>完整 Key</h3>
                </div>
                <CopyValue value={selected.secret} label="Key" />
              </section>
            ) : null}
            <JsonInspector value={selected} title="完整服务端字段" />
          </div>
        ) : null}
      </Drawer>

      <Drawer
        open={selectedImportJob !== null}
        title="批量导入作业明细"
        description="逐项结果由 llm-access 服务端持久化并按服务端返回内容完整展示。"
        onClose={() => setSelectedImportJob(null)}
        wide
      >
        {selectedImportJob ? <JsonInspector value={selectedImportJob} /> : null}
      </Drawer>

      <Drawer
        open={resetCredits !== null}
        title={`${resetCredits?.accountName ?? "Codex"} · Reset credits`}
        description="使用 reset credit 会调用上游并重置该账号的可重置限流窗口。"
        onClose={() => setResetCredits(null)}
        wide
      >
        {resetCredits ? (
          <div className="console-detail-stack">
            {isObject(resetCredits.details.reset_service) && resetCredits.details.reset_service.callable === false ? (
              <InlineNotice tone="warning">
                {resetCredits.details.reset_service.state === "disabled"
                  ? "Grok 重置服务未启用，不会查询或兑换重置卡。"
                  : "Grok 认证服务不可用，已停止重试。恢复认证服务并重启 Cursor 服务后才会重新检查。"}
              </InlineNotice>
            ) : <InlineNotice tone={numberValue(resetCredits.details.available_count) > 0 ? "warning" : "info"}>
              当前可用 {compactNumber(resetCredits.details.available_count)} 个；同一次兑换的重试会复用幂等键，避免重复消费。
            </InlineNotice>}
            <div className="console-reset-credit-list">
              {resetCreditRows.map((credit, index) => {
                const available = text(credit.status).toLowerCase() === "available"
                  && !(isObject(resetCredits.details.reset_service) && resetCredits.details.reset_service.callable === false);
                return (
                  <div key={text(credit.id, String(index))}>
                    <span><strong>{text(credit.title, text(credit.id))}</strong><small>{text(credit.description, `${text(credit.status)} · expires ${formatTime(credit.expires_at)}`)}</small></span>
                    <button
                      type="button"
                      className="primary"
                      disabled={!available}
                      onClick={() => {
                        setConsumeCredit({ accountName: resetCredits.accountName, basePath: resetCredits.basePath, idempotencyKey: window.crypto.randomUUID(), creditId: credit.id ?? null });
                      }}
                    >
                      <RotateCcw size={15} />使用
                    </button>
                  </div>
                );
              })}
              {props.kind === "codex-accounts" && resetCreditRows.length === 0 && numberValue(resetCredits.details.available_count) > 0 ? (
                <div>
                  <span><strong>服务端可用 credit</strong><small>旧版上游只返回数量，不提供可选 credit ID。</small></span>
                  <button
                    type="button"
                    className="primary"
                    onClick={() => {
                      setConsumeCredit({ accountName: resetCredits.accountName, basePath: resetCredits.basePath, idempotencyKey: window.crypto.randomUUID(), creditId: null });
                    }}
                  >
                    <RotateCcw size={15} />使用
                  </button>
                </div>
              ) : null}
            </div>
            <JsonInspector value={resetCredits.details} />
          </div>
        ) : null}
      </Drawer>

      <TypedActionDialog
        open={dialog !== null}
        title={dialog?.title ?? "操作"}
        description={dialog?.description ?? ""}
        initialValue={dialog?.template}
        pending={dialogPending}
        error={dialogError}
        fieldOptions={props.kind === "codex-keys" || props.kind === "kiro-keys" || props.kind === "cursor-keys" || props.kind === "antigravity-keys" || props.kind === "opencode-keys" || props.kind === "cursor-accounts" || props.kind === "antigravity-accounts" || props.kind === "opencode-accounts" || props.kind === "kiro-upstreams" ? dialogFieldOptions : undefined}
        fieldMultiOptions={props.kind === "codex-groups" || props.kind === "kiro-groups" || props.kind === "cursor-groups" || props.kind === "antigravity-groups" || props.kind === "opencode-groups" ? dialogFieldMultiOptions : undefined}
        wide={props.kind !== "codex-groups" && props.kind !== "kiro-groups" && props.kind !== "cursor-groups" && props.kind !== "antigravity-groups" && props.kind !== "opencode-groups"}
        sparse={dialog?.sparse === true}
        onClose={() => { if (!dialogPending) setDialog(null); }}
        onSubmit={(value) => void executeDialog(value)}
      />

      <Drawer
        open={mutationResult !== null}
        title="操作完成"
        description="服务端返回的一次性操作结果。"
        onClose={() => setMutationResult(null)}
        wide
      >
        {mutationResult ? (
          <div className="console-detail-stack">
            <InlineNotice tone="success">操作结果按服务端响应完整展示。</InlineNotice>
            {isObject(mutationResult) && mutationResult.secret ? (
              <section className="console-account-section">
                <div className="console-section-head"><h3>完整 Key</h3></div>
                <CopyValue value={mutationResult.secret} label="Key" />
              </section>
            ) : null}
            <JsonInspector value={mutationResult} title="完整操作结果" />
          </div>
        ) : null}
      </Drawer>

      <ConfirmDialog
        open={deleteRow !== null}
        title={`删除 ${text(deleteRow?.[config.idField])}？`}
        description="该操作会立即写入 llm-access 控制面；若资源仍被引用，服务端会拒绝删除。"
        pending={deletePending}
        onClose={() => setDeleteRow(null)}
        onConfirm={() => void remove()}
      />
      <ConfirmDialog
        open={consumeCredit !== null}
        title={`使用 ${consumeCredit?.accountName ?? "Codex"} 的 Reset Credit？`}
        description="确认后直接调用上游重置限流窗口；幂等键由前端自动生成，无需填写任何参数。"
        pending={resetCreditsPending}
        confirmLabel="确认使用"
        destructive={false}
        onClose={() => setConsumeCredit(null)}
        onConfirm={() => void confirmConsumeCredit()}
      />
    </div>
  );
}
