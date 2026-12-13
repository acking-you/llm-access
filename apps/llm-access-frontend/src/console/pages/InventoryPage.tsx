import "./editorial-pages.css";
import { defaultKiroFallback } from "../key-fallback";
import { Activity, ArrowLeft, Pencil, Plus, RefreshCw, RotateCcw, ScanSearch, Trash2, Upload } from "lucide-react";
import { type ReactNode, useCallback, useEffect, useMemo, useRef, useState } from "react";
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
  StatusCell,
  Toolbar,
} from "../components";
import { gatewayApi, isInventoryProvider, type InventoryProvider } from "../gateway-api";
import { ModelCatalogSyncPanel } from "../model-catalog-sync";
import { openOAuthManagerWindow } from "../oauth-manager";
import { AccountEditor } from "../account-editor";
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
  | "kiro-keys"
  | "kiro-accounts"
  | "kiro-status"
  | "kiro-groups"
  | "kiro-models"
  | "kiro-upstreams"
  | "cursor-keys"
  | "cursor-accounts"
  | "cursor-groups"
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

const configs: Record<InventoryKind, ResourceConfig> = {
  "kiro-keys": {
    eyebrow: "KIRO ACCESS",
    title: "Kiro Keys",
    description: "配置 Kiro 缓存估算、延迟路由、验证、模型映射、fallback 与 Anthropic 上游池。",
    basePath: "/admin/kiro-gateway/keys",
    listKey: "keys",
    idField: "id",
    columns: keyColumns,
    supportsServerSearch: true,
    patchable: true,
    deletable: true,
    create: { label: "创建 Key", path: "/admin/kiro-gateway/keys", description: "服务端生成 Kiro Key secret，创建结果会直接显示完整值。", template: { name: "", reasoning_mode: "default", reasoning_effort: "high", quota_billable_limit: 0, public_visible: false, kiro_context_compaction_enabled: false, kiro_image_pruning_enabled: false, kiro_claude_auto_approve_enabled: false, kiro_low_load_routing_enabled: true, fallback: defaultKiroFallback() } },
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
      description: "服务端生成 Cursor Key secret；该 Key 适用于 Cursor Agent 与 Grok Build。",
      template: { name: "", reasoning_mode: "default", reasoning_effort: "medium", quota_billable_limit: 0, cursor_cache_hit_rate_bps: 8000, request_max_concurrency: null, request_min_start_interval_ms: null },
    },
  },
  "cursor-accounts": {
    eyebrow: "CURSOR POOL",
    title: "Cursor / Grok 账号池",
    description: "Cursor Agent 与 Grok Build 共用账号策略、限流和代理，分别请求各自上游。",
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
      label: "导入 Grok Build",
      path: "/admin/cursor-gateway/accounts",
      description: "Grok 与 Cursor 复用账号策略、组、Key 和代理；仅凭据与上游请求实现独立。",
      template: { name: "", upstream_provider: "grok", label: null, email: null, user_id: null, auth_json: { access: "", refresh: "", expires_at_ms: null, issuer: "https://auth.x.ai", client_id: "b1a00492-073a-47ea-816f-4c329264a828" }, request_max_concurrency: null, request_min_start_interval_ms: null, request_rpm_limit: 30, proxy_mode: "inherit", proxy_config_id: null },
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
  if (kind === "kiro-groups" || kind === "cursor-groups" || kind === "opencode-groups") {
    return { name: row.name ?? "", account_names: row.account_names ?? [] };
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
  const [snapshot, setSnapshot] = useState<JsonObject>({});
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const linkedAccount = useRef(new URLSearchParams(window.location.search).get("account"));
  const [search, setSearch] = useState(() => {
    const params = new URLSearchParams(window.location.search);
    return params.get("q") ?? ((props.kind === "cursor-accounts" || props.kind === "opencode-accounts") ? linkedAccount.current ?? "" : "");
  });
  const [offset, setOffset] = useState(() => {
    const value = Number(new URLSearchParams(window.location.search).get("offset"));
    return Number.isFinite(value) && value >= 0 ? Math.floor(value) : 0;
  });
  const [selected, setSelected] = useState<JsonObject | null>(null);
  const [dialog, setDialog] = useState<DialogState | null>(null);
  const [dialogPending, setDialogPending] = useState(false);
  const [dialogError, setDialogError] = useState<string | null>(null);
  const [mutationResult, setMutationResult] = useState<JsonValue | null>(null);
  const [deleteRow, setDeleteRow] = useState<JsonObject | null>(null);
  const [deletePending, setDeletePending] = useState(false);
  const [issue, setIssue] = useState(() => new URLSearchParams(window.location.search).get("issue") ?? "");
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

  const loadRevision = useRef(0);
  const load = useCallback(async () => {
    const revision = ++loadRevision.current;
    setLoading(true);
    setError(null);
    const query = new URLSearchParams({ limit: String(limit), offset: String(offset) });
    if (config.supportsServerSearch && search.trim()) query.set("q", search.trim());
    if (props.kind === "kiro-status" && issue) query.set("issue", issue);
    const [provider, resource] = props.kind.split("-");
    const keys = resource === "keys" && isInventoryProvider(provider);
    const groups = resource === "groups" && isInventoryProvider(provider);
    const proxies = resource === "accounts" || props.kind === "kiro-upstreams";
    // Attach handlers to every request before awaiting. Navigation can cancel
    // the inventory and its optional editor data in either order.
    const [inventory, options, bindings] = await Promise.allSettled([
      keys ? gatewayApi.keys(provider, query.toString())
        : gatewayApi.request<JsonObject>(`${config.basePath}?${query.toString()}`),
      groups ? fetchAllAccountOptions(provider) : null,
      proxies ? gatewayApi.proxyConfigs() : null,
    ]);
    if (revision !== loadRevision.current) return;
    setLoading(false);
    if (inventory.status === "rejected") {
      setError(inventory.reason instanceof Error ? inventory.reason.message : String(inventory.reason));
      return;
    }
    const next = inventory.value;
    setSnapshot(next);
    if (resource === "accounts") {
      setSelected((current) => current
        ? listAt(next, config.listKey).find((account) => account.name === current.name) ?? current
        : null);
    }
    if (groups) {
      const data = options.status === "fulfilled" ? options.value : null;
      setKeyAccountOptions(data?.accounts ?? []);
      setKeyAccountSummary(data?.summary ?? {});
      if (!data) setError("账号组已加载，账号选项暂时不可用。请重试后再编辑成员。");
    }
    if (proxies) {
      setProxyConfigs(bindings.status === "fulfilled" ? listAt(bindings.value, "proxy_configs") : []);
      if (bindings.status === "rejected") setError("列表已加载，代理槽位暂时不可用。请重试后再编辑代理。");
    }
  }, [config, issue, offset, props.kind, search]);

  useEffect(() => {
    void load();
    return () => { loadRevision.current += 1; };
  }, [load]);

  useEffect(() => {
    const params = new URLSearchParams();
    if (search.trim()) params.set("q", search.trim());
    if (offset > 0) params.set("offset", String(offset));
    if (issue) params.set("issue", issue);
    const next = params.toString();
    window.history.replaceState({}, "", `${window.location.pathname}${next ? `?${next}` : ""}`);
  }, [issue, offset, search, props.kind, selected?.name]);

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
    const provider = props.kind === "kiro-keys" ? "kiro" : props.kind === "cursor-keys" ? "cursor" : props.kind === "opencode-keys" ? "opencode" : null;
    if (provider && selected) void loadEditorOptions(provider);
  }, [loadEditorOptions, props.kind, selected]);

  const rows = useMemo(() => {
    const all = listAt(snapshot, config.listKey);
    if (config.supportsServerSearch || !search.trim()) return all;
    const query = search.toLowerCase();
    return all.filter((row) => JSON.stringify(row).toLowerCase().includes(query));
  }, [config.listKey, config.supportsServerSearch, search, snapshot]);

  const displayRows = rows;
  const total = numberValue(snapshot.total, rows.length);
  useEffect(() => {
    if (!linkedAccount.current || (props.kind !== "cursor-accounts" && props.kind !== "opencode-accounts")) return;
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
  const accountProvider: InventoryProvider | null = props.kind === "kiro-accounts" ? "kiro" : props.kind === "cursor-accounts" ? "cursor" : props.kind === "opencode-accounts" ? "opencode" : null;
  const keyProvider = props.kind === "kiro-keys" ? "kiro" : props.kind === "cursor-keys" ? "cursor" : props.kind === "opencode-keys" ? "opencode" : null;
  const accountWorkspaceOpen = accountProvider !== null && selected !== null;
  const keyWorkspaceOpen = keyProvider !== null && selected !== null;
  const resourceWorkspaceOpen = accountWorkspaceOpen || keyWorkspaceOpen;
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

  const openResetCredits = async (row: JsonObject) => {
    const accountName = text(row.name);
    const basePath = `/admin/cursor-gateway/accounts/${encodeURIComponent(accountName)}/rate-limit-reset-credits`;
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
      {props.kind === "kiro-accounts" || props.kind === "cursor-accounts" || props.kind === "opencode-accounts" ? (
        <button type="button" className="icon-btn ghost" title="配置账号" aria-label="配置账号" onClick={() => setSelected(row)}>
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
      {config.patchable && props.kind !== "kiro-accounts" && props.kind !== "cursor-accounts" && props.kind !== "opencode-accounts" ? (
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
    <div className="console-page">
      <PageHeader
        eyebrow={resourceWorkspaceOpen ? `${keyProvider ?? accountProvider} · ${keyWorkspaceOpen ? "Keys" : "账号池"}` : config.eyebrow}
        title={resourceWorkspaceOpen ? text(selected?.[config.idField], config.title) : config.title}
        description={resourceWorkspaceOpen ? (keyWorkspaceOpen ? "Key 的额度、实际启用候选、路由、模型策略与能力配置。" : "账号的完整状态、额度、调度、代理与操作配置。所有区域随页面自然滚动。") : config.description}
        meta={resourceWorkspaceOpen ? <><Pill tone="info">{keyWorkspaceOpen ? "Key 配置工作区" : "账号工作区"}</Pill><span className="mono">{text(selected?.[config.idField])}</span></> : config.readOnly ? <Pill tone="neutral">read only view</Pill> : <Pill tone="info">server-side validation</Pill>}
        actions={
          resourceWorkspaceOpen ? (
            <>
              <button type="button" className="ghost" onClick={() => setSelected(null)}><ArrowLeft size={15} />{keyWorkspaceOpen ? "返回 Keys" : "返回账号池"}</button>
              <RefreshButton loading={loading} onClick={() => void load()} />
            </>
          ) : (
            <>
              <RefreshButton loading={loading} onClick={() => void load()} />
            </>
          )
        }
      />

      {oauthError ? <ErrorNotice error={oauthError} /> : null}
      {error ? <ErrorNotice error={error} onRetry={() => void load()} /> : null}

      {accountWorkspaceOpen && selected ? (
        <section className="console-account-workspace" aria-label={`${text(selected[config.idField])} 账号配置`}>
          <AccountEditor
            key={`${accountProvider}:${text(selected.name)}`}
            provider={accountProvider}
            account={selected}
            proxies={proxyConfigs}
            onUpdated={setSelected}
            onReload={load}
            onOpenResetCredits={(accountProvider === "cursor" && text(selected.upstream_provider) === "grok") ? (account) => void openResetCredits(account) : undefined}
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
              { label: "Active", value: compactNumber(summary?.active_count), hint: "当前可路由", tone: "success" },
              { label: "Disabled", value: compactNumber(summary?.disabled_count), hint: "已停用", tone: numberValue(summary?.disabled_count) > 0 ? "warning" : "neutral" },
              { label: "Unavailable", value: compactNumber(summary?.unavailable_count), hint: "不可用", tone: numberValue(summary?.unavailable_count) > 0 ? "danger" : "neutral" },
            ]}
          />

          {props.kind === "kiro-models" ? <ModelCatalogSyncPanel collapsible onSynced={() => void load()} /> : null}

          <Panel flush>
        <Toolbar search={search} searchPlaceholder={keyProvider ? "搜索 Key 名称、ID 或状态" : "搜索名称、状态、模型或账号"} onSearch={(value) => { setSearch(value); setOffset(0); }}>
          <div className="console-filter-chips">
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
        <DataTable rows={displayRows} columns={tableColumns} onSelect={setSelected} rowActions={config.readOnly ? undefined : actions} />
        {total > limit ? <Pager offset={offset} limit={limit} total={total} onChange={setOffset} /> : null}
          </Panel>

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
            <JsonInspector value={selected} title="完整服务端字段" />
          </div>
        ) : null}
      </Drawer>


      <Drawer
        open={resetCredits !== null}
        title={`${resetCredits?.accountName ?? "Grok Build"} · Reset credits`}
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
        fieldOptions={props.kind === "kiro-keys" || props.kind === "cursor-keys" || props.kind === "opencode-keys" || props.kind === "cursor-accounts" || props.kind === "opencode-accounts" || props.kind === "kiro-upstreams" ? dialogFieldOptions : undefined}
        fieldMultiOptions={props.kind === "kiro-groups" || props.kind === "cursor-groups" || props.kind === "opencode-groups" ? dialogFieldMultiOptions : undefined}
        wide={props.kind !== "kiro-groups" && props.kind !== "cursor-groups" && props.kind !== "opencode-groups"}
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
        title={`使用 ${consumeCredit?.accountName ?? "Grok Build"} 的 Reset Credit？`}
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
