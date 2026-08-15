import { Activity, ListChecks, Pencil, Plus, RefreshCw, RotateCcw, ScanSearch, Trash2, Upload } from "lucide-react";
import { type ReactNode, useCallback, useEffect, useMemo, useState } from "react";
import {
  type Column,
  ConfirmDialog,
  DataTable,
  Drawer,
  ErrorNotice,
  InlineNotice,
  JsonActionDialog,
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
import { gatewayApi } from "../gateway-api";
import type { JsonObject, JsonValue, Tone } from "../model";
import {
  compactNumber,
  formatDuration,
  formatPercent,
  formatTime,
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
  | "kiro-upstreams";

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
  statusColumn,
  { key: "remaining_billable", label: "剩余额度", render: (row) => compactNumber(row.remaining_billable) },
  { key: "usage_credit_total", label: "Credits", render: (row) => numberValue(row.usage_credit_total).toFixed(4) },
  { key: "route_strategy", label: "路由", render: (row) => <Pill tone="info">{text(row.route_strategy, "auto")}</Pill> },
  { key: "request_max_concurrency", label: "并发", render: (row) => text(row.request_max_concurrency, "unlimited") },
  { key: "last_used_at", label: "最后使用", render: (row) => <span className="mono small">{formatTime(row.last_used_at)}</span> },
];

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
      description: "服务端生成 secret；创建成功后请立即从响应中安全保存。",
      template: { name: "", quota_billable_limit: 0, public_visible: false, request_max_concurrency: null, request_min_start_interval_ms: null },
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
      { key: "primary_remaining_percent", label: "主窗口", render: (row) => formatPercent(row.primary_remaining_percent) },
      { key: "route_weight_tier", label: "权重", render: (row) => text(row.route_weight_tier) },
      { key: "request_max_concurrency", label: "并发 / RPM", render: (row) => `${text(row.request_max_concurrency, "∞")} / ${text(row.request_rpm_limit, "∞")}` },
      { key: "effective_proxy_config_name", label: "代理", render: (row) => text(row.effective_proxy_config_name, text(row.effective_proxy_source)) },
      { key: "last_usage_success_at", label: "Usage 刷新", render: (row) => <span className="mono small">{formatTime(row.last_usage_success_at)}</span> },
    ],
    create: {
      label: "导入账号",
      path: "/admin/llm-gateway/accounts",
      description: "支持 tokens 或完整 auth_json；敏感字段只发送给本机代理。",
      template: { name: "", tokens: { access_token: "", refresh_token: "", id_token: "", account_id: "" } },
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
      { key: "account_names", label: "成员", render: (row) => <span>{Array.isArray(row.account_names) ? row.account_names.length : 0} accounts</span> },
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
    columns: [
      ...keyColumns.slice(0, 2),
      { key: "kiro_candidate_credit_summary.total_remaining", label: "候选余额", render: (row) => numberValue(pathValue(row, "kiro_candidate_credit_summary.total_remaining")).toFixed(2) },
      { key: "kiro_candidate_credit_summary.candidate_count", label: "候选账号", render: (row) => compactNumber(pathValue(row, "kiro_candidate_credit_summary.candidate_count")) },
      { key: "kiro_cache_estimation_enabled", label: "缓存估算", render: (row) => <Pill tone={row.kiro_cache_estimation_enabled ? "success" : "neutral"}>{row.kiro_cache_estimation_enabled ? "on" : "off"}</Pill> },
      { key: "kiro_latency_routing_enabled", label: "延迟路由", render: (row) => <Pill tone={row.kiro_latency_routing_enabled ? "success" : "neutral"}>{row.kiro_latency_routing_enabled ? "on" : "off"}</Pill> },
      { key: "last_used_at", label: "最后使用", render: (row) => <span className="mono small">{formatTime(row.last_used_at)}</span> },
    ],
    supportsServerSearch: false,
    patchable: true,
    deletable: true,
    create: { label: "创建 Key", path: "/admin/kiro-gateway/keys", description: "服务端生成 Kiro Key secret。", template: { name: "", quota_billable_limit: 0, public_visible: false } },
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
      { key: "balance.remaining", label: "余额", render: (row) => numberValue(pathValue(row, "balance.remaining")).toFixed(2) },
      { key: "limits", label: "并发 / RPM / 间隔", render: (row) => <span className="mono small">{text(row.kiro_channel_max_concurrency)} / {text(row.kiro_channel_rpm_limit)} / {formatDuration(row.kiro_channel_min_start_interval_ms)}</span> },
      { key: "pool_strategy", label: "池策略", render: (row) => text(row.pool_strategy) },
      { key: "effective_proxy_config_name", label: "代理", render: (row) => text(row.effective_proxy_config_name, text(row.effective_proxy_source)) },
      { key: "cache.last_success_at", label: "最后成功", render: (row) => <span className="mono small">{formatTime(pathValue(row, "cache.last_success_at"))}</span> },
    ],
    create: {
      label: "创建手工账号",
      path: "/admin/kiro-gateway/accounts",
      description: "用于无法从本地 Kiro SQLite 导入的账号。",
      template: { name: "", access_token: "", refresh_token: "", profile_arn: "", expires_at: "", auth_method: "social", region: "us-east-1", provider: "Google", email: "", kiro_channel_max_concurrency: 1, kiro_channel_rpm_limit: 0, kiro_channel_min_start_interval_ms: 0, disabled: false },
    },
    secondaryCreates: [
      { label: "从本地 SQLite 导入", path: "/admin/kiro-gateway/accounts/import-local", description: "由服务端读取本机 Kiro auth SQLite。", template: { name: "", sqlite_path: "", kiro_channel_max_concurrency: 1, kiro_channel_rpm_limit: 0, kiro_channel_min_start_interval_ms: 0 } },
      { label: "导入 Auth JSON", path: "/admin/kiro-gateway/accounts/import-auth", description: "粘贴已解析的 Kiro Auth 字段。", template: { name: "", access_token: "", refresh_token: "", profile_arn: "", expires_at: "", auth_method: "social", provider: "Google", email: "" } },
    ],
    actions: [
      { label: "刷新余额", path: (row) => `/admin/kiro-gateway/accounts/${encodeURIComponent(text(row.name))}/balance`, method: "POST", template: {}, description: "向 Kiro 上游刷新余额与订阅状态。", icon: "refresh" },
      { label: "探测模型", path: (row) => `/admin/kiro-gateway/accounts/${encodeURIComponent(text(row.name))}/probe-model`, method: "POST", template: { model: "claude-sonnet-4-6" }, description: "使用选定模型验证账号与可选代理。", icon: "probe" },
    ],
  },
  "kiro-status": {
    eyebrow: "KIRO HEALTH",
    title: "Kiro 账号健康",
    description: "面向故障定位的账号状态视图，聚合认证、额度、缓存刷新、过期时间和代理证据。",
    basePath: "/admin/kiro-gateway/accounts/statuses",
    listKey: "accounts",
    idField: "name",
    supportsServerSearch: true,
    readOnly: true,
    columns: [
      nameColumn,
      { key: "cache.status", label: "状态", render: (row) => <StatusCell value={pathValue(row, "cache.status")} /> },
      { key: "balance.remaining", label: "余额", render: (row) => numberValue(pathValue(row, "balance.remaining")).toFixed(2) },
      { key: "expires_at", label: "Auth 过期", render: (row) => <span className="mono small">{text(row.expires_at)}</span> },
      { key: "has_refresh_token", label: "Refresh Token", render: (row) => <Pill tone={row.has_refresh_token ? "success" : "danger"}>{row.has_refresh_token ? "present" : "missing"}</Pill> },
      { key: "effective_proxy_config_name", label: "代理", render: (row) => text(row.effective_proxy_config_name, text(row.effective_proxy_source)) },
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
    description: "管理内置模型覆盖、自定义别名、目标模型与可选 system prompt。",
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
      { key: "builtin", label: "来源", render: (row) => <Pill tone={row.builtin ? "neutral" : "info"}>{row.builtin ? "builtin" : "custom"}</Pill> },
      { key: "system_prompt_bytes", label: "Prompt", render: (row) => `${compactNumber(row.system_prompt_bytes)} B` },
      timeColumn,
    ],
    create: { label: "创建模型", path: "/admin/kiro-gateway/models", description: "自定义模型必须指向一个内置目标模型。", template: { model_id: "", display_name: "", target_model_id: "claude-sonnet-4-6", system_prompt: null, enabled: true } },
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
      { key: "weight", label: "权重", render: (row) => compactNumber(row.weight) },
      { key: "limits", label: "并发 / RPM / 间隔", render: (row) => <span className="mono small">{text(row.max_concurrency)} / {text(row.rpm_limit)} / {formatDuration(row.min_start_interval_ms)}</span> },
      { key: "models", label: "模型", render: (row) => `${Array.isArray(row.models) ? row.models.length : 0} models` },
      { key: "usage.billable_tokens", label: "Billable", render: (row) => compactNumber(pathValue(row, "usage.billable_tokens")) },
      { key: "last_test_status", label: "最近测试", render: (row) => <Pill tone={statusTone(row.last_test_status)}>{text(row.last_test_status)}</Pill> },
    ],
    create: { label: "创建通道", path: "/admin/kiro-gateway/anthropic-upstreams", description: "API key 只在提交时发送，列表仅显示 has_api_key。", template: { name: "", base_url: "https://api.anthropic.com", api_key: "", status: "active", weight: 1, max_concurrency: 1, rpm_limit: 0, min_start_interval_ms: 0, cache_hit_rate_limits: [], proxy_mode: "inherit", proxy_config_id: null } },
    actions: [
      { label: "刷新模型", path: (row) => `/admin/kiro-gateway/anthropic-upstreams/${encodeURIComponent(text(row.name))}/refresh-models`, method: "POST", template: {}, description: "从通道刷新可用模型清单。", icon: "refresh" },
      { label: "测试模型", path: (row) => `/admin/kiro-gateway/anthropic-upstreams/${encodeURIComponent(text(row.name))}/test`, method: "POST", template: { model: "claude-sonnet-4-6" }, description: "发送最小模型探测。", icon: "probe" },
    ],
  },
};

function configsPlaceholderGroups(): Column[] {
  return [
    nameColumn,
    { key: "account_names", label: "成员", render: (row) => <span>{Array.isArray(row.account_names) ? row.account_names.length : 0} accounts</span> },
    { key: "provider_type", label: "Provider", render: (row) => <Pill tone="info">{text(row.provider_type)}</Pill> },
    timeColumn,
  ];
}

interface DialogState {
  title: string;
  description: string;
  path: string;
  method: "POST" | "PATCH";
  template: JsonValue;
}

export function InventoryPage(props: { kind: InventoryKind }) {
  const config = configs[props.kind];
  const [snapshot, setSnapshot] = useState<JsonObject>({});
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [search, setSearch] = useState("");
  const [offset, setOffset] = useState(0);
  const [selected, setSelected] = useState<JsonObject | null>(null);
  const [dialog, setDialog] = useState<DialogState | null>(null);
  const [dialogPending, setDialogPending] = useState(false);
  const [dialogError, setDialogError] = useState<string | null>(null);
  const [mutationResult, setMutationResult] = useState<JsonValue | null>(null);
  const [deleteRow, setDeleteRow] = useState<JsonObject | null>(null);
  const [deletePending, setDeletePending] = useState(false);
  const [activeOnly, setActiveOnly] = useState(false);
  const [unhealthyOnly, setUnhealthyOnly] = useState(false);
  const [sort, setSort] = useState("");
  const [issue, setIssue] = useState("");
  const [importJobs, setImportJobs] = useState<JsonObject>({});
  const [selectedImportJob, setSelectedImportJob] = useState<JsonValue | null>(null);
  const [importJobPending, setImportJobPending] = useState(false);
  const [resetCredits, setResetCredits] = useState<{ accountName: string; details: JsonObject } | null>(null);
  const [resetCreditsPending, setResetCreditsPending] = useState(false);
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
      const resourceRequest = gatewayApi.request<JsonObject>(`${config.basePath}?${query.toString()}`);
      if (props.kind === "codex-accounts") {
        setSnapshot(await resourceRequest);
        try {
          setImportJobs(
            await gatewayApi.request<JsonObject>("/admin/llm-gateway/accounts/import-jobs?limit=20"),
          );
        } catch (jobsError) {
          setImportJobs({ jobs: [] });
          const detail = jobsError instanceof Error ? jobsError.message : String(jobsError);
          setError(`账号库存已加载，但批量导入作业暂时不可用：${detail}`);
        }
      } else {
        setSnapshot(await resourceRequest);
      }
    } catch (loadError) {
      setError(loadError instanceof Error ? loadError.message : String(loadError));
    } finally {
      setLoading(false);
    }
  }, [activeOnly, config, issue, offset, props.kind, search, sort, unhealthyOnly]);

  useEffect(() => void load(), [load]);

  const rows = useMemo(() => {
    const all = listAt(snapshot, config.listKey);
    if (config.supportsServerSearch || !search.trim()) return all;
    const query = search.toLowerCase();
    return all.filter((row) => JSON.stringify(row).toLowerCase().includes(query));
  }, [config.listKey, config.supportsServerSearch, search, snapshot]);

  const total = numberValue(snapshot.total, rows.length);
  const summary = pathValue(snapshot, "summary") as JsonObject | undefined;
  const resetCreditRows = resetCredits ? listAt(resetCredits.details, "credits") : [];
  const mutationPath = (row: JsonObject) => `${config.basePath}/${encodeURIComponent(text(row[config.idField]))}`;

  const executeDialog = async (body: JsonValue) => {
    if (!dialog) return;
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
    setResetCreditsPending(true);
    setError(null);
    try {
      const details = await gatewayApi.request<JsonObject>(
        `/admin/llm-gateway/accounts/${encodeURIComponent(accountName)}/rate-limit-reset-credits`,
      );
      setSelected(null);
      setResetCredits({ accountName, details });
    } catch (loadError) {
      setError(loadError instanceof Error ? loadError.message : String(loadError));
    } finally {
      setResetCreditsPending(false);
    }
  };

  const actions = (row: JsonObject): ReactNode => (
    <>
      {config.actions?.slice(0, 2).map((action) => (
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
      {config.patchable ? (
        <button type="button" className="icon-btn ghost" title="编辑 JSON Patch" aria-label="编辑" onClick={() => setDialog({ title: `编辑 ${text(row[config.idField])}`, description: "只填写需要改变的字段；空对象不会修改任何配置。", path: mutationPath(row), method: "PATCH", template: {} })}>
          <Pencil size={15} />
        </button>
      ) : null}
      {config.deletable ? (
        <button type="button" className="icon-btn danger" title="删除" aria-label="删除" onClick={() => setDeleteRow(row)}>
          <Trash2 size={15} />
        </button>
      ) : null}
    </>
  );

  return (
    <div className="console-page">
      <PageHeader
        eyebrow={config.eyebrow}
        title={config.title}
        description={config.description}
        meta={config.readOnly ? <Pill tone="neutral">read only view</Pill> : <><Pill tone="info">server-side validation</Pill><span>所有写入沿用 llm-access 当前管理 API。</span></>}
        actions={
          <>
            <RefreshButton loading={loading} onClick={() => void load()} />
            {config.secondaryCreates?.map((action) => (
              <button key={action.label} type="button" className="ghost" onClick={() => setDialog({ title: action.label, description: action.description, path: action.path, method: "POST", template: action.template })}>
                <Upload size={15} />{action.label}
              </button>
            ))}
            {config.create ? (
              <button type="button" className="primary" onClick={() => setDialog({ title: config.create?.label ?? "创建", description: config.create?.description ?? "", path: config.create?.path ?? config.basePath, method: "POST", template: config.create?.template ?? {} })}>
                <Plus size={15} />{config.create.label}
              </button>
            ) : null}
          </>
        }
      />

      <StatStrip
        loading={loading}
        items={[
          { label: "总数", value: compactNumber(total), hint: `${rows.length} loaded`, tone: "info" },
          { label: "Active", value: compactNumber(summary?.active_count), hint: "当前可路由", tone: "success" },
          { label: "Disabled", value: compactNumber(summary?.disabled_count), hint: "已停用", tone: numberValue(summary?.disabled_count) > 0 ? "warning" : "neutral" },
          { label: "Unavailable", value: compactNumber(summary?.unavailable_count), hint: "不可用", tone: numberValue(summary?.unavailable_count) > 0 ? "danger" : "neutral" },
        ]}
      />

      <Panel flush>
        <Toolbar search={search} searchPlaceholder="搜索名称、状态、模型或账号" onSearch={(value) => { setSearch(value); setOffset(0); }}>
          {props.kind === "codex-keys" || props.kind === "codex-accounts" ? (
            <label className="console-check"><input type="checkbox" checked={activeOnly} onChange={(event) => { setActiveOnly(event.target.checked); setOffset(0); }} />仅 Active</label>
          ) : null}
          {props.kind === "codex-accounts" ? (
            <label className="console-check"><input type="checkbox" checked={unhealthyOnly} onChange={(event) => { setUnhealthyOnly(event.target.checked); setOffset(0); }} />仅异常</label>
          ) : null}
          {props.kind === "codex-keys" ? (
            <label className="console-compact-field"><span>排序</span><select value={sort} onChange={(event) => { setSort(event.target.value); setOffset(0); }}><option value="">最新</option><option value="quota_asc">额度升序</option><option value="quota_desc">额度降序</option><option value="usage_asc">用量升序</option><option value="usage_desc">用量降序</option></select></label>
          ) : null}
          {props.kind === "codex-accounts" ? (
            <label className="console-compact-field"><span>限流排序</span><select value={sort} onChange={(event) => { setSort(event.target.value); setOffset(0); }}><option value="">最新</option><option value="primary_asc">主窗口升序</option><option value="primary_desc">主窗口降序</option><option value="secondary_asc">次窗口升序</option><option value="secondary_desc">次窗口降序</option></select></label>
          ) : null}
          {props.kind === "kiro-status" ? (
            <label className="console-compact-field"><span>问题</span><select value={issue} onChange={(event) => { setIssue(event.target.value); setOffset(0); }}><option value="">全部</option><option value="abnormal">仅异常</option></select></label>
          ) : null}
        </Toolbar>
        {error ? <ErrorNotice error={error} onRetry={() => void load()} /> : null}
        <DataTable rows={rows} columns={config.columns} onSelect={setSelected} rowActions={config.readOnly ? undefined : actions} />
        {total > limit ? <Pager offset={offset} limit={limit} total={total} onChange={setOffset} /> : null}
      </Panel>

      {props.kind === "codex-accounts" ? (
        <Panel
          title="最近批量导入作业"
          description="跟踪校验、导入、跳过与失败结果；点击作业查看逐项明细。"
          actions={<button type="button" className="ghost" disabled={loading || importJobPending} onClick={() => void load()}><ListChecks size={15} />刷新作业</button>}
          flush
        >
          <DataTable
            rows={listAt(importJobs, "jobs")}
            columns={[
              { key: "job_id", label: "Job ID", className: "strong", render: (row) => <span className="mono small">{text(row.job_id)}</span> },
              { key: "status", label: "状态", render: (row) => <StatusCell value={row.status} /> },
              { key: "progress", label: "进度", render: (row) => `${compactNumber(row.completed_count)} / ${compactNumber(row.total_count)}` },
              { key: "succeeded_count", label: "成功", render: (row) => compactNumber(row.succeeded_count) },
              { key: "skipped_count", label: "跳过", render: (row) => compactNumber(row.skipped_count) },
              { key: "failed_count", label: "失败", render: (row) => compactNumber(row.failed_count) },
              { key: "created_at_ms", label: "创建时间", render: (row) => <span className="mono small">{formatTime(row.created_at_ms)}</span> },
            ]}
            onSelect={(row) => void openImportJob(row)}
            emptyTitle="暂无批量导入作业"
            emptyDescription="通过页面顶部的“批量导入作业”创建第一条作业。"
          />
        </Panel>
      ) : null}

      <Drawer open={selected !== null} title={text(selected?.[config.idField], config.title)} description="当前记录的完整服务端视图（敏感字段已隐藏）。" onClose={() => setSelected(null)} wide>
        {selected ? (
          <div className="console-detail-stack">
            {config.actions && config.actions.length > 2 ? (
              <div className="console-inline-actions">
                {config.actions.slice(2).map((action) => (
                  <button key={action.label} type="button" className="ghost" onClick={() => { setSelected(null); setDialog({ title: action.label, description: action.description, path: action.path(selected), method: action.method, template: action.template }); }}>
                    <Activity size={15} />{action.label}
                  </button>
                ))}
                {props.kind === "codex-accounts" ? (
                  <button type="button" className="ghost" disabled={resetCreditsPending} onClick={() => void openResetCredits(selected)}>
                    <RotateCcw size={15} />{resetCreditsPending ? "读取中…" : "Reset credits"}
                  </button>
                ) : null}
              </div>
            ) : null}
            <JsonInspector value={selected} />
          </div>
        ) : null}
      </Drawer>

      <Drawer
        open={selectedImportJob !== null}
        title="批量导入作业明细"
        description="逐项结果由 llm-access 服务端持久化；敏感认证材料不会出现在作业视图中。"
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
            <InlineNotice tone={numberValue(resetCredits.details.available_count) > 0 ? "warning" : "info"}>
              当前可用 {compactNumber(resetCredits.details.available_count)} 个；每次提交都使用新的浏览器安全随机幂等键。
            </InlineNotice>
            <div className="console-reset-credit-list">
              {resetCreditRows.map((credit, index) => {
                const available = text(credit.status).toLowerCase() === "available";
                return (
                  <div key={text(credit.id, String(index))}>
                    <span><strong>{text(credit.title, text(credit.id))}</strong><small>{text(credit.description, `${text(credit.status)} · expires ${text(credit.expires_at)}`)}</small></span>
                    <button
                      type="button"
                      className="primary"
                      disabled={!available}
                      onClick={() => {
                        const accountName = resetCredits.accountName;
                        setResetCredits(null);
                        setDialog({
                          title: `使用 ${accountName} 的 reset credit`,
                          description: "服务端会校验 credit 状态；请保持自动生成的 idempotency_key 唯一。",
                          path: `/admin/llm-gateway/accounts/${encodeURIComponent(accountName)}/rate-limit-reset-credits/consume`,
                          method: "POST",
                          template: { idempotency_key: window.crypto.randomUUID(), credit_id: credit.id ?? null },
                        });
                      }}
                    >
                      <RotateCcw size={15} />使用
                    </button>
                  </div>
                );
              })}
              {resetCreditRows.length === 0 && numberValue(resetCredits.details.available_count) > 0 ? (
                <div>
                  <span><strong>服务端可用 credit</strong><small>旧版上游只返回数量，不提供可选 credit ID。</small></span>
                  <button
                    type="button"
                    className="primary"
                    onClick={() => {
                      const accountName = resetCredits.accountName;
                      setResetCredits(null);
                      setDialog({
                        title: `使用 ${accountName} 的 reset credit`,
                        description: "服务端会自动选择一个可用 credit；请保持自动生成的 idempotency_key 唯一。",
                        path: `/admin/llm-gateway/accounts/${encodeURIComponent(accountName)}/rate-limit-reset-credits/consume`,
                        method: "POST",
                        template: { idempotency_key: window.crypto.randomUUID(), credit_id: null },
                      });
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

      <JsonActionDialog
        open={dialog !== null}
        title={dialog?.title ?? "操作"}
        description={dialog?.description ?? ""}
        initialValue={dialog?.template}
        pending={dialogPending}
        error={dialogError}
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
            <InlineNotice tone="warning">若结果包含新建 Key secret，请现在复制并保存；关闭后前端不会保留。</InlineNotice>
            <JsonInspector value={mutationResult} title="原始操作结果" redactSensitive={false} />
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
    </div>
  );
}
