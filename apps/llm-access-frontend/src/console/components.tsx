import { CodexFallbackEditor } from "./key-fallback";
import {
  AlertTriangle,
  ArrowDownRight,
  ArrowUpRight,
  Braces,
  Check,
  ChevronLeft,
  ChevronRight,
  CircleAlert,
  Copy,
  Eye,
  LoaderCircle,
  Plus,
  RefreshCw,
  Search,
  SlidersHorizontal,
  Trash2,
  X,
} from "lucide-react";
import {
  type FormEvent,
  type KeyboardEvent as ReactKeyboardEvent,
  type PointerEvent as ReactPointerEvent,
  type ReactNode,
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
} from "react";
import { createPortal } from "react-dom";
import type { JsonObject, JsonValue, Tone } from "./model";
import { compactNumber, formatDuration, isEmptyObject, isObject, isWriteOnlySecretKey, pathValue, sparsePatch, stableId, statusTone, text } from "./model";

export interface PageHeaderProps {
  eyebrow: string;
  title: string;
  description: string;
  actions?: ReactNode;
  meta?: ReactNode;
}

export function PageHeader(props: PageHeaderProps) {
  return (
    <header className="console-page-head">
      <div className="console-page-heading">
        {props.eyebrow ? <span className="console-page-eyebrow">{props.eyebrow}</span> : null}
        <h1 className="console-page-title">{props.title}</h1>
        {props.description ? <p className="console-page-description">{props.description}</p> : null}
        {props.meta ? <div className="console-page-meta">{props.meta}</div> : null}
      </div>
      {props.actions ? <div className="console-page-actions">{props.actions}</div> : null}
    </header>
  );
}

export function RefreshButton(props: { loading?: boolean; onClick: () => void; label?: string }) {
  return (
    <button type="button" className="ghost" onClick={props.onClick} disabled={props.loading}>
      <RefreshCw size={15} className={props.loading ? "spin" : undefined} />
      {props.label ?? "刷新"}
    </button>
  );
}

function pillText(children: ReactNode): ReactNode {
  if (typeof children !== "string") return children;
  const trimmed = children.trim();
  if (!trimmed || trimmed === "—" || /[_/:]/.test(trimmed)) return children;
  if (trimmed.toLowerCase() === "ok") return "OK";
  if (/^[a-z][a-z0-9 -]*$/.test(trimmed)) {
    return trimmed.charAt(0).toUpperCase() + trimmed.slice(1);
  }
  return children;
}

export function Pill(props: { children: ReactNode; tone?: Tone }) {
  return <span className={`console-pill ${props.tone ?? "neutral"}`}>{pillText(props.children)}</span>;
}

export interface StatItem {
  label: string;
  value: ReactNode;
  hint?: ReactNode;
  tone?: Tone;
  delta?: number;
}

export function StatStrip(props: { items: StatItem[]; loading?: boolean }) {
  return (
    <section className="console-stat-strip" aria-busy={props.loading}>
      {props.items.map((item) => (
        <div className="console-stat" key={item.label}>
          <div className="console-stat-label">{item.label}</div>
          <div className={`console-stat-value ${item.tone ?? ""}`}>
            {props.loading ? <span className="console-skeleton wide" /> : item.value}
          </div>
          <div className="console-stat-hint">
            {item.delta !== undefined ? (
              <span className={item.delta >= 0 ? "delta-up" : "delta-down"}>
                {item.delta >= 0 ? <ArrowUpRight size={12} /> : <ArrowDownRight size={12} />}
                {Math.abs(item.delta).toFixed(1)}%
              </span>
            ) : null}
            {item.hint}
          </div>
        </div>
      ))}
    </section>
  );
}

export function Panel(props: {
  title?: string;
  meta?: ReactNode;
  actions?: ReactNode;
  children: ReactNode;
  className?: string;
  flush?: boolean;
}) {
  return (
    <section className={`console-panel ${props.flush ? "flush" : ""} ${props.className ?? ""}`}>
      {props.title || props.meta || props.actions ? (
        <div className="console-panel-head">
          <div className="console-panel-title-line">
            {props.title ? <h2>{props.title}</h2> : null}
            {props.meta ? <span>{props.meta}</span> : null}
          </div>
          {props.actions ? <div className="console-panel-actions">{props.actions}</div> : null}
        </div>
      ) : null}
      <div className={props.flush ? "console-panel-body flush" : "console-panel-body"}>
        {props.children}
      </div>
    </section>
  );
}

export type LatencyKind = "total" | "first" | "phase";

function latencyLevel(value: number, kind: LatencyKind): "fast" | "good" | "warning" | "slow" | "critical" {
  if (kind === "first") return value < 3_000 ? "fast" : value < 10_000 ? "warning" : "critical";
  if (kind === "phase") {
    return value < 500 ? "fast" : value < 1_500 ? "good" : value < 3_000 ? "warning" : value < 10_000 ? "slow" : "critical";
  }
  return value < 8_000 ? "fast" : value < 24_000 ? "good" : value < 48_000 ? "warning" : value < 96_000 ? "slow" : "critical";
}

export function LatencyValue(props: {
  value: unknown;
  kind?: LatencyKind;
  label?: string;
  variant?: "badge" | "plain";
}) {
  if (typeof props.value !== "number" || !Number.isFinite(props.value)) {
    return <span className="console-latency-empty">{props.label ? `${props.label} —` : "—"}</span>;
  }
  const value = Math.max(0, props.value);
  return (
    <span className={`console-latency ${latencyLevel(value, props.kind ?? "total")} ${props.variant ?? "badge"}`}>
      {props.label ? `${props.label} ` : ""}
      {formatDuration(value)}
    </span>
  );
}

export function ErrorNotice(props: { error: string; onRetry?: () => void }) {
  return (
    <div className="console-notice danger" role="alert">
      <CircleAlert size={17} />
      <span>{props.error}</span>
      {props.onRetry ? (
        <button type="button" className="ghost" onClick={props.onRetry}>
          重试
        </button>
      ) : null}
    </div>
  );
}

export function InlineNotice(props: { children: ReactNode; tone?: Tone }) {
  return (
    <div className={`console-notice ${props.tone ?? "info"}`}>
      {props.tone === "danger" || props.tone === "warning" ? (
        <AlertTriangle size={16} />
      ) : (
        <Check size={16} />
      )}
      <span>{props.children}</span>
    </div>
  );
}

export function LoadingBlock(props: { label?: string; rows?: number }) {
  return (
    <div className="console-loading" aria-label={props.label ?? "正在加载"}>
      {Array.from({ length: props.rows ?? 4 }, (_, index) => (
        <span key={index} className="console-skeleton" />
      ))}
    </div>
  );
}

export function EmptyState(props: { title: string; description: string; action?: ReactNode }) {
  return (
    <div className="console-empty">
      <span className="console-empty-icon" aria-hidden="true">
        <SlidersHorizontal size={18} strokeWidth={1.6} />
      </span>
      <strong>{props.title}</strong>
      <span>{props.description}</span>
      {props.action ? <div className="console-empty-action">{props.action}</div> : null}
    </div>
  );
}

export function Toolbar(props: {
  search?: string;
  searchPlaceholder?: string;
  onSearch?: (value: string) => void;
  children?: ReactNode;
}) {
  return (
    <div className="console-toolbar">
      {props.onSearch ? (
        <label className="console-search">
          <Search size={15} />
          <input
            value={props.search ?? ""}
            placeholder={props.searchPlaceholder ?? "搜索"}
            aria-label={props.searchPlaceholder ?? "搜索"}
            onChange={(event) => props.onSearch?.(event.target.value)}
          />
        </label>
      ) : null}
      <div className="console-toolbar-fields">{props.children}</div>
    </div>
  );
}

export interface Column {
  key: string;
  label: string;
  render?: (row: JsonObject) => ReactNode;
  className?: string;
}

export function DataTable(props: {
  rows: JsonObject[];
  columns: Column[];
  onSelect?: (row: JsonObject) => void;
  rowActions?: (row: JsonObject) => ReactNode;
  emptyTitle?: string;
  emptyDescription?: string;
}) {
  if (props.rows.length === 0) {
    return (
      <EmptyState
        title={props.emptyTitle ?? "暂无数据"}
        description={props.emptyDescription ?? "当前筛选条件下没有记录。"}
      />
    );
  }
  return (
    <div className="console-table-wrap">
      <table className="console-table">
        <thead>
          <tr>
            {props.columns.map((column) => (
              <th key={column.key} className={column.className}>
                {column.label}
              </th>
            ))}
            {props.rowActions ? <th className="console-action-col">操作</th> : null}
          </tr>
        </thead>
        <tbody>
          {props.rows.map((row, index) => (
            <tr
              key={stableId(row, index)}
              className={props.onSelect ? "clickable" : undefined}
              tabIndex={props.onSelect ? 0 : undefined}
              onClick={() => props.onSelect?.(row)}
              onKeyDown={(event) => {
                if (event.currentTarget !== event.target) return;
                if ((event.key === "Enter" || event.key === " ") && props.onSelect) {
                  event.preventDefault();
                  props.onSelect(row);
                }
              }}
            >
              {props.columns.map((column) => (
                <td key={column.key} className={column.className} data-label={column.label}>
                  {column.render ? column.render(row) : text(pathValue(row, column.key))}
                </td>
              ))}
              {props.rowActions ? (
                <td
                  className="console-row-actions"
                  data-label="操作"
                  onClick={(event) => event.stopPropagation()}
                >
                  {props.rowActions(row)}
                </td>
              ) : null}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export function Pager(props: {
  offset: number;
  limit: number;
  total: number;
  onChange: (offset: number) => void;
}) {
  const page = Math.floor(props.offset / props.limit) + 1;
  const pages = Math.max(1, Math.ceil(props.total / props.limit));
  return (
    <div className="console-pager">
      <span>
        第 {page} / {pages} 页 · {compactNumber(props.total)} 条
      </span>
      <div>
        <button
          type="button"
          className="icon-btn ghost"
          aria-label="上一页"
          disabled={props.offset === 0}
          onClick={() => props.onChange(Math.max(0, props.offset - props.limit))}
        >
          <ChevronLeft size={16} />
        </button>
        <button
          type="button"
          className="icon-btn ghost"
          aria-label="下一页"
          disabled={props.offset + props.limit >= props.total}
          onClick={() => props.onChange(props.offset + props.limit)}
        >
          <ChevronRight size={16} />
        </button>
      </div>
    </div>
  );
}

function PortalOverlay(props: {
  className?: string;
  onMouseDown: () => void;
  children: ReactNode;
}) {
  return createPortal(
    <div className={props.className ?? "console-overlay"} role="presentation" onMouseDown={props.onMouseDown}>
      {props.children}
    </div>,
    document.body,
  );
}

export function Drawer(props: {
  open: boolean;
  title: string;
  description?: string;
  onClose: () => void;
  children: ReactNode;
  footer?: ReactNode;
  wide?: boolean;
}) {
  useEffect(() => {
    if (!props.open) return;
    const close = (event: KeyboardEvent) => {
      if (event.key === "Escape") props.onClose();
    };
    window.addEventListener("keydown", close);
    return () => window.removeEventListener("keydown", close);
  }, [props.open, props.onClose]);

  if (!props.open) return null;
  return (
    <PortalOverlay onMouseDown={props.onClose}>
      <aside
        className={`console-drawer ${props.wide ? "wide" : ""}`}
        role="dialog"
        aria-modal="true"
        aria-label={props.title}
        onMouseDown={(event) => event.stopPropagation()}
      >
        <div className="console-drawer-head">
          <div>
            <h2>{props.title}</h2>
            {props.description ? <p>{props.description}</p> : null}
          </div>
          <button type="button" className="icon-btn ghost" aria-label="关闭" onClick={props.onClose}>
            <X size={17} />
          </button>
        </div>
        <div className="console-drawer-body">{props.children}</div>
        {props.footer ? <div className="console-drawer-foot">{props.footer}</div> : null}
      </aside>
    </PortalOverlay>
  );
}

export function JsonInspector(props: { value: JsonValue; title?: string }) {
  const [copied, setCopied] = useState(false);
  const [raw, setRaw] = useState(false);
  const safe = useMemo(() => JSON.stringify(props.value, null, 2), [props.value]);
  return (
    <section className="console-data-inspector">
      <div className="console-json-head">
        <span>{props.title ?? "完整数据"}</span>
        <div>
          <button type="button" className={`icon-btn ghost ${raw ? "active" : ""}`} title={raw ? "返回可视化" : "查看原始 JSON"} aria-label={raw ? "返回可视化" : "查看原始 JSON"} onClick={() => setRaw((current) => !current)}>
            {raw ? <Eye size={15} /> : <Braces size={15} />}
          </button>
          <button
            type="button"
            className="icon-btn ghost"
            aria-label="复制完整数据"
            onClick={() => {
              void navigator.clipboard.writeText(safe).then(() => {
                setCopied(true);
                window.setTimeout(() => setCopied(false), 1_200);
              });
            }}
          >
            {copied ? <Check size={15} /> : <Copy size={15} />}
          </button>
        </div>
      </div>
      {raw ? <pre className="console-data-raw">{safe}</pre> : <VisualData value={props.value} depth={0} />}
    </section>
  );
}

function dataCount(value: JsonValue): number {
  if (Array.isArray(value)) return value.length;
  return isObject(value) ? Object.keys(value).length : 0;
}

function VisualScalar(props: { value: JsonValue }) {
  if (props.value === null) return <span className="console-data-empty">未设置</span>;
  if (typeof props.value === "boolean") return <Pill tone={props.value ? "success" : "neutral"}>{props.value ? "已开启" : "已关闭"}</Pill>;
  if (typeof props.value === "number") return <strong className="mono tabular">{props.value.toLocaleString("zh-CN", { maximumFractionDigits: 6 })}</strong>;
  const value = typeof props.value === "string" ? props.value : JSON.stringify(props.value);
  return <code title={value}>{value || "—"}</code>;
}

function VisualData(props: { value: JsonValue; depth: number }) {
  if (!isObject(props.value) && !Array.isArray(props.value)) {
    return <div className="console-data-scalar"><VisualScalar value={props.value} /></div>;
  }
  const entries: Array<[string, JsonValue]> = Array.isArray(props.value)
    ? props.value.map((value, index) => [String(index + 1), value])
    : Object.entries(props.value);
  if (entries.length === 0) return <div className="console-data-empty-block">暂无数据</div>;
  return (
    <div className={`console-data-tree depth-${Math.min(props.depth, 2)}`}>
      {entries.map(([key, value]) => {
        const nested = isObject(value) || Array.isArray(value);
        if (!nested) {
          return (
            <div className="console-data-row" key={key}>
              <span>{Array.isArray(props.value) ? `项目 ${key}` : fieldLabel(key)}</span>
              <VisualScalar value={value} />
            </div>
          );
        }
        return (
          <details className="console-data-group" key={key} open={props.depth < 1}>
            <summary>
              <span>{Array.isArray(props.value) ? `项目 ${key}` : fieldLabel(key)}</span>
              <Pill tone="neutral">{dataCount(value)} 项</Pill>
            </summary>
            <VisualData value={value} depth={props.depth + 1} />
          </details>
        );
      })}
    </div>
  );
}

export function KeyValueGrid(props: {
  items: Array<{ label: string; value: ReactNode; tone?: Tone }>;
}) {
  return (
    <dl className="console-kv-grid">
      {props.items.map((item) => (
        <div key={item.label}>
          <dt>{item.label}</dt>
          <dd className={item.tone ?? ""}>{item.value}</dd>
        </div>
      ))}
    </dl>
  );
}

export function CopyValue(props: { value: unknown; label?: string; className?: string }) {
  const [copied, setCopied] = useState(false);
  const value = text(props.value, "");
  return (
    <div className={`console-copy-value ${props.className ?? ""}`}>
      <code title={value}>{value || "—"}</code>
      {value ? (
        <button
          type="button"
          className="icon-btn ghost"
          title={`复制${props.label ?? "完整值"}`}
          aria-label={`复制${props.label ?? "完整值"}`}
          onClick={(event) => {
            event.stopPropagation();
            void navigator.clipboard.writeText(value).then(() => {
              setCopied(true);
              window.setTimeout(() => setCopied(false), 1_200);
            });
          }}
        >
          {copied ? <Check size={14} /> : <Copy size={14} />}
        </button>
      ) : null}
    </div>
  );
}

export function TypedActionDialog(props: {
  open: boolean;
  title: string;
  description: string;
  initialValue?: JsonValue;
  submitLabel?: string;
  destructive?: boolean;
  pending?: boolean;
  error?: string | null;
  fieldOptions?: Record<string, Array<{ value: string; label: string }>>;
  fieldMultiOptions?: Record<string, MultiSelectOption[]>;
  wide?: boolean;
  sparse?: boolean;
  onClose: () => void;
  onSubmit: (value: JsonValue) => void;
}) {
  const id = useId();
  const [value, setValue] = useState<JsonValue>({});

  useEffect(() => {
    if (!props.open) return;
    setValue(structuredClone(props.initialValue ?? {}));
  }, [props.open, props.initialValue]);

  const submitValue = (): JsonValue => {
    const coerced = coerceNumericJson(value, props.initialValue);
    return props.sparse ? sparsePatch(coerced, props.initialValue) : coerced;
  };

  const submit = (event: FormEvent) => {
    event.preventDefault();
    props.onSubmit(submitValue());
  };

  const unchanged = props.sparse === true && isEmptyObject(submitValue());

  return (
    <Drawer
      open={props.open}
      title={props.title}
      description={props.description}
      onClose={props.onClose}
      wide={props.wide !== false}
      footer={
        <>
          <button type="button" className="ghost" onClick={props.onClose} disabled={props.pending}>
            取消
          </button>
          <button
            type="submit"
            form={id}
            className={props.destructive ? "danger" : "primary"}
            disabled={props.pending || unchanged}
          >
            {props.pending ? <LoaderCircle size={15} className="spin" /> : null}
            {props.submitLabel ?? "确认"}
          </button>
        </>
      }
    >
      <form id={id} className="console-typed-action" onSubmit={submit}>
        {isObject(value) && Object.keys(value).length === 0 ? (
          <InlineNotice tone="info">这个操作不需要填写参数，确认后会直接执行。</InlineNotice>
        ) : (
          <TypedValueFields value={value} initialValue={props.initialValue} fieldOptions={props.fieldOptions} fieldMultiOptions={props.fieldMultiOptions} onChange={setValue} />
        )}
        {unchanged ? <InlineNotice tone="info">没有修改任何字段，不会向服务端提交。</InlineNotice> : null}
        {props.error ? <ErrorNotice error={props.error} /> : null}
      </form>
    </Drawer>
  );
}

function fieldLabel(key: string): string {
  const labels: Record<string, string> = {
    name: "名称",
    status: "状态",
    mode: "检查模式",
    admin_note: "管理员备注",
    quota_billable_limit: "Billable 额度",
    public_visible: "公开可见",
    request_max_concurrency: "最大并发",
    request_min_start_interval_ms: "最小起步间隔（ms）",
    route_strategy: "路由策略",
    account_group_id: "账号组 ID",
    fixed_account_name: "固定账号",
    auto_account_names: "自动路由账号",
    preferred_pool_strategy: "首选账号池策略",
    kiro_anthropic_upstream_pool_mode: "Anthropic 直连模式",
    request_max_concurrency_unlimited: "并发不限制",
    request_min_start_interval_ms_unlimited: "起步间隔不限制",
    moderation_enabled: "内容审核",
    moderation_fallback_enabled: "审核拒绝 Fallback",
    codex_fast_enabled: "Codex Fast",
    codex_fast_mode: "Codex Fast 策略",
    codex_strip_encrypted_content: "移除请求密文（默认关闭，移除加密历史，保留明文和工具调用）",
    codex_responses_lite_enabled: "Responses Lite",
    codex_full_request_logging_enabled: "Codex 完整请求日志",
    codex_account_rpm_exempt: "Codex 账号 RPM 豁免",
    codex_strict_session_rejection_enabled: "严格会话拒绝",
    codex_image_generation_enabled: "Codex 生图",
    codex_image_standalone_generation_enabled: "Standalone 生图",
    codex_image_direct_generation_enabled: "Direct 生图",
    kiro_request_validation_enabled: "Kiro 请求验证",
    kiro_cache_estimation_enabled: "Kiro 缓存估算",
    kiro_zero_cache_debug_enabled: "Kiro 0-cache 调试",
    kiro_full_request_logging_enabled: "Kiro 完整请求日志",
    kiro_policy_fallback_enabled: "Kiro Policy Fallback",
    kiro_policy_fallback_model: "Fallback 模型",
    kiro_remote_media_resolution_enabled: "远程媒体解析",
    kiro_low_load_routing_enabled: "低负载优先（亲和性优先，其次并发 / RPM / 最久未使用；默认开启）",
    kiro_latency_routing_enabled: "Kiro 延迟路由",
    kiro_thinking_guard_enabled: "Kiro Thinking Guard",
    kiro_image_pruning_enabled: "自动裁剪旧图片（整段对话保留最近 10 张，按体积继续裁剪；默认关闭）",
    kiro_context_compaction_enabled: "原生 Kiro 自动预算压缩（无需模型摘要）",
    kiro_claude_auto_approve_enabled: "Claude Code 工具判定直接允许（不经判定模型，含危险操作）",
    clear_last_error: "清除最近错误",
    proxy_url: "完整 Proxy URL",
    proxy_username: "代理用户名",
    proxy_password: "代理密码",
    proxy_config_id: "代理槽位 ID",
    provider_type: "Provider",
    source_type: "导入来源",
    validate_before_import: "导入前验证",
    account_names: "账号列表",
    access_token: "Access Token",
    refresh_token: "Refresh Token",
    id_token: "ID Token",
    account_id: "Account ID",
    profile_arn: "Profile ARN",
    expires_at: "过期时间",
    auth_method: "认证方式",
    region: "Region",
    provider: "登录 Provider",
    email: "Email",
    model: "探测模型",
    client_id: "Client ID",
    client_secret: "Client Secret",
    auth_region: "Auth Region",
    api_region: "API Region",
    machine_id: "Machine ID",
    subscription_title: "订阅名称",
    kiro_channel_max_concurrency: "Kiro 最大并发",
    kiro_channel_rpm_limit: "Kiro RPM",
    kiro_channel_min_start_interval_ms: "Kiro 最小起步间隔（ms）",
    minimum_remaining_credits_before_block: "最低剩余 Credits",
    manual_usage_limit: "手工 Usage 上限",
    pool_strategy: "账号池策略",
    disabled: "停用账号",
    sqlite_path: "SQLite 路径",
    source_db_path: "来源数据库路径",
    last_imported_at: "最后导入时间戳（ms）",
    base_url: "Base URL",
    api_key: "完整 API Key",
    weight: "路由权重",
    max_concurrency: "最大并发",
    rpm_limit: "RPM",
    min_start_interval_ms: "最小起步间隔（ms）",
    cache_hit_rate_limits: "Cache Hit Rate 限制",
    min_context_tokens: "最小上下文 Token",
    max_cache_hit_rate_basis_points: "最大缓存命中率（基点）",
    model_id: "Model ID",
    display_name: "显示名称",
    target_model_id: "目标 Model ID",
    system_prompt: "System Prompt",
    clear_system_prompt: "清空 System Prompt",
    subtract_system_prompt_tokens: "预先减去预制 System Prompt tokens",
    system_prompt_token_offset: "预制 System Prompt token 量",
    small_input_high_credit_boost: "小输入高 Credits 加权",
    target_input_tokens: "目标输入 Token",
    credit_start: "Credits 起点",
    credit_end: "Credits 终点",
    prefix_tree_credit_ratio_bands: "Prefix Tree Credits / 缓存比例分段",
    cache_ratio_start: "缓存比例起点",
    cache_ratio_end: "缓存比例终点",
    high_credit_diagnostic_threshold: "高 Credits 诊断阈值",
    anthropic_cache_creation_input_ratio: "Anthropic Cache Creation 输入比例",
    minimum_cache_hit_rate: "最低缓存命中率",
    credit_input_floor: "积分对应输入 Token 保底",
    small_request_burst: "高频小请求取消倍率上限",
    max_input_tokens: "输入 Token 上限（含缓存）",
    request_threshold: "窗口内触发请求数",
    reference: "校准基准说明",
    model_curves: "模型分布表",
    points: "积分 / 输入下限数据点",
    credits: "消耗积分",
    input_tokens: "输入 Token 下限",
    enabled: "启用",
    ratio: "目标命中率",
    max_input_growth_multiplier: "最大输入增长倍率",
  };
  return labels[key] ?? key.replaceAll("_", " ");
}

function selectOptions(key: string, dynamic?: Record<string, Array<{ value: string; label: string }>>): Array<{ value: string; label: string }> | null {
  if (dynamic?.[key]) return dynamic[key];
  const options: Record<string, Array<{ value: string; label: string }>> = {
    mode: [{ value: "connectivity", label: "Connectivity · 仅检查代理" }, { value: "full_chain", label: "Full chain · 检查完整 Provider 链路" }],
    status: [{ value: "active", label: "Active" }, { value: "disabled", label: "Disabled" }],
    proxy_mode: [{ value: "inherit", label: "继承 Provider" }, { value: "direct", label: "Direct" }, { value: "fixed", label: "固定代理槽位" }],
    auth_method: [{ value: "social", label: "Social" }, { value: "builder-id", label: "Builder ID" }, { value: "iam", label: "IAM" }],
    provider: [{ value: "Google", label: "Google" }, { value: "Github", label: "GitHub" }],
    provider_type: [{ value: "codex", label: "Codex" }, { value: "kiro", label: "Kiro" }, { value: "cursor", label: "Cursor" }],
    source_type: [{ value: "local_json", label: "本地 Auth JSON" }, { value: "manual", label: "手工录入" }],
    route_strategy: [{ value: "auto", label: "自动（按账号池策略）" }, { value: "fixed", label: "绑定固定账号" }],
    pool_strategy: [{ value: "balanced", label: "Balanced" }, { value: "credit_first", label: "Credit first" }],
    preferred_pool_strategy: [{ value: "balanced", label: "Balanced" }, { value: "credit_first", label: "Credit first" }],
    kiro_anthropic_upstream_pool_mode: [{ value: "disabled", label: "关闭" }, { value: "preferred_before_kiro", label: "优先直连 Anthropic，失败回落 Kiro" }, { value: "kiro_before_anthropic", label: "Kiro 优先，不支持模型时直连" }, { value: "only", label: "仅直连 Anthropic" }],
  };
  return options[key] ?? null;
}

function updateNested(value: JsonValue, path: Array<string | number>, next: JsonValue): JsonValue {
  if (path.length === 0) return next;
  const [head, ...tail] = path;
  if (Array.isArray(value)) {
    const copy = [...value];
    copy[Number(head)] = updateNested(copy[Number(head)] ?? null, tail, next);
    return copy;
  }
  const object = isObject(value) ? value : {};
  return { ...object, [String(head)]: updateNested(object[String(head)] ?? null, tail, next) };
}

function collectionItemTemplate(key: string, value: JsonValue[]): JsonObject | null {
  if (key === "items") {
    return {
      name: "",
      tokens: { access_token: "", refresh_token: "", id_token: "", account_id: "" },
      auth_json: null,
    };
  }
  if (key === "cache_hit_rate_limits") {
    return { min_context_tokens: 0, max_cache_hit_rate_basis_points: 10_000 };
  }
  if (key === "points") return { credits: 0, input_tokens: 0 };
  if (key === "model_curves") return { model: "", points: [{ credits: 0, input_tokens: 0 }, { credits: 1, input_tokens: 100_000 }] };
  const existing = value.find(isObject);
  if (existing) return structuredClone(existing);
  return null;
}

function nullableNumberField(key: string): boolean {
  return [
    "request_max_concurrency",
    "request_min_start_interval_ms",
    "manual_usage_limit",
    "last_imported_at",
  ].includes(key);
}

const NUMBER_FIELD_KEYS = new Set([
  "quota_billable_limit",
  "requested_quota_billable_limit",
  "request_rpm_limit",
  "weight",
  "max_concurrency",
  "rpm_limit",
  "min_start_interval_ms",
  "kiro_channel_max_concurrency",
  "kiro_channel_rpm_limit",
  "kiro_channel_min_start_interval_ms",
  "minimum_remaining_credits_before_block",
  "min_context_tokens",
  "max_cache_hit_rate_basis_points",
  "target_input_tokens",
  "credit_start",
  "credit_end",
  "cache_ratio_start",
  "cache_ratio_end",
  "high_credit_diagnostic_threshold",
  "anthropic_cache_creation_input_ratio",
  "minimum_cache_hit_rate",
  "ratio",
  "max_input_growth_multiplier",
  "system_prompt_token_offset",
]);

function numberField(key: string): boolean {
  return NUMBER_FIELD_KEYS.has(key) || nullableNumberField(key);
}

function valueAtPath(root: JsonValue | undefined, path: Array<string | number>): JsonValue | undefined {
  let current: JsonValue | undefined = root;
  for (const segment of path) {
    if (current === undefined || current === null) return undefined;
    if (Array.isArray(current)) {
      current = current[Number(segment)];
      continue;
    }
    if (isObject(current)) {
      current = current[String(segment)];
      continue;
    }
    return undefined;
  }
  return current;
}

function isNumericLeaf(key: string, value: JsonValue, initial: JsonValue | undefined): boolean {
  return typeof value === "number"
    || typeof initial === "number"
    || numberField(key);
}

function parseNumberInput(raw: string): JsonValue {
  if (raw === "") return null;
  const numeric = Number(raw);
  return Number.isFinite(numeric) ? numeric : raw;
}

function coerceNumericJson(value: JsonValue, initial?: JsonValue, key = ""): JsonValue {
  if (Array.isArray(value)) {
    const initialItems = Array.isArray(initial) ? initial : [];
    return value.map((item, index) => coerceNumericJson(item, initialItems[index] ?? initialItems[0], key));
  }
  if (isObject(value)) {
    const initialObject = isObject(initial) ? initial : {};
    const next: JsonObject = {};
    Object.entries(value).forEach(([childKey, child]) => {
      next[childKey] = coerceNumericJson(child, initialObject[childKey], childKey);
    });
    return next;
  }
  if (typeof value !== "string" || !isNumericLeaf(key, value, initial)) return value;
  const trimmed = value.trim();
  if (!trimmed) return nullableNumberField(key) ? null : value;
  const numeric = Number(trimmed);
  return Number.isFinite(numeric) ? numeric : value;
}

export interface MultiSelectOption {
  value: string;
  label: string;
  description?: string;
  status?: string;
  tone?: Tone;
}

function MultiSelectField(props: {
  label: string;
  options: MultiSelectOption[];
  value: string[];
  onChange: (value: string[]) => void;
}) {
  const [search, setSearch] = useState("");
  const selected = new Set(props.value);
  const knownValues = new Set(props.options.map((option) => option.value));
  const options = [
    ...props.options,
    ...props.value
      .filter((value) => !knownValues.has(value))
      .map((value) => ({
        value,
        label: value,
        description: "当前账号池中不存在，取消选择后将从账号组移除。",
        status: "已失联",
        tone: "danger" as Tone,
      })),
  ];
  const query = search.trim().toLowerCase();
  const filtered = options.filter((option) => (
    `${option.label} ${option.value} ${option.description ?? ""}`.toLowerCase().includes(query)
  ));
  const visibleValues = filtered.map((option) => option.value);
  const hasUnselectedVisible = visibleValues.some((value) => !selected.has(value));

  const toggleVisible = () => {
    if (hasUnselectedVisible) {
      props.onChange([...new Set([...props.value, ...visibleValues])]);
      return;
    }
    const visible = new Set(visibleValues);
    props.onChange(props.value.filter((value) => !visible.has(value)));
  };

  return (
    <fieldset className="console-typed-fieldset console-account-picker console-multi-picker">
      <legend>{props.label}</legend>
      <div className="console-account-picker-head">
        <label><Search size={14} /><input value={search} placeholder="搜索账号或 Email" onChange={(event) => setSearch(event.target.value)} /></label>
        <span>{props.value.length === 0 ? "尚未选择账号" : `已选择 ${props.value.length} 个账号`}</span>
        {filtered.length > 0 ? <button type="button" className="ghost" onClick={toggleVisible}>{hasUnselectedVisible ? "全选当前结果" : "取消当前结果"}</button> : null}
        {props.value.length > 0 ? <button type="button" className="ghost" onClick={() => props.onChange([])}>清空</button> : null}
      </div>
      <div className="console-account-picker-list">
        {filtered.map((option) => (
          <label key={option.value}>
            <input
              type="checkbox"
              checked={selected.has(option.value)}
              onChange={(event) => props.onChange(event.target.checked
                ? [...props.value, option.value]
                : props.value.filter((value) => value !== option.value))}
            />
            <span><b>{option.label}</b><small>{option.description || option.value}</small></span>
            {option.status ? <Pill tone={option.tone ?? "neutral"}>{option.status}</Pill> : null}
          </label>
        ))}
        {filtered.length === 0 ? <div className="console-compact-empty">没有匹配的账号。</div> : null}
      </div>
    </fieldset>
  );
}

function VisualMapField(props: { label: string; value: JsonObject; onChange: (value: JsonObject) => void }) {
  const [rows, setRows] = useState<Array<[string, JsonValue]>>(() => Object.entries(props.value));

  useEffect(() => setRows(Object.entries(props.value)), [props.value]);

  const commit = (nextRows: Array<[string, JsonValue]>) => {
    const next: JsonObject = {};
    nextRows.forEach(([source, target]) => {
      if (source.trim() && target !== null && text(target, "").trim()) next[source.trim()] = target;
    });
    props.onChange(next);
  };
  const update = (index: number, side: "source" | "target", raw: string) => {
    const nextRows = rows.map(([source, target]) => [source, target] as [string, JsonValue]);
    const current = nextRows[index] ?? ["", ""];
    const numeric = typeof current[1] === "number";
    nextRows[index] = side === "source"
      ? [raw, current[1]]
      : [current[0], numeric ? (raw === "" ? null : Number(raw)) : raw];
    setRows(nextRows);
    if (nextRows[index][0].trim() && text(nextRows[index][1], "").trim()) commit(nextRows);
  };
  const remove = (index: number) => {
    const nextRows = rows.filter((_, rowIndex) => rowIndex !== index);
    setRows(nextRows);
    commit(nextRows);
  };

  return (
    <fieldset className="console-typed-fieldset console-visual-map">
      <div className="console-object-collection-head">
        <strong>{props.label}</strong>
        <button type="button" className="ghost" disabled={rows.some(([source, target]) => !source.trim() || !text(target, "").trim())} onClick={() => setRows((current) => [...current, ["", ""]])}><Plus size={14} />添加映射</button>
      </div>
      {rows.map(([source, target], index) => (
        <div className="console-mapping-row" key={`${source}-${index}`}>
          <input value={source} placeholder="来源" aria-label={`${props.label}来源`} onChange={(event) => update(index, "source", event.target.value)} />
          <span>→</span>
          <input type={typeof target === "number" ? "number" : "text"} value={text(target, "")} placeholder="目标" aria-label={`${props.label}目标`} onChange={(event) => update(index, "target", event.target.value)} />
          <button type="button" className="icon-btn danger" title="删除映射" aria-label="删除映射" onClick={() => remove(index)}><Trash2 size={14} /></button>
        </div>
      ))}
      {rows.length === 0 ? <small>当前没有覆盖项。</small> : null}
    </fieldset>
  );
}

function StructuredJsonField(props: { label: string; value: JsonValue; onChange: (value: JsonValue) => void }) {
  const [raw, setRaw] = useState(() => props.value === null ? "" : JSON.stringify(props.value, null, 2));
  const [error, setError] = useState<string | null>(null);
  const [rawMode, setRawMode] = useState(() => !isObject(props.value));

  useEffect(() => {
    setRaw(props.value === null ? "" : JSON.stringify(props.value, null, 2));
  }, [props.value]);

  return (
    <fieldset className="console-typed-fieldset console-auth-editor">
      <div className="console-object-collection-head">
        <strong>{props.label}</strong>
        {isObject(props.value) ? <button type="button" className="ghost" onClick={() => setRawMode((current) => !current)}>{rawMode ? <Eye size={14} /> : <Braces size={14} />}{rawMode ? "可视化编辑" : "粘贴 / 导入"}</button> : null}
      </div>
      {rawMode || !isObject(props.value) ? (
        <label className="console-form-field wide">
          <span>导入完整对象</span>
          <textarea
            className="console-code-editor compact"
            value={raw}
            placeholder="粘贴完整 auth.json；解析后可切换到可视化编辑。"
            onChange={(event) => {
              const nextRaw = event.target.value;
              setRaw(nextRaw);
              if (!nextRaw.trim()) {
                props.onChange(null);
                setError(null);
                return;
              }
              try {
                const next = JSON.parse(nextRaw) as JsonValue;
                if (!isObject(next)) throw new Error("必须是 JSON 对象");
                props.onChange(next);
                setError(null);
              } catch (parseError) {
                setError(parseError instanceof Error ? parseError.message : String(parseError));
              }
            }}
          />
          <small>{error ? `格式错误：${error}` : "仅导入时需要粘贴；解析成功后可以逐字段查看和修改。"}</small>
        </label>
      ) : (
        <StructuredValueEditor value={props.value} onChange={props.onChange} />
      )}
    </fieldset>
  );
}

function TypedValueFields(props: { value: JsonValue; initialValue?: JsonValue; rootKey?: string; fieldOptions?: Record<string, Array<{ value: string; label: string }>>; fieldMultiOptions?: Record<string, MultiSelectOption[]>; onChange: (value: JsonValue) => void }) {
  const render = (value: JsonValue, path: Array<string | number>, key: string): ReactNode => {
    const set = (next: JsonValue) => props.onChange(updateNested(props.value, path, next));
    const initial = valueAtPath(props.initialValue, path);
    if (key === "auth_json") {
      if (isObject(props.value) && props.value.upstream_provider === "opencode" && isObject(value)) {
        return <label className="console-form-field" key={path.join(".")}><span>OpenCode personal key</span><input type="password" autoComplete="off" value={text(value.access_token, "")} onChange={(event) => set({ ...value, access_token: event.target.value })} /><small>凭据不会显示在账号列表中。</small></label>;
      }
      return <StructuredJsonField key={path.join(".")} label="完整 auth.json" value={value} onChange={set} />;
    }
    if (key === "reasoning_mode") return <label className="console-form-field" key={path.join(".")}><span>思考策略</span><select value={typeof value === "string" ? value : "default"} onChange={event => set(event.target.value)}><option value="default">仅作默认值（推荐）</option><option value="passthrough">跟随客户端</option><option value="force">强制覆盖</option><option value="cap">限制上限（保留更低等级）</option></select><small>限制上限保留更低等级和关闭思考，将更高等级与预算降低到 Key 上限，默认 medium；仅作默认值保留客户端等级、预算和关闭思考；跟随客户端不补充等级；强制覆盖替换所有思考设置。</small></label>;
    if (key === "reasoning_effort") return <label className="console-form-field" key={path.join(".")}><span>思考等级</span><select disabled={isObject(props.value) && props.value.reasoning_mode === "passthrough"} value={typeof value === "string" ? value : "medium"} onChange={event => set(event.target.value)}>{["low", "medium", "high", "xhigh", "max"].map(effort => <option key={effort} value={effort}>{effort === "medium" ? "medium（默认）" : effort}</option>)}</select><small>{isObject(props.value) && "reasoning_mode" in props.value ? "按所选思考策略生效。" : "始终按 Key 配置执行，覆盖客户端思考等级。"}</small></label>;
    if (key === "cursor_cache_hit_rate_bps") return <label className="console-form-field" key={path.join(".")}><span>托管账号缓存估算比例（%）</span><input type="number" min="0" max="100" step="0.01" value={typeof value === "number" ? value / 100 : 80} onChange={event => set(Math.round(Number(event.target.value) * 100))} /><small>0–100%，默认 80%。仅补充 Cursor / Antigravity 未报告的缓存计数；上游明确返回的数值（包括 0）优先。</small></label>;
    if (key === "kiro_claude_auto_approve_enabled") return <label className="console-form-field" key={path.join(".")}><span><input type="checkbox" checked={value === true} onChange={event => set(event.target.checked)} /> Claude Code 工具判定直接允许</span><small>默认关闭。开启后原生 Kiro 不调用判定模型，Auto mode 和其他权限模式的同类工具判定（包括危险操作）直接返回允许；网关内容审核仍按 Key 配置执行。</small></label>;
    if (key === "codex_fallback" && isObject(value)) return <CodexFallbackEditor key={path.join(".")} provider={isObject(props.value) && "kiro_context_compaction_enabled" in props.value ? "kiro" : "codex"} value={value} onChange={set} />;
    if (isObject(value) && (key.includes("_map") || key.includes("preferences"))) {
      return <VisualMapField key={path.join(".")} label={fieldLabel(key)} value={value} onChange={set} />;
    }
    if (isObject(value)) {
      return (
        <fieldset className="console-typed-fieldset" key={path.join(".") || "root"}>
          {key ? <legend>{fieldLabel(key)}</legend> : null}
          {key === "credit_input_floor" ? <small>按模型和积分在相邻数据点之间线性插值；输入低于参考值时等比例提高，保留当前 Key 的缓存命中率。最大输入增长倍率以现有 Key 策略处理后的输入为基准，默认 3（最多增加 200%），可设为 1 至 10；设为 1 时普通请求不增加。启用高频小请求规则后，达到阈值的小请求可取消倍率上限，按参考值调整。首点为 0 积分 / 0 Token，后续积分递增、Token 不递减。输出 Token 保持原值；缺失积分或未配置的模型不调整。保存后用于后续请求。</small> : null}
          {key === "small_request_burst" ? <small>每个 Key 独立统计最近 5 分钟内成功完成、有有效积分和模型曲线的小请求。默认保底前完整输入不超过 3,000 Token，累计 5 次时从该次起取消这类请求的倍率上限；触发数可设为 1 至 10。窗口内计数回落后恢复普通倍率，正常大请求不受影响。单个请求的重试和重复汇总仅计一次。调整目标仍由积分曲线及模型窗口决定；进程重启会清空观察窗口。</small> : null}
          <div className="console-form-grid">
            {Object.entries(value).map(([childKey, childValue]) => render(childValue, [...path, childKey], childKey))}
          </div>
        </fieldset>
      );
    }
    if (Array.isArray(value)) {
      const multiOptions = props.fieldMultiOptions?.[key];
      if (multiOptions && value.every((item) => typeof item === "string")) {
        return <MultiSelectField key={path.join(".")} label={fieldLabel(key)} options={multiOptions} value={value} onChange={set} />;
      }
      const itemTemplate = collectionItemTemplate(key, value);
      if (itemTemplate) {
        return (
          <fieldset className="console-typed-fieldset console-object-collection" key={path.join(".")}>
            <legend>{fieldLabel(key)}</legend>
            {value.filter(isObject).map((item, index) => (
              <section className="console-object-collection-item" key={`${path.join(".")}-${index}`}>
                <div className="console-object-collection-head">
                  <strong>{key === "prefix_tree_credit_ratio_bands" ? "分段" : "项目"} {index + 1}</strong>
                  <button type="button" className="icon-btn danger" title="移除项目" aria-label={`移除项目 ${index + 1}`} onClick={() => set(value.filter((_, itemIndex) => itemIndex !== index))}><Trash2 size={14} /></button>
                </div>
                <div className="console-form-grid">
                  {Object.entries(item).map(([childKey, childValue]) => render(childValue, [...path, index, childKey], childKey))}
                </div>
              </section>
            ))}
            <button type="button" className="ghost console-object-collection-add" onClick={() => set([...value, structuredClone(itemTemplate)])}><Plus size={14} />添加项目</button>
            <small>{value.length === 0 ? "尚未添加项目。" : `共 ${value.length} 个项目。`}</small>
          </fieldset>
        );
      }
      const primitives = value.every((item) => item === null || ["string", "number", "boolean"].includes(typeof item));
      if (primitives) {
        return (
          <label className="console-form-field wide" key={path.join(".")}>
            <span>{fieldLabel(key)}</span>
            <textarea className="console-code-editor compact" value={value.map((item) => text(item, "")).join("\n")} onChange={(event) => set(event.target.value.split("\n").map((item) => item.trim()).filter(Boolean))} />
            <small>每行一项；留空表示空列表。</small>
          </label>
        );
      }
      return (
        <fieldset className="console-typed-fieldset console-object-collection" key={path.join(".")}>
          <legend>{fieldLabel(key)}</legend>
          {value.map((item, index) => (
            <section className="console-object-collection-item" key={`${path.join(".")}-${index}`}>
              <div className="console-object-collection-head"><strong>项目 {index + 1}</strong><button type="button" className="icon-btn danger" title="移除项目" aria-label={`移除项目 ${index + 1}`} onClick={() => set(value.filter((_, itemIndex) => itemIndex !== index))}><Trash2 size={14} /></button></div>
              {render(item, [...path, index], `项目 ${index + 1}`)}
            </section>
          ))}
          <button type="button" className="ghost console-object-collection-add" onClick={() => set([...value, structuredClone(value[0] ?? "")])}><Plus size={14} />添加项目</button>
        </fieldset>
      );
    }
    if (typeof value === "boolean") {
      return <label className="console-typed-toggle" key={path.join(".")}><input type="checkbox" checked={value} onChange={(event) => set(event.target.checked)} /><span><b>{fieldLabel(key)}</b><small>{value ? "已开启" : "已关闭"}</small></span></label>;
    }
    const options = selectOptions(key, props.fieldOptions);
    if (options) {
      return <label className="console-form-field" key={path.join(".")}><span>{fieldLabel(key)}</span><select value={text(value, "")} onChange={(event) => set(event.target.value)}>{options.map((option) => <option key={option.value} value={option.value}>{option.label}</option>)}</select></label>;
    }
    if (isNumericLeaf(key, value, initial)) {
      const display = typeof value === "number" || typeof value === "string" ? value : "";
      const fractionalPolicyValue = ["credits", "credit_start", "credit_end", "cache_ratio_start", "cache_ratio_end", "high_credit_diagnostic_threshold", "anthropic_cache_creation_input_ratio", "ratio", "max_input_growth_multiplier"].includes(key);
      return (
        <label className="console-form-field" key={path.join(".")}>
          <span>{fieldLabel(key)}</span>
          <input type="number" step={fractionalPolicyValue ? "any" : undefined} value={display} onChange={(event) => set(parseNumberInput(event.target.value))} />
          {value === null ? <small>留空表示不设置。</small> : null}
        </label>
      );
    }
    const multiline = key.endsWith("_json") || key.includes("message") || key.includes("prompt") || key === "admin_note";
    return (
      <label className={`console-form-field ${multiline ? "wide" : ""}`} key={path.join(".")}>
        <span>{fieldLabel(key)}</span>
        {multiline ? <textarea className="console-code-editor compact" value={text(value, "")} onChange={(event) => set(event.target.value)} /> : <input type="text" value={text(value, "")} onChange={(event) => set(event.target.value === "" && value === null ? null : event.target.value)} />}
        {key === "system_prompt" ? <small>留空且不勾选「清空 System Prompt」时，会保留现有内容。</small> : isWriteOnlySecretKey(key) ? <small>留空表示不修改已保存的值。</small> : value === null ? <small>留空表示不设置。</small> : null}
      </label>
    );
  };
  return <>{render(props.value, [], props.rootKey ?? "")}</>;
}

export function StructuredValueEditor(props: {
  value: JsonValue;
  initialValue?: JsonValue;
  rootKey?: string;
  fieldOptions?: Record<string, Array<{ value: string; label: string }>>;
  fieldMultiOptions?: Record<string, MultiSelectOption[]>;
  onChange: (value: JsonValue) => void;
}) {
  return <div className="console-structured-editor"><TypedValueFields {...props} /></div>;
}

export function ConfirmDialog(props: {
  open: boolean;
  title: string;
  description: string;
  pending?: boolean;
  confirmLabel?: string;
  destructive?: boolean;
  onClose: () => void;
  onConfirm: () => void;
}) {
  if (!props.open) return null;
  return (
    <PortalOverlay className="console-overlay center" onMouseDown={props.onClose}>
      <div className="console-confirm" role="alertdialog" aria-modal="true" onMouseDown={(event) => event.stopPropagation()}>
        <div className="console-confirm-icon">
          <AlertTriangle size={20} />
        </div>
        <h2>{props.title}</h2>
        <p>{props.description}</p>
        <div className="console-confirm-actions">
          <button type="button" className="ghost" onClick={props.onClose} disabled={props.pending}>
            取消
          </button>
          <button type="button" className={props.destructive === false ? "primary" : "danger solid"} onClick={props.onConfirm} disabled={props.pending}>
            {props.pending ? <LoaderCircle size={15} className="spin" /> : null}
            {props.confirmLabel ?? "确认删除"}
          </button>
        </div>
      </div>
    </PortalOverlay>
  );
}

export function ProgressBar(props: { value: number; tone?: Tone; label?: string }) {
  const value = Math.max(0, Math.min(100, props.value));
  return (
    <div className="console-progress-wrap">
      <div className="console-progress" aria-label={props.label} aria-valuenow={value} role="progressbar">
        <span className={props.tone ?? "info"} style={{ width: `${value}%` }} />
      </div>
      {props.label ? <span>{props.label}</span> : null}
    </div>
  );
}

export interface LineSeries {
  key: string;
  label: string;
  color: string;
  values: number[];
}

function chartX(index: number, count: number, width: number): number {
  return count === 1 ? width / 2 : (index / (count - 1)) * width;
}

function chartY(value: number, max: number, height: number): number {
  const inset = 8;
  return height - inset - (Math.max(0, value) / Math.max(max, 1)) * (height - inset * 2);
}

function linePath(values: number[], max: number, width: number, height: number): string {
  if (values.length === 0) return "";
  return values
    .map((value, index) => {
      const x = chartX(index, values.length, width);
      const y = chartY(value, max, height);
      return `${index === 0 ? "M" : "L"}${x.toFixed(2)},${y.toFixed(2)}`;
    })
    .join(" ");
}

export function LineChart(props: {
  series: LineSeries[];
  labels?: string[];
  valueFormatter?: (value: number) => string;
  height?: number;
  emptyLabel?: string;
  ariaLabel?: string;
}) {
  const width = 760;
  const height = props.height ?? 220;
  const stageRef = useRef<HTMLDivElement>(null);
  const [activeIndex, setActiveIndex] = useState<number | null>(null);
  const [hiddenKeys, setHiddenKeys] = useState<Set<string>>(() => new Set());
  const pointCount = Math.max(props.labels?.length ?? 0, ...props.series.map((series) => series.values.length));
  const visibleSeries = props.series.filter((series) => !hiddenKeys.has(series.key));
  const max = Math.max(0, ...visibleSeries.flatMap((series) => series.values));
  const formatValue = props.valueFormatter ?? compactNumber;

  useEffect(() => {
    setActiveIndex((current) => current === null || current < pointCount ? current : Math.max(0, pointCount - 1));
  }, [pointCount]);

  if (!props.series.some((series) => series.values.length > 0)) {
    return <EmptyState title="暂无趋势" description={props.emptyLabel ?? "这个时间范围内没有采样点。"} />;
  }

  const labelAt = (index: number) => props.labels?.[index] ?? `采样点 ${index + 1}`;
  const selectPointerIndex = (event: ReactPointerEvent<HTMLDivElement>) => {
    const bounds = event.currentTarget.getBoundingClientRect();
    const ratio = Math.max(0, Math.min(1, (event.clientX - bounds.left) / Math.max(bounds.width, 1)));
    setActiveIndex(Math.round(ratio * Math.max(0, pointCount - 1)));
  };
  const handleKeyDown = (event: ReactKeyboardEvent<HTMLDivElement>) => {
    if (!["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
    event.preventDefault();
    setActiveIndex((current) => {
      if (event.key === "Home") return 0;
      if (event.key === "End") return pointCount - 1;
      const fallback = current ?? pointCount - 1;
      return Math.max(0, Math.min(pointCount - 1, fallback + (event.key === "ArrowLeft" ? -1 : 1)));
    });
  };
  const toggleSeries = (key: string) => {
    setHiddenKeys((current) => {
      const next = new Set(current);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      return next;
    });
  };
  const activeX = activeIndex === null ? null : chartX(activeIndex, pointCount, width);
  const activePercent = activeIndex === null || pointCount <= 1 ? 50 : (activeIndex / (pointCount - 1)) * 100;
  const activeSummary = activeIndex === null
    ? "使用鼠标、触控或左右方向键查看每个时间点。"
    : `${labelAt(activeIndex)}，${visibleSeries.map((series) => `${series.label} ${formatValue(series.values[activeIndex] ?? 0)}`).join("，")}`;

  return (
    <div className="console-chart">
      <div className="console-chart-legend">
        {props.series.map((series) => (
          <button
            type="button"
            key={series.key}
            aria-pressed={!hiddenKeys.has(series.key)}
            className={hiddenKeys.has(series.key) ? "muted" : undefined}
            onClick={() => toggleSeries(series.key)}
            title={`${hiddenKeys.has(series.key) ? "显示" : "隐藏"}${series.label}`}
          >
            <i style={{ background: series.color }} />
            {series.label}
          </button>
        ))}
        <span className="console-chart-legend-hint">点击图例筛选</span>
      </div>
      <div
        ref={stageRef}
        className="console-chart-stage"
        role="group"
        tabIndex={0}
        aria-label={`${props.ariaLabel ?? "趋势图"}。${activeSummary}`}
        onFocus={() => setActiveIndex((current) => current ?? pointCount - 1)}
        onBlur={() => setActiveIndex(null)}
        onKeyDown={handleKeyDown}
        onPointerDown={selectPointerIndex}
        onPointerMove={selectPointerIndex}
        onPointerLeave={(event) => {
          if (event.pointerType !== "touch" && stageRef.current !== document.activeElement) setActiveIndex(null);
        }}
      >
        <svg viewBox={`0 0 ${width} ${height}`} preserveAspectRatio="none" aria-hidden="true">
          {[0.25, 0.5, 0.75, 1].map((ratio) => (
            <line key={ratio} x1="0" x2={width} y1={height * ratio} y2={height * ratio} className="grid" />
          ))}
          {visibleSeries.map((series) => (
            <path
              key={series.key}
              d={linePath(series.values, max, width, height)}
              fill="none"
              stroke={series.color}
              strokeWidth="1.9"
              vectorEffect="non-scaling-stroke"
            />
          ))}
          {activeIndex !== null && activeX !== null ? (
            <g className="console-chart-focus">
              <line x1={activeX} x2={activeX} y1="0" y2={height} />
              {visibleSeries.map((series) => (
                <circle
                  key={series.key}
                  cx={activeX}
                  cy={chartY(series.values[activeIndex] ?? 0, max, height)}
                  r="4"
                  style={{ stroke: series.color }}
                  vectorEffect="non-scaling-stroke"
                />
              ))}
            </g>
          ) : null}
        </svg>
        {activeIndex !== null ? (
          <div
            className="console-chart-tooltip"
            style={{ left: `clamp(76px, ${activePercent}%, calc(100% - 76px))` }}
          >
            <strong>{labelAt(activeIndex)}</strong>
            {visibleSeries.map((series) => (
              <span key={series.key}>
                <i style={{ background: series.color }} />
                <em>{series.label}</em>
                <b>{formatValue(series.values[activeIndex] ?? 0)}</b>
              </span>
            ))}
            {visibleSeries.length === 0 ? <small>从上方图例恢复数据线</small> : null}
          </div>
        ) : null}
      </div>
      {props.labels && props.labels.length > 1 ? (
        <div className="console-chart-axis" aria-hidden="true">
          <span>{props.labels[0]}</span>
          <span>{props.labels[props.labels.length - 1]}</span>
        </div>
      ) : null}
    </div>
  );
}

function sentenceStatus(raw: string): string {
  if (!raw || raw === "—") return "—";
  const spaced = raw.replace(/_/g, " ").trim();
  if (!spaced) return "—";
  const isAsciiWords = /^[A-Za-z0-9 -]+$/.test(spaced) && /[A-Za-z]/.test(spaced);
  if (!isAsciiWords) return spaced;
  if (spaced === spaced.toLowerCase()) {
    if (spaced === "ok") return "OK";
    return spaced.charAt(0).toUpperCase() + spaced.slice(1);
  }
  if (spaced === spaced.toUpperCase() && spaced.length > 3) {
    return spaced.charAt(0).toUpperCase() + spaced.slice(1).toLowerCase();
  }
  return spaced;
}

export function StatusCell(props: { value: unknown }) {
  return <Pill tone={statusTone(props.value)}>{sentenceStatus(text(props.value))}</Pill>;
}
