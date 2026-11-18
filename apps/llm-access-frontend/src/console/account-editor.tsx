import { AntigravityModelQuota, antigravityQuotaReset } from "./antigravity-quota";
import "./codex-account-workspace.css";
import { CodexAccountQuota } from "./codex-account-quota";
import { CodexCapacityDetail } from "./codex-capacity";
import { GrokBotQuotaSummary } from "./grok-bot-quota";
import { GrokAccountQuota } from "./grok-account-quota";
import { accountPlanName, grokRefreshFeedback } from "./grok-account-snapshot";
import { Activity, ArrowLeft, Bot, Check, ChevronLeft, ChevronRight, ExternalLink, RefreshCw, RotateCcw, Save, ScanSearch, ShieldCheck } from "lucide-react";
import { type FormEvent, useEffect, useState } from "react";
import { gatewayApi, providerAdminRoot, type InventoryProvider } from "./gateway-api";
import { openOAuthManagerWindow } from "./oauth-manager";
import type { JsonObject, JsonValue, Tone } from "./model";
import {
  boolValue,
  compactNumber,
  formatCredit,
  formatPercent,
  formatTime,
  isEmptyObject,
  isObject,
  listAt,
  numberValue,
  pathValue,
  sparsePatch,
  text,
} from "./model";
import { ConfirmDialog, ErrorNotice, InlineNotice, JsonInspector, KeyValueGrid, Pill, ProgressBar } from "./components";

interface AccountEditorProps {
  provider: InventoryProvider;
  account: JsonObject;
  runtime?: JsonObject;
  proxies: JsonObject[];
  onUpdated: (account: JsonObject) => void;
  onReload: () => Promise<void>;
  onOpenResetCredits?: (account: JsonObject) => void;
  navigation?: {
    onBack: () => void;
    onPrevious?: () => void;
    onNext?: () => void;
    position: number;
    total: number;
  };
}

interface CodexDraft {
  maxRootSessions: string;
  sessionWindow: string;
  subagentFallback: boolean;
  maxChildren: string;
  fillSubagentsFirst: boolean;
  rotationSeconds: string;
  rotationGap: string;
  requestMax: string;
  requestRpm: string;
  requestMin: string;
  routeTier: string;
  proxy: string;
  fastEnabled: boolean;
  imageEnabled: boolean;
  imageConcurrency: string;
  autoResetEnabled: boolean;
  autoResetThreshold: string;
  environmentEnabled: boolean;
  environmentCwd: string;
  environmentRoots: string;
  environmentShell: string;
  environmentTimezone: string;
}

interface KiroDraft {
  requestMax: string;
  requestRpm: string;
  requestMin: string;
  creditFloor: string;
  manualUsageLimit: string;
  poolStrategy: string;
  proxy: string;
  probeModel: string;
}

interface CursorDraft {
  grok: boolean;
  autoResetEnabled: boolean;
  autoResetThreshold: string;
  requestMax: string;
  requestRpm: string;
  requestMin: string;
  proxy: string;
}

function optionalNumberText(value: JsonValue | undefined): string {
  return typeof value === "number" && Number.isFinite(value) ? String(value) : "";
}

function proxyChoice(account: JsonObject): string {
  const mode = text(account.proxy_mode, "inherit");
  const id = text(account.proxy_config_id, "");
  return mode === "fixed" && id ? `fixed:${id}` : mode === "none" || mode === "direct" ? "direct" : "inherit";
}

function codexDraft(account: JsonObject): CodexDraft {
  const capacity = isObject(account.session_capacity) ? account.session_capacity : {};
  const environment = isObject(account.default_environment) ? account.default_environment : null;
  const workspaceRoots = environment && Array.isArray(environment.workspace_roots)
    ? environment.workspace_roots.filter((value): value is string => typeof value === "string")
    : [];
  return {
    maxRootSessions: optionalNumberText(capacity.max_root_sessions) || "5",
    sessionWindow: optionalNumberText(capacity.window_seconds) || "600",
    subagentFallback: capacity.subagent_fallback_enabled === undefined ? true : boolValue(capacity.subagent_fallback_enabled),
    maxChildren: optionalNumberText(capacity.max_children_per_root) || "8",
    fillSubagentsFirst: capacity.fill_subagents_first === undefined ? true : boolValue(capacity.fill_subagents_first),
    rotationSeconds: optionalNumberText(capacity.rotation_seconds) || "7200",
    rotationGap: optionalNumberText(capacity.rotation_gap_seconds) || "300",
    requestMax: optionalNumberText(account.request_max_concurrency),
    requestRpm: optionalNumberText(account.request_rpm_limit),
    requestMin: optionalNumberText(account.request_min_start_interval_ms),
    routeTier: text(account.route_weight_tier, "auto"),
    proxy: proxyChoice(account),
    fastEnabled: boolValue(account.codex_fast_enabled),
    imageEnabled: boolValue(account.codex_image_generation_enabled),
    imageConcurrency: optionalNumberText(account.codex_image_generation_max_concurrency) || "1",
    autoResetEnabled: boolValue(account.auto_reset_rate_limit_enabled),
    autoResetThreshold: optionalNumberText(account.auto_reset_rate_limit_threshold_percent) || "3",
    environmentEnabled: environment !== null,
    environmentCwd: environment ? text(environment.cwd, "") : "",
    environmentRoots: workspaceRoots.join("\n"),
    environmentShell: environment ? text(environment.shell, "bash") : "bash",
    environmentTimezone: environment ? text(environment.timezone, "Asia/Singapore") : "Asia/Singapore",
  };
}

function randomVirtualWorkspace(): string {
  const bytes = new Uint8Array(8);
  globalThis.crypto.getRandomValues(bytes);
  const suffix = Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
  return `/workspace/ws-${suffix}`;
}

function kiroDraft(account: JsonObject): KiroDraft {
  return {
    requestMax: optionalNumberText(account.kiro_channel_max_concurrency),
    requestRpm: optionalNumberText(account.kiro_channel_rpm_limit),
    requestMin: optionalNumberText(account.kiro_channel_min_start_interval_ms),
    creditFloor: optionalNumberText(account.minimum_remaining_credits_before_block) || "0",
    manualUsageLimit: optionalNumberText(account.manual_usage_limit),
    poolStrategy: text(account.pool_strategy, "balanced"),
    proxy: proxyChoice(account),
    probeModel: "claude-sonnet-4-6",
  };
}

function cursorDraft(account: JsonObject): CursorDraft {
  return {
    grok: text(account.upstream_provider) === "grok",
    autoResetEnabled: boolValue(account.auto_reset_rate_limit_enabled),
    autoResetThreshold: optionalNumberText(account.auto_reset_rate_limit_threshold_percent) || "3",
    requestMax: optionalNumberText(account.request_max_concurrency),
    requestRpm: optionalNumberText(account.request_rpm_limit) || "30",
    requestMin: optionalNumberText(account.request_min_start_interval_ms),
    proxy: proxyChoice(account),
  };
}

function parseInteger(raw: string, label: string, options?: { optional?: boolean; min?: number; max?: number }): number | null {
  const trimmed = raw.trim();
  if (!trimmed && options?.optional) return null;
  const value = Number(trimmed);
  if (!Number.isInteger(value) || value < (options?.min ?? 0) || (options?.max !== undefined && value > options.max)) {
    const range = options?.max !== undefined ? `${options.min ?? 0}–${options.max}` : `不小于 ${options?.min ?? 0}`;
    throw new Error(`${label}必须是${range}的整数${options?.optional ? "，留空表示不限制" : ""}。`);
  }
  return value;
}

function parseNumber(raw: string, label: string, optional = false): number | null {
  const trimmed = raw.trim();
  if (!trimmed && optional) return null;
  const value = Number(trimmed);
  if (!Number.isFinite(value) || value < 0) throw new Error(`${label}必须是不小于 0 的数字。`);
  return value;
}

function proxyPatch(choice: string): { proxy_mode: string; proxy_config_id?: string } {
  if (choice === "direct") return { proxy_mode: "none" };
  if (choice.startsWith("fixed:")) return { proxy_mode: "fixed", proxy_config_id: choice.slice(6) };
  return { proxy_mode: "inherit" };
}

function codexMutationBody(codex: CodexDraft): JsonObject {
  const requestMax = parseInteger(codex.requestMax, "并发上限", { optional: true, min: 1, max: 1024 });
  const requestRpm = parseInteger(codex.requestRpm, "RPM", { min: 1 });
  const requestMin = parseInteger(codex.requestMin, "最小起步间隔", { optional: true });
  const imageConcurrency = parseInteger(codex.imageConcurrency, "生图并发", { min: 1, max: 1024 });
  const threshold = parseInteger(codex.autoResetThreshold, "自动 Reset 阈值", { min: 1, max: 100 });
  let defaultEnvironment: JsonValue = null;
  if (codex.environmentEnabled) {
    const cwd = codex.environmentCwd.trim();
    const workspaceRoots = [...new Set(codex.environmentRoots.split("\n").map((root) => root.trim()).filter(Boolean))];
    const shell = codex.environmentShell.trim();
    const timezone = codex.environmentTimezone.trim();
    if (!cwd || workspaceRoots.length === 0 || !shell || !timezone) {
      throw new Error("默认环境的 CWD、Workspace roots、Shell 和时区都不能为空。");
    }
    defaultEnvironment = {
      version: 1,
      cwd,
      workspace_roots: workspaceRoots,
      shell,
      timezone,
    };
  }
  return {
    session_capacity: {
      max_root_sessions: parseInteger(codex.maxRootSessions, "根会话软目标", { min: 0, max: 100000 }),
      window_seconds: parseInteger(codex.sessionWindow, "会话窗口", { min: 1, max: 86400 }),
      subagent_fallback_enabled: codex.subagentFallback,
      max_children_per_root: parseInteger(codex.maxChildren, "每根挂载上限", { min: 1, max: 10000 }),
      fill_subagents_first: codex.fillSubagentsFirst,
      rotation_seconds: parseInteger(codex.rotationSeconds, "根轮换年龄", { min: 1, max: 604800 }),
      rotation_gap_seconds: parseInteger(codex.rotationGap, "根轮换间隔", { min: 1, max: 86400 }),
    },
    route_weight_tier: codex.routeTier,
    ...proxyPatch(codex.proxy),
    request_max_concurrency: requestMax,
    request_rpm_limit: requestRpm,
    request_min_start_interval_ms: requestMin,
    request_max_concurrency_unlimited: requestMax === null,
    request_min_start_interval_ms_unlimited: requestMin === null,
    codex_fast_enabled: codex.fastEnabled,
    codex_image_generation_enabled: codex.imageEnabled,
    codex_image_generation_max_concurrency: imageConcurrency,
    auto_reset_rate_limit_enabled: codex.autoResetEnabled,
    auto_reset_rate_limit_threshold_percent: threshold,
    default_environment: defaultEnvironment,
  };
}

function kiroMutationBody(kiro: KiroDraft): JsonObject {
  return {
    kiro_channel_max_concurrency: parseInteger(kiro.requestMax, "最大并发", { min: 1, max: 1024 }),
    kiro_channel_rpm_limit: parseInteger(kiro.requestRpm, "RPM", { min: 1 }),
    kiro_channel_min_start_interval_ms: parseInteger(kiro.requestMin, "最小起步间隔", { min: 0 }),
    minimum_remaining_credits_before_block: parseNumber(kiro.creditFloor, "最低剩余 Credits"),
    manual_usage_limit: parseNumber(kiro.manualUsageLimit, "手工 Usage 上限", true),
    pool_strategy: kiro.poolStrategy,
    ...proxyPatch(kiro.proxy),
  };
}

function cursorMutationBody(cursor: CursorDraft): JsonObject {
  const requestMax = parseInteger(cursor.requestMax, "最大并发", { optional: true, min: 1, max: 1024 });
  const requestMin = parseInteger(cursor.requestMin, "最小起步间隔", { optional: true });
  return {
    request_max_concurrency: requestMax,
    request_rpm_limit: parseInteger(cursor.requestRpm, "RPM", { min: 1 }),
    request_min_start_interval_ms: requestMin,
    request_max_concurrency_unlimited: requestMax === null,
    request_min_start_interval_ms_unlimited: requestMin === null,
    ...proxyPatch(cursor.proxy),
    ...(cursor.grok ? { auto_reset_rate_limit_enabled: cursor.autoResetEnabled, auto_reset_rate_limit_threshold_percent: parseInteger(cursor.autoResetThreshold, "自动 Reset 阈值", { min: 1, max: 100 }) } : {}),
  };
}

function ProxySelect(props: {
  value: string;
  proxies: JsonObject[];
  onChange: (value: string) => void;
}) {
  return (
    <label className="console-form-field">
      <span>账号代理</span>
      <select value={props.value} onChange={(event) => props.onChange(event.target.value)}>
        <option value="inherit">继承 Provider 代理</option>
        <option value="direct">Direct / 不使用代理</option>
        {props.proxies.map((proxy) => (
          <option key={text(proxy.id)} value={`fixed:${text(proxy.id)}`}>
            {text(proxy.name)} · {text(proxy.proxy_url)}
          </option>
        ))}
      </select>
      <small>Fixed 会绑定到选中的共享代理槽位。</small>
    </label>
  );
}

function AccountIdentity(props: { provider: InventoryProvider; account: JsonObject }) {
  const account = props.account;
  const items = props.provider === "codex" ? [
    { label: "Account ID", value: text(account.account_id) },
    { label: "Email", value: text(account.email) },
    { label: "Plan", value: text(account.plan_type) },
    { label: "Installation ID", value: text(account.installation_id) },
    { label: "Token 过期", value: formatTime(account.access_token_expires_at) },
    { label: "Token 刷新", value: formatTime(account.last_refresh) },
    { label: "Usage 检查", value: formatTime(account.last_usage_checked_at) },
    { label: "Usage 成功", value: formatTime(account.last_usage_success_at) },
    { label: "有效代理来源", value: text(account.effective_proxy_source) },
    { label: "有效代理槽位", value: text(account.effective_proxy_config_name) },
    { label: "有效代理 URL", value: text(account.effective_proxy_url) },
  ] : props.provider === "kiro" ? [
    { label: "Email", value: text(account.email) },
    { label: "Provider", value: text(account.provider) },
    { label: "Auth method", value: text(account.auth_method) },
    { label: "Refresh token", value: boolValue(account.has_refresh_token) ? "present" : "missing", tone: boolValue(account.has_refresh_token) ? "success" as const : "danger" as const },
    { label: "订阅", value: text(account.subscription_title, text(pathValue(account, "balance.subscription_title"))) },
    { label: "Auth 过期", value: text(account.expires_at) },
    { label: "Region", value: `${text(account.region)} / ${text(account.auth_region)} / ${text(account.api_region)}` },
    { label: "Profile ARN", value: text(account.profile_arn) },
    { label: "来源", value: text(account.source) },
    { label: "最后导入", value: formatTime(account.last_imported_at) },
    { label: "缓存状态", value: text(pathValue(account, "cache.status")) },
    { label: "缓存成功", value: formatTime(pathValue(account, "cache.last_success_at")) },
    { label: "有效代理来源", value: text(account.effective_proxy_source) },
    { label: "有效代理槽位", value: text(account.effective_proxy_config_name) },
    { label: "有效代理 URL", value: text(account.effective_proxy_url) },
  ] : [
    { label: "上游", value: text(account.upstream_provider, "cursor") },
    { label: "Email", value: text(account.email) },
    { label: "User ID", value: text(account.user_id) },
    { label: "订阅", value: accountPlanName(account) },
    { label: "上游快照", value: formatTime(account.upstream_snapshot_at_ms) },
    { label: "来源", value: text(account.source) },
    { label: "Access token", value: boolValue(account.has_access_token) ? "present" : "missing", tone: boolValue(account.has_access_token) ? "success" as const : "danger" as const },
    { label: "代理模式", value: text(account.proxy_mode, "inherit") },
    { label: "代理槽位", value: text(account.proxy_config_id) },
    { label: "更新时间", value: formatTime(account.updated_at_ms) },
  ];
  return (
    <section className="console-account-section">
      <div className="console-section-head">
        <h3>账号与健康状态</h3>
        <Pill tone={text(account.status, boolValue(account.disabled) ? "disabled" : "active") === "disabled" ? "danger" : "success"}>
          {text(account.status, boolValue(account.disabled) ? "disabled" : "active")}
        </Pill>
      </div>
      <KeyValueGrid items={items} />
      {text(account.auth_refresh_error_message, "") ? <InlineNotice tone="warning">Token 刷新错误：{text(account.auth_refresh_error_message)}</InlineNotice> : null}
      {text(account.usage_error_message, "") ? <InlineNotice tone="warning">Usage 刷新错误：{text(account.usage_error_message)}</InlineNotice> : null}
      {text(account.issue_summary, "") ? <InlineNotice tone="danger">账号异常：{text(account.issue_summary)}</InlineNotice> : null}
      {text(pathValue(account, "cache.error_message"), "") ? <InlineNotice tone="warning">余额缓存错误：{text(pathValue(account, "cache.error_message"))}</InlineNotice> : null}
      {text(account.upstream_snapshot_error, "") ? <InlineNotice tone="warning">上游账号刷新错误：{text(account.upstream_snapshot_error)}</InlineNotice> : null}
    </section>
  );
}

function formatUsd(value: unknown): string {
  return typeof value === "number" && Number.isFinite(value)
    ? `$${value.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 12 })}`
    : "未完整定价";
}

function AccountUsageSection(props: {
  provider: InventoryProvider;
  usage: JsonObject;
  loading: boolean;
  error: string | null;
  onRefresh: () => void;
}) {
  const models = listAt(props.usage, "models");
  const uncached = numberValue(props.usage.input_uncached_tokens);
  const cached = numberValue(props.usage.input_cached_tokens);
  const cacheWrite = numberValue(props.usage.cache_write_input_tokens);
  const output = numberValue(props.usage.output_tokens);
  const unpriced = numberValue(props.usage.unpriced_model_count);
  return (
    <section className="console-account-section console-account-usage">
      <div className="console-section-head">
        <div><h3>{props.provider === "cursor" ? "网关累计 Token 与本地估算" : "累计 Token 与美元成本"}</h3><small>{props.provider === "cursor" ? "这里按本地价格配置估算；Cursor/Grok 上游实际扣费以账号快照中的提供商账单为准。" : "独立持久化，不受 Usage 日志保留天数影响；金额按当前模型价格配置折算。"}</small></div>
        <button type="button" className="ghost" disabled={props.loading} onClick={props.onRefresh}><RefreshCw size={14} className={props.loading ? "spin" : undefined} />刷新</button>
      </div>
      {props.error ? <ErrorNotice error={props.error} /> : null}
      <div className="console-account-usage-summary">
        <span><small>输入 Token</small><strong>{compactNumber(uncached + cached)}</strong><em>{compactNumber(Math.max(0, uncached - cacheWrite))} 普通 + {compactNumber(cached)} 缓存读 + {compactNumber(cacheWrite)} 缓存写</em></span>
        <span><small>输出 Token</small><strong>{compactNumber(output)}</strong><em>{compactNumber(props.usage.billable_tokens)} billable</em></span>
        <span><small>折算成本</small><strong>{formatUsd(props.usage.total_cost_usd)}</strong><em>{unpriced > 0 ? `${unpriced} 个模型未定价，已定价部分 ${formatUsd(pathValue(props.usage, "priced_cost_usd.total_usd"))}` : "有 Token 的模型均已定价"}</em></span>
        <span><small>Usage 缺失事件</small><strong>{compactNumber(props.usage.usage_missing_events)}</strong><em>最后使用 {formatTime(props.usage.last_used_at_ms)}</em></span>
      </div>
      <div className="console-table-wrap">
        <table className="console-table console-account-usage-table">
          <thead><tr><th>模型</th><th className="num">普通输入</th><th className="num">缓存读取</th><th className="num">缓存写入</th><th className="num">输出</th><th className="num">标准价格（输入 / 读 / 写 / 输出）</th><th className="num">成本</th></tr></thead>
          <tbody>
            {models.map((row) => {
              const priced = isObject(row.price);
              return (
                <tr key={text(row.model)}>
                  <td className="strong mono">{text(row.model)}</td>
                  <td className="num tabular">{compactNumber(Math.max(0, numberValue(row.input_uncached_tokens) - numberValue(row.cache_write_input_tokens)))}</td>
                  <td className="num tabular">{compactNumber(row.input_cached_tokens)}</td>
                  <td className="num tabular">{compactNumber(row.cache_write_input_tokens)}</td>
                  <td className="num tabular">{compactNumber(row.output_tokens)}</td>
                  <td className="num tabular small">{priced ? `$${numberValue(pathValue(row, "price.input_price_per_million_usd"))} / $${numberValue(pathValue(row, "price.cached_input_price_per_million_usd"))} / $${numberValue(pathValue(row, "price.cache_write_input_price_per_million_usd"))} / $${numberValue(pathValue(row, "price.output_price_per_million_usd"))}` : <Pill tone="warning">未定价</Pill>}</td>
                  <td className="num tabular strong">{formatUsd(pathValue(row, "cost.total_usd"))}</td>
                </tr>
              );
            })}
            {!props.loading && models.length === 0 ? <tr><td colSpan={7}>尚无独立累计记录；上线后的新 Usage 会写入这里。</td></tr> : null}
          </tbody>
        </table>
      </div>
    </section>
  );
}

function finiteNumber(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function remainingPercent(used: unknown): number | null {
  const value = finiteNumber(used);
  return value === null ? null : Math.max(0, Math.min(100, 100 - value));
}

function formatCents(value: unknown): string {
  const cents = finiteNumber(value);
  return cents === null ? "—" : formatUsd(cents / 100);
}

function formatDateLike(value: unknown): string {
  if (typeof value === "number") return formatTime(value);
  if (typeof value !== "string" || !value) return "—";
  const timestamp = Date.parse(value);
  return Number.isFinite(timestamp) ? formatTime(timestamp) : value;
}

function AntigravityUpstreamSection({ account }: { account: JsonObject }) {
  const snapshot = isObject(account.upstream_snapshot) ? account.upstream_snapshot : null;
  if (!snapshot) return <section className="console-account-section"><div className="console-section-head"><h3>Antigravity 账号与模型</h3></div><InlineNotice tone="info">尚无账号快照。点击“刷新上游信息”读取 Google 身份、套餐和模型目录。</InlineNotice></section>;
  const identity = isObject(snapshot.identity) ? snapshot.identity : {};
  const plan = isObject(snapshot.plan) ? snapshot.plan : {};
  const models = listAt(snapshot, "models");
  const warnings = Array.isArray(snapshot.warnings) ? snapshot.warnings.filter((value): value is string => typeof value === "string") : [];
  return <section className="console-account-section">
    <div className="console-section-head"><h3>Antigravity 账号与模型</h3><Pill tone="info">Google Cloud Code</Pill></div>
    <div className="console-inline-metrics">
      <span>订阅套餐 <strong>{text(plan.name, text(identity.subscription_tier, "—"))}</strong></span>
      <span>可用模型 <strong>{compactNumber(models.length)}</strong></span>
      <span>Google 账号 <strong>{text(identity.email, "—")}</strong></span>
    </div>
    {warnings.map((warning) => <InlineNotice key={warning} tone="warning">{warning}</InlineNotice>)}
    <details className="console-usage-raw" open><summary>当前账号可用模型（{models.length}）</summary>
      <div className="console-table-wrap"><table className="console-table console-account-usage-table">
        <thead><tr><th>模型 ID</th><th>显示名称</th><th className="num">Context</th><th className="num">最大输出</th><th>剩余额度</th><th>重置时间</th></tr></thead>
        <tbody>{models.map((row) => <tr key={text(row.model_id)}><td className="strong mono">{text(row.model_id)}</td><td>{text(row.display_name, text(row.display_model_id))}</td><td className="num tabular">{row.context_window == null ? "—" : compactNumber(row.context_window)}</td><td className="num tabular">{row.max_completion_tokens == null ? "—" : compactNumber(row.max_completion_tokens)}</td><td><AntigravityModelQuota model={row} /></td><td>{antigravityQuotaReset(row)}</td></tr>)}
        {models.length === 0 ? <tr><td colSpan={6}>上游未返回模型目录。</td></tr> : null}</tbody>
      </table></div>
    </details>
  </section>;
}

function CursorUpstreamSection(props: { account: JsonObject }) {
  const snapshot = isObject(props.account.upstream_snapshot) ? props.account.upstream_snapshot : null;
  if (!snapshot) {
    return (
      <section className="console-account-section">
        <div className="console-section-head"><h3>上游额度、模型与实际账单</h3></div>
        {props.account.upstream_provider === "grok" ? <GrokAccountQuota account={props.account} detail /> : <InlineNotice tone="info">尚无上游快照。点击“刷新上游信息”读取当前账号身份、额度、可用模型和提供商账单。</InlineNotice>}
      </section>
    );
  }
  const provider = text(props.account.upstream_provider, "cursor");
  const usage = isObject(snapshot.usage) ? snapshot.usage : {};
  const plan = isObject(snapshot.plan) ? snapshot.plan : {};
  const models = listAt(snapshot, "models");
  const billed = listAt(snapshot, "model_billed_usage");
  const totalRemaining = remainingPercent(usage.total_percent_used);
  const autoRemaining = remainingPercent(usage.auto_percent_used);
  const apiRemaining = remainingPercent(usage.api_percent_used);
  const limitCents = finiteNumber(usage.included_limit_cents);
  const usedCents = finiteNumber(usage.included_used_cents);
  const warnings = Array.isArray(snapshot.warnings) ? snapshot.warnings.filter((value): value is string => typeof value === "string") : [];
  return (
    <section className="console-account-section">
      <div className="console-section-head">
        <div><h3>上游额度、模型与实际账单</h3><small>读取并保存当前账号的上游额度、重置时间和实际账单。</small></div>
        <Pill tone="info">{provider === "grok" ? "Grok Billing" : provider === "grok_bot" ? "Grok Bot 额度" : "Cursor Dashboard"}</Pill>
      </div>
      {provider === "cursor" ? (
        <>
          <div className="console-quota-grid">
            <div><span><b>总额度剩余</b><strong>{formatPercent(totalRemaining)}</strong></span><ProgressBar value={totalRemaining ?? 0} /></div>
            <div><span><b>Auto 池剩余</b><strong>{formatPercent(autoRemaining)}</strong></span><ProgressBar value={autoRemaining ?? 0} tone="info" /></div>
            <div><span><b>API / 指定模型池剩余</b><strong>{formatPercent(apiRemaining)}</strong></span><ProgressBar value={apiRemaining ?? 0} tone="info" /></div>
          </div>
          <div className="console-inline-metrics">
            <span>账期实际扣费 <strong>{formatCents(usage.total_cost_cents)}</strong></span>
            <span>套餐包含 <strong>{formatCents(plan.included_amount_cents)}</strong></span>
            <span>账期结束 <strong>{formatTime(plan.billing_cycle_end_ms)}</strong></span>
            <span>账号可用模型 <strong>{compactNumber(models.length)}</strong></span>
          </div>
        </>
      ) : provider === "grok_bot" ? (
        <>
          <div className="console-quota-grid single">
            <GrokBotQuotaSummary usage={usage} />
          </div>
          <InlineNotice tone="info">套餐内百分比与上游可用额度分别展示；额度可用不代表推理鉴权已验证。Grok Bot 通过 Cursor 登录，Grok/X 订阅权益在官方页面关联。</InlineNotice>
          <div className="console-inline-metrics">
            <span>按需付费 <strong>{usage.on_demand_enabled === true ? "已启用" : usage.on_demand_enabled === false ? "未启用" : "未知"}</strong></span>
            <span>订阅 <strong>{text((isObject(snapshot.identity) ? snapshot.identity : {}).subscription_tier, "—")}</strong></span>
            <span>周期开始 <strong>{formatDateLike(usage.period_start)}</strong></span>
            <span>下次重置 <strong>{formatDateLike(usage.period_end)}</strong></span>
          </div>
        </>
      ) : (
        <>
          <div className="console-quota-grid single">
            <GrokAccountQuota account={props.account} detail />
          </div>
          <div className="console-inline-metrics">
            <span>订阅 <strong>{accountPlanName(props.account)}</strong></span>
            {limitCents !== null && usedCents !== null ? <span>包含额度剩余 <strong>{formatCents(Math.max(0, limitCents - usedCents))}</strong></span> : null}
            <span>On-demand 已用 / 上限 <strong>{formatCents(usage.on_demand_used_cents)} / {formatCents(usage.on_demand_cap_cents)}</strong></span>
            <span>预付余额 <strong>{formatCents(usage.prepaid_balance_cents)}</strong></span>
            <span>周期开始 <strong>{formatDateLike(usage.period_start)}</strong></span>
            <span>本周期结束 <strong>{formatDateLike(usage.period_end)}</strong></span>
            <span>账号可用模型 <strong>{compactNumber(models.length)}</strong></span>
          </div>
        </>
      )}
      {warnings.map((warning) => <InlineNotice key={warning} tone="warning">{warning}</InlineNotice>)}
      {billed.length > 0 ? (
        <details className="console-usage-raw" open>
          <summary>Cursor 账期内按模型实际扣费（{billed.length}）</summary>
          <div className="console-table-wrap">
            <table className="console-table console-account-usage-table">
              <thead><tr><th>模型</th><th className="num">输入</th><th className="num">缓存写入</th><th className="num">缓存读取</th><th className="num">输出</th><th className="num">实际扣费</th></tr></thead>
              <tbody>{billed.map((row) => <tr key={text(row.model)}><td className="strong mono">{text(row.model)}</td><td className="num tabular">{compactNumber(row.input_tokens)}</td><td className="num tabular">{compactNumber(row.cache_write_tokens)}</td><td className="num tabular">{compactNumber(row.cache_read_tokens)}</td><td className="num tabular">{compactNumber(row.output_tokens)}</td><td className="num tabular strong">{formatCents(row.total_cost_cents)}</td></tr>)}</tbody>
            </table>
          </div>
        </details>
      ) : null}
      <details className="console-usage-raw">
        <summary>{provider === "grok_bot" ? "参考模型目录" : "当前账号可用模型"}（{models.length}）</summary>
        <div className="console-table-wrap">
          <table className="console-table console-account-usage-table">
            <thead><tr><th>模型 ID</th><th>显示名称</th><th>Max</th><th className="num">Context</th><th className="num">最大输出</th></tr></thead>
            <tbody>
              {models.map((row) => <tr key={text(row.model_id)}><td className="strong mono">{text(row.model_id)}</td><td>{text(row.display_name, text(row.display_model_id))}</td><td>{row.max_mode === true ? "yes" : row.max_mode === false ? "no" : "—"}</td><td className="num tabular">{row.context_window === null || row.context_window === undefined ? "—" : compactNumber(row.context_window)}</td><td className="num tabular">{row.max_completion_tokens === null || row.max_completion_tokens === undefined ? "—" : compactNumber(row.max_completion_tokens)}</td></tr>)}
              {models.length === 0 ? <tr><td colSpan={5}>上游未返回模型目录。</td></tr> : null}
            </tbody>
          </table>
        </div>
      </details>
    </section>
  );
}

export function AccountEditor(props: AccountEditorProps) {
  const accountName = text(props.account.name);
  const [current, setCurrent] = useState(props.account);
  const [codex, setCodex] = useState(() => codexDraft(props.account));
  const [kiro, setKiro] = useState(() => kiroDraft(props.account));
  const [cursor, setCursor] = useState(() => cursorDraft(props.account));
  const [opencodeSecret, setOpencodeSecret] = useState("");
  const [pending, setPending] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [success, setSuccess] = useState<string | null>(null);
  const [successTone, setSuccessTone] = useState<Tone>("success");
  const [actionResult, setActionResult] = useState<JsonObject | null>(null);
  const [usage, setUsage] = useState<JsonObject>({});
  const [usageLoading, setUsageLoading] = useState(true);
  const [usageError, setUsageError] = useState<string | null>(null);
  const [oauth, setOAuth] = useState<JsonObject | null>(null);
  const [oauthLoading, setOAuthLoading] = useState(true);
  const [oauthError, setOAuthError] = useState<string | null>(null);
  const [oauthOpening, setOAuthOpening] = useState(false);
  const [oauthOpenError, setOAuthOpenError] = useState<string | null>(null);
  const [leaveAction, setLeaveAction] = useState<(() => void) | null>(null);
  const codexChanged = props.provider === "codex" && JSON.stringify(codex) !== JSON.stringify(codexDraft(current));
  const settingsFormId = "codex-account-settings";
  const leaveWorkspace = (action: () => void) => {
    if (pending) return;
    if (codexChanged) setLeaveAction(() => action);
    else action();
  };
  useEffect(() => {
    if (!codexChanged) return;
    const warn = (event: BeforeUnloadEvent) => { event.preventDefault(); event.returnValue = ""; };
    window.addEventListener("beforeunload", warn);
    return () => window.removeEventListener("beforeunload", warn);
  }, [codexChanged]);
  useEffect(() => {
    let cancelled = false;
    setOAuth(null);
    setOAuthError(null);
    setOAuthLoading(true);
    if (props.provider === "kiro" || props.provider === "opencode") return;
    void gatewayApi.request<JsonObject>(`/admin/${providerAdminRoot(props.provider)}-gateway/oauth/bindings/${encodeURIComponent(accountName)}`)
      .then((response) => { if (!cancelled) setOAuth(isObject(response.session) ? response.session : null); })
      .catch(() => { if (!cancelled) setOAuthError("OAuth 管理接口暂不可用"); })
      .finally(() => { if (!cancelled) setOAuthLoading(false); });
    return () => { cancelled = true; };
  }, [props.provider, accountName, props.account]);

  useEffect(() => {
    setCurrent(props.account);
    setCodex(codexDraft(props.account));
    setKiro(kiroDraft(props.account));
    setCursor(cursorDraft(props.account));
  }, [props.account]);

  const loadUsage = async () => {
    setUsageLoading(true);
    setUsageError(null);
    try {
      setUsage(await gatewayApi.accountUsage(props.provider, accountName));
    } catch (loadError) {
      setUsageError(loadError instanceof Error ? loadError.message : String(loadError));
    } finally {
      setUsageLoading(false);
    }
  };

  useEffect(() => {
    void loadUsage();
    // Loading is scoped to the opened account workspace.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [props.provider, accountName]);

  const updateAccount = (result: JsonObject, fallbackPatch?: JsonObject) => {
    const resultIsAccount = text(result.name, "") === accountName && ("status" in result || "disabled" in result || "cache" in result);
    const next = resultIsAccount ? result : { ...current, ...(fallbackPatch ?? {}) };
    setCurrent(next);
    props.onUpdated(next);
  };

  const mutate = async (
    label: string,
    path: string,
    method: "POST" | "PATCH",
    body: JsonValue = {},
    fallbackPatch?: JsonObject,
  ) => {
    setPending(label);
    setError(null);
    setSuccess(null);
    setSuccessTone("success");
    try {
      const result = await gatewayApi.mutate(path, method, body);
      setActionResult(result);
      updateAccount(result, fallbackPatch);
      if (path.endsWith("/refresh-upstream") && result.upstream_provider === "grok") {
        const feedback = grokRefreshFeedback(result);
        setSuccess(feedback.message);
        setSuccessTone(feedback.tone);
      } else {
        setSuccess(`${label}已完成。`);
      }
      await props.onReload();
      return true;
    } catch (mutationError) {
      setError(mutationError instanceof Error ? mutationError.message : String(mutationError));
      // The backend persists a refresh error while retaining the previous
      // snapshot. Reload it even on HTTP failure so old quota is marked stale.
      if (path.endsWith("/refresh-upstream")) await props.onReload();
      return false;
    } finally {
      setPending(null);
    }
  };

  const saveCodex = async (event: FormEvent) => {
    event.preventDefault();
    const returnAfterSave = (event.nativeEvent as SubmitEvent).submitter?.getAttribute("data-after-save") === "return";
    try {
      const body = sparsePatch(codexMutationBody(codex), codexMutationBody(codexDraft(current)));
      if (isEmptyObject(body)) {
        setSuccess("没有修改任何字段，未向服务端提交。");
        return;
      }
      const saved = await mutate("保存 Codex 账号设置", `/admin/llm-gateway/accounts/${encodeURIComponent(accountName)}`, "PATCH", body, body);
      if (saved && returnAfterSave) props.navigation?.onBack();
    } catch (validationError) {
      setError(validationError instanceof Error ? validationError.message : String(validationError));
    }
  };

  const saveKiro = async (event: FormEvent) => {
    event.preventDefault();
    try {
      const body = sparsePatch(kiroMutationBody(kiro), kiroMutationBody(kiroDraft(current)));
      if (isEmptyObject(body)) {
        setSuccess("没有修改任何字段，未向服务端提交。");
        return;
      }
      await mutate("保存 Kiro 账号设置", `/admin/kiro-gateway/accounts/${encodeURIComponent(accountName)}`, "PATCH", body, body);
    } catch (validationError) {
      setError(validationError instanceof Error ? validationError.message : String(validationError));
    }
  };

  const saveCursor = async (event: FormEvent) => {
    event.preventDefault();
    try {
      const body = sparsePatch(cursorMutationBody(cursor), cursorMutationBody(cursorDraft(current)));
      if (isEmptyObject(body)) {
        setSuccess("没有修改任何字段，未向服务端提交。");
        return;
      }
      const providerLabel = props.provider === "antigravity" ? "Antigravity" : props.provider === "opencode" ? "OpenCode" : "Cursor/Grok";
      await mutate(`保存 ${providerLabel} 账号设置`, `/admin/${providerAdminRoot(props.provider)}-gateway/accounts/${encodeURIComponent(accountName)}`, "PATCH", body, body);
    } catch (validationError) {
      setError(validationError instanceof Error ? validationError.message : String(validationError));
    }
  };

  const statusDisabled = props.provider === "kiro" ? boolValue(current.disabled) : text(current.status) === "disabled";
  const localKiroCredits = props.provider === "kiro" && typeof current.manual_usage_limit === "number" && typeof pathValue(current, "balance.local_credit_usage") === "number";
  const incompleteKiroCredits = localKiroCredits && (numberValue(pathValue(current, "balance.local_credit_missing_events")) > 0 || pathValue(current, "balance.local_credit_history_complete") === false);
  const accountBase = `/admin/${providerAdminRoot(props.provider)}-gateway/accounts/${encodeURIComponent(accountName)}`;
  const busy = pending !== null;

  const openOAuthManager = async () => {
    setOAuthOpenError(null);
    setOAuthOpening(true);
    try {
      await openOAuthManagerWindow(props.provider, accountName);
    } catch (error) {
      setOAuthOpenError(error instanceof Error ? error.message : "无法打开 OAuth 管理，请重试。");
    } finally { setOAuthOpening(false); }
  };

  const overview = (<>
      <AccountIdentity provider={props.provider} account={current} />
      {props.provider === "codex" ? <CodexCapacityDetail runtime={props.runtime} /> : null}
      {props.provider !== "kiro" && props.provider !== "opencode" ? (
        <section className="console-account-section">
          <div className="console-section-head">
            <h3>OAuth 登录</h3>
            <button type="button" className="ghost" disabled={oauthOpening} onClick={() => void openOAuthManager()}><ExternalLink size={14} />{oauthOpening ? "正在打开…" : "打开 OAuth 管理"}</button>
          </div>
          {oauthOpenError ? <InlineNotice tone="warning">{oauthOpenError}</InlineNotice> : null}
          {oauthError ? <InlineNotice tone="warning">{oauthError}</InlineNotice> : oauth ? (
            <KeyValueGrid items={[
              { label: "OAuth ID", value: text(oauth.id) },
              { label: "绑定状态", value: text(oauth.status) === "signed_out" ? "已绑定 · 已登出" : "已绑定" },
              { label: "提供商", value: text(oauth.provider) },
            ]} />
          ) : <p className="muted">{oauthLoading ? "正在读取 OAuth 绑定关系…" : "此账号尚无 OAuth 登记。"}</p>}
        </section>
      ) : null}
      {props.provider === "cursor" ? <CursorUpstreamSection account={current} /> : props.provider === "antigravity" ? <AntigravityUpstreamSection account={current} /> : null}
      <AccountUsageSection provider={props.provider} usage={usage} loading={usageLoading} error={usageError} onRefresh={() => void loadUsage()} />
      {props.provider === "codex" ? <CodexAccountQuota account={current} /> : null}
  </>);

  const codexSettings = (
          <form id={settingsFormId} className="console-account-section codex-settings" onSubmit={(event) => void saveCodex(event)}>
            <fieldset disabled={busy} className="codex-settings-fields">
            <div className="console-section-head" id="codex-scheduling"><div><h3>调度、代理与生图</h3><p>调整请求容量与代理，修改后统一保存。</p></div></div>
            <div className="console-form-grid account-config">
              <label className="console-form-field"><span>最大并发</span><input type="number" min="1" max="1024" value={codex.requestMax} placeholder="不限制" onChange={(event) => setCodex({ ...codex, requestMax: event.target.value })} /><small>同时处理的请求数；留空表示 ∞。</small></label>
              <label className="console-form-field"><span>RPM</span><input type="number" min="1" required value={codex.requestRpm} onChange={(event) => setCodex({ ...codex, requestRpm: event.target.value })} /><small>每分钟允许启动的请求数。</small></label>
              <label className="console-form-field"><span>最小起步间隔（ms）</span><input type="number" min="0" value={codex.requestMin} placeholder="不限制" onChange={(event) => setCodex({ ...codex, requestMin: event.target.value })} /><small>留空表示不设置额外间隔。</small></label>
              <label className="console-form-field"><span>路由权重档位</span><select value={codex.routeTier} onChange={(event) => setCodex({ ...codex, routeTier: event.target.value })}><option value="auto">Auto</option><option value="free">Free</option><option value="plus">Plus</option><option value="pro5x">Pro5x</option><option value="pro20x">Pro20x</option></select><small>用于账号候选排序和套餐权重。</small></label>
              <ProxySelect value={codex.proxy} proxies={props.proxies} onChange={(proxy) => setCodex({ ...codex, proxy })} />
              <label className="console-form-field"><span>生图并发</span><input type="number" min="1" max="1024" required value={codex.imageConcurrency} onChange={(event) => setCodex({ ...codex, imageConcurrency: event.target.value })} /><small>仅在账号生图开关启用时使用。</small></label>
            </div>
            <div className="console-toggle-grid">
              <label><input type="checkbox" checked={codex.fastEnabled} onChange={(event) => setCodex({ ...codex, fastEnabled: event.target.checked })} /><span><b>Codex Fast 模式</b><small>默认关闭。开启后本账号才接受 service_tier=fast/priority，用量按 2 倍计费；Key 侧同时需要开启。</small></span></label>
              <label><input type="checkbox" checked={codex.imageEnabled} onChange={(event) => setCodex({ ...codex, imageEnabled: event.target.checked })} /><span><b>Codex 生图</b><small>允许该账号进入图像生成候选池。</small></span></label>
              <label><input type="checkbox" checked={codex.autoResetEnabled} onChange={(event) => setCodex({ ...codex, autoResetEnabled: event.target.checked })} /><span><b>自动使用 Reset Credit</b><small>额度低于阈值时自动选择最早过期的可用 Credit。</small></span></label>
              <label className="threshold"><span><b>自动 Reset 阈值</b><small>剩余额度低于此百分比时触发。</small></span><input type="number" min="1" max="100" required value={codex.autoResetThreshold} onChange={(event) => setCodex({ ...codex, autoResetThreshold: event.target.value })} /><em>%</em></label>
              <label><input type="checkbox" checked={codex.environmentEnabled} onChange={(event) => {
                const environmentEnabled = event.target.checked;
                if (environmentEnabled && !codex.environmentCwd.trim()) {
                  const cwd = randomVirtualWorkspace();
                  setCodex({ ...codex, environmentEnabled, environmentCwd: cwd, environmentRoots: cwd });
                } else {
                  setCodex({ ...codex, environmentEnabled });
                }
              }} /><span><b>缺省环境注入</b><small>请求未携带原生 environment context 时使用。</small></span></label>
            </div>
            <div className="console-section-head" id="codex-sessions"><div><h3>会话容量</h3><p>设置会话分组目标，位置满时自动扩根。</p></div></div>
            <div className="console-form-grid account-config">
              <label className="console-form-field"><span>根会话软目标</span><input type="number" min="0" max="100000" required value={codex.maxRootSessions} onChange={(event) => setCodex({ ...codex, maxRootSessions: event.target.value })} /><small>默认软目标为 5，用于根池收缩；0 关闭分组。子线程优先时不会预先建立 5 个根。</small></label>
              <label className="console-form-field"><span>滚动窗口（秒）</span><input type="number" min="1" max="86400" required value={codex.sessionWindow} onChange={(event) => setCodex({ ...codex, sessionWindow: event.target.value })} /><small>按最近上游请求时间计算。</small></label>
              <label className="console-form-field"><span>每个根的挂载上限</span><input type="number" min="1" max="10000" required value={codex.maxChildren} onChange={(event) => setCodex({ ...codex, maxChildren: event.target.value })} /><small>网关派生的活跃子线程数量。</small></label>
            </div>
            <div className="console-form-grid account-config">
              <label className="console-form-field"><span>根轮换年龄（秒）</span><input type="number" min="1" max="604800" required value={codex.rotationSeconds} onChange={(event) => setCodex({ ...codex, rotationSeconds: event.target.value })} /><small>默认 7200 秒后可开始排空，另加最多 60 秒错峰；已有线程保持原身份。</small></label>
              <label className="console-form-field"><span>根轮换间隔（秒）</span><input type="number" min="1" max="86400" required value={codex.rotationGap} onChange={(event) => setCodex({ ...codex, rotationGap: event.target.value })} /><small>默认 300 秒，另加错峰；同账号各 Key 串行排空。</small></label>
            </div>
            <div className="console-toggle-grid"><label><input type="checkbox" checked={codex.subagentFallback} onChange={(event) => setCodex({ ...codex, subagentFallback: event.target.checked })} /><span><b>允许一级子线程挂载</b><small>只挂到同 Key 的根，位置满时自动扩根。</small></span></label>
              <label><input type="checkbox" checked={codex.fillSubagentsFirst} onChange={(event) => setCodex({ ...codex, fillSubagentsFirst: event.target.checked })} /><span><b>优先填充子线程（默认开启）</b><small>先利用已有根的空位；关闭后先建立目标数量的根。</small></span></label></div>
            <div className="console-section-head" id="codex-environment"><h3>默认 Codex 环境</h3><Pill tone={codex.environmentEnabled ? "success" : "neutral"}>{codex.environmentEnabled ? "启用" : "关闭"}</Pill></div>
            <InlineNotice tone="info">这里配置的是模型可见的虚拟环境。路径应保持中性，不要写账号名、邮箱或宿主机用户名；网关固定声明 external 权限，不会授予文件访问能力。</InlineNotice>
            <div className="console-form-grid account-config">
              <label className="console-form-field"><span>CWD</span><input disabled={!codex.environmentEnabled} required={codex.environmentEnabled} value={codex.environmentCwd} placeholder="/workspace/ws-..." onChange={(event) => setCodex({ ...codex, environmentCwd: event.target.value })} /><small>Codex 原生 &lt;cwd&gt;；建议使用随机虚拟路径。</small></label>
              <label className="console-form-field"><span>Workspace roots</span><textarea disabled={!codex.environmentEnabled} required={codex.environmentEnabled} rows={3} value={codex.environmentRoots} placeholder="每行一个绝对虚拟路径" onChange={(event) => setCodex({ ...codex, environmentRoots: event.target.value })} /><small>CWD 必须位于其中一个 root 内。</small></label>
              <label className="console-form-field"><span>Shell</span><input disabled={!codex.environmentEnabled} required={codex.environmentEnabled} value={codex.environmentShell} placeholder="bash" onChange={(event) => setCodex({ ...codex, environmentShell: event.target.value })} /><small>写入 Codex 原生 &lt;shell&gt;。</small></label>
              <label className="console-form-field"><span>IANA 时区</span><input disabled={!codex.environmentEnabled} required={codex.environmentEnabled} value={codex.environmentTimezone} placeholder="Asia/Singapore" onChange={(event) => setCodex({ ...codex, environmentTimezone: event.target.value })} /><small>每次请求据此生成 current_date。</small></label>
            </div>
            </fieldset>
          </form>
  );

  return (
    <div className={`console-account-editor ${props.provider === "codex" ? "codex-account-editor" : ""}`}>
      {props.provider === "codex" ? (
        <>
          <header className="codex-workspace-head">
            <div className="codex-workspace-navigation">
              {props.navigation ? <button type="button" className="ghost" disabled={busy} onClick={() => leaveWorkspace(props.navigation!.onBack)}><ArrowLeft size={15} />返回账号池</button> : null}
              {props.navigation ? <div className="codex-account-pager"><span>当前列表 {props.navigation.position} / {props.navigation.total}</span>
                <button type="button" className="ghost icon-btn" aria-label="上一个账号" title="上一个账号" disabled={busy || !props.navigation.onPrevious} onClick={() => leaveWorkspace(props.navigation!.onPrevious!)}><ChevronLeft size={16} /></button>
                <button type="button" className="ghost icon-btn" aria-label="下一个账号" title="下一个账号" disabled={busy || !props.navigation.onNext} onClick={() => leaveWorkspace(props.navigation!.onNext!)}><ChevronRight size={16} /></button>
              </div> : null}
            </div>
            <div className="codex-workspace-identity"><div><h1 tabIndex={-1}>{accountName}</h1><p>{text(current.email, "Codex 账号配置")}</p></div><Pill tone={statusDisabled ? "neutral" : "success"}>{statusDisabled ? "已停用" : text(current.status) === "active" ? "已启用" : text(current.status)}</Pill><Pill tone="info">{text(current.plan_type, "套餐未知")}</Pill></div>
            <nav aria-label="账号配置分区" className="codex-section-nav">
              <a href="#codex-scheduling">调度与代理</a><a href="#codex-sessions">会话容量</a><a href="#codex-environment">默认环境</a><a href="#codex-overview">额度与状态</a><a href="#codex-operations">账号操作</a>
            </nav>
          </header>
          {codexSettings}
          <details className="codex-overview" id="codex-overview"><summary><strong>额度、身份与用量</strong><span>查看限额、实时容量、OAuth 和历史用量</span></summary><div>{overview}</div></details>
        </>
      ) : overview}

      {props.provider === "codex" ? (
        <>


          <section className="console-account-section" id="codex-operations">
            <div className="console-section-head"><div><h3>账号操作</h3><p>{codexChanged ? "请先保存或撤销修改，再执行账号操作。" : "即时操作，执行后显示结果。"}</p></div></div>
            <div className="console-operation-grid">
              <button type="button" className="ghost" disabled={busy || codexChanged} onClick={() => void mutate("刷新 Token", `${accountBase}/refresh-auth`, "POST")}><RefreshCw size={15} />刷新 Token</button>
              <button type="button" className="ghost" disabled={busy || codexChanged} onClick={() => void mutate("刷新 Usage", `${accountBase}/refresh-usage`, "POST")}><Activity size={15} />刷新 Usage</button>
              <button type="button" className="ghost" disabled={busy || codexChanged} onClick={() => void mutate("同步账号", `${accountBase}/refresh`, "POST")}><RefreshCw size={15} />同步账号</button>
              <button type="button" className="ghost" disabled={busy || codexChanged} onClick={() => void mutate("测试 Models", `${accountBase}/probe-models`, "POST")}><ScanSearch size={15} />测试 Models</button>
              <button type="button" className="ghost" disabled={busy || codexChanged} onClick={() => void mutate("更换 Install ID", accountBase, "PATCH", { regenerate_installation_id: true })}><RotateCcw size={15} />更换 Install ID</button>
              <button type="button" className={boolValue(current.auto_refresh_enabled) ? "primary subtle" : "ghost"} disabled={busy || codexChanged} onClick={() => void mutate("切换 Token 自动刷新", accountBase, "PATCH", { auto_refresh_enabled: !boolValue(current.auto_refresh_enabled) }, { auto_refresh_enabled: !boolValue(current.auto_refresh_enabled) })}><RefreshCw size={15} />Token 自动刷新：{boolValue(current.auto_refresh_enabled) ? "开" : "关"}</button>
              <button type="button" className={boolValue(current.map_gpt53_codex_to_spark) ? "primary subtle" : "ghost"} disabled={busy || codexChanged} onClick={() => void mutate("切换 Spark 映射", accountBase, "PATCH", { map_gpt53_codex_to_spark: !boolValue(current.map_gpt53_codex_to_spark) }, { map_gpt53_codex_to_spark: !boolValue(current.map_gpt53_codex_to_spark) })}><Bot size={15} />Spark：{boolValue(current.map_gpt53_codex_to_spark) ? "开" : "关"}</button>
              <button type="button" className="ghost" disabled={busy || codexChanged || numberValue(current.rate_limit_reset_credits_available) <= 0} onClick={() => props.onOpenResetCredits?.(current)}><RotateCcw size={15} />使用 Reset Credit</button>
              <button type="button" className={statusDisabled ? "primary subtle" : "danger"} disabled={busy || codexChanged} onClick={() => void mutate(statusDisabled ? "启用账号" : "禁用账号", accountBase, "PATCH", { status: statusDisabled ? "active" : "disabled" }, { status: statusDisabled ? "active" : "disabled" })}><ShieldCheck size={15} />{statusDisabled ? "启用账号" : "禁用账号"}</button>
            </div>
          </section>
        </>
      ) : props.provider === "kiro" ? (
        <>
          <section className="console-account-section">
            <div className="console-section-head"><h3>Credits 与缓存</h3></div>
            <div className="console-quota-grid single">
              <div><span><b>{text(current.subscription_title, text(pathValue(current, "balance.subscription_title"), "Kiro"))}</b><strong>{incompleteKiroCredits ? "≤ " : ""}{formatCredit(pathValue(current, "balance.remaining"), incompleteKiroCredits ? "upper" : undefined)} / {numberValue(pathValue(current, "balance.usage_limit")).toFixed(2)}</strong></span><ProgressBar value={numberValue(pathValue(current, "balance.usage_limit")) > 0 ? (numberValue(pathValue(current, "balance.remaining")) / numberValue(pathValue(current, "balance.usage_limit"))) * 100 : 0} /></div>
            </div>
            <div className="console-inline-metrics"><span>当前用量 <strong>{incompleteKiroCredits ? "≥ " : ""}{formatCredit(pathValue(current, "balance.current_usage"), incompleteKiroCredits ? "lower" : undefined)}</strong></span><span>上游下次重置 <strong>{formatTime(pathValue(current, "balance.next_reset_at"))}</strong></span><span>缓存检查 <strong>{formatTime(pathValue(current, "cache.last_checked_at"))}</strong></span></div>
            {localKiroCredits && (
              <p className="console-muted">手动额度按网关累计积分扣减；上游报告已用 {numberValue(pathValue(current, "balance.upstream_current_usage")).toFixed(2)}。
                {numberValue(pathValue(current, "balance.local_credit_missing_events")) > 0 && ` 有 ${numberValue(pathValue(current, "balance.local_credit_missing_events"))} 条请求缺少积分计量，已用为已知消耗，剩余为上限。`}
                {pathValue(current, "balance.local_credit_history_complete") === false && " 历史积分尚未回填，已用为已知消耗，剩余为上限。"}
              </p>
            )}
          </section>

          <form className="console-account-section" onSubmit={(event) => void saveKiro(event)}>
            <div className="console-section-head"><h3>调度、余额策略与代理</h3></div>
            <div className="console-form-grid account-config">
              <label className="console-form-field"><span>最大并发</span><input type="number" min="1" max="1024" required value={kiro.requestMax} onChange={(event) => setKiro({ ...kiro, requestMax: event.target.value })} /><small>账号可同时处理的 Kiro 请求。</small></label>
              <label className="console-form-field"><span>RPM</span><input type="number" min="1" required value={kiro.requestRpm} onChange={(event) => setKiro({ ...kiro, requestRpm: event.target.value })} /><small>必须大于 0。</small></label>
              <label className="console-form-field"><span>最小起步间隔（ms）</span><input type="number" min="0" required value={kiro.requestMin} onChange={(event) => setKiro({ ...kiro, requestMin: event.target.value })} /><small>相邻请求启动之间的最短间隔。</small></label>
              <label className="console-form-field"><span>最低剩余 Credits</span><input type="number" min="0" step="0.0001" required value={kiro.creditFloor} onChange={(event) => setKiro({ ...kiro, creditFloor: event.target.value })} /><small>低于该值时停止路由；0 保持旧行为。</small></label>
              <label className="console-form-field"><span>手工 Usage 上限</span><input type="number" min="0" step="0.0001" value={kiro.manualUsageLimit} placeholder="使用上游额度" onChange={(event) => setKiro({ ...kiro, manualUsageLimit: event.target.value })} /><small>按网关累计积分扣减；留空恢复上游额度与用量。</small></label>
              <label className="console-form-field"><span>账号池策略</span><select value={kiro.poolStrategy} onChange={(event) => setKiro({ ...kiro, poolStrategy: event.target.value })}><option value="balanced">Balanced · 均衡健康与余额</option><option value="credit_first">Credit First · 优先消耗高余额账号</option></select><small>{kiro.poolStrategy === "credit_first" ? "优先使用剩余 Credits 更多的账号。" : "综合可用性、并发和余额选择账号。"}</small></label>
              <ProxySelect value={kiro.proxy} proxies={props.proxies} onChange={(proxy) => setKiro({ ...kiro, proxy })} />
            </div>
            <div className="console-form-actions"><button type="submit" className="primary" disabled={busy}><Save size={15} />{pending === "保存 Kiro 账号设置" ? "保存中…" : "保存账号设置"}</button></div>
          </form>


          <section className="console-account-section">
            <div className="console-section-head"><h3>账号操作</h3></div>
            <div className="console-probe-row"><label className="console-form-field"><span>模型探测</span><input value={kiro.probeModel} onChange={(event) => setKiro({ ...kiro, probeModel: event.target.value })} /></label><button type="button" className="ghost" disabled={busy || !kiro.probeModel.trim()} onClick={() => void mutate("模型探测", `${accountBase}/probe-model`, "POST", { model: kiro.probeModel.trim() })}><ScanSearch size={15} />执行探测</button></div>
            <div className="console-operation-grid">
              <button type="button" className="ghost" disabled={busy} onClick={() => void mutate("刷新余额", `${accountBase}/balance`, "POST")}><RefreshCw size={15} />刷新余额</button>
              <button type="button" className={statusDisabled ? "primary subtle" : "danger"} disabled={busy} onClick={() => void mutate(statusDisabled ? "启用账号" : "禁用账号", accountBase, "PATCH", { status: statusDisabled ? "active" : "disabled" }, { disabled: !statusDisabled })}><ShieldCheck size={15} />{statusDisabled ? "启用账号" : "禁用账号"}</button>
            </div>
          </section>
        </>
      ) : (
        <>
          <form className="console-account-section" onSubmit={(event) => void saveCursor(event)}>
            <div className="console-section-head"><h3>调度与代理</h3></div>
            <div className="console-form-grid account-config">
              <label className="console-form-field"><span>最大并发</span><input type="number" min="1" max="1024" value={cursor.requestMax} placeholder="不限制" onChange={(event) => setCursor({ ...cursor, requestMax: event.target.value })} /><small>账号可同时处理的请求数；留空表示不限制。</small></label>
              <label className="console-form-field"><span>RPM</span><input type="number" min="1" required value={cursor.requestRpm} onChange={(event) => setCursor({ ...cursor, requestRpm: event.target.value })} /><small>每分钟允许启动的请求数。</small></label>
              <label className="console-form-field"><span>最小起步间隔（ms）</span><input type="number" min="0" value={cursor.requestMin} placeholder="不限制" onChange={(event) => setCursor({ ...cursor, requestMin: event.target.value })} /><small>留空表示不设置额外间隔。</small></label>
              <ProxySelect value={cursor.proxy} proxies={props.proxies} onChange={(proxy) => setCursor({ ...cursor, proxy })} />
            </div>
            {cursor.grok ? <div className="console-toggle-grid">
              <label><input type="checkbox" checked={cursor.autoResetEnabled} onChange={(event) => setCursor({ ...cursor, autoResetEnabled: event.target.checked })} /><span><b>自动使用 Reset Credit</b><small>定期检查 Grok Build 周额度，优先使用最早过期的可用重置卡。</small></span></label>
              <label className="threshold"><span><b>自动 Reset 阈值</b><small>剩余额度低于此百分比时触发。</small></span><input type="number" min="1" max="100" required value={cursor.autoResetThreshold} onChange={(event) => setCursor({ ...cursor, autoResetThreshold: event.target.value })} /><em>%</em></label>
            </div> : null}
            <div className="console-form-actions"><button type="submit" className="primary" disabled={busy}><Save size={15} />{pending === `保存 ${props.provider === "antigravity" ? "Antigravity" : props.provider === "opencode" ? "OpenCode" : "Cursor/Grok"} 账号设置` ? "保存中…" : "保存账号设置"}</button></div>
          </form>

          {props.provider === "opencode" ? <form className="console-account-section" onSubmit={(event) => {
            event.preventDefault();
            if (!opencodeSecret.trim()) return;
            void mutate("更新 OpenCode 凭据", accountBase, "PATCH", { auth_json: { access_token: opencodeSecret.trim() } }).then((saved) => { if (saved) setOpencodeSecret(""); });
          }}>
            <div className="console-section-head"><h3>更新 personal key</h3></div>
            <label className="console-form-field"><span>新的 API key</span><input type="password" autoComplete="off" value={opencodeSecret} onChange={(event) => setOpencodeSecret(event.target.value)} /><small>保存后不会回显。</small></label>
            <div className="console-form-actions"><button className="primary" disabled={busy || !opencodeSecret.trim()} type="submit">更新凭据</button></div>
          </form> : null}

          <section className="console-account-section">
            <div className="console-section-head"><h3>账号操作</h3></div>
            <div className="console-operation-grid">
              {cursor.grok ? <button type="button" className="ghost" disabled={busy} onClick={() => props.onOpenResetCredits?.(current)}><RotateCcw size={15} />查看 / 使用 Reset Credit</button> : null}
              {props.provider !== "opencode" ? <button type="button" className="ghost" disabled={busy} onClick={() => void mutate("刷新上游信息", `${accountBase}/refresh-upstream`, "POST")}><RefreshCw size={15} />刷新上游信息</button> : null}
              <button type="button" className={statusDisabled ? "primary subtle" : "danger"} disabled={busy} onClick={() => void mutate(statusDisabled ? "启用账号" : "禁用账号", accountBase, "PATCH", { status: statusDisabled ? "active" : "disabled" }, { status: statusDisabled ? "active" : "disabled" })}><ShieldCheck size={15} />{statusDisabled ? "启用账号" : "禁用账号"}</button>
            </div>
          </section>
        </>
      )}

      {props.provider !== "codex" && error ? <ErrorNotice error={error} /> : null}
      {props.provider !== "codex" && success ? <InlineNotice tone={successTone}>{success}</InlineNotice> : null}
      {pending ? <div className="console-account-pending"><RefreshCw size={14} className="spin" />{pending}…</div> : null}
      {actionResult ? (
        <details className="console-usage-raw" open={props.provider !== "codex" || undefined}>
          <summary>最近一次操作结果</summary>
          <JsonInspector value={actionResult} title="完整操作结果" />
        </details>
      ) : null}
      <details className="console-usage-raw">
        <summary>完整账号服务端字段</summary>
        <JsonInspector value={current} title="完整账号记录（只读）" />
      </details>
      {props.provider === "codex" ? <div className="codex-savebar">
        <div className="codex-save-feedback" role={error ? "alert" : "status"} aria-live="polite">
          {busy ? <RefreshCw size={16} className="spin" /> : codexChanged ? <i /> : <Check size={16} />}
          <div><strong>{error ? "保存未完成" : busy ? `${pending}…` : codexChanged ? "有未保存的修改" : success ?? "所有修改已保存"}</strong><small>{error ?? (codexChanged ? "仅保存修改项，其他配置保持不变。" : "可返回列表，或继续切换其他账号。")}</small></div>
        </div>
        <div className="codex-save-actions">
          <button type="button" className="ghost" disabled={busy || !codexChanged} onClick={() => { setCodex(codexDraft(current)); setError(null); setSuccess(null); }}>撤销修改</button>
          {props.navigation ? <button type="submit" form={settingsFormId} data-after-save="return" className="ghost" disabled={busy || !codexChanged}>保存并返回</button> : null}
          <button type="submit" form={settingsFormId} className="primary" disabled={busy || !codexChanged}><Save size={15} />{busy ? "保存中…" : "保存修改"}</button>
        </div>
      </div> : null}
      <ConfirmDialog open={leaveAction !== null} title="放弃未保存的修改？" description="当前账号仍有未保存的配置。可以取消并保存，或放弃修改后继续。" confirmLabel="放弃修改并继续" onClose={() => setLeaveAction(null)} onConfirm={() => { const action = leaveAction; setLeaveAction(null); action?.(); }} />
    </div>
  );
}
