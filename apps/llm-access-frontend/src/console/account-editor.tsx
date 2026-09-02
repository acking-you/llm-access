import { Activity, Bot, RefreshCw, RotateCcw, Save, ScanSearch, ShieldCheck } from "lucide-react";
import { type FormEvent, useEffect, useState } from "react";
import { gatewayApi, providerAdminRoot, type InventoryProvider } from "./gateway-api";
import type { JsonObject, JsonValue } from "./model";
import {
  boolValue,
  compactNumber,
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
import { ErrorNotice, InlineNotice, JsonInspector, KeyValueGrid, Pill, ProgressBar } from "./components";

interface AccountEditorProps {
  provider: InventoryProvider;
  account: JsonObject;
  proxies: JsonObject[];
  onUpdated: (account: JsonObject) => void;
  onReload: () => Promise<void>;
  onOpenResetCredits?: (account: JsonObject) => void;
}

interface CodexDraft {
  requestMax: string;
  requestRpm: string;
  requestMin: string;
  routeTier: string;
  proxy: string;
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
  const environment = isObject(account.default_environment) ? account.default_environment : null;
  const workspaceRoots = environment && Array.isArray(environment.workspace_roots)
    ? environment.workspace_roots.filter((value): value is string => typeof value === "string")
    : [];
  return {
    requestMax: optionalNumberText(account.request_max_concurrency),
    requestRpm: optionalNumberText(account.request_rpm_limit),
    requestMin: optionalNumberText(account.request_min_start_interval_ms),
    routeTier: text(account.route_weight_tier, "auto"),
    proxy: proxyChoice(account),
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
    route_weight_tier: codex.routeTier,
    ...proxyPatch(codex.proxy),
    request_max_concurrency: requestMax,
    request_rpm_limit: requestRpm,
    request_min_start_interval_ms: requestMin,
    request_max_concurrency_unlimited: requestMax === null,
    request_min_start_interval_ms_unlimited: requestMin === null,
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
    </section>
  );
}

function formatUsd(value: unknown): string {
  return typeof value === "number" && Number.isFinite(value)
    ? `$${value.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 12 })}`
    : "未完整定价";
}

function AccountUsageSection(props: {
  usage: JsonObject;
  loading: boolean;
  error: string | null;
  onRefresh: () => void;
}) {
  const models = listAt(props.usage, "models");
  const uncached = numberValue(props.usage.input_uncached_tokens);
  const cached = numberValue(props.usage.input_cached_tokens);
  const output = numberValue(props.usage.output_tokens);
  const unpriced = numberValue(props.usage.unpriced_model_count);
  return (
    <section className="console-account-section console-account-usage">
      <div className="console-section-head">
        <div><h3>累计 Token 与美元成本</h3><small>独立持久化，不受 Usage 日志保留天数影响；金额按当前模型价格配置折算。</small></div>
        <button type="button" className="ghost" disabled={props.loading} onClick={props.onRefresh}><RefreshCw size={14} className={props.loading ? "spin" : undefined} />刷新</button>
      </div>
      {props.error ? <ErrorNotice error={props.error} /> : null}
      <div className="console-account-usage-summary">
        <span><small>输入 Token</small><strong>{compactNumber(uncached + cached)}</strong><em>{compactNumber(uncached)} 非缓存 + {compactNumber(cached)} 缓存</em></span>
        <span><small>输出 Token</small><strong>{compactNumber(output)}</strong><em>{compactNumber(props.usage.billable_tokens)} billable</em></span>
        <span><small>折算成本</small><strong>{formatUsd(props.usage.total_cost_usd)}</strong><em>{unpriced > 0 ? `${unpriced} 个模型未定价，已定价部分 ${formatUsd(pathValue(props.usage, "priced_cost_usd.total_usd"))}` : "有 Token 的模型均已定价"}</em></span>
        <span><small>Usage 缺失事件</small><strong>{compactNumber(props.usage.usage_missing_events)}</strong><em>最后使用 {formatTime(props.usage.last_used_at_ms)}</em></span>
      </div>
      <div className="console-table-wrap">
        <table className="console-table console-account-usage-table">
          <thead><tr><th>模型</th><th>非缓存输入</th><th>缓存输入</th><th>输出</th><th>当前价格（I / C / O）</th><th>成本</th></tr></thead>
          <tbody>
            {models.map((row) => {
              const priced = isObject(row.price);
              return (
                <tr key={text(row.model)}>
                  <td className="strong mono">{text(row.model)}</td>
                  <td className="tabular">{compactNumber(row.input_uncached_tokens)}</td>
                  <td className="tabular">{compactNumber(row.input_cached_tokens)}</td>
                  <td className="tabular">{compactNumber(row.output_tokens)}</td>
                  <td className="tabular small">{priced ? `$${numberValue(pathValue(row, "price.input_price_per_million_usd"))} / $${numberValue(pathValue(row, "price.cached_input_price_per_million_usd"))} / $${numberValue(pathValue(row, "price.output_price_per_million_usd"))}` : <Pill tone="warning">未定价</Pill>}</td>
                  <td className="tabular strong">{formatUsd(pathValue(row, "cost.total_usd"))}</td>
                </tr>
              );
            })}
            {!props.loading && models.length === 0 ? <tr><td colSpan={6}>尚无独立累计记录；上线后的新 Usage 会写入这里。</td></tr> : null}
          </tbody>
        </table>
      </div>
    </section>
  );
}

export function AccountEditor(props: AccountEditorProps) {
  const accountName = text(props.account.name);
  const [current, setCurrent] = useState(props.account);
  const [codex, setCodex] = useState(() => codexDraft(props.account));
  const [kiro, setKiro] = useState(() => kiroDraft(props.account));
  const [cursor, setCursor] = useState(() => cursorDraft(props.account));
  const [pending, setPending] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [success, setSuccess] = useState<string | null>(null);
  const [actionResult, setActionResult] = useState<JsonObject | null>(null);
  const [usage, setUsage] = useState<JsonObject>({});
  const [usageLoading, setUsageLoading] = useState(true);
  const [usageError, setUsageError] = useState<string | null>(null);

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
    try {
      const result = await gatewayApi.mutate(path, method, body);
      setActionResult(result);
      updateAccount(result, fallbackPatch);
      setSuccess(`${label}已完成。`);
      await props.onReload();
    } catch (mutationError) {
      setError(mutationError instanceof Error ? mutationError.message : String(mutationError));
    } finally {
      setPending(null);
    }
  };

  const saveCodex = async (event: FormEvent) => {
    event.preventDefault();
    try {
      const body = sparsePatch(codexMutationBody(codex), codexMutationBody(codexDraft(current)));
      if (isEmptyObject(body)) {
        setSuccess("没有修改任何字段，未向服务端提交。");
        return;
      }
      await mutate("保存 Codex 账号设置", `/admin/llm-gateway/accounts/${encodeURIComponent(accountName)}`, "PATCH", body, body);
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
      await mutate("保存 Cursor/Grok 账号设置", `/admin/cursor-gateway/accounts/${encodeURIComponent(accountName)}`, "PATCH", body, body);
    } catch (validationError) {
      setError(validationError instanceof Error ? validationError.message : String(validationError));
    }
  };

  const statusDisabled = props.provider === "kiro" ? boolValue(current.disabled) : text(current.status) === "disabled";
  const accountBase = `/admin/${providerAdminRoot(props.provider)}-gateway/accounts/${encodeURIComponent(accountName)}`;
  const busy = pending !== null;

  return (
    <div className="console-account-editor">
      <AccountIdentity provider={props.provider} account={current} />
      <AccountUsageSection usage={usage} loading={usageLoading} error={usageError} onRefresh={() => void loadUsage()} />

      {props.provider === "codex" ? (
        <>
          <section className="console-account-section">
            <div className="console-section-head"><h3>限额窗口</h3></div>
            <div className="console-quota-grid">
              <div><span><b>5H 主窗口</b><strong>{formatPercent(current.primary_remaining_percent)}</strong></span><ProgressBar value={numberValue(current.primary_remaining_percent)} /></div>
              <div><span><b>WEEK 次窗口</b><strong>{formatPercent(current.secondary_remaining_percent)}</strong></span><ProgressBar value={numberValue(current.secondary_remaining_percent)} tone="info" /></div>
            </div>
            <div className="console-inline-metrics">
              <span>Reset Credits <strong>{compactNumber(current.rate_limit_reset_credits_available)}</strong></span>
              <span>额度档位 <strong>{text(current.route_weight_tier, "auto")}</strong></span>
            </div>
          </section>

          <form className="console-account-section" onSubmit={(event) => void saveCodex(event)}>
            <div className="console-section-head"><h3>调度、代理与生图</h3></div>
            <div className="console-form-grid account-config">
              <label className="console-form-field"><span>最大并发</span><input type="number" min="1" max="1024" value={codex.requestMax} placeholder="不限制" onChange={(event) => setCodex({ ...codex, requestMax: event.target.value })} /><small>同时处理的请求数；留空表示 ∞。</small></label>
              <label className="console-form-field"><span>RPM</span><input type="number" min="1" required value={codex.requestRpm} onChange={(event) => setCodex({ ...codex, requestRpm: event.target.value })} /><small>每分钟允许启动的请求数。</small></label>
              <label className="console-form-field"><span>最小起步间隔（ms）</span><input type="number" min="0" value={codex.requestMin} placeholder="不限制" onChange={(event) => setCodex({ ...codex, requestMin: event.target.value })} /><small>留空表示不设置额外间隔。</small></label>
              <label className="console-form-field"><span>路由权重档位</span><select value={codex.routeTier} onChange={(event) => setCodex({ ...codex, routeTier: event.target.value })}><option value="auto">Auto</option><option value="free">Free</option><option value="plus">Plus</option><option value="pro5x">Pro5x</option><option value="pro20x">Pro20x</option></select><small>用于账号候选排序和套餐权重。</small></label>
              <ProxySelect value={codex.proxy} proxies={props.proxies} onChange={(proxy) => setCodex({ ...codex, proxy })} />
              <label className="console-form-field"><span>生图并发</span><input type="number" min="1" max="1024" required value={codex.imageConcurrency} onChange={(event) => setCodex({ ...codex, imageConcurrency: event.target.value })} /><small>仅在账号生图开关启用时使用。</small></label>
            </div>
            <div className="console-toggle-grid">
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
            <div className="console-section-head"><h3>默认 Codex 环境</h3><Pill tone={codex.environmentEnabled ? "success" : "neutral"}>{codex.environmentEnabled ? "启用" : "关闭"}</Pill></div>
            <InlineNotice tone="info">这里配置的是模型可见的虚拟环境。路径应保持中性，不要写账号名、邮箱或宿主机用户名；网关固定声明 external 权限，不会授予文件访问能力。</InlineNotice>
            <div className="console-form-grid account-config">
              <label className="console-form-field"><span>CWD</span><input disabled={!codex.environmentEnabled} required={codex.environmentEnabled} value={codex.environmentCwd} placeholder="/workspace/ws-..." onChange={(event) => setCodex({ ...codex, environmentCwd: event.target.value })} /><small>Codex 原生 &lt;cwd&gt;；建议使用随机虚拟路径。</small></label>
              <label className="console-form-field"><span>Workspace roots</span><textarea disabled={!codex.environmentEnabled} required={codex.environmentEnabled} rows={3} value={codex.environmentRoots} placeholder="每行一个绝对虚拟路径" onChange={(event) => setCodex({ ...codex, environmentRoots: event.target.value })} /><small>CWD 必须位于其中一个 root 内。</small></label>
              <label className="console-form-field"><span>Shell</span><input disabled={!codex.environmentEnabled} required={codex.environmentEnabled} value={codex.environmentShell} placeholder="bash" onChange={(event) => setCodex({ ...codex, environmentShell: event.target.value })} /><small>写入 Codex 原生 &lt;shell&gt;。</small></label>
              <label className="console-form-field"><span>IANA 时区</span><input disabled={!codex.environmentEnabled} required={codex.environmentEnabled} value={codex.environmentTimezone} placeholder="Asia/Singapore" onChange={(event) => setCodex({ ...codex, environmentTimezone: event.target.value })} /><small>每次请求据此生成 current_date。</small></label>
            </div>
            <div className="console-form-actions"><button type="submit" className="primary" disabled={busy}><Save size={15} />{pending === "保存 Codex 账号设置" ? "保存中…" : "保存账号设置"}</button></div>
          </form>

          <section className="console-account-section">
            <div className="console-section-head"><h3>账号操作</h3></div>
            <div className="console-operation-grid">
              <button type="button" className="ghost" disabled={busy} onClick={() => void mutate("刷新 Token", `${accountBase}/refresh-auth`, "POST")}><RefreshCw size={15} />刷新 Token</button>
              <button type="button" className="ghost" disabled={busy} onClick={() => void mutate("刷新 Usage", `${accountBase}/refresh-usage`, "POST")}><Activity size={15} />刷新 Usage</button>
              <button type="button" className="ghost" disabled={busy} onClick={() => void mutate("同步账号", `${accountBase}/refresh`, "POST")}><RefreshCw size={15} />同步账号</button>
              <button type="button" className="ghost" disabled={busy} onClick={() => void mutate("测试 Models", `${accountBase}/probe-models`, "POST")}><ScanSearch size={15} />测试 Models</button>
              <button type="button" className="ghost" disabled={busy} onClick={() => void mutate("更换 Install ID", accountBase, "PATCH", { regenerate_installation_id: true })}><RotateCcw size={15} />更换 Install ID</button>
              <button type="button" className={boolValue(current.auto_refresh_enabled) ? "primary subtle" : "ghost"} disabled={busy} onClick={() => void mutate("切换 Token 自动刷新", accountBase, "PATCH", { auto_refresh_enabled: !boolValue(current.auto_refresh_enabled) }, { auto_refresh_enabled: !boolValue(current.auto_refresh_enabled) })}><RefreshCw size={15} />Token 自动刷新：{boolValue(current.auto_refresh_enabled) ? "开" : "关"}</button>
              <button type="button" className={boolValue(current.map_gpt53_codex_to_spark) ? "primary subtle" : "ghost"} disabled={busy} onClick={() => void mutate("切换 Spark 映射", accountBase, "PATCH", { map_gpt53_codex_to_spark: !boolValue(current.map_gpt53_codex_to_spark) }, { map_gpt53_codex_to_spark: !boolValue(current.map_gpt53_codex_to_spark) })}><Bot size={15} />Spark：{boolValue(current.map_gpt53_codex_to_spark) ? "开" : "关"}</button>
              <button type="button" className="ghost" disabled={busy || numberValue(current.rate_limit_reset_credits_available) <= 0} onClick={() => props.onOpenResetCredits?.(current)}><RotateCcw size={15} />使用 Reset Credit</button>
              <button type="button" className={statusDisabled ? "primary subtle" : "danger"} disabled={busy} onClick={() => void mutate(statusDisabled ? "启用账号" : "禁用账号", accountBase, "PATCH", { status: statusDisabled ? "active" : "disabled" }, { status: statusDisabled ? "active" : "disabled" })}><ShieldCheck size={15} />{statusDisabled ? "启用账号" : "禁用账号"}</button>
            </div>
          </section>
        </>
      ) : props.provider === "kiro" ? (
        <>
          <section className="console-account-section">
            <div className="console-section-head"><h3>Credits 与缓存</h3></div>
            <div className="console-quota-grid single">
              <div><span><b>{text(current.subscription_title, text(pathValue(current, "balance.subscription_title"), "Kiro"))}</b><strong>{numberValue(pathValue(current, "balance.remaining")).toFixed(2)} / {numberValue(pathValue(current, "balance.usage_limit")).toFixed(2)}</strong></span><ProgressBar value={numberValue(pathValue(current, "balance.usage_limit")) > 0 ? (numberValue(pathValue(current, "balance.remaining")) / numberValue(pathValue(current, "balance.usage_limit"))) * 100 : 0} /></div>
            </div>
            <div className="console-inline-metrics"><span>当前用量 <strong>{numberValue(pathValue(current, "balance.current_usage")).toFixed(2)}</strong></span><span>下次重置 <strong>{formatTime(pathValue(current, "balance.next_reset_at"))}</strong></span><span>缓存检查 <strong>{formatTime(pathValue(current, "cache.last_checked_at"))}</strong></span></div>
          </section>

          <form className="console-account-section" onSubmit={(event) => void saveKiro(event)}>
            <div className="console-section-head"><h3>调度、余额策略与代理</h3></div>
            <div className="console-form-grid account-config">
              <label className="console-form-field"><span>最大并发</span><input type="number" min="1" max="1024" required value={kiro.requestMax} onChange={(event) => setKiro({ ...kiro, requestMax: event.target.value })} /><small>账号可同时处理的 Kiro 请求。</small></label>
              <label className="console-form-field"><span>RPM</span><input type="number" min="1" required value={kiro.requestRpm} onChange={(event) => setKiro({ ...kiro, requestRpm: event.target.value })} /><small>必须大于 0。</small></label>
              <label className="console-form-field"><span>最小起步间隔（ms）</span><input type="number" min="0" required value={kiro.requestMin} onChange={(event) => setKiro({ ...kiro, requestMin: event.target.value })} /><small>相邻请求启动之间的最短间隔。</small></label>
              <label className="console-form-field"><span>最低剩余 Credits</span><input type="number" min="0" step="0.0001" required value={kiro.creditFloor} onChange={(event) => setKiro({ ...kiro, creditFloor: event.target.value })} /><small>低于该值时停止路由；0 保持旧行为。</small></label>
              <label className="console-form-field"><span>手工 Usage 上限</span><input type="number" min="0" step="0.0001" value={kiro.manualUsageLimit} placeholder="使用上游额度" onChange={(event) => setKiro({ ...kiro, manualUsageLimit: event.target.value })} /><small>留空恢复上游 Usage Limit。</small></label>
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
            <div className="console-form-actions"><button type="submit" className="primary" disabled={busy}><Save size={15} />{pending === "保存 Cursor/Grok 账号设置" ? "保存中…" : "保存账号设置"}</button></div>
          </form>

          <section className="console-account-section">
            <div className="console-section-head"><h3>账号操作</h3></div>
            <div className="console-operation-grid">
              <button type="button" className={statusDisabled ? "primary subtle" : "danger"} disabled={busy} onClick={() => void mutate(statusDisabled ? "启用账号" : "禁用账号", accountBase, "PATCH", { status: statusDisabled ? "active" : "disabled" }, { status: statusDisabled ? "active" : "disabled" })}><ShieldCheck size={15} />{statusDisabled ? "启用账号" : "禁用账号"}</button>
            </div>
          </section>
        </>
      )}

      {error ? <ErrorNotice error={error} /> : null}
      {success ? <InlineNotice tone="success">{success}</InlineNotice> : null}
      {pending ? <div className="console-account-pending"><RefreshCw size={14} className="spin" />{pending}…</div> : null}
      {actionResult ? (
        <details className="console-usage-raw" open>
          <summary>最近一次操作结果</summary>
          <JsonInspector value={actionResult} title="完整操作结果" />
        </details>
      ) : null}
      <details className="console-usage-raw">
        <summary>完整账号服务端字段</summary>
        <JsonInspector value={current} title="完整账号记录（只读）" />
      </details>
    </div>
  );
}
