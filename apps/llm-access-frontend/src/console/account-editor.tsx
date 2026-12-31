import { RefreshCw, Save, ScanSearch, ShieldCheck } from "lucide-react";
import { type FormEvent, useEffect, useState } from "react";
import { gatewayApi } from "./gateway-api";
import type { JsonObject, JsonValue, Tone } from "./model";
import {
  boolValue,
  compactNumber,
  formatCredit,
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
  provider: "kiro";
  account: JsonObject;
  proxies: JsonObject[];
  onUpdated: (account: JsonObject) => void;
  onReload: () => Promise<void>;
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

function optionalNumberText(value: JsonValue | undefined): string {
  return typeof value === "number" && Number.isFinite(value) ? String(value) : "";
}

function proxyChoice(account: JsonObject): string {
  const mode = text(account.proxy_mode, "inherit");
  const id = text(account.proxy_config_id, "");
  return mode === "fixed" && id ? `fixed:${id}` : mode === "none" || mode === "direct" ? "direct" : "inherit";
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

function AccountIdentity(props: { provider: "kiro"; account: JsonObject }) {
  const account = props.account;
  const items = [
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
  provider: "kiro";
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
        <div><h3>累计 Token 与美元成本</h3><small>独立持久化，不受 Usage 日志保留天数影响；金额按当前模型价格配置折算。</small></div>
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

export function AccountEditor(props: AccountEditorProps) {
  const accountName = text(props.account.name);
  const [current, setCurrent] = useState(props.account);
  const [kiro, setKiro] = useState(() => kiroDraft(props.account));
  const [pending, setPending] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [success, setSuccess] = useState<string | null>(null);
  const [successTone, setSuccessTone] = useState<Tone>("success");
  const [actionResult, setActionResult] = useState<JsonObject | null>(null);
  const [usage, setUsage] = useState<JsonObject>({});
  const [usageLoading, setUsageLoading] = useState(true);
  const [usageError, setUsageError] = useState<string | null>(null);

  useEffect(() => {
    setCurrent(props.account);
    setKiro(kiroDraft(props.account));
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
      if (path.endsWith("/probe-model")) {
        const confirmed = result.model_confirmed === true;
        setSuccessTone(confirmed ? "success" : "warning");
        setSuccess(confirmed ? "上游返回了正文，模型标识与请求一致。" : "上游返回了正文，但未确认实际模型。");
      } else {
        setSuccess(`${label}已完成。`);
      }
      await props.onReload();
      return true;
    } catch (mutationError) {
      setError(mutationError instanceof Error ? mutationError.message : String(mutationError));
      return false;
    } finally {
      setPending(null);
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

  const statusDisabled = props.provider === "kiro" ? boolValue(current.disabled) : text(current.status) === "disabled";
  const localKiroCredits = props.provider === "kiro" && typeof current.manual_usage_limit === "number" && typeof pathValue(current, "balance.local_credit_usage") === "number";
  const incompleteKiroCredits = localKiroCredits && (numberValue(pathValue(current, "balance.local_credit_missing_events")) > 0 || pathValue(current, "balance.local_credit_history_complete") === false);
  const accountBase = `/admin/${props.provider}-gateway/accounts/${encodeURIComponent(accountName)}`;
  const busy = pending !== null;

  const overview = (<>
      <AccountIdentity provider={props.provider} account={current} />
      <AccountUsageSection provider={props.provider} usage={usage} loading={usageLoading} error={usageError} onRefresh={() => void loadUsage()} />
  </>);


  return (
    <div className="console-account-editor">
      {overview}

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

      {error ? <ErrorNotice error={error} /> : null}
      {success ? <InlineNotice tone={successTone}>{success}</InlineNotice> : null}
      {pending ? <div className="console-account-pending"><RefreshCw size={14} className="spin" />{pending}…</div> : null}
      {actionResult ? (
        <details className="console-usage-raw" open={true}>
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
