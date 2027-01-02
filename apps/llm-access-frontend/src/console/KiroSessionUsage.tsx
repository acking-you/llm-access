import { accountTimeline, catalogDiscovery, nativeCatalogDecision } from "./usage-chain";
import { UsageCatalog } from "./UsageCatalog";
import { CopyValue, KeyValueGrid } from "./components";
import { asArray, asObject, compactNumber, formatDuration, isObject, text, type JsonObject } from "./model";

const sources: Record<string, string> = {
  request_header: "请求头", metadata: "请求 metadata", legacy_metadata: "旧版客户端 metadata",
  exact_history: "完整历史匹配恢复", generated: "新建会话",
};
const decisions: Record<string, string> = {
  affinity_reused: "复用会话账号", warm_prefix_selected: "选择已有缓存的账号", account_fallback: "切换账号",
  new_binding: "建立账号绑定", no_available_account: "没有可用账号", session_queue_timeout: "会话排队超时", reservation_conflict: "绑定竞争",
};
const reasons: Record<string, string> = {
  session_pool_full: "会话位已满，跳过无法接收新会话的账号",
  rpm: "原账号已达 RPM 上限", concurrency: "原账号并发已满", catalog_unknown: "模型目录尚未核实",
  has_claude: "账号可用 Claude，已退出 Sol 池", model_missing: "目录未列出 Sol", model_restricted: "Sol 模型受限",
  no_credit: "余额不足或未确认",
  account_failed: "原账号请求失败", account_ineligible_for_model_or_group: "原账号不符合当前模型或账号组策略",
  account_rpm_exceeds_wait_budget: "账号 RPM 恢复时间超过等待上限",
  proxy_cooldown: "代理冷却中", account_cooldown_exceeds_wait_budget: "账号冷却超过等待上限",
  account_cooldown: "原账号上游限流冷却中，改选其他可用账号",
  affinity_busy_timeout: "原账号持续繁忙，等待已达上限",
};

export function AccountTimeline({ diagnostics }: { diagnostics: JsonObject }) {
  const rows = accountTimeline(diagnostics);
  const checks = catalogDiscovery(diagnostics);
  const choice = nativeCatalogDecision(diagnostics);
  const cooldown = asObject(diagnostics.kiro_model_cooldown);
  const skipped = asArray(cooldown.accounts);
  const selection = asObject(asObject(diagnostics.kiro_cache_routing).catalog_selection);
  const skippedCount = typeof cooldown.skipped_count === "number" ? cooldown.skipped_count : skipped.length;
  if (!choice && !rows.length && !checks.length && !skipped.length && !selection.candidates) return diagnostics.chain_synthetic
    ? <p className="console-muted">补录记录没有保留候选账号和能力检查结果。</p> : null;
  return <>
    {choice && <section className="usage-catalog usage-model-coverage" aria-label="Kiro 型号选择">
      <header>
        <strong>型号预查 · {choice.candidates} 个候选账号</strong>
        <a href="/console/kiro/claude-access">查看当前 Claude 权限 ↗</a>
      </header>
      {choice.substitute && <div className="usage-model-option is-alternative">
        <span>备选型号</span>
        <b className="mono">{choice.selected}</b>
        <strong>{choice.accounts} 个账号支持</strong>
      </div>}
      <div className="usage-model-option">
        <span>请求型号</span>
        <b className="mono" title={choice.checked === choice.requested ? undefined : "目录型号 " + choice.checked}>{choice.requested}</b>
        <strong>{choice.listed === null ? "未记录匹配数" : choice.listed ? choice.listed + " 个账号匹配" : "预查未匹配"}</strong>
        {choice.reasons && <span className="usage-model-breakdown">{choice.reasons}</span>}
      </div>
      <small>仅统计本次请求预查到的型号支持情况。实际调用还需通过调度和限额检查。</small>
    </section>}
    <UsageCatalog value={selection} title="本次选路目录" />
    {skipped.length > 0 && <details>
      <summary>{text(cooldown.model)} · 目录筛选跳过 {skippedCount} 个账号</summary>
      {typeof selection.cooldown === "number" && <p>初次筛选 · 未列出 {text(selection.not_listed)} · 授权受限 {text(selection.restricted)} · 运行时拒绝后冷却 3 分钟 {selection.cooldown}</p>}
      <p>这些账号未发起该模型的推理请求。{skippedCount > skipped.length && `仅列出前 ${skipped.length} 个。`}</p>
      <p className="mono">{skipped.join(" · ")}</p>
    </details>}
    {checks.length > 0 && <details>
      <summary>模型预查 · {text(asObject(diagnostics.kiro_catalog_discovery).model)} · {checks.length} 条检查</summary>
      <p>预查仅确认目录。实际推理见上游发送记录。</p>
      {checks.map((check, i) => <p key={i}>{check.account} · {check.capability}</p>)}
    </details>}
    {rows.length > 0 && <ol className="usage-account-history" aria-label="账号尝试与模型能力">
    {rows.map((row, index) => {
      const next = rows[index + 1];
      const move = next?.account && row.account && next.account !== row.account;
      return <li key={index}>
        <div><b className="mono">{row.account || decisions[row.decision] || "未选中账号"}</b>
          {row.account && <span className={row.listed ? "listed" : row.reason ? "warn" : ""}>{row.capability}</span>}
          {row.sendIds.length > 0 && <span>对应发送 {row.sendIds.map(id => "#" + id).join("、")}</span>}
          {row.code && <span>HTTP {row.code}</span>}
        </div>
        {row.model && <code>{row.model}</code>}
        {row.catalog && <small>模型目录 · {row.catalog}</small>}
        {row.affinity && <small>选路依据 · {reasons[row.affinity] ?? row.affinity}</small>}
        {(move || row.reason) && <small className="warn">{move ? "换号 · " : ""}{row.reason || (next?.affinity && reasons[next.affinity]) || "原因未记录"}</small>}
      </li>;
    })}
  </ol>}</>;
}

export function KiroSessionUsage({ diagnostics }: { diagnostics: JsonObject }) {
  const session = asObject(diagnostics.kiro_session);
  const routing = asObject(diagnostics.kiro_cache_routing);
  const load = asObject(routing.selected_rpm);
  const slots = asObject(routing.session_pool);
  const reason = text(routing.sol_exclusion, "") || text(routing.fallback_reason, "");
  const reasoning = asObject(diagnostics.kiro_reasoning);
  const wire = asObject("wire_fields" in reasoning ? reasoning.wire_fields : reasoning.native_fields);
  const wireEffort = wire.effort ?? asObject(wire.output_config).effort ?? asObject(wire.reasoning).effort;
  if (!Object.keys(session).length && !Object.keys(routing).length && !Object.keys(reasoning).length) return null;
  const attempts = asArray(routing.attempts).filter(isObject);
  const history = asObject(diagnostics.kiro_session_history);
  const lineage = asObject(diagnostics.kiro_session_lineage);
  const persistenceError = text(routing.persistence_error, text(session.persistence_error, text(lineage.error, text(history.error, ""))));
  return <section className="console-usage-section console-detail-section">
    <div className="console-section-head"><h3>Kiro 会话与缓存路由</h3></div>
    <KeyValueGrid items={[
      { label: "思维模式", value: text(reasoning.thinking_type) },
      { label: "策略应用后 effort", value: text(reasoning.policy_effort) },
      { label: "上游协议 effort", value: text(wireEffort, Object.keys(reasoning).length ? "未设置" : "未报告") },
      { label: "会话来源", value: sources[text(session.source, "")] ?? text(session.source) },
      { label: "标识字段", value: text(session.source_field) },
      { label: "父子会话", value: typeof session.is_branch === "boolean" ? session.is_branch ? "继承根会话账号" : "根会话" : "—" },
      { label: "路由策略", value: routing.policy === "cache_first" ? "优先复用缓存" : "—" },
      { label: "无亲和性调度", value: routing.cold_selection_policy === "least_loaded" ? "低负载优先" : routing.cold_selection_policy === "pool" ? "账号池策略" : "未报告" },
      { label: "所选账号并发（含本次占位）", value: typeof routing.selected_in_flight === "number" ? compactNumber(routing.selected_in_flight) : "未报告" },
      { label: "近 60 秒已发请求 / RPM 上限", value: typeof load.started === "number" ? `${load.started} / ${routing.selected_rpm_limit}` : "未报告" },
      { label: "尚未发送的 RPM 预留", value: typeof load.pending === "number" ? compactNumber(load.pending) : "未报告" },
      ...(typeof slots.limit === "number" ? [
        { label: "账号会话位", value: `${slots.occupied} / ${slots.limit} · ${slots.reused ? "复用" : "新占位"}` },
        { label: "执行中会话", value: attempts.at(-1)?.session_release === "after_response" ? `${slots.running} · 单次请求结束即释放` : `${slots.running} · 空闲 ${slots.idle_seconds} 秒释放` },
        { label: "满位跳过", value: `${slots.skipped_full} 个账号` },
      ] : routing.session_pool_full ? [{ label: "满位跳过", value: `${routing.session_pool_full} 个账号` }] : []),
      { label: "当前决定", value: decisions[text(routing.decision, "")] ?? text(routing.decision) },
      { label: "亲和命中", value: typeof routing.affinity_hit === "boolean" ? routing.affinity_hit ? "是" : "否" : "未报告" },
      { label: "原绑定账号", value: text(routing.previous_account) },
      { label: "选择账号", value: text(routing.selected_account) },
      { label: "换号原因", value: reasons[reason] ?? (reason || "无") },
      { label: "等待时间 / 上限", value: `${formatDuration(routing.wait_ms)} / ${formatDuration(routing.wait_budget_ms)}` },
      { label: "本地前缀命中估算", value: typeof routing.estimated_cached_tokens === "number" ? compactNumber(routing.estimated_cached_tokens) : "未报告" },
      { label: "绑定持久化", value: persistenceError ? `异常 · ${persistenceError}` : routing.persistent === true ? "共享存储" : routing.persistent === false ? "仅当前进程" : "未报告", tone: persistenceError ? "warning" : undefined },
      { label: "历史恢复记录", value: history.recoverable === false && history.recorded === true ? "历史存在歧义，未绑定会话" : history.recorded === true ? "已保存" : history.recorded === false ? "保存失败" : "未报告" },
    ]} />
    <div className="console-usage-detail-links">
      <span>会话指纹</span><CopyValue value={session.conversation_hash} label="会话指纹" />
      <span>根会话指纹</span><CopyValue value={session.root_hash} label="根会话指纹" />
    </div>
    <p className="console-muted">负载按当前服务进程内的上游账号身份共享，采样于本次路由占位之后、发送之前。会话指纹按 Key 隔离。前缀命中是按账号、模型计算的本地估算；实际缓存和积分以服务端返回的 Usage 为准。</p>
    {attempts.length > 1 ? <ol className="console-session-attempts">{attempts.map((attempt, index) => <li key={index}>
      {decisions[text(attempt.decision, "")] ?? text(attempt.decision)} · {text(attempt.selected_account)}
      {attempt.fallback_reason ? ` · ${reasons[text(attempt.sol_exclusion || attempt.fallback_reason)] ?? text(attempt.fallback_reason)}` : ""}
      {typeof asObject(attempt.session_pool).limit === "number" && ` · 会话 ${asObject(attempt.session_pool).occupied}/${asObject(attempt.session_pool).limit}`}
      {` · 等待 ${formatDuration(attempt.wait_ms)}`}
    </li>)}</ol> : null}
  </section>;
}
