import { useEffect, useState } from "react";
import { ExternalLink, ShieldCheck } from "lucide-react";
import { liftgateDecision } from "./liftgate";
import { sessionPriority } from "./live-usage";
import { UsageContextCompaction } from "./UsageContextCompaction";
import { UsageRefusal } from "./UsageRefusal";
import { UsageRecovery } from "./UsageRecovery";
import { familyLabel, sourceLabel } from "./model-families";
import { UsageProtocolTimeline } from "./UsageProtocolTimeline";
import { protocolName, protocolTarget } from "./usage-protocol";
import { gatewayApi } from "./gateway-api";
import { CopyValue, KeyValueGrid, Pill } from "./components";
import { AccountTimeline, KiroSessionUsage } from "./KiroSessionUsage";
import { UsageCatalog } from "./UsageCatalog";
import { asArray, asObject, formatDuration, text, type JsonObject } from "./model";
import { continuationUsage, withNativeUsage } from "./usage-recovery";
import { grokBalance, kiroHistorySkip, kiroSwitchPlan, kiroToolPolicy, loadRequestChain, requestChainAttempts, requestChainIds, requestChainOutcome, requestChainRole, usageDiagnostics, usageRequestedModel } from "./usage-chain";

function compactLabel(diagnostics: JsonObject) {
  const value = asObject(diagnostics.kiro_context_compaction);
  const tokens = (size: unknown) => Number(asObject(size).estimated_input_tokens).toLocaleString("en-US");
  return `${tokens(value.before)} → ${tokens(value.after)} tokens${value.outcome === "cannot_fit" ? " · 未发送" : ""}`;
}

function SolDecision({ diagnostics }: { diagnostics: JsonObject }) {
  const sol = asObject(diagnostics.sol_pool_fallback);
  if (sol.terminal !== true && sol.priority !== true) return null;
  const pool = asObject(sol.pool);
  const skipped: Record<string, string> = {
    no_ready_account: "当前没有空闲且符合条件的账号",
    sol_not_in_review_pool: "审核池未启用 Sol",
    reviewer_unavailable: "无法读取审核池",
    configuration_unavailable: "无法读取策略",
    admission_required: "未取得入口许可",
    pre_dispatch: "发送前检查未通过",
  };
  const validation = asObject(diagnostics.sol_validation);
  const sends = Array.isArray(diagnostics.protocol_attempts) ? diagnostics.protocol_attempts.map(asObject) : [];
  const retry = sends.findIndex(row => row.status_code === 400);
  const next = retry >= 0 && validation.alternate_requested === true ? sends[retry + 1] : undefined;
  const counts = typeof pool.ready === "number" ? "池内可用 " + pool.ready + " / " + text(pool.eligible) : "";
  return <section className="usage-liftgate-review" aria-label={sol.priority ? "Sol 会话优先" : "Sol 末级回退"}>
    <p><Pill tone={sol.skipped ? "warning" : "info"}>{sol.skipped ? "已跳过" : sol.priority ? "优先 Sol" : "Sol 末级"}</Pill>{" "}
      {text(sol.model)}{!sol.priority && ` · 前序 HTTP ${text(sol.previous_status)}`}</p>
    <p>{[counts, typeof diagnostics.sol_authorized_accounts === "number" && "本 Key 可选 " + diagnostics.sol_authorized_accounts,
      asObject(diagnostics.content_review).reused_for_attempt === true && "沿用本次审核结果",
      sol.skipped && (skipped[text(sol.skipped)] || "账号池不可用")].filter(Boolean).join(" · ")}</p>
    {typeof pool.restored === "number" && <p>候选 {text(pool.candidates)} · 保有 Claude {text(pool.has_claude)} · 繁忙或冷却 {text(pool.busy)} · 受限 {text(pool.restricted)} · 无此模型 {text(pool.no_model)}</p>}
    <UsageCatalog value={pool} title="Sol 池目录" />
    {validation.rejected_before_generation === true && <p>
      <Pill tone={next?.status_code === 200 ? "info" : "warning"}>输入校验拒绝 · HTTP 400</Pill>{" "}
      {next ? "已换号 · HTTP " + text(next.status_code) : "未发起第二次请求"}
      {" · "}{typeof validation.input_estimate === "number"
        ? `被拒请求的预估输入（${validation.input_estimate.toLocaleString("zh-CN")} Token）未计入用量`
        : "被拒请求的预估输入未计入用量"}
    </p>}
  </section>;
}

const switchReasons: Record<string, string> = {
  configured: "Key 指定", recommended: "上游建议", catalog_recommendation: "目录建议",
  same_family: "同系列可用模型", same_account_claude: "同账号 Claude",
};
const skipReasons: Record<string, string> = {
  already_tried: "已尝试", not_listed: "目录未列出", consent_required: "待授权", cooldown: "冷却中",
  disabled_or_remapped: "已禁用或重定向", prefer_claude: "优先同账号 Claude",
};
const switchResults: Record<string, string> = {
  succeeded: "成功", refused: "再次拒答", failed: "失败", retrying: "尝试中",
};

function ModelSwitches({ diagnostics }: { diagnostics: JsonObject }) {
  const plan = kiroSwitchPlan(diagnostics);
  const switches = asArray(plan.switches).map(asObject);
  if (!switches.length && plan.failure_stage !== "prepare") return null;
  return <section className="usage-liftgate-review lg-rc" aria-label="同账号模型切换">
    <strong>上游拒答 · 同账号换模型</strong>
    {switches.map((step, index) => {
      const reason = skipReasons[text(step.configured_skip)];
      const result = text(step.result);
      const rpm = asObject(step.local_rpm);
      const status = index === switches.length - 1 && result === "failed" && plan.failure_stage !== "prepare" ? plan.failure_status : null;
      const skipped = step.sent_upstream === false;
      const first = step.first_protocol_attempt;
      return <div key={index}>
        <div className="lg-rc-hop">
          <Pill tone={skipped ? "neutral" : result === "succeeded" ? "success" : "warning"}>
            {skipped ? "未发送" : switchResults[result] ?? "状态未知"}
          </Pill>
          <code>{text(step.from)}</code><code>→ {text(step.to)}</code>
        </div>
        <div className="lg-rc-note">
          {switchReasons[text(step.selection)] || "账号内回退"}
          {reason && <> · 指定模型{reason}</>}
          {step.sent_upstream === true && typeof first === "number" && <> · 上游请求 #{first}</>}
          {typeof rpm.observed === "number" && typeof rpm.limit === "number" &&
            <> · {skipped ? "本地 RPM 已满" : "后续重试触及本地 RPM 上限"} {rpm.observed}/{rpm.limit}</>}
          {typeof status === "number" && <> · HTTP {status}</>}
        </div>
      </div>;
    })}
    {plan.failure_stage === "prepare" && <p>下一次切换准备失败 · HTTP {text(plan.failure_status)} · 未发送推理请求</p>}
  </section>;
}

export function UsageModelDecision({ diagnostics, row, onOpenEvent }: {
  diagnostics: JsonObject; row: JsonObject; onOpenEvent: (id: string) => void;
}) {
  const handoff = liftgateDecision(diagnostics, row.error_message);
  const balance = grokBalance(diagnostics, row.status_code);
  const graph = asObject(diagnostics.fallback_graph);
  const mapping = handoff?.mapping;
  const tools = kiroToolPolicy(diagnostics);
  return <>
    <UsageRefusal diagnostics={diagnostics} />
    {tools && <section className="usage-catalog" aria-label="Kiro 主池工具策略">
      {tools.skipped ? <>
        <strong>工具不兼容 · 已跳过 Kiro 主池</strong>
        <p>{tools.reason}。本层未发起推理，未对账号记错。后续节点仍使用客户端的工具目录。</p>
      </> : <>
        <strong>Claude 主池 · 工具预处理</strong>
        <p>{[`声明 ${tools.declared} 个`, `内置 ${tools.builtin}`, `MCP 兼容映射 ${tools.mcp}`,
          tools.hosted > 0 && `托管搜索 ${tools.hosted}`, tools.excluded > 0 && `移除辅助项 ${tools.excluded}`,
          tools.history > 0 && `仅供历史引用 ${tools.history}`].filter(Boolean).join(" · ")}</p>
        {tools.summary && <p><strong>首段摘要暂存 {tools.summary.ms} ms</strong> · 上限 {tools.summary.limit} ms · {tools.summary.reason}</p>}
        {tools.committed && <p>已向客户端发送输出。为防止重复调用工具，本次未切换节点。</p>}
      </>}
    </section>}
    <ModelSwitches diagnostics={diagnostics} />
    {balance && <section className="usage-liftgate-review lg-rc" aria-label="Grok 账号余额">
      <div className="lg-rc-head"><Pill tone="warning">{balance.label}</Pill><span>{balance.detail}</span></div>
    </section>}
    {handoff && <section className="usage-liftgate-review lg-rc" aria-label="Liftgate 内容审核">
      <div className="lg-rc-head">
        {handoff.reused && <ShieldCheck size={15} aria-hidden="true" />}
        <Pill tone={handoff.allowed && !handoff.failed ? "success" : "warning"}>{handoff.label}</Pill>
        <span>{handoff.reused && handoff.allowed && !handoff.failed ? handoff.summary : handoff.detail}</span>
      </div>
      {handoff.priority && <div className="lg-rc-actions">
        <Pill tone="info">工具回传优先</Pill>
        <span>上轮发出后 {formatDuration(handoff.priority.age)} · 原会话 <code>{handoff.priority.session.slice(0, 8)}</code></span>
        {handoff.priority.usage !== row.id && <button type="button" className="ghost" onClick={() => onOpenEvent(handoff.priority!.usage)}>
          <ExternalLink size={13} />查看工具发起记录
        </button>}
      </div>}
      {handoff.metrics && <dl className="lg-rc-grid">
        {handoff.metrics.map(([label, value]) => <div key={label}><dt>{label}</dt><dd>{value}</dd></div>)}
      </dl>}
      {handoff.original && handoff.mapped && mapping && <div className="lg-rc-context">
        {handoff.allowed ? "准入模型" : "计划模型（未发送）"} · {familyLabel(text(mapping.family, ""))}
        {mapping.override ? " 自定义" : " 默认"} · <code>{handoff.original} → {handoff.mapped}</code>
        {" · " + sourceLabel(text(mapping.source, ""))}
      </div>}
      {handoff.rationale && <details><summary>查看审核理由</summary><p>{handoff.rationale}</p></details>}
      {handoff.reviewUsageId && handoff.reviewUsageId !== row.id &&
        <div className="lg-rc-actions">
          <button type="button" className="ghost" onClick={() => onOpenEvent(handoff.reviewUsageId)}>
            <ExternalLink size={13} aria-hidden="true" />
            {handoff.reused ? "查看原审核 Usage" : "查看内容审核 Usage"}
          </button>
        </div>}
    </section>}
    <SolDecision diagnostics={diagnostics} />
    <UsageRecovery diagnostics={diagnostics} onOpenEvent={onOpenEvent} />
    {typeof graph.mapped_family === "string" && <p>系列映射 · {familyLabel(graph.mapped_family)} · <code>
      {text(graph.requested_model)} → {text(graph.upstream_model)}</code></p>}
  </>;
}

export function UsageRequestChainDetail({ chain, event, onOpenEvent }: {
  chain: JsonObject; event: JsonObject; onOpenEvent: (id: string) => void;
}) {
  const [rows, setRows] = useState<JsonObject[]>([event]);
  const [loading, setLoading] = useState(false);
  const [missing, setMissing] = useState(false);
  const [revision, setRevision] = useState(0);
  const eventId = text(event.id, "");
  const ids = requestChainIds(chain);
  const signature = ids.join("|");
  useEffect(() => {
    const controller = new AbortController();
    let active = true;
    setLoading(true);
    setRows([event]);
    void loadRequestChain(chain, event, id => gatewayApi.usageDetail(id, controller.signal), () => active).then((found) => {
      if (!active) return;
      setRows(found);
      setMissing(!found.some(row => row.id === chain.request_usage_event_id));
    }).finally(() => { if (active) setLoading(false); });
    return () => { active = false; controller.abort(); };
  }, [signature, event, revision]);
  const owner = text(chain.request_usage_event_id, "");
  const previous = text(chain.previous_usage_event_id, "");
  const outcome = requestChainOutcome(rows);
  const complete = rows.find(row => requestChainAttempts(row) !== null);
  const original = rows.find(row => row.id === owner);
  const attempts = complete ? requestChainAttempts(complete)! : rows;
  const outcomeTone = loading ? "info" : outcome.tone;
  return <section className="console-usage-section" aria-label="完整请求与 fallback 链">
    <div className="console-fallback-heading"><h3>整条请求结果与 fallback 链</h3><button type="button" className="ghost" disabled={loading} onClick={() => setRevision(value => value + 1)}>{loading ? "正在读取链路…" : "刷新链路"}</button></div>
    <div className={`console-chain-outcome tone-${outcomeTone}`} role="status">
      <Pill tone={outcomeTone}>{loading ? "正在确认整条请求结果" : outcome.label}</Pill>
      {!loading ? <p>{outcome.description}</p> : null}
      {!loading && outcome.eventId && outcome.eventId !== eventId ? <button type="button" className="ghost" onClick={() => onOpenEvent(outcome.eventId!)}>查看最终结果 Usage</button> : null}
    </div>
    <p className="console-muted">{complete ? "每条 Usage 记录一整次请求，状态为最终结果。各次 fallback 尝试保留在下方，不重复计算请求数或错误数。" : "历史 Usage 按尝试分别记录；下方汇总已读取的链路结果。未执行或尚未同步的记录不会被当作失败。"}</p>
    <KeyValueGrid items={[{ label: "客户端入口协议", value: protocolName(usageDiagnostics(original ?? event).client_protocol) || "未记录" }, { label: "用户原始请求模型", value: original ? usageRequestedModel(original) || "未记录" : "尚未读取原始 Usage" }, { label: "请求链 ID", value: text(chain.chain_id) }, { label: "原始 Usage ID", value: owner }]} />
    <div className="console-fallback-event-links">
      {owner && owner !== eventId ? <button type="button" className="ghost" onClick={() => onOpenEvent(owner)}>查看原始 Usage</button> : owner ? <Pill tone="info">原始请求 · 当前记录</Pill> : null}
      {previous && !complete ? <button type="button" className="ghost" onClick={() => onOpenEvent(previous)}>查看上一次尝试</button> : null}
    </div>
    {missing ? <p className="console-muted">首条记录暂不可读取，可能尚未同步或已过保留期；完整请求 Usage ID 已保留。</p> : null}
    <ol className="console-fallback-route-list">
      {attempts.map((row, index) => {
        const diagnostics = withNativeUsage(usageDiagnostics(row), event.liftgate_usage);
        const handoff = liftgateDecision(diagnostics, row.error_message);
        const balance = grokBalance(diagnostics, row.status_code);
        const localSkip = kiroHistorySkip(diagnostics) || kiroToolPolicy(diagnostics)?.skipped;
        const skipped = localSkip || balance?.skipped;
        const fallback = asObject(diagnostics.moderation_fallback);
        const trace = asObject(fallback.trace);
        const target = text(fallback.target_provider, "");
        const priority = sessionPriority(diagnostics.session_priority);
        const role = handoff?.priority ? "工具回传 · 优先 Liftgate" : priority?.promoted ? priority.label : asObject(diagnostics.sol_pool_fallback).terminal === true ? "末级回退" : target ? `回退目标 · ${target}` : protocolTarget(diagnostics) || requestChainRole(row);
        const usageRow = event.liftgate_usage ? { ...row, liftgate_usage: event.liftgate_usage } : row;
        const counts = continuationUsage(usageRow, diagnostics) || (target === "liftgate-claude-code" && continuationUsage({ ...usageRow, id: eventId }, diagnostics));
        const reportedInput = [row.input_uncached_tokens, row.input_cached_tokens]
          .filter((n): n is number => typeof n === "number" && Number.isSafeInteger(n) && n >= 0);
        const input = reportedInput.length ? reportedInput.reduce((sum, n) => sum + n, 0) : "—";
        const providerId = text(trace.cursor_usage_event_id, text(fallback.cursor_usage_event_id, ""));
        const code = Number(row.status_code ?? 0);
        const stepClass = skipped && !row.downstream_disconnect ? "skipped" : code >= 200 && code < 300 && !row.error_message && row.stream_completed_cleanly !== false && !row.downstream_disconnect ? "success" : row.downstream_disconnect ? "disconnect" : code >= 400 || row.error_message ? "failure" : "";
        return <li key={text(row.id)} className={`console-fallback-route-step ${stepClass}`}>
          <div className="console-fallback-route-marker">{index + 1}</div>
          <div className="console-fallback-route-body">
            <header>
              <strong>{role || (asObject(diagnostics.fallback_graph).node_name ? text(asObject(diagnostics.fallback_graph).node_name) : asObject(diagnostics.kiro_key_route).mode === "model_chain" ? "模型链尝试" : row.provider_type === "kiro" || diagnostics.kiro_key_route ? "Kiro 账号池" : "账号池")}{!localSkip && <> · <span className="mono">{text(row.mapped_model, text(row.model))}</span></>}</strong>
              <Pill tone={stepClass === "success" ? "success" : stepClass === "disconnect" ? "danger" : stepClass === "failure" ? "warning" : "neutral"}>{localSkip ? "网关跳过 · HTTP " : balance?.skipped ? "已跳过 · HTTP " : handoff?.limited ? "未发送 · " : "本次 HTTP "}{text(row.status_code)}</Pill>
            </header>
            <UsageModelDecision diagnostics={diagnostics} row={row} onOpenEvent={onOpenEvent} />
            <AccountTimeline diagnostics={diagnostics} />
            {!skipped && !handoff?.limited && !asObject(diagnostics.sol_pool_fallback).skipped && <UsageProtocolTimeline diagnostics={diagnostics} showMissing />}
            {localSkip && row.error_message ? <details>
              <summary>网关错误记录</summary><p>{text(row.error_message, "")}</p>
            </details> : !balance && row.error_message ? <p>{text(row.error_message, "")}</p> : null}
            {!complete ? <><CopyValue value={row.id} label="Usage ID" /><button type="button" className="ghost" onClick={() => onOpenEvent(text(row.id))}>查看此次 Usage</button></> : localSkip ? null : <span className="console-muted mono">账号：{text(row.account_name)} · {counts ? counts.label : <>输入：{input} · 输出：{text(row.output_tokens)}</>}</span>}
            {providerId && providerId !== eventId ? <button type="button" className="ghost" onClick={() => onOpenEvent(providerId)}>{balance?.skipped ? "查看账号跳过记录" : "查看实际 Provider 调用"}</button> : null}
            {asObject(diagnostics.kiro_context_compaction).sol_short_context ? <details>
              <summary>Sol 输入预算 · {compactLabel(diagnostics)}</summary>
              <UsageContextCompaction value={asObject(diagnostics.kiro_context_compaction)} />
            </details> : null}
            {diagnostics.kiro_session || diagnostics.kiro_cache_routing ? <details>
              <summary>此次会话与缓存路由</summary>
              <KiroSessionUsage diagnostics={diagnostics} />
            </details> : null}
          </div>
        </li>;
      })}
    </ol>
  </section>;
}
