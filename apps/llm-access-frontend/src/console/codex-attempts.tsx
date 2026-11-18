import { KeyValueGrid, Pill } from "./components";
import { formatBytes, formatDuration, formatTime, isObject, text, type JsonObject } from "./model";
import { codexDecisionLabels, codexPoolRejection, codexReasonLabels, codexUsageEvidence } from "./usage-codex";

export function CodexAttemptUsage({ diagnostics }: { diagnostics: JsonObject }) {
  const evidence = codexUsageEvidence(diagnostics);
  const rejection = codexPoolRejection(diagnostics);
  const persistence = isObject(diagnostics.codex_session_persistence) ? diagnostics.codex_session_persistence : {};
  const identityCache = isObject(persistence.identity_cache) ? persistence.identity_cache : {};
  if (!evidence.events.length && !Object.keys(persistence).length && !rejection) return null;
  return <section className="console-usage-section console-account-section">
    <div className="console-section-head"><h3>账号排队、流预检与重试</h3><Pill tone={evidence.stopReason ? "warning" : "info"}>{evidence.stopReason ? codexReasonLabels[evidence.stopReason] ?? evidence.stopReason : "请求过程"}</Pill></div>
    <KeyValueGrid items={[
      { label: "账号队列", value: evidence.queued ? `已排队 · 累计 ${formatDuration(evidence.waitMs)}` : "未记录排队" },
      { label: "输出前失败", value: `${evidence.precommitFailures} 次` },
      { label: "换号决策", value: `${evidence.failovers} 次` },
    ]} />
    {rejection ? <section aria-label="Codex 选号阻塞原因">
      <h4>本地选号未获得可用账号</h4>
      <p className="muted small">该状态来自网关选号。{diagnostics.codex_request_chain ? "整条请求的最终结果见上方请求链。" : ""}</p>
      {rejection.blockers.length ? <KeyValueGrid items={rejection.blockers.map((blocker) => ({ label: blocker.label, value: `${blocker.count} 次` }))} /> : <p className="muted small">此记录未包含具体阻塞原因计数。</p>}
      {rejection.earliestRetryMs !== null ? <p className="muted small">记录时最早可重查：{formatDuration(rejection.earliestRetryMs)} 后</p> : null}
      {rejection.blockers.length ? <p className="muted small">计数为选号时观察到的阻塞次数；同一路由可命中多个条件或被再次检查，不能相加作为账号总数。</p> : null}
    </section> : null}
    <ol className="console-capacity-timeline">{evidence.events.map((event, index) => <li key={index}>
      <strong>+{formatDuration(event.elapsed_ms)} · {text(event.account, "请求")} · {codexDecisionLabels[text(event.decision)] ?? text(event.decision)}</strong>
      {event.status != null ? <span>上游 / 准入状态 {text(event.status)}</span> : null}
      {event.reason ? <span>{codexReasonLabels[text(event.reason)] ?? text(event.reason)}</span> : null}
      {Array.isArray(event.reasons) ? <span>{event.reasons.map((reason) => codexReasonLabels[String(reason)] ?? String(reason)).join("、")}</span> : null}
      {Array.isArray(event.event_types) && event.event_types.length ? <span className="mono small">{event.event_types.join(" → ")}</span> : null}
      {event.wait_ms != null ? <span>此阶段耗时 {formatDuration(event.wait_ms)}</span> : null}
      {event.buffered_bytes != null ? <span>前置缓冲 {formatBytes(event.buffered_bytes)} · 上限 {text(event.event_limit)} 个事件 / {formatBytes(event.byte_limit)}</span> : null}
      {event.attempt != null ? <span>账号尝试 {text(event.attempt)} / {text(event.attempt_limit)}</span> : null}
      {event.depth != null ? <span>排队数 {text(event.depth)}{event.max_depth != null ? ` / ${text(event.max_depth)}` : ""}</span> : null}
      {event.remaining_budget_ms != null ? <span>剩余等待预算 {formatDuration(event.remaining_budget_ms)}</span> : null}
      {event.affinity_grace_ms != null ? <span>原账号等待宽限 {formatDuration(event.affinity_grace_ms)}</span> : null}
      {event.preferred_account ? <span>原亲和账号 {text(event.preferred_account)}{event.affinity_preserved === false ? " · 本次已换号" : ""}</span> : null}
    </li>)}</ol>
    {evidence.events.length >= 64 ? <p className="muted small">过程最多保留前 64 步；最终 HTTP 状态和错误以 Usage 结果为准。</p> : null}
    {Object.keys(persistence).length ? <details><summary>会话身份恢复与持久化</summary><KeyValueGrid items={[
      { label: "实例恢复时间", value: formatTime(persistence.restored_at_ms) },
      { label: "恢复绑定数", value: text(persistence.restored_bindings) },
      { label: "最近成功快照", value: persistence.last_saved_at_ms ? formatTime(persistence.last_saved_at_ms) : "本实例尚未写入快照" },
      { label: "快照绑定数", value: text(persistence.saved_bindings) },
      { label: "持久化状态", value: persistence.last_error ? codexReasonLabels[text(persistence.last_error)] ?? text(persistence.last_error) : "正常" },
    ]} />{Object.keys(identityCache).length ? <KeyValueGrid items={[
      { label: "UUID v7 映射", value: `${text(identityCache.entries)} / ${text(identityCache.max_entries)}` },
      { label: "会话映射空闲 TTL", value: `${text(identityCache.session_ttl_seconds)} 秒` },
      { label: "内容派生空闲 TTL", value: `${text(identityCache.derived_ttl_seconds)} 秒` },
      { label: "单请求引用上限", value: text(identityCache.max_request_references) },
    ]} /> : null}<p className="muted small">这是请求开始时的状态。每 30 秒保存 UUID 映射、身份绑定、响应归属与排空进度，异常退出可能丢失最近一次快照后的变化。</p></details> : null}
  </section>;
}
