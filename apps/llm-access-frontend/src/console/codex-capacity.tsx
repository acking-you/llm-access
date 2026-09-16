import { codexReasonLabels } from "./usage-codex";
import { useEffect, useState } from "react";
import { gatewayApi } from "./gateway-api";
import { KeyValueGrid, Pill, ProgressBar } from "./components";
import { boolValue, formatDuration, formatTime, isObject, listAt, numberValue, text, type JsonObject } from "./model";

const object = (value: unknown): JsonObject => isObject(value) ? value : {};

export function useCodexAccountRuntime(enabled: boolean, names: string[]) {
  const [snapshot, setSnapshot] = useState<JsonObject>({});
  const [error, setError] = useState("");
  const namesKey = JSON.stringify([...new Set(names)].sort());
  useEffect(() => {
    if (!enabled || namesKey === "[]") return;
    const controller = new AbortController();
    let pending = false;
    const refresh = async () => {
      if (pending || document.hidden || controller.signal.aborted) return;
      pending = true;
      try {
        const next = await gatewayApi.request<JsonObject>("/admin/llm-gateway/accounts/runtime", {
          method: "POST", body: JSON.stringify({ account_names: JSON.parse(namesKey) }), signal: controller.signal,
        }, { trackRoute: false });
        if (!controller.signal.aborted) { setSnapshot(next); setError(""); }
      } catch (error) {
        if (!controller.signal.aborted) setError(error instanceof Error ? error.message : String(error));
      } finally { pending = false; }
    };
    void refresh();
    const timer = window.setInterval(() => void refresh(), 5000);
    const onVisible = () => void refresh();
    document.addEventListener("visibilitychange", onVisible);
    return () => { controller.abort(); window.clearInterval(timer); document.removeEventListener("visibilitychange", onVisible); };
  }, [enabled, namesKey]);
  const accounts = Object.fromEntries(listAt(snapshot, "accounts").map((account) => [text(account.name), account]));
  return { accounts, generatedAt: snapshot.generated_at, instanceId: text(snapshot.instance_id, ""), uptimeMs: snapshot.uptime_ms, error };
}

export function CodexCapacityCell({ runtime }: { runtime?: JsonObject }) {
  if (!runtime) return <span className="muted">等待实时状态</span>;
  const rpm = object(runtime.rpm), concurrency = object(runtime.concurrency), sessions = object(runtime.sessions), policy = object(runtime.session_capacity);
  return <div className="console-capacity-cell">
    <span>RPM <b>{text(rpm.observed)} / {text(rpm.limit)}</b></span>
    <span>并发 <b>{text(concurrency.in_flight)} / {text(concurrency.limit, "∞")}</b></span>
    <span>根会话 <b>{numberValue(policy.max_root_sessions) ? `${text(sessions.roots_used)} / ${text(policy.max_root_sessions)}` : "分组关闭"}</b> · 挂载 {text(sessions.mounted_sessions, "0")} · 剩余 {text(sessions.subagent_slots_remaining, "0")}</span>
    {numberValue(runtime.cooldown_ms) > 0 ? <Pill tone="warning">冷却 {formatDuration(runtime.cooldown_ms)}</Pill> : null}
  </div>;
}

export function CodexCapacityDetail({ runtime }: { runtime?: JsonObject }) {
  if (!runtime) return <p className="muted">正在读取调度器实时容量…</p>;
  const rpm = object(runtime.rpm), concurrency = object(runtime.concurrency), sessions = object(runtime.sessions), policy = object(runtime.session_capacity);
  const enabled = numberValue(policy.max_root_sessions) > 0;
  return <section className="console-account-section">
    <div className="console-section-head"><h3>实时调度容量</h3><Pill tone="info">每 5 秒更新</Pill></div>
    <div className="console-quota-grid">
      <div><span><b>RPM · 滚动 60 秒</b><strong>{text(rpm.observed)} / {text(rpm.limit)}</strong></span><ProgressBar value={numberValue(rpm.observed) / Math.max(1, numberValue(rpm.limit)) * 100} /></div>
      <div><span><b>根会话软目标 · 滚动 {text(policy.window_seconds)} 秒</b><strong>{enabled ? `${text(sessions.roots_used)} / ${text(policy.max_root_sessions)}` : "分组关闭"}</strong></span><ProgressBar value={enabled ? numberValue(sessions.roots_used) / numberValue(policy.max_root_sessions) * 100 : 0} /></div>
    </div>
    <KeyValueGrid items={[
      { label: "占用并发", value: `${text(concurrency.in_flight)} / ${text(concurrency.limit, "∞")}` },
      { label: "根会话预占", value: text(sessions.roots_reserved) },
      { label: "挂载会话", value: text(sessions.mounted_sessions) },
      { label: "接收新挂载的根 / 排空根", value: `${text(sessions.accepting_roots)} / ${text(sessions.draining_roots)}` },
      { label: "空闲子线程位置", value: text(sessions.subagent_slots_remaining) },
      { label: "原生子线程", value: text(sessions.native_subagent_threads) },
      { label: "窗口内新挂载", value: `${text(sessions.new_children_in_window)}` },
      { label: "每根挂载上限", value: text(policy.max_children_per_root) },
      { label: "子线程挂载", value: boolValue(policy.subagent_fallback_enabled) && enabled ? "启用" : "关闭" },
      { label: "RPM 等待", value: formatDuration(rpm.retry_after_ms) },
      { label: "起步间隔等待", value: formatDuration(runtime.pacing_wait_ms) },
      { label: "账号冷却", value: formatDuration(runtime.cooldown_ms) },
      { label: "最近根窗口到期", value: formatDuration(sessions.next_root_expiry_ms) },
    ]} />
    <p className="muted small">这是当前服务进程的容量与会话打包状态，包含预占；会话身份与排空进度从持久化快照恢复，并发和 RPM 重启后重新计数。同一上游账号的别名共用容量，并按较严格设置执行。子线程请求也会延长所属根的活跃窗口。</p>
  </section>;
}

const decisionLabels: Record<string, string> = { draining_root: "根开始排空", internal_review: "内部审查会话", identity_projection: "身份转换", retry_account: "尝试其他账号", skip: "跳过账号", reject: "容量拒绝", reuse: "复用会话", new_root: "新建根会话", expanded_root: "扩容根会话", native_subagent: "原生子线程", subagent_fallback: "子线程挂载", websocket_reuse: "连接内复用" };
const reasonLabels: Record<string, string> = { route_hydration: "账号路由加载失败", account_auth: "账号认证准备失败", account_auth_refresh: "账号认证刷新失败", upstream_client: "上游连接准备失败", websocket_upstream_handshake: "WebSocket 握手失败", websocket_send_failed: "WebSocket 首帧发送失败", upstream_transport: "上游传输失败", upstream_auth: "上游认证失败", retryable: "上游可重试错误", server_overloaded: "上游过载", stream: "输出前流失败", codex_admission_timeout: "账号排队超时", codex_admission_queue_full: "账号等待队列已满", codex_no_eligible_account: "没有可选账号", session_continuation_unbound: "续接缺少原账号绑定，需提供完整历史", session_continuation_account_unavailable: "续接所属账号当前不可用", account_pacing_limit: "账号发送间隔未到", account_rpm_limit: "RPM 已满", account_rpm_limit_exceeded: "RPM 已满" };
const phaseLabels: Record<string, string> = { session_binding: "会话身份绑定", route_preflight: "请求发送前", upstream_precommit: "尚未向客户端输出", normal: "普通选号", subagent_first: "优先挂载子线程", subagent_fallback: "子线程挂载" };

export function CodexSessionUsage({ diagnostics }: { diagnostics: JsonObject }) {
  const events = listAt(diagnostics, "codex_session_events");
  const retries = listAt(diagnostics, "codex_retry_events");
  const routeResolve = object(diagnostics.codex_route_resolve);
  const projection = object(diagnostics.codex_identity_projection);
  const admission = object(diagnostics.codex_admission);
  const rpmExempt = boolValue(diagnostics.codex_rpm_exempt, boolValue(object(diagnostics.codex_account_capacity).rpm_exempt));
  const capacity = object(diagnostics.codex_account_capacity), rpm = object(capacity.rpm), sessions = object(capacity.sessions), policy = object(capacity.session_capacity);
  if (!events.length && !Object.keys(capacity).length && !Object.keys(admission).length) return null;
  const selected = object(diagnostics.codex_session_capacity), assignment = object(selected.assignment);
  const rejected = events[events.length - 1]?.decision === "reject" || !!admission.error_code;
  return <section className="console-account-section">
    <div className="console-section-head"><h3>会话容量与身份转换</h3><Pill tone={rejected ? "danger" : boolValue(assignment.synthetic_subagent) ? "warning" : "info"}>{rejected ? "容量拒绝" : decisionLabels[text(selected.decision)] ?? "准入决策"}</Pill></div>
    <p className="muted small">{policy.fill_subagents_first === true ? "优先使用同 Key 根的空闲子线程位置，位置满时扩根。" : policy.fill_subagents_first === false ? "先建立目标数量的根，再使用子线程位置。" : "此历史请求未记录分配模式。"}已有会话保持原身份；排空根不接收新挂载。</p>
    {routeResolve.candidate_count !== undefined ? <p className="muted small">本 Key 路由范围内候选账号：{text(routeResolve.candidate_count)}。亲和优先使用原账号；容量不足或上游可重试失败时，在允许的候选范围内换号。</p> : null}
    {Object.keys(capacity).length ? <KeyValueGrid items={[
      { label: rpmExempt ? "账号 RPM（本请求豁免，不占用）" : "请求开始时 RPM（含本次预占）", value: `${text(rpm.observed)} / ${text(rpm.limit)}` },
      { label: "请求开始时根占用", value: numberValue(policy.max_root_sessions) ? `${text(sessions.roots_used)} / ${text(policy.max_root_sessions)}` : "分组关闭" },
      { label: "滚动窗口", value: `${text(policy.window_seconds)} 秒` },
      { label: "活跃挂载", value: text(sessions.mounted_sessions, "未启用") },
      { label: "接收新挂载的根 / 排空根", value: `${text(sessions.accepting_roots)} / ${text(sessions.draining_roots)}` },
    ]} /> : null}
    {Object.keys(admission).length ? <p className="muted small">账号准入：{boolValue(admission.queued) ? "已排队" : "直接选号"} · 等待 {formatDuration(admission.wait_ms)}{(admission.error_code || admission.outcome) ? ` · ${reasonLabels[text(admission.error_code)] ?? text(admission.outcome)}` : ""}</p> : null}
    <ol className="console-capacity-timeline">{events.map((event, index) => {
      const capacity = object(event.capacity), rpm = object(event.rpm), limits = object(event.limits), reason = text(event.reason, text(capacity.reason, ""));
      const rootLimit = capacity.root_limit ?? limits.max_root_sessions;
      const retryMs = capacity.retry_after_ms ?? rpm.retry_after_ms;
      const needsHistory = reason === "session_continuation_unbound";
      // Render recorded phases only: historical events may not include one.
      const phase = text(event.phase, event.decision === "subagent_fallback" ? event.decision : "");
      const identityFields = listAt(event, "fields");
      return <li key={index}><strong>{text(event.account, "请求")} · {decisionLabels[text(event.decision)] ?? text(event.decision)}</strong>
        {phase ? <Pill tone={phase === "subagent_fallback" ? "warning" : "neutral"}>{phaseLabels[phase] ?? phase}</Pill> : null}
        {boolValue(event.rpm_exempt) ? <Pill tone="info">RPM 豁免</Pill> : null}
        {boolValue(event.turn_state_dropped) ? <span>已移除原账号的 Turn State，避免粘回原路由</span> : null}
        {boolValue(event.account_changed) ? <span>换号：{text(event.previous_account)} → {text(event.account)}</span> : null}
        {event.status !== undefined && event.status !== null ? <span>HTTP {text(event.status)}</span> : null}
        {reason ? <span>{reasonLabels[reason] ?? codexReasonLabels[reason] ?? reason}</span> : null}
        {isObject(event.rotation) ? <span>根 {text(event.rotation.session_id)} · {codexReasonLabels[text(event.rotation.reason)] ?? text(event.rotation.reason)} · 年龄 {formatDuration(event.rotation.age_ms)}；已有线程继续使用原身份</span> : null}
        {rpm.limit !== undefined ? <span>RPM {text(rpm.observed)} / {text(rpm.limit)}</span> : null}
        {!reason.startsWith("account_rpm_limit") && capacity.roots_used !== undefined && numberValue(rootLimit) > 0 ? <span>根会话 {text(capacity.roots_used)} · 软目标 {text(rootLimit)}</span> : null}
        {capacity.mounted_sessions !== undefined ? <span>挂载 {text(capacity.mounted_sessions)}</span> : null}
        {capacity.new_children_in_window !== undefined ? <span>窗口内新挂载 {text(capacity.new_children_in_window)}</span> : null}
        {!needsHistory && numberValue(retryMs) > 0 ? <span>建议等待 {formatDuration(retryMs)}</span> : null}
        {identityFields.length ? <details><summary>查看身份字段转换（{identityFields.length}）</summary><KeyValueGrid items={identityFields.map((field) => ({ label: text(field.field), value: <span className="mono small">{text(field.client)} → {text(field.upstream)}</span> }))} /><p className="muted small">Installation：{text(event.installation_id)}。响应中的身份字段还原为客户端值。</p></details> : null}
      </li>;
    })}</ol>
    {retries.length ? <details><summary>同账号重试记录（{retries.length}）</summary><ol>{retries.map((retry, index) => <li key={index}>HTTP {text(retry.status)} · {text(retry.reason)} · 第 {text(retry.attempt)} 次 · 等待 {formatDuration(retry.delay_ms)}</li>)}</ol></details> : null}
    {rpmExempt ? <p className="muted small">此 Key 已开启账号 RPM 豁免：本请求及其重试不占用本地账号 RPM；并发、会话打包、上游限流及 Usage 仍正常生效。</p> : null}
    {projection.account ? <p className="muted small">最终身份所属账号：{text(projection.account)}。每个账号从客户端原始身份独立派生。</p> : null}
    {events.length === 64 ? <p className="muted small">最多显示前 64 步；最终身份见下方。</p> : null}
    {assignment.thread_id ? <KeyValueGrid items={[
      { label: "客户端 session", value: text(selected.client_session_id) }, { label: "客户端 thread", value: text(selected.client_thread_id) },
      { label: "上游根 session", value: text(assignment.session_id) }, { label: "上游 thread", value: text(assignment.thread_id) },
      { label: "上游 parent", value: text(assignment.parent_thread_id) }, { label: "挂载层级", value: boolValue(assignment.synthetic_subagent) ? "合成子线程" : assignment.parent_thread_id ? "原生子线程" : "根线程" }, { label: "实际账号", value: text(selected.account) },
    ]} /> : null}
    <p className="muted small">身份映射摘要独立于完整 Body 日志保存。Headers 与其他请求字段可在下方“消息与 Headers”“完整请求与响应”查看；普通成功请求的完整 Body 需要启用 Key 的完整请求日志。</p>
  </section>;
}

export function CapacityFreshness({ generatedAt, instanceId, uptimeMs, error }: { generatedAt: unknown; instanceId: string; uptimeMs: unknown; error: string }) {
  const status = error ? `${generatedAt ? "实时状态暂未更新，保留上次快照" : "实时状态读取失败"}：${error}` : generatedAt ? "实时容量每 5 秒刷新" : "正在读取实时容量…";
  return <p className={error ? "console-capacity-stale" : "muted small"}>{status} · 最近快照 {formatTime(generatedAt)}{instanceId ? <> · 实例 <span className="mono" title={instanceId}>{instanceId}</span> · 已运行 {formatDuration(uptimeMs)}（并发 / RPM 为进程内计数）</> : null}</p>;
}
