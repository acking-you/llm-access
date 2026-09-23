import { useCallback, useEffect, useState } from "react";
import { TurnStateProxyEditor } from "../turn-state-proxy-editor";
import { TurnStateTicketDetail } from "../TurnStateTicketDetail";
import { DataTable, ErrorNotice, PageHeader, Panel, Pill, ProgressBar, RefreshButton, StatStrip, TypedActionDialog, type Column } from "../components";
import { gatewayApi } from "../gateway-api";
import { asObject, compactNumber, formatTime, listAt, numberValue, pathValue, text, type JsonObject, type JsonValue } from "../model";

export const turnStateOutcome = (value: unknown) => ({
  primary_unavailable: "主链路不可用，进入独立模型链", injected: "已注入", model_fallback: "缺票，进入独立模型链", turn_state_http_required: "缺票 fallback 需要 HTTP", ticket_unavailable: "暂无可用票据", key_disabled: "Key 已关闭", account_paused: "账号暂停",
  suspected_invalid: "312 标记可能失效，已请求更新",
  waiting_for_collection: "等待采集", accepted: "已入池", duplicate: "票据已存在", not_newer: "未延长有效期", response_not_completed: "请求未完整成功", account_changed: "账号已变化", shape_mismatch: "块数不匹配", state_time_rejected: "时间校验失败",
  proxy_group_unavailable: "代理组无可用出口", transport_error: "网络失败", probe_timeout: "采集超时",
  incomplete_response: "响应未完成", missing_state_header: "响应没有票据", invalid_state_envelope: "票据格式不符",
  upstream_http_error: "上游 HTTP 错误", upstream_rate_limited: "上游限流", model_capacity: "模型容量不足",
  account_auth_rejected: "账号认证不可用", account_cooldown: "账号冷却中", model_cooldown: "模型冷却中", auth_refresh_failed: "认证刷新失败", account_busy: "账号并发或间隔限制", local_account_rpm: "账号本地 RPM 已满", global_request_limit: "全局请求限制",
  websocket_upstream_handshake_failed: "上游连接失败，尚未注入", response_failed: "上游响应失败", configuration_changed: "配置已变化，结果丢弃", websocket_egress_mismatch: "票据出口与长连接不一致",
  state_unavailable: "严格模式缺票拒绝", egress_unavailable: "注入出口不可用", turn_state_config_unavailable: "注入配置暂不可用",
}[text(value, "")] ?? text(value));

function TicketCell({ value, ttl }: { value: JsonValue | undefined; ttl: number }) {
  const ticket = asObject(value);
  if (!ticket.fingerprint) return <span className="muted">无票据</span>;
  const remaining = numberValue(ticket.remaining_seconds);
  const metrics = asObject(ticket.metrics);
  return <div style={{ minWidth: 150 }}><Pill tone={ticket.usable && !ticket.suspected_invalid_at_ms ? "success" : "warning"}>{!ticket.usable ? "不可用" : ticket.suspected_invalid_at_ms ? `可能已失效 · 仅作最后备选 · 剩余 ${Math.floor(remaining / 60)} 分钟` : `健康可用 · 剩余 ${Math.floor(remaining / 60)} 分钟`}</Pill><ProgressBar value={100 * remaining / ttl} /><small className="mono">v{text(ticket.version)} · {text(ticket.fingerprint)}</small><div className="small">{ticket.source === "business" ? "业务回票" : "后台采集"}{ticket.active ? " · 当前使用" : ""}</div><div className="small">{text(ticket.proxy_name, "账号出口")} · {text(ticket.blocks)} blocks</div>{ticket.suspected_invalid_at_ms ? <div className="small">标记时间：{formatTime(ticket.suspected_invalid_at_ms)}</div> : null}{ticket.metrics ? <><div className="small" title="本进程内该票据的请求结果；客户端取消不计失败。全部票据被标记时，优先平滑成功率更高、平均首字更快的票据，同分轮询。">成功 {text(metrics.successes, "0")} · 失败 {text(metrics.failures, "0")}</div><div className="small" title="仅统计完整成功请求的首个文本、推理或工具参数增量；不含心跳和空事件。">平均首字：{metrics.average_first_output_ms == null ? "暂无样本" : `${text(metrics.average_first_output_ms)} ms`} · {text(metrics.first_output_samples, "0")} 个样本</div></> : null}<TurnStateTicketDetail value={ticket.ticket} /></div>;
}

export function TurnStatePage() {
  const [snapshot, setSnapshot] = useState<JsonObject>({});
  const [proxies, setProxies] = useState<JsonObject[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [settings, setSettings] = useState<JsonObject | null>(null);
  const [pending, setPending] = useState(false);
  const [dialogError, setDialogError] = useState<string | null>(null);
  const [group, setGroup] = useState<JsonObject | null>(null);
  const load = useCallback(async () => {
    setLoading(true);
    try {
      const status = await gatewayApi.turnState();
      setSnapshot(status); setError(null);
    } catch (e) { setError(String(e)); } finally { setLoading(false); }
  }, []);
  useEffect(() => { void load(); const timer = window.setInterval(() => { if (!document.hidden) void load(); }, 15000); return () => window.clearInterval(timer); }, [load]);
  useEffect(() => { void gatewayApi.proxyConfigs().then((v) => setProxies(listAt(v, "proxy_configs"))).catch((e) => setError(String(e))); }, []);
  const config = asObject(snapshot.config);
  const sessions = listAt(snapshot, "sessions");
  const keys = listAt(snapshot, "keys");
  const groups = listAt(snapshot, "proxy_groups");
  const events = listAt(snapshot, "recent_events");
  const total = asObject(snapshot.totals);
  const persistence = asObject(snapshot.persistence);
  const injected = keys.reduce((n, k) => n + numberValue(k.injected_requests), 0);
  const missed = keys.reduce((n, k) => n + numberValue(k.missed_requests), 0);
  const save = async (body: JsonValue) => {
    setPending(true); setDialogError(null);
    try { await gatewayApi.mutate("/admin/llm-gateway/config", "POST", body); setSettings(null); setGroup(null); await load(); }
    catch (e) { setDialogError(String(e)); if (!settings && !group) setError(String(e)); } finally { setPending(false); }
  };
  const columns: Column[] = [
    { key: "account_name", label: "Codex 账号", render: (r) => <><strong>{text(r.account_name)}</strong><div className="small">期望 {text(r.expected_length)} 字符 · {text(r.expected_blocks)} blocks</div></> },
    { key: "sampling_round", label: "采样调度", render: (r) => {
      const round = asObject(r.sampling_round);
      return <div><div>{round.id ? `${round.trigger === "unhealthy_ticket" ? "异常票据触发" : "定时触发"} · 第 ${text(round.attempt)} / ${text(round.limit)} 次` : r.refill_requested ? "已请求补票" : "等待定时检查"}</div><div className="small">下次：{numberValue(r.next_probe_at_ms) ? formatTime(r.next_probe_at_ms) : "待调度"}</div></div>;
    } },
    { key: "active", label: "Active", render: (r) => <TicketCell value={r.active} ttl={numberValue(config.state_ttl_seconds, 3600)} /> },
    { key: "tickets", label: "票据池（到期顺序）", render: (r) => <details><summary>{text(r.ticket_count, "0")} / {text(r.ticket_capacity, "5")} 张 · 展开查看</summary>{listAt(r, "tickets").map((ticket) => <div key={text(ticket.fingerprint)} style={{ marginTop: 8 }}><TicketCell value={ticket} ttl={numberValue(config.state_ttl_seconds, 3600)} /></div>)}</details> },
    { key: "last_result", label: "采集状态", render: (r) => <><Pill tone={r.collecting ? "info" : r.rejected_status ? "danger" : "neutral"}>{r.collecting ? "采集中" : r.refill_requested ? "等待调度补票" : turnStateOutcome(r.last_result)}</Pill><div className="small">{r.rejected_status ? `暂停：HTTP ${text(r.rejected_status)}` : `采集冷却至 ${numberValue(r.next_probe_at_ms) ? formatTime(r.next_probe_at_ms) : "待调度"}`}</div></> },
    { key: "gc_expires_at_ms", label: "闲置回收", render: (r) => <><div>剩余 {Math.ceil(numberValue(r.gc_remaining_seconds) / 60)} 分钟</div><div className="small">最近请求：{formatTime(r.last_used_at_ms)}</div><div className="small">预计回收：{formatTime(r.gc_expires_at_ms)}</div></> },
    { key: "accepted", label: "采集 / 接受 / 注入", render: (r) => `${compactNumber(r.probes)} / ${compactNumber(r.accepted)} / ${compactNumber(r.injections)}` },
    { key: "business_accepted", label: "业务回票 / 入池", render: (r) => `${compactNumber(r.business_responses)} / ${compactNumber(r.business_accepted)}` },
    { key: "shape_rejections", label: "响应拒票", render: (r) => compactNumber(r.shape_rejections) },
    { key: "clock_skew_seconds", label: "上游时钟偏移", render: (r) => r.clock_known ? `${text(r.clock_skew_seconds)} 秒` : "尚未校时" },
  ];
  return <>
    <PageHeader eyebrow="Codex" title="Turn State" description="账号级采集与 Key 注入" meta={<span>优先未标记票据，同类按最早到期复用 · 每 15 秒刷新</span>} actions={<><button onClick={() => { setSettings(structuredClone(config)); setDialogError(null); }}>采集与注入策略</button><RefreshButton loading={loading} onClick={() => void load()} /></>} />
    {error ? <ErrorNotice error={error} /> : null}
    <StatStrip items={[
      { label: "后台采集", value: config.collection_enabled ? "已开启" : "已关闭", hint: `${text(config.refresh_mode)} · ${text(config.collection_model)}` },
      { label: "票据绑定代理", value: config.bind_ticket_to_proxy ? "已开启" : "已关闭", hint: config.bind_ticket_to_proxy ? "注入时使用票据采集出口" : "请求沿用账号原有代理" },
      { label: "有票据账号", value: `${sessions.filter((r) => pathValue(r, "active.usable")).length} / ${sessions.length}`, hint: "同账号跨 Key、模型复用" },
      { label: "注入命中", value: injected + missed ? `${(100 * injected / (injected + missed)).toFixed(1)}%` : "—", hint: `${injected} 次注入 · ${missed} 次未注入` },
      { label: "业务回票", value: compactNumber(total.business_accepted), hint: `${compactNumber(total.business_responses)} 张候选 · 不额外发起请求` },
      { label: "采集请求", value: compactNumber(total.probes), hint: `${compactNumber(total.accepted)} 次接受 · ${compactNumber(total.input_tokens)} input / ${compactNumber(total.output_tokens)} output · ${compactNumber(total.usage_missing_events)} 次用量未知` },
    ]} />
    <Panel title="本机票据持久化" meta={persistence.enabled ? "已启用" : "未启用"}>
      {persistence.last_error ? <ErrorNotice error={text(persistence.last_error)} /> : null}
      <p className="small mono">{text(persistence.directory)}</p>
      <p className="small">最近保存：{formatTime(persistence.last_saved_at_ms)} · {text(persistence.saved_accounts, "0")} 个账号 / {text(persistence.saved_tickets, "0")} 张健康票据。本次启动恢复 {text(persistence.restored_accounts, "0")} 个账号 / {text(persistence.restored_tickets, "0")} 张票据，跳过 {text(persistence.discarded_accounts, "0")} 个失效账号 / {text(persistence.discarded_tickets, "0")} 张不可用票据。</p>
      <p className="muted small">变更合并后异步保存，正常关闭时再次写盘。重启按原始有效期和闲置期限恢复，不延长票据寿命。无效回票不会删除未过期的票据；312 会将本次使用的票据标记为可能已失效，并立即请求补票。只有新健康票据入池才会替换旧票据，优先替换被标记的票据，同类按最早到期顺序替换。</p>
    </Panel>
    <Panel title="账号票据池" meta={`本机磁盘与内存 · 调度器最近扫描：${snapshot.scheduler_last_scan_at_ms ? formatTime(snapshot.scheduler_last_scan_at_ms) : "尚未扫描"}`}>
      <p className="muted small">代理组仅用于后台采集，默认不改变业务请求的账号代理；只有开启「票据绑定代理」才跟随票据出口。账号首次转发请求后进入采集池；每次业务请求延长闲置保留期，当前为 {numberValue(config.idle_lifetime_seconds, 3600)} 秒（默认 1 小时，不能短于票据有效期）。后台采集和页面刷新不会续期；关闭采集后仍会按期回收。缩短保留期不会提前撤销旧的到期安排。每账号最多五张票据。使用时优先选择未标记且最早到期的票据；全部被标记时，优先平滑成功率更高、平均首字更快的票据，同分轮询。正常请求完整成功后可补票；全局开关仅控制后台探测，Key 开关统一控制所有请求的获取和注入，包括 Compact 和 Guardian。探测会消耗账号用量；块数是 ccodex 的本地判定规则。</p>
      <p className="muted small">本进程累计回收 {text(asObject(snapshot.gc).accounts_reclaimed, "0")} 个账号池、{text(asObject(snapshot.gc).keys_reclaimed, "0")} 个 Key 观测项。续期只延长账号池保留时间，票据自身仍按签发时间过期。</p>
      <DataTable rows={sessions} columns={columns} emptyTitle="尚无活跃采集账号" emptyDescription="Codex 账号转发请求后，共享后台调度器会开始维护最多五张票据；正常业务响应也会补充票据。" />
    </Panel>
    <Panel title="代理组" meta="复用系统代理槽位及当前节点的连接配置" actions={<button onClick={() => { setGroup({ id: crypto.randomUUID(), name: "", enabled: true, proxy_config_ids: [] }); setDialogError(null); }}>新建代理组</button>}>
      <DataTable rows={groups} columns={[
        { key: "name", label: "名称" }, { key: "enabled", label: "状态", render: (r) => <Pill tone={r.enabled ? "success" : "neutral"}>{r.enabled ? "启用" : "停用"}</Pill> },
        { key: "proxy_config_ids", label: "代理成员 / 权重", render: (r) => (Array.isArray(r.proxy_config_ids) ? r.proxy_config_ids : []).map((id) => `${text(proxies.find((p) => p.id === id)?.name, text(id))} × ${numberValue(asObject(r.proxy_weights)[text(id)], 1)}`).join("、") },
        { key: "id", label: "采集使用", render: (r) => r.id === config.proxy_group_id ? "当前采集组" : "—" },
      ]} rowActions={(r) => <><button onClick={() => { setGroup(r); setDialogError(null); }}>编辑</button><button disabled={pending || r.id === config.proxy_group_id} title={r.id === config.proxy_group_id ? "先在策略中取消使用此组" : "移除代理组"} onClick={() => void save({ proxy_groups: groups.filter((g) => g.id !== r.id) })}>移除</button></>} emptyDescription="没有代理组、后台采集开启且有启用注入的 Codex Key 时，调度器会从账号当前绑定的有效代理自动建立默认组。没有可用代理时沿用账号出口。" />
      <p className="small"><a href="/console/system/proxies">管理系统代理池</a> · 默认组包含账号固定代理及继承的 Codex 全局代理，去重并排除直连、已停用和不存在的代理。生成后可编辑，不自动改写成员；已有代理组时保留原配置。组只引用代理 ID，不复制地址和密码。</p>
      <p className="muted small">每次按权重随机抽取代理，可连续抽中同一代理；权重为 0、停用或不存在的代理不参与。每轮最多采样 {String(config.max_probes_per_round)} 次，同账号两次采样间隔为 {String(config.probe_interval_seconds)} 秒 + 0～{String(config.probe_jitter_seconds)} 秒随机抖动。不同账号独立调度；业务发现异常票据或定时补票条件满足时启动一轮，重复触发合并。优先使用未标记且最早生产的票据；全部票据都被标记为可能失效时，先比较平滑成功率，再比较平均首字延迟，仍同分才轮询。补票仍优先替换疑似失效、即将过期的票据。</p>
    </Panel>
    <Panel title="Key 注入观测" meta={<span>本节点活跃 Key · <a href="/console/codex/keys">修改各 Key 开关</a></span>}>
      <DataTable rows={keys} columns={[
        { key: "key_name", label: "Key" }, { key: "enabled", label: "开关", render: (r) => r.enabled ? "启用" : "关闭" },
        { key: "injected_requests", label: "注入次数" }, { key: "missed_requests", label: "未命中次数" }, { key: "disabled_requests", label: "关闭注入次数" }, { key: "compact_requests", label: "Compact 请求" }, { key: "compact_injected_requests", label: "Compact 已注入" },
        { key: "last_seen_ms", label: "最近请求", render: (r) => formatTime(r.last_seen_ms) },
      ]} />
    </Panel>
    <Panel title="票据补充事件" meta={<span>本节点最近 200 条 · <a href="/console/usage?provider=codex&endpoint=%2Finternal%2Fcodex%2Fturn-state%2Fprobe&source=all">查看持久化采集历史</a></span>}>
      <DataTable rows={events} columns={[
        { key: "at_ms", label: "时间", render: (r) => formatTime(r.at_ms) }, { key: "source", label: "来源", render: (r) => r.source === "business" ? "业务回票" : "后台采集" }, { key: "account_name", label: "账号" }, { key: "model", label: "请求模型" }, { key: "request_kind", label: "请求类型", render: (r) => r.is_compact ? <Pill tone="info">Compact</Pill> : text(r.request_kind) },
        { key: "proxy_name", label: "出口", render: (r) => text(r.proxy_name, "账号出口") },
        { key: "selection", label: "轮次 / 抽取概率", render: (r) => r.selection ? <><div className="mono">{text(pathValue(r, "selection.round_id"))}</div><small>第 {text(pathValue(r, "selection.attempt"))} 次 · 权重 {text(pathValue(r, "selection.weight"))} / {text(pathValue(r, "selection.total_weight"))}</small></> : "—" },
        { key: "result", label: "结果", render: (r) => <Pill tone={r.result === "accepted" ? "success" : "warning"}>{turnStateOutcome(r.result)}</Pill> },
        { key: "ticket", label: "票据长度 / 原文", render: (r) => <TurnStateTicketDetail value={r.ticket} /> },
        { key: "fingerprint", label: "票据 / 被替换票据", render: (r) => <span className="mono">{text(r.fingerprint)}{r.replaced_fingerprint ? ` ← ${text(r.replaced_fingerprint)}` : ""}{r.refresh_trigger_fingerprint ? ` · 疑似失效 ${text(r.refresh_trigger_fingerprint)}` : ""}{r.refill_requested ? " · 已请求补票" : ""}</span> }, { key: "pool_size", label: "可用票据张数" },
        { key: "http_status", label: "HTTP" }, { key: "blocks", label: "Blocks" }, { key: "duration_ms", label: "耗时 ms" },
        { key: "issued_at_ms", label: "签发 / 到期", render: (r) => r.issued_at_ms ? <>{formatTime(r.issued_at_ms)}<br />{formatTime(r.expires_at_ms)}</> : "—" },
        { key: "input_tokens", label: "Input / Output", render: (r) => r.source === "business" ? "计入业务 Usage" : r.usage_missing ? "上游未报告" : r.attempted === false ? "未请求" : `${compactNumber(r.input_tokens)} / ${compactNumber(r.output_tokens)}` },
      ]} />
    </Panel>
    <TypedActionDialog open={settings !== null} title="Turn-state 全局策略" description="后台采集默认关闭；每个 Codex Key 的注入与准入也默认关闭。开启后台采集后默认使用 standby 模式。默认票据只绑定账号，请求沿用账号原有代理。开启「票据绑定代理」后，注入请求改用票据采集时的出口；无票据时仍按缺票策略处理。关闭后台采集后，业务仍可补票。" initialValue={settings ?? {}} pending={pending} error={dialogError} sparse={false}
      fieldOptions={{ refresh_mode: ["standby", "on_demand"].map((value) => ({ value, label: value })), account_mode: ["auto", "personal", "team"].map((value) => ({ value, label: value })), state_fallback: [{ value: "model_chain", label: "同账号池均无票据时进入独立模型链（默认）" }, { value: "passthrough", label: "无票据时正常请求" }, { value: "strict", label: "无票据时拒绝请求" }], proxy_group_id: [{ value: "", label: "账号原有出口" }, ...groups.map((g) => ({ value: text(g.id), label: text(g.name) }))] }}
      onClose={() => setSettings(null)} onSubmit={(value) => { const next = { ...asObject(value) }; if (!next.proxy_group_id) next.proxy_group_id = null; void save({ codex_turn_state: next }); }} />
    <TurnStateProxyEditor group={group} proxies={proxies} pending={pending} error={dialogError} onChange={setGroup} onClose={() => setGroup(null)} onSubmit={() => { if (group) void save({ proxy_groups: [...groups.filter((g) => g.id !== group.id), group] }); }} />
  </>;
}
