import { ArrowUpRight, Github, KeyRound, ScanSearch } from "lucide-react";
import { useEffect, useState } from "react";
import { CopyValue, Drawer } from "../components";
import { gatewayApi } from "../gateway-api";
import { formatTime, listAt } from "../model";
import { accountSends, usagePermalink } from "../usage-chain";
import { protocolName } from "../usage-protocol";
import {
  type AccountView, type LastRequest, absenceTime, accessLabels, localStamp, failedRequest, issueLabels, stateLabels,
} from "../claude-access";

export function ago(at: number | null, now: number) {
  if (!at) return "暂无记录";
  const seconds = Math.max(0, Math.floor((now - at) / 1000));
  if (seconds < 5) return "刚刚";
  if (seconds < 60) return seconds + " 秒前";
  if (seconds < 3600) return Math.floor(seconds / 60) + " 分钟前";
  if (seconds < 86400) return Math.floor(seconds / 3600) + " 小时前";
  return Math.floor(seconds / 86400) + " 天前";
}

const credits = new Intl.NumberFormat("zh-CN", { maximumFractionDigits: 2 });
export const balance = (value: number | null) => value === null ? "—" : value > 0 && value < .01 ? "< 0.01" : credits.format(value);

export function statusLabel(row: AccountView) {
  if (row.state === "disabled" && row.issue_kind && row.issue_kind !== "error") return issueLabels[row.issue_kind];
  return stateLabels[row.state];
}

export function requestLabel(request: LastRequest) {
  switch (request.outcome) {
    case "timeout": return "响应超时";
    case "cancelled": return "已取消";
    case "transport_error": return "传输错误";
    case "in_flight": return "请求中";
    default: return request.status_code ? "HTTP " + request.status_code : "未记录状态";
  }
}

export function LoginIcon({ login }: { login: string }) {
  return <span aria-hidden="true" className="ka-login-icon" data-login={login}>
    {login === "GitHub" ? <Github size={15} /> : login === "Builder ID" ? <KeyRound size={15} /> :
      login === "AWS" ? "aws" : login.slice(0, 1).toUpperCase()}
  </span>;
}

function RequestItem({ request, recheck }: { request: LastRequest; recheck?: () => void }) {
  const scope = request.scope === "review" ? "审核" : request.scope === "hosted_tool" ? "工具" :
    request.scope === "inference" ? "推理" : "请求";
  return <div className="ka-send">
    <div>
      <strong>{request.model || scope}</strong>
      <span className={failedRequest(request) ? "ka-failed" : "ka-response"}>{requestLabel(request)}</span>
      {request.layer_status !== null && <span>本次路由 {request.layer_status}</span>}
      {recheck ? <button className="ghost ka-recheck" onClick={recheck}>未匹配 Usage · 重新核对</button> :
        request.usage_id && <a href={usagePermalink("", request.usage_id)}>Usage<ArrowUpRight size={13} /></a>}
    </div>
    <small>{formatTime(request.started_at_ms)} · {scope} · {protocolName(request.protocol)}
      {request.elapsed_ms !== null && " · " + (request.status_code ? "响应头 " : "耗时 ") + request.elapsed_ms + " ms"}</small>
  </div>;
}

function AccountHistory({ row }: { row: AccountView }) {
  const [sends, setSends] = useState<LastRequest[] | null>(null);
  const [error, setError] = useState(false);
  const [attempt, setAttempt] = useState(0);
  const [loading, setLoading] = useState(true);
  useEffect(() => {
    const controller = new AbortController();
    setLoading(true);
    setError(false);
    const signal = controller.signal;
    void gatewayApi.usage({ provider: "kiro", account_name: row.name, source: "all", limit: 6 }, signal)
      .then(result => { if (!signal.aborted) setSends(accountSends(listAt(result, "events"), row.name)); })
      .catch(() => { if (!signal.aborted) setError(true); })
      .finally(() => { if (!signal.aborted) setLoading(false); });
    return () => controller.abort();
  }, [row.name, attempt]);
  const live = row.last_request;
  // The journal can lag an on-wire send. Only link to a persisted event
  // whose account, timestamp and protocol actually match this send.
  const recorded = live && sends?.find(s => s.started_at_ms === live.started_at_ms && s.protocol === live.protocol);
  const pending = live && !recorded ? { ...live, usage_id: null } : null;
  const requests = [...(pending ? [pending] : []), ...(sends ?? [])]
    .sort((a, b) => b.started_at_ms - a.started_at_ms).slice(0, 4);
  return <section>
    <h3>最近请求<a href={"/console/usage?" + new URLSearchParams({ provider: "kiro", account: row.name, source: "all" })}>按账号查看 Usage<ArrowUpRight size={13} /></a></h3>
    {requests.map((send, i) => <RequestItem request={send} key={send.started_at_ms + "-" + i}
      recheck={send === pending && !loading ? () => setAttempt(n => n + 1) : undefined} />)}
    {error ? <p>暂时无法读取历史 Usage。</p> : loading ? <p role="status">正在核对历史发送记录…</p> :
      !requests.length && <p>近期记录中没有可确认的上游发送。</p>}
    {row.last_metered && <p>最近计量 · {formatTime(row.last_metered.last_used_at_ms)} · {row.last_metered.model}</p>}
    <p>合并本次运行捕获的最近发送和该账号最近 6 条 Usage 中匹配的 Kiro 请求。HTTP 是上游响应头状态，路由结果可能因流式中断而不同。</p>
  </section>;
}

const conditions = { available: "可用", consent: "待授权", cooldown: "模型冷却" };
const cacheLabels: Record<string, string> = { ready: "正常", loading: "读取中", error: "异常", disabled: "已停用", unknown: "未知", quota_exhausted: "上游 402 · 额度耗尽", degraded: "刷新失败，沿用上次余额" };

export function AccountDetail({ row, now, close, check, busy, history }: {
  row: AccountView; now: number; close: () => void; check: () => void; busy: boolean; history: boolean;
}) {
  const catalog = row.catalog;
  const elapsed = Math.max(0, now - row.observedAt);
  const delays = [
    ["账号", row.account_cooldown_ms], ["代理", row.proxy_cooldown_ms], ["RPM", row.rpm.retry_after_ms], ["间隔", row.pacing_ms],
  ] as const;
  const reasons = delays.filter(([, ms]) => ms > elapsed).map(([label, ms]) => label + " " + Math.ceil((ms - elapsed) / 1000) + " 秒");
  return <Drawer open title="账号详情" onClose={close}
    footer={<div className="ka-detail-actions">
      <a href={"/console/kiro/accounts?" + new URLSearchParams({ q: row.name })}>打开账号池<ArrowUpRight size={14} /></a>
      <button disabled={busy || !row.canCheck} onClick={check}><ScanSearch size={15} />
        {row.canCheck ? "强制刷新此账号" : row.state === "reserve" ? "低于积分保留线" : row.skip_reason ? "已跳过" : "暂不可核验"}</button>
    </div>}>
    <div className="ka-detail">
      <div className="ka-detail-title">
        <LoginIcon login={row.login} />
        <div>
          <CopyValue value={row.name} label="账号名" />
          {row.email && <div><CopyValue value={row.email} label="邮箱" /></div>}
          <small>{row.login} · {row.auth_method} · {row.enabled ? "Active · 已启用" : "Disabled · 已禁用"}</small>
        </div>
      </div>
      <section>
        <h3>Claude 权限 <span className={"ka-tag ka-" + row.access}>{accessLabels[row.access]}</span></h3>
        {catalog ? <>
          <p>{row.stale ? "最近核验已超过 24h" : "最近核验"} · {row.checkedAt && localStamp(row.checkedAt)} · {catalog.model_count} 个模型</p>
          {catalog.claude.length ? <ul>{catalog.claude.map(m => <li key={m.id}>
            <code>{m.id}</code><span>{conditions[m.condition]}{row.stale && "（当时）"}</span>
          </li>)}</ul> : <p>{catalog.model_count ? "这份目录中未列出 Claude。" : "返回空目录，无法判断 Claude 权限。"}</p>}
        </> : <p>暂无该账号的模型目录。</p>}
        {row.skip_reason && <p>跳过核验 · {stateLabels[row.skip_reason]}</p>}
        <dl>
          <div><dt>首次发现无 Claude</dt><dd>{row.first_claude_absence ? absenceTime(row.first_claude_absence) : "暂无记录"}</dd></div>
          {row.next_catalog_check_at_ms && !row.skip_reason &&
            <div><dt>下次预计核验</dt><dd>{localStamp(row.next_catalog_check_at_ms)}</dd></div>}
        </dl>
        {row.first_claude_absence && <p>北京时间 · {row.first_claude_absence.source === "archive" ? "历史核验批次" :
          row.first_claude_absence.source === "snapshot" ? "历史目录快照" : "完整模型目录"}，实际权限变更可能更早。</p>}
        {row.last_claude_denial && <p>最近单模型拒绝 · {localStamp(row.last_claude_denial.at_ms)} · <code>{row.last_claude_denial.model}</code>。单次拒绝只记录该模型。</p>}
        <p>目录可用性与账号调度状态独立。以上时间为北京时间，核验沿用账号代理和限额。</p>
      </section>
      <AccountHistory row={row} />
      {!history && <p>部分历史计量暂不可用。</p>}
      <section>
        <h3>调度与余额<span>{statusLabel(row)}</span></h3>
        <dl>
          <div><dt>剩余积分 / 保留线</dt><dd>{balance(row.remaining)} / {balance(row.credit_floor)}</dd></div>
          <div><dt>并发占用 / 上限</dt><dd>{row.in_flight} / {row.concurrency_limit}</dd></div>
          {row.sessions && <>
            <div><dt>会话占用 / 上限</dt><dd>{row.sessions.occupied} / {row.sessions.limit} · {row.sessions.occupied >= row.sessions.limit ? "新会话换号" : "可接收新会话"}</dd></div>
            <div><dt>执行中 / 空闲保留</dt><dd>{row.sessions.running} / {row.sessions.occupied - row.sessions.running} · 空闲 {row.sessions.idle_seconds} 秒释放</dd></div>
          </>}
          <div><dt>RPM / 上限</dt><dd>{row.rpm.started} / {row.rpm_limit || "不限"}{row.rpm.pending > 0 && " · 预留 " + row.rpm.pending}</dd></div>
          <div><dt>剩余等待</dt><dd>{reasons.join(" · ") || "无"}</dd></div>
          <div><dt>余额检查 · {cacheLabels[row.cache_status] ?? "未知"}</dt><dd>{formatTime(row.last_checked_at)}</dd></div>
          <div><dt>最近检查成功</dt><dd>{formatTime(row.last_success_at)}</dd></div>
          {row.issue_kind && <div><dt>已记录问题</dt><dd>{issueLabels[row.issue_kind]} {formatTime(row.issue_at_ms)}</dd></div>}
        </dl>
        {row.issue_kind === "reauth" && <p>上游已拒绝刷新凭据。请用原登录方式重新授权，在账号管理中更新凭据，再核实认证状态。</p>}
        {row.issue_kind === "auth_401" && <p>上游返回 401，暂未确认刷新凭据失效。请先检查该账号的登录状态。</p>}
        <p>调度快照 · {formatTime(row.observedAt)}。就绪表示已通过当前余额与负载检查，具体请求还受 Key 和模型策略限制。</p>
      </section>
    </div>
  </Drawer>;
}
