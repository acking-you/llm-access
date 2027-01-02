import { Coins, ChevronRight, ListChecks, RefreshCw, Search, Square, X } from "lucide-react";
import { useMemo, useState } from "react";
import { ErrorNotice, LoadingBlock, PageHeader, Pager, Panel } from "../components";
import { labelFor } from "../kiro-refusals";
import { refusalDuration } from "../refusal-time";
import { formatTime } from "../model";
import {
  type Access, type AccountView, type Activity, type Check, type Evidence, type Filters, type Order,
  absenceTime, accessLabels, allAccounts, checkLabels, compareAccounts, describeAccount, failedRequest, matchesAccount, orders, stateLabels,
} from "../claude-access";
import { type Progress, useAccountEmails, useClaudeAccess } from "../use-claude-access";
import { AccountDetail, ago, balance, LoginIcon, requestLabel, statusLabel } from "./ClaudeAccountDetail";
import { Distribution, groupLogins, Logins, Totals } from "./ClaudeDistribution";
import { KiroSecurityBrief } from "./KiroSecurityBrief";
import "./claude-access.css";

const pageSize = 24;
const statusOptions: Record<Activity, string> = {
  all: "全部状态", enabled: "Active · 已启用", last24h: "24h 活跃", inFlight: "并发占用中",
  failed: "最近请求异常", unseen: "无请求记录", blocked: "已启用但未就绪",
  everAbsent: "曾发现无 Claude", recovered: "已恢复 Claude", denied: "单模型被拒绝",
  reauth: "需重新登录", auth_401: "401 待核实", suspended: "上游暂停", ...stateLabels,
};

function ScanResult({ progress, running, dismiss }: { progress: Progress; running: boolean; dismiss: () => void }) {
  const summary = new Map<Check["outcome"], number>();
  for (const value of progress.outcomes.values()) summary.set(value, 1 + (summary.get(value) ?? 0));
  return <div className="ka-progress" role="status">
    <strong>{progress.stopped ? "核验已停止" : running ? "正在核验" : "核验结束"} {progress.done} / {progress.total}</strong>
    {running && <progress max={progress.total} value={progress.done} />}
    <span>{[...summary].map(([key, n]) => checkLabels[key] + " " + n).join(" · ")}</span>
    {!running && <button className="ghost icon-btn" onClick={dismiss} aria-label="关闭核验结果"><X size={15} /></button>}
  </div>;
}

function Recent({ row, now }: { row: AccountView; now: number }) {
  const hold = row.refusal_hold;
  if (hold && hold.until_ms > now) return <><span className="ka-failed">{labelFor(hold.reason)} · 还剩 {refusalDuration(hold.until_ms - now)}</span>
    <small>{formatTime(hold.until_ms)} 到期</small></>;
  const req = row.last_request;
  if (!req) return row.last_metered ? <>
    <span title={formatTime(row.last_metered.last_used_at_ms)}>{ago(row.last_metered.last_used_at_ms, now)} · 计量</span>
    <small title="历史计量不含 HTTP 状态">{row.last_metered.model || "未记录模型"}</small>
  </> : <span className="ka-sub">暂无记录</span>;
  const failed = failedRequest(req);
  return <>
    <span title={formatTime(req.started_at_ms)}>{ago(req.started_at_ms, now)} · <b className={failed ? "ka-failed" : "ka-response"}>
      {requestLabel(req)}{req.layer_status !== null && req.layer_status !== req.status_code && " → " + req.layer_status}
    </b></span>
    <small title={req.model ?? "工具"}>{req.model || "工具"}{req.elapsed_ms !== null && " · " + req.elapsed_ms + " ms"}</small>
  </>;
}

function AccessCell({ row, now, outcome }: { row: AccountView; now: number; outcome?: Check["outcome"] }) {
  const listed = row.catalog?.claude.length ?? 0;
  const first = row.first_claude_absence;
  const note = outcome && outcome !== "cached" && outcome !== "refreshed" ? checkLabels[outcome] :
    row.stale ? "上次核验 · " + ago(row.checkedAt, now) :
    row.catalog ? (row.catalog.model_count ? (listed ? listed + " 款" : row.catalog.model_count + " 款其他模型") : "空目录") + " · " + ago(row.checkedAt, now) :
    row.skip_reason ? stateLabels[row.skip_reason] : "暂无目录";
  return <>
    <span className={"ka-tag ka-" + row.access}>{accessLabels[row.access]}</span>
    <small title={row.checkedAt ? "目录时间 " + formatTime(row.checkedAt) : note}>{note}</small>
    {first && <small className="ka-first" title={"北京时间首次发现缺失 " + absenceTime(first)}>首次缺失 {absenceTime(first, true)}</small>}
    {row.last_claude_denial && !first && <small title={row.last_claude_denial.model}>曾拒绝单个模型</small>}
  </>;
}

function AccountsTable({ rows, query, now, select, progress }: {
  rows: AccountView[]; query: string; now: number; select: (name: string) => void; progress: Progress | null;
}) {
  return <table className="ka-table" aria-label="账号明细">
    <thead><tr><th>账号名 / 登录方式</th><th>Claude 权限</th><th>账号状态</th><th>最近请求</th><th>剩余积分</th><th>并发 · RPM<br />会话位</th><th aria-label="详情" /></tr></thead>
    <tbody>{rows.map(row => <tr key={row.name} onClick={() => select(row.name)}>
      <td><button className="ka-account" title={row.name} onClick={event => { event.stopPropagation(); select(row.name); }}>
        <LoginIcon login={row.login} />
        <span>
          <strong>{row.name}</strong>
          {query && row.email?.toLowerCase().includes(query) && <small title={row.email}>{row.email}</small>}
          <small>{row.login} · {row.auth_method}</small>
        </span>
      </button></td>
      <td><AccessCell row={row} now={now} outcome={progress?.outcomes.get(row.name)} /></td>
      <td><span className="ka-state" data-state={row.state}>{statusLabel(row)}</span><small>{row.enabled ? "Active" : "Disabled"}</small></td>
      <td><Recent row={row} now={now} /></td>
      <td data-label="剩余积分"><span className="ka-credit">{balance(row.remaining)}</span></td>
      <td data-label="并发 · RPM / 会话位">
        <span className="ka-load">{row.in_flight}/{row.concurrency_limit} <i>·</i> {row.rpm.started + row.rpm.pending}/{row.rpm_limit || "∞"}</span>
        {row.sessions && <small className={row.sessions.occupied >= row.sessions.limit ? "ka-at-capacity" : undefined}
          title={`执行中 ${row.sessions.running} 个会话，空闲 ${row.sessions.idle_seconds} 秒后释放。满位时已有会话仍可复用。`}>
          {row.sessions.occupied >= row.sessions.limit ? "满位" : "会话"} {row.sessions.occupied}/{row.sessions.limit}
        </small>}
      </td>
      <td><ChevronRight size={15} aria-hidden="true" /></td>
    </tr>)}</tbody>
  </table>;
}

export default function ClaudeAccessPage() {
  const { view, snapshot, error, busy, read, check, stop, dismiss, progress, now } = useClaudeAccess();
  const [evidence, setEvidence] = useState<Evidence>("latest");
  const [filters, setFilters] = useState<Filters>(allAccounts);
  const [order, setOrder] = useState<Order>("access");
  const [offset, setOffset] = useState(0);
  const [selected, select] = useState<string | null>(null);
  const query = filters.search.trim().toLowerCase();
  const { emails, loading, failed } = useAccountEmails(snapshot, view?.rows, !!query || !!selected);
  const rows = useMemo(() => view?.rows.map(row => ({
    ...describeAccount(row, now, evidence), email: emails?.get(row.name),
  }))
    .sort(compareAccounts("access")) ?? [], [view, now, evidence, emails]);
  const groups = useMemo(() => groupLogins(rows), [rows]);
  const filtered = useMemo(() => rows.filter(row => matchesAccount(row, filters)).sort(compareAccounts(order)), [rows, filters, order]);
  const matching = useMemo(() => new Set(filtered.map(row => row.name)), [filtered]);
  const current = rows.find(row => row.name === selected);
  const change = (patch: Partial<Filters>) => {
    setFilters(previous => ({ ...previous, ...patch }));
    setOffset(0);
  };
  const start = Math.min(offset, Math.floor(Math.max(0, filtered.length - 1) / pageSize) * pageSize);
  const pending = filtered.filter(row => row.canCheck).length;
  const checking = busy === "check";
  return <div className="console-page ka-page">
    <PageHeader eyebrow="KIRO · ACCOUNTS" title="账号看板"
      description="查看全量账号的 Claude 权限、登录方式和最近请求。"
      actions={<>
        <a href="/console/kiro/refusals" className="ghost">拒答与冷却</a>
        <a href="/console/kiro/credits" className="ghost" style={{display:"inline-flex",alignItems:"center",gap:6}}><Coins size={14}/>积分看板</a>
        <button disabled={!!busy} title="读取最新记录，不向上游发起核验" onClick={() => void read()}>
          <RefreshCw size={14} className={busy === "read" ? "spin" : ""} />读取最新记录</button>
        {checking ? <button onClick={stop}><Square size={14} />停止核验</button> :
          <button className="primary" disabled={!!busy || !pending || (!!query && !emails)} onClick={() => void check(filtered)}
            title="立即核验筛选内可查询的账号，沿用各账号代理、冷却和请求限额，不调用付费模型。">
            <ListChecks size={16} />强制刷新{view && " (" + pending + ")"}</button>}
      </>} />
    {error && <ErrorNotice error={error} onRetry={() => void read()} />}
    {progress && <ScanResult progress={progress} running={checking} dismiss={dismiss} />}
    {!view && !error && <LoadingBlock label="正在读取账号和用量快照" />}
    {view && <>
      {!view.historyAvailable && <div className="ka-warning">部分计量记录暂不可用，近期活跃统计可能偏低。</div>}
      {!view.absenceHistoryAvailable && <div className="ka-warning">权限历史暂不可用，首次缺失时间可能不完整。</div>}
      {view.rotation?.inventory_stale && <div className="ka-warning">夜间核验暂时无法读取账号列表，已保留上次记录。</div>}
      <div className="ka-schedule">
        {view.rotation?.enabled ? <>
          <strong>每日 00:00–00:30</strong>
          <span>北京时间 · {view.rotation.eligible} 个账号错峰核验{view.rotation.interval_ms > 0 && " · 约每 " + (view.rotation.interval_ms / 1000).toFixed(1) + " 秒一个"}</span>
          {view.rotation.refreshed + view.rotation.failed + view.rotation.skipped > 0 &&
            <span>本轮成功 {view.rotation.refreshed} · 跳过 {view.rotation.skipped} · 失败 {view.rotation.failed}</span>}
        </> : <strong>夜间自动核验未开启</strong>}
        <span>仅空闲时后台核验 · 请求时按需补齐</span>
      </div>
      <Totals rows={rows} filters={filters} change={change} />
      <KiroSecurityBrief key={snapshot} rows={rows} now={now} inspect={select} showIssues={status => {
        change({ ...allAccounts, status });
        document.querySelector(".ka-accounts")?.scrollIntoView({ block: "start" });
      }} />
      <div className="ka-distribution">
        <Distribution rows={rows} filters={filters} change={change} matching={matching} select={select}
          now={now} evidence={evidence} setEvidence={mode => { setEvidence(mode); setOffset(0); }} />
        <Logins rows={rows} filters={filters} change={change} />
      </div>
      <Panel title="账号明细" className="ka-accounts" meta={filtered.length + " / " + rows.length} flush
        actions={<span className="ka-timestamp">{formatTime(view.serverTime)} 更新</span>}>
        <div className="ka-filters">
          <label><Search size={15} /><input aria-label="搜索账号" type="search" value={filters.search}
            placeholder="账号名、邮箱、登录方式或模型" onChange={event => change({ search: event.target.value })} /></label>
          <select aria-label="登录方式" value={filters.login} onChange={event => change({ login: event.target.value })}>
            <option value="">全部登录方式</option>{groups.map(g => <option value={g.login} key={g.login}>{g.login} ({g.total})</option>)}
          </select>
          <select aria-label="Claude 权限" value={filters.access} onChange={event => change({ access: event.target.value as Access | "all" })}>
            <option value="all">全部权限</option>{Object.entries(accessLabels).map(([k, v]) => <option key={k} value={k}>{v}</option>)}
          </select>
          <select aria-label="账号状态" value={filters.status} onChange={event => change({ status: event.target.value as Activity })}>
            {Object.entries(statusOptions).map(([k, v]) => <option key={k} value={k}>{v}</option>)}
          </select>
          <select aria-label="排序方式" value={order} onChange={event => { setOrder(event.target.value as Order); setOffset(0); }}>
            {Object.entries(orders).map(([k, v]) => <option key={k} value={k}>{v}</option>)}
          </select>
          <button className="ghost" onClick={() => { change(allAccounts); setOrder("access"); }}>重置</button>
        </div>
        {loading && <div role="status" className="ka-empty">正在读取账号邮箱…</div>}
        {failed && <ErrorNotice error="邮箱读取失败，搜索仅包含原有字段。请重新读取最新记录。" onRetry={() => void read()} />}
        {filtered.length ? <>
          <AccountsTable query={query} rows={filtered.slice(start, start + pageSize)} now={now} progress={progress} select={select} />
          <Pager offset={start} limit={pageSize} total={filtered.length} onChange={next => {
            setOffset(next);
            document.querySelector(".ka-accounts")?.scrollIntoView({ block: "start" });
          }} />
        </> : loading || failed ? null : <div className="ka-empty">{rows.length ? "没有匹配的账号，请调整筛选条件。" : "账号池中暂无 Kiro 账号。"}</div>}
      </Panel>
      <div className="ka-notes">
        <p>24h 活跃按最近实际发送或历史计量统计。Active 表示账号已启用，会话位按快照显示，满位后新会话会换号。点击账号可查看最近请求和 Usage。</p>
        <p>页面只在打开、每晚核验结束后或手动操作时读取快照。强制刷新只查筛选内的模型目录，沿用账号代理和 RPM 配额，跳过已禁用、积分耗尽、余额未知或状态异常的账号。</p>
        <p>强制刷新会重新查询目录，保留积分底线、账号限流与模型冷却。日常调度保留最近一次完整目录，只有完整、非空的目录才能确认无 Claude。首次缺失表示最早的观测时间，历史批次只保留核验区间。</p>
      </div>
      {current && <AccountDetail key={current.name} row={current} busy={!!busy} now={now} history={view.historyAvailable}
        close={() => select(null)} check={() => { select(null); void check([current]); }} />}
    </>}
  </div>;
}
