import { ArrowRight, ChevronDown, ChevronLeft, ChevronRight, ChevronUp, ShieldCheck } from "lucide-react";
import { useEffect, useMemo, useState } from "react";
import { ErrorNotice, LoadingBlock, Pager, Panel } from "../components";
import { type AccountView, localStamp } from "../claude-access";
import { gatewayApi } from "../gateway-api";
import {
  type SecurityBrief, type SecurityQuery, type SecurityKind, dayMs, midnight, securityCount,
  securityDate, securityLabels, securitySource, securityState, securityWeek,
} from "../kiro-security";
import "./kiro-security.css";

const primary = ["auth_invalid", "auth_recovered", "claude_lost", "claude_recovered"] as const;
const additional = ["auth_warning", "suspended", "claude_restricted", "claude_first_missing"] as const;
type Props = {
  rows: AccountView[]; now: number; inspect: (name: string) => void;
  showIssues: (issue: "reauth" | "auth_401" | "suspended") => void;
};

function Week({ brief, select }: { brief: SecurityBrief; select: (day: string) => void }) {
  const days = securityWeek(brief);
  const peak = Math.max(1, ...days.map(d => d.count?.accounts ?? 0));
  return <div className="kb-week">
    <small>近七日变动账号</small>
    <div>{days.map(({ day, count }) => {
      const description = day + (count ? " · " + count.accounts + " 个账号 · " + count.changes + " 次变动" : " · 未采集");
      return <button type="button" key={day} disabled={!count} title={description} aria-label={description}
        aria-current={day === securityDate(brief.day_start_ms) ? "date" : undefined} onClick={() => select(day)}>
        <span>{count?.accounts ?? "–"}</span>
        <i style={{ height: count ? Math.max(2, count.accounts / peak * 22) : 0 }} />
        <small>{day.slice(5).replace("-", "/")}</small>
      </button>;
    })}</div>
  </div>;
}

function Changes({ brief, query, setQuery, rows, inspect }: Pick<Props, "rows" | "inspect"> & {
  brief: SecurityBrief; query: SecurityQuery; setQuery: (q: SecurityQuery) => void;
}) {
  const logins = useMemo(() => new Map(rows.map(row => [row.name, row.login])), [rows]);
  const filter = query.kind ? securityLabels[query.kind] : "全部变动";
  return <section className="kb-detail" aria-label="安全变动明细">
    <div className="kb-title"><strong>{filter} · {brief.total} 次</strong>
      {query.kind && <button className="ghost" onClick={() => setQuery({ day: query.day, offset: 0, through_id: brief.through_id })}>
        查看全部</button>}
      <small>按发现时间排序 · 北京时间</small>
    </div>
    {brief.events.length === 0 && <p>所选日期没有{query.kind ? filter + "的记录" : "变动记录"}。</p>}
    {brief.events.map(event => <div className="kb-event" key={event.id}>
      <div><time dateTime={new Date(event.observed_at_ms).toISOString()}>{localStamp(event.observed_at_ms).slice(-8)}</time>
        <small>{securitySource(event.source)}</small></div>
      <div>{logins.has(event.account_name)
        ? <button className="ghost" onClick={() => inspect(event.account_name)}>{event.account_name}</button>
        : <strong>{event.account_name}</strong>}
        <small>{logins.get(event.account_name) ?? "不在当前清单"}</small></div>
      <div><strong data-kind={event.kind}>{securityLabels[event.kind]}</strong>
        <small>{securityState(event.previous_state)} → {securityState(event.state)}</small></div>
      <div><small>{event.previous_at_ms ? "上次记录" : "无更早记录"}</small>
        {event.previous_at_ms && <span>{localStamp(event.previous_at_ms)}</span>}</div>
    </div>)}
    {brief.total > brief.limit && <Pager total={brief.total} limit={brief.limit} offset={brief.offset}
      onChange={offset => setQuery({ ...query, through_id: brief.through_id, offset })} />}
    <p>认证失效按上游明确拒绝刷新凭据记录。Claude 权限按完整目录对比，单个型号报错不计入。实际变动可能早于发现时间。</p>
  </section>;
}

export function KiroSecurityBrief({ rows, now, inspect, showIssues }: Props) {
  const today = securityDate(now);
  const [query, setQuery] = useState<SecurityQuery>(() => ({ day: today, offset: 0 }));
  const [brief, setBrief] = useState<SecurityBrief | null>(null);
  const [failed, setFailed] = useState(false);
  const [expanded, setExpanded] = useState(false);
  useEffect(() => {
    const controller = new AbortController();
    setFailed(false);
    setBrief(null);
    void gatewayApi.kiroSecurityBrief(query, controller.signal).then(value => {
      if (controller.signal.aborted) return;
      if (value.day_start_ms !== midnight(query.day) || !Number.isFinite(value.tracking_since_ms)
        || !Array.isArray(value.counts) || !Array.isArray(value.events)) setFailed(true);
      else setBrief(value);
    }).catch(() => { if (!controller.signal.aborted) setFailed(true); });
    return () => controller.abort();
  }, [query]);

  const select = (day: string) => {
    if (day >= "1970-01-08" && day <= today && Number.isFinite(midnight(day)) && day !== query.day) {
      setQuery({ day, offset: 0 });
    }
  };
  const toggle = (kind: SecurityKind) => {
    if (query.kind === kind && expanded) { setExpanded(false); return; }
    if (kind !== query.kind) setQuery({ day: query.day, offset: 0, kind, through_id: brief?.through_id });
    setExpanded(true);
  };
  const total = brief && securityCount(brief, null);
  const metrics = (kind: SecurityKind) => {
    const entry = brief && securityCount(brief, kind);
    return <button key={kind} data-kind={kind} disabled={!entry}
      aria-pressed={expanded && query.kind === kind} onClick={() => toggle(kind)}>
      <span>{securityLabels[kind]}</span>
      <b>{entry?.accounts ?? "–"}</b>
      <small>{entry ? "个账号 · " + entry.changes + " 次" : "未采集"}</small>
    </button>;
  };
  return <Panel className="kb-panel" title="每日安全简报" meta="北京时间" flush
    actions={<div className="kb-days">
      <button aria-label="前一天" className="icon-btn ghost" disabled={query.day <= "1970-01-08"}
        onClick={() => select(securityDate(midnight(query.day) - dayMs))}><ChevronLeft size={15}/></button>
      <input type="date" aria-label="简报日期" min="1970-01-08" max={today} value={query.day}
        onChange={event => select(event.currentTarget.value)} />
      <button aria-label="后一天" className="icon-btn ghost" disabled={query.day >= today}
        onClick={() => select(securityDate(midnight(query.day) + dayMs))}><ChevronRight size={15}/></button>
      <button disabled={query.day === today} onClick={() => select(today)}>今天</button>
    </div>}>
    <div className="kb-stock">
      <span><ShieldCheck size={15}/>当前待核实</span>
      {(["reauth", "auth_401", "suspended"] as const).map(issue => {
        const n = rows.reduce((acc, row) => acc + Number(row.issue_kind === issue), 0);
        return <button className="ghost" key={issue} disabled={!n} onClick={() => showIssues(issue)}>
          {{ reauth: "需重登", auth_401: "401 待核实", suspended: "上游暂停" }[issue]} <b>{n}</b>
          {n > 0 && <ArrowRight size={12} />}</button>;
      })}
    </div>
    {failed ? <ErrorNotice error="暂时无法读取安全变动。当前账号状态仍可查看。" onRetry={() => setQuery({ ...query })} />
      : !brief ? <LoadingBlock label="正在读取安全变动" />
      : !total ? <p className="kb-empty">所选日期尚未采集。首次采集于 {localStamp(brief.tracking_since_ms)}。</p>
      : <>
        <div className="kb-summary">
          <div className="kb-metrics">{primary.map(metrics)}</div>
          <Week brief={brief} select={select} />
        </div>
        <div className="kb-other">{additional.map(metrics)}</div>
        <div className="kb-foot">
          <div><strong>{total.accounts} 个账号 · {total.changes} 次变动</strong>
            <small>{brief.tracking_since_ms > brief.day_start_ms
              ? "当日从 " + localStamp(brief.tracking_since_ms).slice(-8) + " 开始采集，未计入原有异常"
              : "按类别去重，同一账号可有多次变动"}</small>
          </div>
          <button className="ghost" aria-expanded={expanded} onClick={() => setExpanded(!expanded)}>
            {expanded ? <>收起明细 <ChevronUp size={14}/></> : <>查看明细 <ChevronDown size={14}/></>}
          </button>
        </div>
        {expanded && <Changes brief={brief} query={query} setQuery={setQuery} rows={rows} inspect={inspect} />}
      </>}
  </Panel>;
}
