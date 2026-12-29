import { Activity, CircleDashed, CircleMinus, Clock3, ShieldCheck, UsersRound } from "lucide-react";
import { type KeyboardEvent, useMemo, useState } from "react";
import { Panel } from "../components";
import { type Access, type AccountView, type Evidence, type Filters, accessLabels, allAccounts, counts } from "../claude-access";
import { LoginIcon, ago, requestLabel, statusLabel } from "./ClaudeAccountDetail";

const keys = Object.keys(accessLabels) as Access[];
type Props = {
  rows: AccountView[];
  filters: Filters;
  change: (update: Partial<Filters>) => void;
};

export function Totals({ rows, filters, change }: Props) {
  const totals = counts(rows);
  const enabled = rows.filter(r => r.enabled).length;
  const items = [
    { label: "全部账号", icon: UsersRound, value: rows.length, hint: enabled + " 已启用", filter: allAccounts, active: false, color: "total" },
    { label: "有 Claude", icon: ShieldCheck, value: totals.available, hint: "另有 " + totals.limited + " 个受限", color: "available",
      filter: { access: "available" }, active: filters.access === "available" },
    { label: "无 Claude", icon: CircleMinus, value: totals.absent, hint: "目录未列出", color: "absent",
      filter: { access: "absent" }, active: filters.access === "absent" },
    { label: "待核验", icon: CircleDashed, value: totals.unknown, hint: rows.filter(r => r.stale && !r.skip_reason).length + " 份超过 24h", color: "unknown",
      filter: { access: "unknown" }, active: filters.access === "unknown" },
    { label: "暂跳过", icon: Clock3, value: totals.skipped, hint: rows.length - enabled + " 已禁用", color: "skipped",
      filter: { access: "skipped" }, active: filters.access === "skipped" },
    { label: "24h 活跃", icon: Activity, value: rows.filter(r => r.active24h).length,
      hint: rows.filter(r => r.in_flight > 0).length + " 个占用中", color: "total", filter: { status: "last24h" }, active: filters.status === "last24h" },
  ] as const;
  return <div className="ka-totals" aria-label="全量统计">
    {items.map(({ label, icon: Icon, value, hint, color, active, filter }) =>
      <button key={label} className={"ka-" + color} aria-pressed={active}
        onClick={() => change(active ? ("status" in filter ? { status: "all" } : { access: "all" }) : filter)}>
        <span><Icon size={15} />{label}</span><strong>{value}</strong><small>{hint}</small>
      </button>)}
  </div>;
}

export function groupLogins(rows: AccountView[]) {
  const groups = new Map<string, AccountView[]>();
  for (const row of rows) {
    let group = groups.get(row.login);
    if (!group) groups.set(row.login, group = []);
    group.push(row);
  }
  return [...groups.entries()].map(([login, group]) => ({ login, total: group.length, counts: counts(group) }))
    .sort((a, b) => b.total - a.total || a.login.localeCompare(b.login));
}

export function Logins({ rows, filters, change }: Props) {
  const groups = useMemo(() => groupLogins(rows), [rows]);
  return <Panel title="登录方式" meta={groups.length + " 种"} className="ka-logins" actions={<span>有 Claude / 全部</span>}>
    {groups.map(group => <button key={group.login} type="button" aria-pressed={filters.login === group.login}
      onClick={() => change({ login: filters.login === group.login ? "" : group.login })}>
      <LoginIcon login={group.login} />
      <span className="ka-login-name">{group.login}</span>
      <span className="ka-login-count"><b>{group.counts.available}</b> / {group.total}</span>
      <span className="ka-bar" aria-hidden="true">
        {keys.map(key => group.counts[key] > 0 && <i className={"ka-" + key} key={key} style={{ width: group.counts[key] * 100 / rows.length + "%" }} />)}
      </span>
    </button>)}
    {!rows.length && <p className="ka-empty">暂无登录方式</p>}
  </Panel>;
}

function keyboard(e: KeyboardEvent<HTMLDivElement>) {
  const grid = e.currentTarget;
  const cells = Array.from(grid.querySelectorAll("button"));
  const index = cells.indexOf(e.target as HTMLButtonElement);
  const width = getComputedStyle(grid).gridTemplateColumns.split(" ").length;
  const next: Record<string, number> = {
    ArrowLeft: index - 1, ArrowRight: index + 1, ArrowUp: index - width, ArrowDown: index + width,
    Home: 0, End: cells.length - 1,
  };
  if (index < 0 || !(e.key in next)) return;
  e.preventDefault();
  cells[Math.max(0, Math.min(cells.length - 1, next[e.key]))]?.focus();
}

export function Distribution({ rows, filters, change, matching, select, now, evidence, setEvidence }: Props & {
  matching: Set<string>; select: (name: string) => void; now: number;
  evidence: Evidence; setEvidence: (mode: Evidence) => void;
}) {
  const [over, setOver] = useState<string | null>(null);
  const [focus, setFocus] = useState<string | null>(null);
  const focused = rows.find(r => r.name === focus);
  const preview = rows.find(r => r.name === over) ?? focused;
  const totals = counts(rows);
  const first = focused ?? rows.find(r => matching.has(r.name)) ?? rows[0];
  return <Panel title="Claude 权限分布" meta="每格一个账号" className="ka-map"
    actions={<div className="ka-modes" aria-label="目录依据">
      <button aria-pressed={evidence === "latest"} onClick={() => setEvidence("latest")}>最近核验</button>
      <button aria-pressed={evidence === "day"} onClick={() => setEvidence("day")}>24h 内</button>
    </div>}>
    <div className="ka-legend">
      {keys.map(key => <button className={"ka-" + key} key={key} aria-pressed={filters.access === key}
        onClick={() => change({ access: filters.access === key ? "all" : key })}>
        <i />{accessLabels[key]} <b>{totals[key]}</b>
      </button>)}
    </div>
    <div className="ka-matrix" role="group" aria-label="按方向键选择账号，按回车查看详情"
      onKeyDown={keyboard} onMouseLeave={() => setOver(null)} onBlur={event => {
        if (!event.currentTarget.contains(event.relatedTarget)) setFocus(null);
      }}>
      {rows.map(row => <button key={row.name} tabIndex={first === row ? 0 : -1}
        className={"ka-" + row.access + (matching.has(row.name) ? "" : " ka-muted") + (row.stale && evidence === "latest" ? " ka-stale" : "")}
        aria-label={[row.name, row.login, accessLabels[row.access], statusLabel(row), row.stale ? "超过 24 小时" : ""].join(" ")}
        onFocus={() => setFocus(row.name)} onMouseEnter={() => setOver(row.name)} onClick={() => select(row.name)} />)}
    </div>
    <div className="ka-preview" aria-live="polite">
      {preview ? <>
        <strong title={preview.name}>{preview.name}</strong><span>{preview.login}</span>
        <span className={"ka-text ka-" + preview.access}>{accessLabels[preview.access]}{preview.stale && " · 超过 24h"}</span>
        <span>{statusLabel(preview)}</span>
        <span>{preview.last_request ? requestLabel(preview.last_request) + " · " : ""}{ago(preview.recentAt, now)}</span>
      </> : evidence === "latest" ? "按各账号最近一次核验统计。斜线表示超过 24 小时，点击色块查看详情。" : "点击色块查看账号详情。目录仅代表已列出的模型，实际调用以请求记录为准。"}
    </div>
  </Panel>;
}
