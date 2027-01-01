import {
  Activity as Pulse, ArrowUpRight, BadgeCheck, CalendarClock, ChevronDown, CircleAlert,
  Gauge, KeyRound, LogIn as LoginIcon, Pencil, Plus, Power, RefreshCw, Search, UsersRound, X,
} from "lucide-react";
import { useState } from "react";
import { ErrorNotice, LoadingBlock, PageHeader, RefreshButton } from "../components";
import {
  allowance, nextCheck, percentText, remaining, stamp,
  type Activity, type Change, type GrokAccount, type GrokLogin, type Inventory, type Meter,
} from "../grok-build";
import { useGrokBuild } from "../use-grok-build";
import { GrokBuildActions, type Editor } from "./GrokBuildActions";
import "./grok-build.css";

type Dashboard = ReturnType<typeof useGrokBuild>;

function Summary({ inventory, activity, now }: { inventory: Inventory; activity?: Activity; now: number }) {
  const active = inventory.accounts.filter(a => a.status === "active");
  const windows = active.map(a => allowance(a.billing, now));
  const exhausted = windows.filter(a => a.exhausted).length;
  const pending = windows.filter(a => a.historical || a.percent == null).length;
  const meters = activity?.accounts;
  const total = (field: "started" | "pending" | "in_flight") => meters?.reduce((sum, a) => sum + a[field], 0);
  return <section className="gb-summary" aria-label="账号池概况">
    <div><span><UsersRound />启用账号</span>
      <strong>{active.length}<small> / {inventory.accounts.length}</small></strong>
      <small>{inventory.logins.filter(l => l.account && l.status === "active").length} 份已绑定登录</small>
    </div>
    <div><span><Pulse />实时 RPM</span>
      <strong>{total("started") ?? "—"}<small> 次</small></strong>
      <small>近 60 秒 · 待发送 {total("pending") ?? "—"}</small>
    </div>
    <div><span><Gauge />当前并发</span>
      <strong>{total("in_flight") ?? "—"}<small> 个</small></strong>
      <small>含准备中和流式请求</small>
    </div>
    <div><span><CalendarClock />额度用尽</span>
      <strong className={exhausted ? "gb-alert" : ""}>{exhausted}<small> / {active.length}</small></strong>
      <small>{pending ? pending + " 个待确认" : "启用账号 · 按最近读数"}</small>
    </div>
  </section>;
}

function Bar({ value, title }: { value: number | null; title: string }) {
  if (value == null) return <div aria-hidden className="gb-bar gb-na"/>;
  return <div className="gb-bar" role="meter" aria-label={title} aria-valuemin={0} aria-valuemax={100}
    aria-valuenow={Math.min(100, value)} aria-valuetext={percentText(value)}>
    <span style={{ width: Math.min(100, value) + "%" }} />
  </div>;
}

function Rate({ account, meter, edit, disabled }: { account: GrokAccount; meter?: Meter; edit: () => void; disabled: boolean }) {
  const limit = meter?.limit ?? account.rpm_limit;
  const percent = meter && limit > 0 ? meter.started * 100 / limit : null;
  const waiting = meter && meter.retry_after_ms > 0;
  return <div className={"gb-measure" + (waiting ? " gb-limited" : "")}>
    <div className="gb-caption">
      <span>实时 RPM</span>
      <button className="ghost gb-link" disabled={disabled} type="button" onClick={edit}
        aria-label={"调整 " + account.name + " 的 RPM"}><Pencil size={13} />调整</button>
    </div>
    <div className="gb-value"><strong>{meter?.started ?? "—"}</strong><span>/ {limit}</span></div>
    <Bar value={percent} title="RPM 占用"/>
    <small>并发 {meter?.in_flight ?? "—"} / {account.max_concurrency ?? "不限"} · 待发送 {meter?.pending ?? "—"}</small>
    {waiting && <small className="gb-alert">已限流 · 约 {remaining(meter.retry_after_ms)} 后再试</small>}
    {meter && meter.limit !== account.rpm_limit && <small className="gb-alert">配置 {account.rpm_limit} · 待网关加载</small>}
  </div>;
}

function Allowance({ account, now }: { account: GrokAccount; now: number }) {
  const view = allowance(account.billing, now);
  const { percent, historical, exhausted } = view;
  const tone = historical ? " gb-historical" : exhausted ? " gb-exhausted" : percent !== null && percent >= 85 ? " gb-limited" : "";
  return <div className={"gb-measure gb-allowance" + tone}>
    <div className="gb-caption"><span>{view.label}</span>
      {historical ? <span>历史读数</span> : exhausted ? <span className="gb-alert">已用尽</span>
        : percent !== null && <span>剩余 {percentText(Math.max(0, 100 - percent))}</span>}
    </div>
    <div className="gb-value"><strong>{percent === null ? "—" : percentText(percent)}</strong>
      <span>{percent !== null ? "已用" : "未提供比例"}</span></div>
    <Bar value={percent} title={view.label + "已用"}/>
    {view.start !== null && view.end !== null
      ? <small title={stamp(view.start) + " 至 " + stamp(view.end)}>{stamp(view.start, true).slice(0, 5)} 至 {stamp(view.end, true).slice(0, 5)}</small>
      : <small>{account.observed_at ? "上游未提供完整周期" : "等待首次同步"}</small>}
  </div>;
}

function AccountCard({ account, meter, login, board, edit, now }: {
  account: GrokAccount; meter?: Meter; login?: GrokLogin; board: Dashboard; edit: (editor: Editor) => void; now: number;
}) {
  const { name, email, plan, max_concurrency: concurrency, billing } = account;
  const active = account.status === "active";
  const signedIn = account.has_login && login?.status !== "signed_out";
  const locked = Boolean(board.busy) || board.inventoryError;
  const quota = allowance(billing, now);
  const checking = board.busy === name;
  const identity = email || login?.email;
  const route = !meter ? "路由未知" : meter.key_count ? meter.key_count + " 个 Key" : active ? "当前无可用路由" : "路由暂停";
  const schedule = board.activity?.schedule;
  return <article className="gb-account" aria-label={"账号 " + name}>
    <header className="gb-account-head">
      <div className="gb-name">
        <div className="gb-title"><h3>{name}</h3>
          <span className={"gb-badge " + (active && signedIn ? "enabled" : "")}>{!signedIn ? "需登录" : active ? "已启用" : "已停用"}</span>
          {plan && <span className="gb-plan">{plan}</span>}
        </div>
        <div className="gb-sub"><span>{identity || "未提供邮箱"}</span>{account.label && account.label !== name && <span>{account.label}</span>}
          <span>{route}</span></div>
      </div>
      <div className="gb-buttons">
        <button type="button" disabled={locked || !active || !signedIn}
          title="向 Grok 查询账号、模型与账单，不发送推理请求，也不使用重置券"
          onClick={() => void board.save({ kind: "sync", account })}><RefreshCw size={14} className={checking ? "spin" : undefined} />同步额度</button>
        <button type="button" disabled={locked || !active && !signedIn} onClick={() => edit({ kind: "status", account })}>
          <Power size={14}/>{active ? "停用" : "启用"}</button>
      </div>
    </header>
    <div className="gb-stats">
      <Rate account={account} meter={meter} disabled={locked} edit={() => edit({ kind: "rpm", account })} />
      <Allowance account={account} now={now} />
      <div className="gb-measure gb-reset">
        <div className="gb-caption"><span>上游重置时间</span></div>
        <div className="gb-value" title={stamp(quota.end)}><strong>{stamp(quota.end, true)}</strong></div>
        <small className={quota.historical ? "gb-alert" : ""}>{quota.reset}</small>
        <small>下次检查 {nextCheck(account, schedule)}</small>
      </div>
    </div>
    <div className="gb-foot">
      <div className="gb-sync">
        <span className={account.sync_failed ? "gb-alert" : ""}>
          {account.sync_failed ? <CircleAlert /> : <CalendarClock />}
          {account.sync_failed ? "同步失败 · 最近有效" : "额度更新"} {stamp(account.observed_at, true)}
        </span>
        {login?.needs_attention && <span className="gb-alert">登录检查异常</span>}
      </div>
      <button type="button" className="ghost gb-link" disabled={board.opening || !!board.busy} onClick={() => void board.login(false, name)}>
        <KeyRound size={14} />管理登录<ArrowUpRight size={13} />
      </button>
    </div>
    <details className="gb-more">
      <summary><ChevronDown size={14} />登录与额度明细</summary>
      <dl>
        <div><dt>OAuth 绑定</dt><dd>{login ? (login.status === "active" ? "已绑定" : "已登出") + " · " + login.id.slice(0, 8) : "无绑定记录"}</dd></div>
        <div><dt>最近登录检查</dt><dd>{stamp(login?.checked_at)}</dd></div>
        <div><dt>并发上限</dt><dd>{concurrency ?? "未单独限制"}</dd></div>
        <div><dt>额度周期开始</dt><dd>{stamp(quota.start)}</dd></div>
        <div><dt>额度周期结束</dt><dd>{stamp(quota.end)}</dd></div>
        <div><dt>常规同步计划</dt><dd>{!active || !signedIn ? "暂停" : !schedule ? "未知" : schedule.next_inventory_ms ? stamp(schedule.next_inventory_ms) : "同步中"}</dd></div>
        {billing?.included_limit_cents != null && <div><dt>已用 / 包含额度（美分）</dt><dd>{billing.included_used_cents ?? "—"} / {billing.included_limit_cents}</dd></div>}
        {billing?.prepaid_cents != null && <div><dt>独立预付余额（美分）</dt><dd>{billing.prepaid_cents}</dd></div>}
        <div><dt>自动重置策略</dt><dd>{account.automatic ? "已配置" : "未启用"}</dd></div>
        {account.automatic && <div><dt>策略检查时间</dt><dd>{!active ? "暂停" : !schedule ? "未知" : schedule.policy_running ? "检查中" : schedule.next_policy_ms ? stamp(schedule.next_policy_ms) : "独立检查未运行"}</dd></div>}
      </dl>
      <div className="gb-models"><span>模型目录</span>{account.models.length ? account.models.map(model => <code key={model}>{model}</code>) : <small>暂未同步</small>}</div>
    </details>
  </article>;
}

function Unbound({ rows, edit, board }: { rows: GrokLogin[]; edit: (editor: Editor) => void; board: Dashboard }) {
  if (!rows.length && !board.awaitingLogin) return null;
  return <section className="gb-unbound" aria-label="待绑定登录">
    <div><h2><KeyRound size={16} />待绑定登录 <small>{rows.length}</small></h2>
      <p>在授权窗口完成登录后，返回此页选择要加入账号池的登录。可为不同账号分别授权。</p></div>
    {rows.map(login => <div key={login.id} className="gb-login">
      <div><strong>{login.email || "Grok OAuth"}</strong>
        <small>{login.id.slice(0, 8)} · {stamp(login.created_at)}{login.needs_attention && " · 检查异常"}</small>
      </div>
      <button type="button" disabled={!!board.busy || board.inventoryError} onClick={() => edit({ kind: "bind", login })}>
        <Plus size={14} />加入账号池</button>
    </div>)}
    {!rows.length && <div className="gb-buttons">
      <button type="button" disabled={board.reading || !!board.busy} onClick={board.refresh}>我已完成授权，重新读取</button>
      <button type="button" onClick={board.dismissLogin}>收起提示</button>
    </div>}
  </section>;
}

export default function GrokBuildPage() {
  const board = useGrokBuild();
  const { inventory, activity, notice, inventoryError, activityError, busy } = board;
  const [query, setQuery] = useState(() => new URLSearchParams(location.search).get("account") ?? "");
  const [editor, setEditor] = useState<Editor>();
  const now = activity?.generated_at ?? inventory?.generated_at ?? 0;
  const meters = new Map(activity?.accounts.map(a => [a.name, a]));
  const bindings = new Map(inventory?.logins.map(l => [l.account, l]));
  const unbound = inventory?.logins.filter(l => !l.account && l.status === "active") ?? [];
  const filter = query.trim().toLowerCase();
  const accounts = inventory?.accounts.filter(a => !filter || [a.name, a.email, a.label, a.plan, bindings.get(a.name)?.email]
    .some(text => text?.toLowerCase().includes(filter))) ?? [];
  const edit = (value?: Editor) => { board.dismiss(); setEditor(value); };
  const save = async (change: Change) => {
    if (await board.save(change)) {
      if (change.kind === "bind") setQuery("");
      setEditor(undefined);
    }
  };
  return <div className="console-page gb-page">
    <PageHeader eyebrow="GROK · BUILD" title="Grok Build" description="管理 OAuth 登录、请求速率与订阅额度。所有时间均为北京时间。"
      actions={<>
        <RefreshButton label="刷新列表" onClick={board.refresh} loading={board.reading || !!busy} />
        <button type="button" disabled={board.opening || !!busy} onClick={() => void board.login(false)}>
          <KeyRound size={15}/>登录管理<ArrowUpRight size={14}/></button>
        <button type="button" className="primary" disabled={board.opening || !!busy || !inventory || inventoryError}
          onClick={() => void board.login(true)}><LoginIcon size={15}/>新增登录</button>
      </>}/>
    {notice && !editor && <div className={"gb-notice" + (notice.error ? " error" : "")} role={notice.error ? "alert" : "status"}>
      {notice.error ? <CircleAlert/> : <BadgeCheck/>}<span>{notice.text}</span><button type="button" className="icon-btn ghost" onClick={board.dismiss} aria-label="关闭提示"><X/></button>
    </div>}
    {inventoryError && <ErrorNotice error={"无法读取 Grok 账号，请确认独立网关和管理令牌可用。" + (inventory ? " 保留上次列表，操作已暂停。" : "")} onRetry={board.refresh} />}
    {activityError && !inventoryError && <ErrorNotice error="实时采样中断，当前 RPM 和并发未知。正在自动重连。" onRetry={board.refresh}/>}
    {!inventory && !inventoryError && <LoadingBlock label="正在读取 Grok Build 账号"/>}
    {inventory && <>
      <Summary inventory={inventory} activity={activity} now={now}/>
      <Unbound board={board} rows={unbound} edit={edit} />
      <section className="gb-list" aria-label="账号池">
        <header>
          <h2>账号池 <small>{accounts.length}</small></h2>
          <span className={"gb-live" + (activity ? "" : " offline")}><i/>{activity ? "每 5 秒采样 · " + stamp(now).slice(-8) : "暂无实时数据"}</span>
          <label className="gb-search"><Search size={15} /><input type="search" aria-label="搜索账号" value={query}
            onChange={e => setQuery(e.target.value)} placeholder="搜索账号、邮箱或备注"/></label>
        </header>
        {accounts.map(account => <AccountCard key={account.name} account={account} meter={meters.get(account.name)}
          login={bindings.get(account.name)} board={board} edit={edit} now={now}/>)}
        {!accounts.length && <div className="gb-empty"><UsersRound size={24}/><strong>{filter ? "没有匹配的账号" : "还没有 Grok Build 账号"}</strong>
          {filter ? <button type="button" onClick={() => setQuery("")}>清除筛选</button>
            : <p>{unbound.length ? "选择上方的登录，设置账号名和 RPM。" : "使用「新增登录」授权，再把登录加入账号池。"}</p>}
        </div>}
        <p className="gb-help">实时 RPM 统计网关最近 60 秒发出的模型请求，包含重试。额度按上游账单更新，预付余额单列。刷新列表只读本地记录，同步额度会查询上游。</p>
      </section>
      {editor && <GrokBuildActions editor={editor} inventory={inventory} busy={!!busy} paused={inventoryError} error={notice?.error ? notice.text : undefined}
        submit={save} close={() => edit(undefined)} />}
    </>}
  </div>;
}
