import { ArrowUpRight, CalendarDays, ChevronLeft, ChevronRight, CircleHelp, Coins, Grid2X2, MessagesSquare, RefreshCw, Search } from "lucide-react";
import { useEffect, useMemo, useState } from "react";
import { ErrorNotice, LoadingBlock, PageHeader } from "../components";
import { gatewayApi } from "../gateway-api";
import { balance, beijing, credits, hourCredits, metered, portion, usageByKey, type CreditDay, type CreditOverview } from "../kiro-credits";
import "./credits.css";

const groups = [
  ["claude", "有 Claude", "至少一款 Claude 目前可用"],
  ["absent", "无 Claude", "完整目录中没有 Claude 模型"],
  ["limited", "Claude 受限", "目录中有 Claude，但需确认许可或全部处于冷却中"],
  ["unknown", "权限待确认", "没有可用的完整目录，或登录范围已改变"],
] as const;

function dateTime(time: number | null) {
  return time ? beijing(time, true).slice(5) + " " + beijing(time) : "未记录";
}
function Pool({ view }: { view: CreditOverview }) {
  const total = view.total;
  const visible = groups.filter(([id]) => id !== "limited" || view.limited.identities);
  const known = total.identities - total.provider_missing;
  const share = portion(total.provider_remaining, total.provider_limit);
  return <section className="kc-panel kc-pool" aria-label="账号池余额">
    <div className="kc-topline">
      <div>
        <h2><Coins size={17} />账号池余额</h2>
        <span>{view.enabled_rows} 条启用记录 · {total.identities} 个去重账号</span>
      </div>
      <span title="读取网关已保存的余额和模型目录，不发起上游探测">快照 {dateTime(view.as_of_ms)}</span>
    </div>
    <div className="kc-balance">
      <div className="kc-primary">
        <span>上游剩余积分</span>
        <strong title={known ? credits(total.provider_remaining, true) : undefined}>{balance(total)}</strong>
        <p>{known && total.provider_limit > 0 ? <>占总额度 {credits(share)}% · {credits(total.provider_limit)} 积分</> : "暂无可计算的额度比例"}</p>
      </div>
      <div className="kc-groups">
        <div className="kc-rail" aria-hidden>
          {visible.map(([id]) => <i key={id} className={"kc-" + id} style={{ width: portion(view[id].provider_remaining, total.provider_remaining) + "%" }} />)}
        </div>
        <div className="kc-split">
          {visible.map(([id, label, tip]) => {
            const group = view[id];
            return <div key={id} className={"kc-cell kc-" + id} title={tip}>
              <span><i />{label} <small>{group.identities} 个</small></span>
              <strong title={credits(group.provider_remaining, true)}>{balance(group)}</strong>
              <p>{group.provider_missing > 0 ? group.provider_missing + " 个余额未知" :
                group.identities ? group.funded + " 个就绪且高于保留线" : "暂无账号"}</p>
            </div>;
          })}
        </div>
      </div>
    </div>
    <details className="kc-details">
      <summary>
        <span>网关余额 <b>{total.identities > total.missing ? credits(total.remaining) : "—"}</b></span>
        <span>就绪账号扣除保留线后 <b>{credits(total.above_floor)}</b></span>
        {!!total.stale && <span className="kc-caution">{total.stale} 个余额较旧</span>}
        {!!total.provider_missing && <span className="kc-caution">{total.provider_missing} 个余额未知</span>}
        <span className="kc-end"><CircleHelp size={14}/> 口径与明细 <ChevronRight size={14}/></span>
      </summary>
      <div className="kc-notes">
        <div className="kc-overflow">
          <table aria-label="分池余额明细">
            <thead><tr><th>权限</th><th>去重账号</th><th>上游剩余</th><th>网关余额</th><th>扣保留线后</th><th>最近余额同步</th></tr></thead>
            <tbody>{[...visible, ["disabled", "已停用", "单列，不计入启用总额"] as const].map(([id, label, tip]) => {
              const group = view[id];
              return <tr key={id}><td title={tip}>{label}</td><td>{group.identities}</td><td>{balance(group)}</td>
                <td>{group.missing && group.missing === group.identities ? "—" : credits(group.remaining)}</td>
                <td>{id === "disabled" ? "—" : credits(group.above_floor)}</td><td>{dateTime(group.latest_ms)}</td></tr>;
            })}</tbody>
          </table>
        </div>
        <p>同一上游身份只计最近一份余额，合并 {view.aliases} 条重复记录。缺少上游 ID 的 {view.unidentified} 条按账号名单计。已停用 {view.disabled_rows} 条，独立余额不计入总额。</p>
        <p>上游剩余按最近同步值合计，缺失不填零。网关余额含 {total.manual} 个手动预算，{total.incomplete} 个计量不完整，余额可能偏高。扣除保留线只统计就绪且超过保留线的账号，实际调度还受模型、分组和限流影响。</p>
        <p>余额同步范围 {dateTime(total.oldest_ms)} 至 {dateTime(total.latest_ms)}，超过 24 小时或缺少同步时间标为较旧。权限依据最近的完整目录和模型冷却状态。</p>
      </div>
    </details>
  </section>;
}

function Hourly({ day }: { day: CreditDay }) {
  const [highlight, setHighlight] = useState<number | null>(null);
  const max = Math.max(...day.hourly.map(h => h.credits), 0);
  const latest = Math.min(23, Math.floor((day.as_of_ms - day.start_ms) / 3600_000));
  const peak = day.hourly.findIndex(row => row.credits === max);
  const current = highlight ?? (max ? peak : latest);
  const incomplete = day.archive?.incomplete_hours.some(Boolean);
  function hour(index: number) { return String(index).padStart(2, "0") + ":00"; }
  return <div className="kc-hourly" role="group" aria-label="分时消耗">
    <div className="kc-hour-label">
      <span className="kc-key"><i />业务 <i />审核</span>
      <span>{!incomplete && highlight === null && max > 0 ? "峰值 " : ""}{hour(current)} · {hourCredits(day,current)}</span>
    </div>
    <div className="kc-bars" onMouseLeave={() => setHighlight(null)}>
      {day.hourly.map((row, i) => {
        const gap = day.archive?.incomplete_hours[i];
        const label = gap ? hour(i) + " · 明细不全 · " + hourCredits(day,i)
          : hour(i) + " · 业务 " + credits(row.credits - row.review_credits, true) + " · 审核 " + credits(row.review_credits, true);
        const height = row.credits > 0 ? Math.max(3, portion(row.credits, max)) : 0;
        return <button type="button" className={current === i ? "kc-active" : ""} data-gap={gap || undefined} disabled={i > latest} key={i} title={label} aria-label={label}
          onMouseEnter={() => setHighlight(i)} onFocus={() => setHighlight(i)} onBlur={() => setHighlight(null)} onClick={() => setHighlight(i)}>
          <span style={{ height: height + "%" }}><i style={{ height: portion(row.review_credits, row.credits) + "%" }} /></span>
          {(i % 4 === 0 || i === 23) && <small>{String(i).padStart(2,"0")}</small>}
        </button>;
      })}
    </div>
  </div>;
}

function KeyTable({ day }: { day: CreditDay }) {
  const [search, setSearch] = useState("");
  const [sort, setSort] = useState<"credits" | "reviews" | "requests" | "missing">("credits");
  const [limit, setLimit] = useState(20);
  const list = useMemo(() => day.keys.filter(k =>
    (k.key_name + " " + k.key_id).toLowerCase().includes(search.toLowerCase().trim()))
    .sort((a,b) => b[sort] - a[sort] || b.credits - a.credits), [day, search, sort]);
  return <div className="kc-by-key">
    <div className="kc-gridhead">
      <h2>按 Key 消耗 <small>{list.length}</small></h2>
      <label className="kc-search"><Search size={14} /><input type="search" aria-label="查找 Key" placeholder="搜索名称或 ID" value={search}
        onChange={e => { setSearch(e.target.value); setLimit(20); }} /></label>
    </div>
    <table className="kc-keys" aria-label="各 Key 的每日消耗">
      <thead><tr><th>Key</th>
        {([["credits","总积分"],["requests","业务请求"],["reviews","审核次数"]] as const).map(([field,label]) =>
          <th key={field} aria-sort={sort === field ? "descending" : "none"}><button onClick={() => setSort(field)}>{label}{sort === field && " ↓"}</button></th>)}
        <th>其中审核积分</th>
        <th aria-sort={sort === "missing" ? "descending" : "none"}><button onClick={() => setSort("missing")}>计量不全{sort === "missing" && " ↓"}</button></th>
        <th>操作</th></tr></thead>
      <tbody>{list.slice(0, limit).map(row => {
        const share = portion(row.credits, day.totals.credits);
        return <tr key={row.key_id}>
          <td title={row.key_id}><strong>{row.key_name || row.key_id || "未归属"}</strong><small>最近 {beijing(row.last_at_ms)}</small></td>
          <td data-label="总积分" className="kc-spent">
            <strong title={row.metered || row.credits > 0 ? credits(row.credits,true) : "暂无计量"}>{metered(row,false,true)}</strong>
            <span><i><b style={{width:share + "%"}} /></i>{day.totals.credits && (row.metered || row.credits > 0) ? credits(share) + "%" : "—"}</span>
          </td>
          <td data-label="业务请求">{credits(row.requests)}</td>
          <td data-label="审核次数">{credits(row.reviews)}</td>
          <td data-label="审核积分">{metered(row,true,true)}</td>
          <td data-label="计量不全" className={row.missing ? "kc-caution" : ""}>{row.missing}</td>
          <td><div className="kc-row-actions">
            {row.key_id && row.requests > 0 && (row.catalog_records || day.archive?.unavailable_segments
              ? <span className="kc-caution">明细不全</span>
              : <a href={usageByKey(row.key_id, day)} title="查看这一天的业务请求，审核回执归在原请求下">追踪<ArrowUpRight size={13} /></a>)}
            {row.key_id && <a aria-label={"用 " + (row.key_name || row.key_id) + " 对话"} href={"/console/kiro/chat?key=" + encodeURIComponent(row.key_id)}><MessagesSquare size={15}/>对话</a>}
          </div></td>
        </tr>;
      })}</tbody>
    </table>
    {!list.length && <p className="kc-empty">{search ? "没有匹配的 Key" : day.archive?.unavailable_segments ? "当天明细不全，暂无可核实的消耗" : "这一天还没有已入库的 Kiro 用量记录"}</p>}
    {limit < list.length && <button className="ghost" onClick={() => setLimit(limit+20)}>再显示 20 条</button>}
    <p className="kc-foot">按实际扣费 Key 统计，审核积分已包含在总积分中。业务请求按整条 Usage 计一次，包含失败请求。独立审核回执按审核 Key 归属，不重复累计重试明细。</p>
  </div>;
}

export default function CreditsPage() {
  const [view, setView] = useState<CreditOverview>();
  const [day, setDay] = useState<CreditDay>();
  const [offset, setOffset] = useState(0);
  const [refresh, setRefresh] = useState(0);
  const [poolError, setPoolError] = useState("");
  const [dayError, setDayError] = useState("");
  const [loading, setLoading] = useState(false);
  const [reading, setReading] = useState(false);
  useEffect(() => {
    const abort = new AbortController();
    setPoolError(""); setReading(true);
    void Promise.resolve().then(() => {
      abort.signal.throwIfAborted();
      return gatewayApi.creditOverview(abort.signal);
    })
      .then(data => { if (!abort.signal.aborted) setView(data); })
      .catch(() => { if (!abort.signal.aborted) setPoolError("账号余额读取失败，请稍后重试。"); })
      .finally(() => { if (!abort.signal.aborted) setReading(false); });
    return () => abort.abort();
  }, [refresh]);
  useEffect(() => {
    const abort = new AbortController();
    setDayError(""); setLoading(true);
    void Promise.resolve().then(() => {
      abort.signal.throwIfAborted();
      return gatewayApi.creditDay(offset, abort.signal);
    })
      .then(data => { if (!abort.signal.aborted) setDay(data); })
      .catch(() => { if (!abort.signal.aborted) setDayError("未能读取所选日期的计量数据，请稍后重试或检查日志保留周期。"); })
      .finally(() => { if (!abort.signal.aborted) setLoading(false); });
    return () => abort.abort();
  }, [offset, refresh]);
  useEffect(() => {
    if (!day || dayError) return;
    // Update the selected relative day once at the next Beijing midnight.
    // Derive the delay from the service clock, independent of browser zone.
    const wait = 86_400_000 - ((day.as_of_ms + 28_800_000) % 86_400_000);
    const timer = window.setTimeout(() => setRefresh(n => n + 1), wait + 2000);
    return () => window.clearTimeout(timer);
  }, [day, dayError]);
  const read = () => setRefresh(n => n + 1);
  const select = (delta: number) => { if (delta !== offset) { setDay(undefined); setOffset(delta); } };
  return <div className="console-page kc-page">
    <PageHeader eyebrow="KIRO · CREDITS" title="积分看板"
      description="查看当前账号余额和每日实际计量。时间均为北京时间（UTC+8）。"
      actions={<>
        <a href="/console/kiro/claude-access"><Grid2X2 size={15}/>账号看板</a>
        <button disabled={loading || reading} onClick={read} title="只读取现有快照，不发起模型探测">
          <RefreshCw className={loading || reading ? "spin" : ""} size={14}/>读取最新数据
        </button>
      </>} />
    {poolError && <ErrorNotice error={poolError} onRetry={read} />}
    {view ? <Pool view={view}/> : !poolError && <LoadingBlock label="正在合并账号余额"/>}
    <section className="kc-panel kc-day" aria-label="每日消耗">
      <div className="kc-topline">
        <div><h2><CalendarDays size={16}/>{offset === 0 ? "今日消耗" : offset === 1 ? "昨日消耗" : "当日消耗"}</h2>
          {day && <span>{beijing(day.start_ms, true)}{offset === 0 ? " · 读取于 " + beijing(day.as_of_ms) : " · 全天"}</span>}</div>
        <div className="kc-calendar">
          <button className="ghost" disabled={loading || offset === 6} onClick={() => select(offset+1)} aria-label="前一天"><ChevronLeft size={16}/></button>
          <button disabled={loading || !offset} className="ghost" onClick={() => select(0)}>今天</button>
          <button className="ghost" disabled={loading || !offset} onClick={() => select(offset-1)} aria-label="后一天"><ChevronRight size={16}/></button>
        </div>
      </div>
      {dayError && <ErrorNotice error={dayError} onRetry={read} />}
      {!day && !dayError && <LoadingBlock label="正在合并在线用量和历史归档"/>}
      {day && <>
        <div className="kc-series">
          <div className="kc-primary">
            <span>已计量积分{(day.totals.missing > 0 || day.archive?.unavailable_segments || day.archive?.recovered_segments) ? <small className="kc-caution"> · 已知下限</small> : null}</span>
            <strong title={metered(day.totals,false,true)}>{!day.totals.metered && !day.totals.credits && day.archive?.unavailable_segments ? "—" : metered(day.totals)}</strong>
            <p>{credits(day.totals.requests)} 次业务请求 · {day.totals.reviews} 次审核</p>
            <p>其中审核消耗 {metered(day.totals,true,true)} 积分</p>
          </div>
          <Hourly day={day} key={day.start_ms}/>
        </div>
        {!!day.archive?.recovered_segments && <p className="kc-explain" role="status">
          {day.archive.recovered_segments} 个归档缺少明细。已按 Key 补入 {day.archive.unallocated.catalog_records} 条记录的汇总，共 {credits(day.archive.unallocated.credits)} 积分。
          斜线时段仅列可核实的明细，汇总部分不分摊到小时。
        </p>}
        {!!day.archive?.unavailable_segments && <p className="kc-explain" role="status">{day.archive.unavailable_segments} 个归档无法核实，未计入总额。斜线时段的明细不完整。</p>}
        {day.totals.missing > 0 && <p className="kc-explain">{day.archive?.recovered_segments ? "至少 " : ""}{day.totals.missing} 条记录的积分回执缺失或不完整，可能包含本地结束的请求。这里只累加已知数值。</p>}
        {offset === 0 && <p className="kc-foot">消耗随 Usage 分批入库。在途请求和最近几分钟的用量可能稍后出现。</p>}
        <KeyTable day={day} key={day.start_ms}/>
      </>}
    </section>
  </div>;
}
