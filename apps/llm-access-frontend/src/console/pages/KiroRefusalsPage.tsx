import { useEffect, useState } from "react";
import { ArrowUpRight, RefreshCw } from "lucide-react";
import { PageHeader, Pill } from "../components";
import { gatewayApi } from "../gateway-api";
import { inputs, labelFor, refusalLink, refusalNames, stamp, type RefusalPage } from "../kiro-refusals";
import "./kiro-refusals.css";

const LIMIT = 16;
export default function KiroRefusalsPage() {
  const [data, setData] = useState<RefusalPage>();
  const [rev, refresh] = useState(0);
  const [now, tick] = useState(Date.now);
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);
  const [query, setQuery] = useState("");
  const [reason, setReason] = useState("");
  const [kind, setKind] = useState("");
  const [active, setActive] = useState(false);
  const [page, setPage] = useState(0);
  useEffect(() => {
    const stop = new AbortController();
    setLoading(true); setError("");
    gatewayApi.kiroRefusals(stop.signal).then(d => {
      if (!stop.signal.aborted) {setData(d); setPage(0); tick(Date.now());}
    }).catch(e => {if (!stop.signal.aborted) setError(e instanceof Error ? e.message : "读取失败");})
      .finally(() => {if (!stop.signal.aborted) setLoading(false);});
    return () => stop.abort();
  }, [rev]);
  useEffect(() => {
    const timer = window.setInterval(() => tick(Date.now()), 10000);
    return () => window.clearInterval(timer);
  }, []);
  const rows = data?.samples ?? [];
  const cooling = rows.filter(s => data?.enabled && s.until_ms > now);
  const list = (active ? cooling : rows).filter(s => (!reason || s.reason === reason)
    && (!kind || kind === s.input_kind)
    && [s.account_name,s.key_name,s.model,s.history_tag,s.usage_id].some(t => t?.toLowerCase().includes(query.trim().toLowerCase())));
  const pages = Math.max(1,Math.ceil(list.length / LIMIT));
  const cursor = Math.min(page,pages-1);
  const max = Math.max(1,...Object.keys(refusalNames).map(k => rows.filter(s => s.reason === k).length));
  return <div className="console-page kr-page">
    <PageHeader title="拒答与冷却" eyebrow="KIRO · REFUSALS"
      description="查看 Kiro 上游实际回执。一次会话拒答不能证明账号已失去 Claude 权限。"
      actions={<><a className="ghost" href="/console/kiro/claude-access">账号看板</a>
        <button className="ghost" disabled={loading} onClick={()=>refresh(rev+1)}><RefreshCw size={14}/> {loading?"读取中":"刷新快照"}</button></>}/>
    {error && <div role="alert">{error}</div>}
    {data && <>
      {data.storage_degraded && <p role="alert">本次运行期间出现过索引写入异常，请结合 Usage 核实。</p>}
      {!data.enabled && <p role="alert">当前实例已停用拒答保护，下方为历史快照。</p>}
      <div className="kr-stats">
        <div><span>整号冷却</span><b>{data.active_accounts}</b><small>快照时去重账号</small></div>
        <div><span>受保护历史</span><b>{data.active_histories}</b><small>相同历史不再换号重试</small></div>
        <div><span>拒答样本</span><b>{data.total}</b><small>近 7 天已保留的索引</small></div>
        <div><span>含工具回传</span><b>{rows.filter(s=>s.tool_results>0).length}</b><small>当前加载的 {rows.length} 条中</small></div>
      </div>
      <section className="kr-panel">
        <div className="kr-line"><h2>回执分布</h2><small>快照 {stamp(data.as_of_ms)} · 北京时间</small></div>
        <div className="kr-bars">{Object.entries(refusalNames).map(([k,label])=>{
          const count=rows.filter(s=>s.reason===k).length;
          return <button type="button" key={k} aria-pressed={k===reason} onClick={()=>{setReason(k===reason?"":k);setPage(0);}}>
            <span>{label}</span><b>{count}</b><i><em style={{width:(100*count/max)+"%"}}/></i>
          </button>;
        })}</div>
        <p>首次明确拒答后整号暂停 {Math.round(data.window_ms/60000)} 分钟。命中已拒历史时不新增样本，也不延长冷却。后续节点按 Key 策略执行。</p>
      </section>
      <section className="kr-panel">
        <div className="kr-line"><h2>样本复盘</h2><small>{list.length} / {rows.length} 条{data.total>rows.length && " · 只展示最近 "+rows.length+" 条"}</small></div>
        <div className="kr-controls">
          <input placeholder="搜索账号、Key 名、模型、历史标识或 Usage" aria-label="搜索拒答样本" value={query} onChange={e=>{setQuery(e.target.value);setPage(0);}}/>
          <select aria-label="输入类型" value={kind} onChange={e=>{setKind(e.target.value);setPage(0);}}>
            <option value="">全部输入</option>{Object.entries(inputs).map(([key,value])=><option key={key} value={key}>{value}</option>)}
          </select>
          <label><input type="checkbox" checked={active} onChange={e=>{setActive(e.target.checked);setPage(0);}}/> 仅冷却中</label>
          <button className="ghost" onClick={()=>{setQuery("");setKind("");setReason("");setPage(0);setActive(false);}}>清除筛选</button>
        </div>
        {list.length===0 && <div className="kr-empty">{rows.length?"筛选范围内没有样本":"还没有记录到上游拒答。索引从此版本启用时开始累计。"}</div>}
        {list.slice(cursor*LIMIT,(cursor+1)*LIMIT).map((s,i)=><article key={String(s.usage_id)+i}>
          <div><b>{s.account_name}</b><small>{s.key_name||"内部判定"} · {s.model}</small><small>{stamp(s.observed_at_ms)}</small></div>
          <div><span>{labelFor(s.reason)}</span><small>{inputs[s.input_kind]} · {s.messages} 条消息 · {s.tool_results} 回传 · {s.tool_errors} 错误</small>
            {s.history_tag && <button type="button" className="kr-match" title="筛选同一段历史" onClick={()=>{setQuery(s.history_tag||"");setPage(0);}}>{s.history_tag}</button>}</div>
          <div>{data.enabled && now<s.until_ms ? <Pill tone="warning">还剩 {Math.ceil((s.until_ms-now)/60000)} 分钟</Pill>:<Pill>窗口已结束</Pill>}
            <small>{stamp(s.until_ms)} 到期</small><small>{s.downstream_started?"已输出 · 不重试":s.fallback_eligible?"可转交后续节点":"无安全转交路径"}</small></div>
          {s.usage_id?<a href={refusalLink(s.usage_id)}>样本与链路 <ArrowUpRight size={14}/></a>:<small>未关联 Usage</small>}
        </article>)}
        <div className="kr-line"><small>第 {cursor+1} / {pages} 页 · 原始回执和最终结果见 Usage</small>
          <div><button className="ghost" disabled={!cursor} onClick={()=>setPage(cursor-1)}>上一页</button>
          <button className="ghost" disabled={cursor+1>=pages} onClick={()=>setPage(cursor+1)}>下一页</button></div></div>
      </section>
    </>}
  </div>;
}
