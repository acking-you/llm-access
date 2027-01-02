import { useEffect, useMemo, useState } from "react";
import { gatewayApi } from "../gateway-api";
import { stamp, type RefusalPage } from "../kiro-refusals";
import { securityDate, securityLabels, securitySource, type SecurityBrief } from "../kiro-security";
import { refusalSignals } from "../refusal-signals";

type Props = { data: RefusalPage; filter: (value: string, account?: boolean) => void };

export function KiroRefusalSignals({ data, filter }: Props) {
  const [brief, setBrief] = useState<SecurityBrief | null>();
  const day = securityDate(data.as_of_ms);
  useEffect(() => {
    const ctrl = new AbortController();
    setBrief(undefined);
    gatewayApi.kiroSecurityBrief({day, offset:0}, ctrl.signal, 100).then(result => {
      if (!ctrl.signal.aborted) setBrief(result);
    }).catch(() => { if (!ctrl.signal.aborted) setBrief(null); });
    return () => ctrl.abort();
  }, [day, data.as_of_ms]);
  const { changes, sessions, tools, restrictions } = useMemo(() =>
    refusalSignals(data.samples, brief?.events ?? [], data.as_of_ms), [data, brief]);

  return <section className="kr-panel kr-signals" aria-label="拒答与目录变动">
    <div className="kr-line"><h2>拒答与目录变动</h2><small>{day} · 北京时间</small></div>
    <div className="kr-patterns">
      <div><b>模型受限回执 · {restrictions.length} 个账号</b>
        {restrictions.length === 0 && <small>当前样本未见访问限制</small>}
        {restrictions.slice(0, 5).map(name =>
          <button className="kr-match" key={name} onClick={()=>filter(name,true)}>{name}</button>)}</div>
      {([["同一会话跨号拒答",sessions],["同一工具目录跨号拒答",tools]] as const).map(([label,groups]) =>
        <div key={label}><b>{label} · {groups.length} 组</b>
          {groups.length === 0 && <small>可关联样本中未发现</small>}
          {groups.slice(0,5).map(group => <button className="kr-match" key={group.tag}
            onClick={()=>filter(group.tag)}>{group.tag.slice(0,10)} · {group.accounts} 个账号</button>)}</div>)}
    </div>
    <small>统计近 24 小时已加载的业务样本，每组最多列出 5 项。只有记录了匿名会话或目录指纹的样本才能关联。</small>
    {brief === undefined ? <p>读取今日目录事件…</p>
      : brief === null ? <p role="alert">目录事件读取失败，仍可查看拒答样本。</p>
      : <>
        {changes.length === 0 && <p>今日已加载的事件中没有 Claude 权限变动。</p>}
        {changes.length > 0 && <div className="kr-changes">{changes.map(({event:e,count,restrictions:limited}) =>
          <div key={e.id}>
            <div><b>{e.account_name}</b><small>{stamp(e.observed_at_ms)} · {securitySource(e.source)}</small></div>
            <strong data-kind={e.kind}>{securityLabels[e.kind]}</strong>
            <span>{count ? "发现前 24 小时有 " + count + " 条拒答，其中 " + limited + " 条模型受限" : "发现前 24 小时无可关联样本"}</span>
            <button className="ghost" onClick={()=>filter(e.account_name,true)}>按账号查样本</button>
          </div>)}</div>}
        <small>按目录发现时间关联，无法由此确定实际变动时刻或原因。{brief.events.length < brief.total &&
          "仅加载最近 " + brief.events.length + " 个事件。"}{data.samples.length < data.total && "拒答样本仅含最近 " + data.samples.length + " 条。"}
          <a href="/console/kiro/claude-access">查看每日安全简报 ↗</a></small>
      </>}
  </section>;
}
