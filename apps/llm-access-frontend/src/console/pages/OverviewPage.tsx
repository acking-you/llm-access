import { Activity, ArrowUpRight, BrainCircuit, GitBranch, ShieldCheck } from "lucide-react";
import { useState } from "react";
import { api } from "../../api";
import { PageHeader, RefreshButton } from "../components";
import { gatewayApi } from "../gateway-api";
import { compactNumber, pathValue, text } from "../model";
import { useConsoleLoad } from "../use-console-load";

async function snapshot(signal: AbortSignal) {
  const [traffic, gate, loop, reviewer, cache, journal] = await Promise.allSettled([
    gatewayApi.metrics("kiro", "all", "1h", signal),
    api.moderationKeywords(1, 0, "", signal),
    api.loop(signal),
    gatewayApi.reviewKeys(signal),
    gatewayApi.cacheStats(signal),
    gatewayApi.journalStatus(signal),
  ]);
  return {
    traffic: traffic.status === "fulfilled" ? traffic.value.summary : null,
    gate: gate.status === "fulfilled" ? gate.value.stats : null,
    loop: loop.status === "fulfilled" ? loop.value : null,
    reviewer: reviewer.status === "fulfilled" ? reviewer.value.selected?.name ?? "未选择" : null,
    cache: cache.status === "fulfilled" ? pathValue(cache.value, "prefix_tree.resident_tokens") : null,
    worker: journal.status === "fulfilled" ? pathValue(journal.value, "worker.state") : null,
  };
}

export function OverviewPage({ onNavigate }: { onNavigate: (route: string) => void }) {
  const [data, apply] = useState<Awaited<ReturnType<typeof snapshot>>>();
  const { loading, load } = useConsoleLoad(snapshot, apply);
  const unknown = loading ? "读取中…" : "无法读取";
  const metric = (field: string) => {
    const value = pathValue(data?.traffic, field);
    return typeof value === "number" ? compactNumber(value) : "—";
  };
  const gate = data?.gate;
  const loop = data?.loop;
  const tracks = [
    { id: "moderation", icon: ShieldCheck, title: "同步审核", detail: "关键词、白名单与封禁会话",
      state: gate ? (gate.loaded ? gate.banned_session_count + " 个封禁会话" : "门禁未加载") : unknown },
    { id: "runtime-settings", icon: Activity, title: "Thinking Guard", detail: "共享审核密钥与超时设置", state: data?.reviewer ?? unknown },
    { id: "fallback", icon: GitBranch, title: "推理回退", detail: "按密钥编辑路由图，预演模型匹配", state: metric("failover_request_count") + " 次切换请求" },
    { id: "ai-review", icon: BrainCircuit, title: "AI 复核", detail: "独立处理已记录的命中，查看模型判定",
      state: !loop ? unknown : loop.last_error ? "上次运行异常" : loop.current_run_id ? "运行中" : loop.enabled ? "等待调度" : "已暂停" },
  ];
  return <div className="console-page">
    <PageHeader eyebrow="KIRO API" title="运行总览" description="最近一小时的 Kiro 请求，以及当前审核和路由状态。"
      actions={<RefreshButton loading={loading} onClick={() => void load()} />} />
    <div className="ops-metrics">
      {[
        ["请求量", "total_requests", "usage"], ["成功", "ok_requests", "monitor"],
        ["非成功", "non_ok_requests", "monitor"], ["发生切换", "failover_request_count", "usage"],
      ].map(([title, field, route]) => <button key={field} onClick={() => onNavigate(route)}>
        <span>{title}<ArrowUpRight size={14}/></span><strong>{metric(field)}</strong>
      </button>)}
    </div>
    {!loading && !data?.traffic && <p role="alert">暂时无法获取请求统计，请检查管理端连接。</p>}
    <div className="ops-split">
      <section className="ops-card"><h2>审核与路由</h2>
        {tracks.map(({ id, icon: Icon, title, state, detail }) =>
          <button className="ops-track" key={id} onClick={() => onNavigate(id)}>
            <Icon size={18}/><span><b>{title}</b><small>{detail}</small></span>
            <span>{state}</span><ArrowUpRight size={15}/>
          </button>)}
      </section>
      <section className="ops-card"><h2>运行状态</h2>
        {[
          ["门禁关键词", gate ? compactNumber(gate.keyword_count) : unknown, "moderation"],
          ["累计拦截请求", gate ? compactNumber(gate.blocked_requests_total) : unknown, "moderation"],
          ["缓存 Token", typeof data?.cache === "number" ? compactNumber(data.cache) : unknown, "kiro-runtime"],
          ["日志归档", text(data?.worker, unknown), "journal"],
        ].map(([label, value, route]) => <button className="ops-stat" key={label} onClick={() => onNavigate(route)}>
          {label}<b>{value}</b>
        </button>)}
      </section>
    </div>
  </div>;
}
