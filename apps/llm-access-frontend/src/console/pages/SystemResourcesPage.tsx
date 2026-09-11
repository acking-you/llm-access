import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ChevronDown, RefreshCw } from "lucide-react";
import { fetchWithLifecycle } from "../../request-lifecycle";
import "./system-resources.css";
import { gatewayApi } from "../gateway-api";
import { ErrorNotice, PageHeader, Panel, Pill, StatStrip } from "../components";
import { formatBytes } from "../model";

type Metrics = Record<string, number | null>;
type Entity = { id: string; label: string; metrics: Metrics };
type Process = Entity & { pid: number; ppid: number; name: string; service: string; state: string; started_at_ms: number; cgroup?: string | null };
type Snapshot = { host: string; kernel: string; sampled_at_ms: number; sample_duration_ms: number; cpu_count: number; metrics: Metrics; processes: Process[]; cgroups: Entity[]; disks: Entity[]; networks: Entity[]; filesystems: Entity[]; warnings: string[] };
type Point = { sampled_at_ms: number; metrics: Metrics };

const windows: Record<string, number> = { "15m": 900_000, "1h": 3_600_000, "6h": 21_600_000, "24h": 86_400_000 };
const resolutions: Record<string, number> = { auto: 0, "1m": 60_000, "5m": 300_000, "15m": 900_000, "1h": 3_600_000, "6h": 21_600_000, "1d": 86_400_000 };
const resolutionLabel: Record<string, string> = { auto: "自动（最多 180 点）", "1m": "1 分钟", "5m": "5 分钟", "15m": "15 分钟", "1h": "1 小时", "6h": "6 小时", "1d": "1 天" };
const historyPointCount = (windowKey: string, resolutionKey: string) => resolutionKey === "auto" ? 180 : Math.min(360, Math.max(2, Math.ceil((windows[windowKey] ?? windows["1h"]) / (resolutions[resolutionKey] ?? resolutions.auto))));
const num = (metrics: Metrics | undefined, key: string) => { const value = metrics?.[key]; return typeof value === "number" && Number.isFinite(value) ? value : null; };
const percent = (value: number | null) => value == null ? "—" : `${value.toFixed(1)}%`;
const integer = (value: number | null) => value == null ? "—" : Math.round(value).toLocaleString();
const bytes = (value: number | null) => value == null ? "—" : formatBytes(value);
const rateBytes = (value: number | null) => value == null ? "—" : `${formatBytes(value)}/s`;

function tokenHeaders(): HeadersInit { const token = gatewayApi.getAdminToken(); return token ? { "x-admin-token": token } : {}; }
async function monitorFetch<T>(path: string, signal: AbortSignal): Promise<T> { const response = await fetchWithLifecycle(path, { headers: tokenHeaders(), credentials: "same-origin", signal }, { timeoutMs: 10000 }); if (!response.ok) throw new Error(`${response.status} ${response.statusText}`); return response.json() as Promise<T>; }

type ChartSeries = { metric: string; label: string; color: string; format?: (value: number | null) => string };

function ChartMenu({ label, value, options, onChange }: { label: string; value: string; options: Array<{ value: string; label: string; disabled?: boolean }>; onChange: (value: string) => void }) {
  const [open, setOpen] = useState(false);
  const ref = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!open) return;
    const close = (event: PointerEvent) => { if (!ref.current?.contains(event.target as Node)) setOpen(false); };
    const escape = (event: KeyboardEvent) => { if (event.key === "Escape") setOpen(false); };
    document.addEventListener("pointerdown", close); document.addEventListener("keydown", escape);
    return () => { document.removeEventListener("pointerdown", close); document.removeEventListener("keydown", escape); };
  }, [open]);
  const selected = options.find((option) => option.value === value);
  return <div className="llm-resource-menu" ref={ref}><span className="llm-resource-menu-label">{label}</span><button type="button" className="llm-resource-menu-trigger" aria-haspopup="listbox" aria-expanded={open} onClick={() => setOpen((current) => !current)}>{selected?.label ?? value}<ChevronDown size={13}/></button>{open ? <div className="llm-resource-menu-list" role="listbox" aria-label={label}>{options.map((option) => <button type="button" role="option" aria-selected={option.value === value} disabled={option.disabled} key={option.value} onClick={() => { if (!option.disabled) { onChange(option.value); setOpen(false); } }}>{option.label}</button>)}</div> : null}</div>;
}

function InteractiveChart({ points, series, hoverAt, onHoverAt }: { points: Point[]; series: ChartSeries[]; hoverAt: number | null; onHoverAt: (value: number | null) => void }) {
  const values = series.map((item) => points.map((p) => num(p.metrics, item.metric) ?? 0));
  const known = values.flat();
  if (points.length < 2) return <div className="console-empty-state">等待两个采样点</div>;
  const min = Math.min(...known); const max = Math.max(...known); const span = max - min || 1;
  const start = points[0].sampled_at_ms;
  const duration = Math.max(1, points[points.length - 1].sampled_at_ms - start);
  const hover = hoverAt == null ? null : points.reduce((closest, point, index) => Math.abs(point.sampled_at_ms - hoverAt) < Math.abs(points[closest].sampled_at_ms - hoverAt) ? index : closest, 0);
  const hoverX = hover == null ? null : ((points[hover].sampled_at_ms - start) / duration) * 100;
  const timestamp = hover == null ? null : new Date(points[hover].sampled_at_ms).toLocaleTimeString();
  return <div className="llm-resource-chart-wrap">
    <svg className="llm-resource-chart" viewBox="0 0 100 34" role="img" aria-label={`${series.map((item) => item.label).join(" / ")} history`}
      onPointerMove={(event) => { const rect = event.currentTarget.getBoundingClientRect(); const x = Math.max(0, Math.min(1, (event.clientX - rect.left) / rect.width)); const index = Math.max(0, Math.min(points.length - 1, Math.round(x * (points.length - 1)))); onHoverAt(points[index].sampled_at_ms); }}
      onPointerLeave={() => onHoverAt(null)}>
      {series.map((item, seriesIndex) => { const path = values[seriesIndex].map((v, i) => `${i === 0 ? "M" : "L"}${((points[i].sampled_at_ms - start) / duration) * 100},${30 - ((v - min) / span) * 25}`).join(" "); return <path key={item.metric} fill="none" stroke={item.color} strokeWidth="1.5" vectorEffect="non-scaling-stroke" d={path}/>; })}
      {hoverX != null ? <line x1={hoverX} x2={hoverX} y1="3" y2="30" stroke="currentColor" strokeDasharray="1.5 1.5" opacity="0.45" vectorEffect="non-scaling-stroke"/> : null}
      {/* A round, non-scaling stroke keeps the marker 6px wide at every chart width. */}
      {hover != null ? series.map((item, seriesIndex) => { const value = values[seriesIndex][hover]; return <path key={item.metric} className="llm-resource-chart-point" d={`M ${hoverX ?? 0} ${30 - ((value - min) / span) * 25} h 0`} fill="none" stroke={item.color} strokeWidth="6" strokeLinecap="round" vectorEffect="non-scaling-stroke"/>; }) : null}
    </svg>
    <span className="llm-resource-chart-scale min">{min.toFixed(1)}</span><span className="llm-resource-chart-scale max">{max.toFixed(1)}</span>
    <div className="llm-resource-chart-legend">{series.map((item) => <span key={item.metric}><i style={{ background: item.color }}/> {item.label}</span>)}</div>
    {hover != null && timestamp ? <div className="llm-resource-chart-tooltip" style={{ left: `${Math.max(12, Math.min(88, hoverX ?? 50))}%` }}><strong>{timestamp}</strong>{series.map((item, seriesIndex) => <span key={item.metric}><i style={{ background: item.color }}/>{item.label} {item.format?.(values[seriesIndex][hover]) ?? percent(values[seriesIndex][hover])}</span>)}</div> : null}
  </div>;
}

const singleSeries = (metric: string, label: string, color: string, format?: (value: number | null) => string): ChartSeries[] => [{ metric, label, color, format }];

export function SystemResourcesPage() {
  const [snapshot, setSnapshot] = useState<Snapshot | null>(null); const [points, setPoints] = useState<Point[]>([]); const [windowKey, setWindowKey] = useState("1h"); const [resolutionKey, setResolutionKey] = useState("auto"); const [hoverAt, setHoverAt] = useState<number | null>(null); const [selected, setSelected] = useState<string | null>(null); const [loading, setLoading] = useState(true); const [error, setError] = useState<string | null>(null);
  const pending = useRef<AbortController | null>(null);
  const load = useCallback(async () => {
    pending.current?.abort();
    const controller = new AbortController();
    pending.current = controller;
    setLoading(true);
    const now = Date.now();
    try {
      const results = await Promise.allSettled([
        monitorFetch<Snapshot>("/admin/host-monitor/snapshot", controller.signal),
        monitorFetch<Point[]>(`/admin/host-monitor/history?from_ms=${now-(windows[windowKey]??windows["1h"])}&to_ms=${now}&points=${historyPointCount(windowKey, resolutionKey)}`, controller.signal),
      ]);
      if (controller.signal.aborted) return;
      if (results[0].status === "fulfilled") setSnapshot(results[0].value);
      if (results[1].status === "fulfilled") {
        const history = results[1].value;
        const duration = windows[windowKey] ?? windows["1h"];
        setPoints(history.length >= 2 ? history : history.length === 1 ? [history[0], { sampled_at_ms: now, metrics: {} }] : [{ sampled_at_ms: now - duration, metrics: {} }, { sampled_at_ms: now, metrics: {} }]);
      }
      const failure = results.find((r) => r.status === "rejected");
      setError(failure?.status === "rejected" ? String(failure.reason) : null);
    } finally {
      if (pending.current === controller) { pending.current = null; setLoading(false); }
    }
  }, [windowKey, resolutionKey]);
  useEffect(() => {
    void load();
    const timer = window.setInterval(() => { if (!document.hidden) void load(); }, 10000);
    return () => { window.clearInterval(timer); pending.current?.abort(); pending.current = null; };
  }, [load]);
  const process = useMemo(() => snapshot?.processes.find((item) => item.id === selected) ?? null, [selected, snapshot]);
  const chartProps = { hoverAt, onHoverAt: setHoverAt };
  const rangeControls = <div className="llm-resource-header-controls"><ChartMenu label="范围" value={windowKey} options={Object.keys(windows).map((key) => ({ value: key, label: key }))} onChange={(next) => { setHoverAt(null); setWindowKey(next); if (resolutionKey !== "auto" && Math.ceil((windows[next] ?? windows["1h"]) / resolutions[resolutionKey]) > 360) setResolutionKey("auto"); }}/><ChartMenu label="粒度" value={resolutionKey} options={Object.keys(resolutions).map((key) => ({ value: key, label: resolutionLabel[key], disabled: key !== "auto" && Math.ceil((windows[windowKey] ?? windows["1h"]) / resolutions[key]) > 360 }))} onChange={(next) => { setHoverAt(null); setResolutionKey(next); }}/><button className="ghost" type="button" onClick={() => void load()} disabled={loading}><RefreshCw size={15} className={loading ? "spin" : undefined}/>刷新</button></div>;
  if (error && !snapshot) return <><PageHeader eyebrow="可观测性" title="主机与进程" description="llm-access 独立资源监视器" actions={<button className="ghost" type="button" onClick={() => void load()}><RefreshCw size={15}/>重试</button>} /><ErrorNotice error={`监视器暂不可用：${error}。请确认 llm-access-monitor 正在运行。`} /></>;
  const m=snapshot?.metrics; const stale=snapshot ? Date.now()-snapshot.sampled_at_ms>30000 : false;
  return <div className="console-page llm-resources"><PageHeader eyebrow="可观测性" title="主机与进程" meta={snapshot ? `${snapshot.host} · ${snapshot.cpu_count} 核 · ${new Date(snapshot.sampled_at_ms).toLocaleTimeString()}` : "等待首次采样"} description={snapshot ? `${snapshot.host} · ${snapshot.cpu_count} 核 · 采样于 ${new Date(snapshot.sampled_at_ms).toLocaleTimeString()}` : "llm-access 独立资源监视器"} actions={rangeControls} />
    {error ? <ErrorNotice error={error}/> : null}{stale ? <Pill tone="warning">采样已过期，显示最后一次快照</Pill> : null}
    <StatStrip items={[
      {label:"整机 CPU",value:percent(num(m,"cpu_percent")),hint:"Linux 主机总利用率",tone:"info"},
      {label:"llm-access CPU",value:percent(num(m,"llm_access_cpu_percent")),hint:"服务进程合计",tone:"info"},
      {label:"JuiceFS CPU",value:percent(num(m,"juicefs_cpu_percent")),hint:"两个挂载服务合计",tone:"info"},
      {label:"整机内存",value:bytes(num(m,"memory_used_bytes")),hint:percent(num(m,"memory_used_percent"))},
      {label:"llm-access RSS",value:bytes(num(m,"llm_access_rss_bytes")),hint:"服务进程合计"},
      {label:"JuiceFS RSS",value:bytes(num(m,"juicefs_rss_bytes")),hint:"两个挂载服务合计"},
      {label:"受监视进程",value:integer(num(m,"monitored_process_count")),hint:"llm-access / JuiceFS"},
    ]} />
    <div className="console-grid two"><Panel title="整机 CPU" meta="Linux 主机总利用率；与下方服务 CPU 分开统计"><InteractiveChart {...chartProps} points={points} series={singleSeries("cpu_percent", "整机 CPU", "var(--resource-host-cpu)")}/><div className="console-kv-grid"><span>用户 {percent(num(m,"cpu_user_percent"))}</span><span>系统 {percent(num(m,"cpu_system_percent"))}</span><span>I/O 等待 {percent(num(m,"cpu_iowait_percent"))}</span><span>Steal {percent(num(m,"cpu_steal_percent"))}</span></div></Panel><Panel title="整机内存" meta="MemAvailable 口径；与服务 RSS 分开统计"><InteractiveChart {...chartProps} points={points} series={singleSeries("memory_used_percent", "内存已用", "var(--resource-memory)")}/><div className="console-kv-grid"><span>已用 {bytes(num(m,"memory_used_bytes"))}</span><span>可用 {bytes(num(m,"memory_available_bytes"))}</span><span>Swap {bytes(num(m,"swap_used_bytes"))}</span><span>PSI {num(m,"psi_memory_some_avg10") == null ? "—" : `${num(m,"psi_memory_some_avg10")!.toFixed(2)}%`}</span></div></Panel></div>
    <div className="console-grid two"><Panel title="llm-access 服务资源" meta="API、Usage Worker、Cursor/Image 等 llm-access systemd 服务进程"><InteractiveChart {...chartProps} points={points} series={singleSeries("llm_access_cpu_percent", "llm-access CPU", "var(--resource-llm-cpu)")}/><div className="console-kv-grid"><span>CPU {percent(num(m,"llm_access_cpu_percent"))}</span><span>RSS {bytes(num(m,"llm_access_rss_bytes"))}</span><span>PSS {bytes(num(m,"llm_access_pss_bytes"))}</span><span>进程 {integer(num(m,"llm_access_process_count"))}</span></div></Panel><Panel title="JuiceFS 服务资源" meta="control 与 usage 两个 JuiceFS 挂载服务进程"><InteractiveChart {...chartProps} points={points} series={singleSeries("juicefs_cpu_percent", "JuiceFS CPU", "var(--resource-juicefs-cpu)")}/><div className="console-kv-grid"><span>CPU {percent(num(m,"juicefs_cpu_percent"))}</span><span>RSS {bytes(num(m,"juicefs_rss_bytes"))}</span><span>PSS {bytes(num(m,"juicefs_pss_bytes"))}</span><span>进程 {integer(num(m,"juicefs_process_count"))}</span></div></Panel></div>
    <Panel title="实时网络流量" meta="仅统计外部网络接口，排除 lo、docker、veth、bridge 等机器内部流量；悬停图表查看入口/出口"><InteractiveChart {...chartProps} points={points} series={[{metric:"network_external_rx_bytes_per_second",label:"入口",color:"var(--resource-network-rx)",format:rateBytes},{metric:"network_external_tx_bytes_per_second",label:"出口",color:"var(--resource-network-tx)",format:rateBytes}]}/><div className="console-kv-grid"><span>入口 {rateBytes(num(m,"network_external_rx_bytes_per_second"))}</span><span>出口 {rateBytes(num(m,"network_external_tx_bytes_per_second"))}</span></div></Panel>
    <Panel title="llm-access / JuiceFS 进程" meta="按可执行文件、systemd cgroup 及其子进程发现；服务列区分资源归属"><div className="console-table-wrap"><table className="console-table"><thead><tr><th>进程</th><th>服务</th><th>CPU</th><th>RSS / PSS</th><th>线程</th><th>FD</th><th>状态</th></tr></thead><tbody>{(snapshot?.processes??[]).map((p)=><tr key={p.id} className={selected===p.id?"selected":""} onClick={()=>setSelected(p.id)}><td><button type="button" className="ghost" onClick={()=>setSelected(p.id)}><strong>{p.name}</strong><small> PID {p.pid}</small></button></td><td>{p.service}</td><td>{percent(num(p.metrics,"cpu_percent"))}</td><td>{bytes(num(p.metrics,"rss_bytes"))} / {bytes(num(p.metrics,"pss_bytes"))}</td><td>{integer(num(p.metrics,"threads"))}</td><td>{integer(num(p.metrics,"open_fds"))}</td><td><Pill tone={p.state==="Z"?"danger":"success"}>{p.state}</Pill></td></tr>)}</tbody></table></div>{snapshot?.processes.length===0?<div className="console-empty-state">当前没有发现 llm-access 或 JuiceFS 进程</div>:null}</Panel>
    {process ? <Panel title={`${process.name} · PID ${process.pid}`} meta={process.cgroup ?? "未关联 cgroup"}><div className="console-kv-grid wide"><span>CPU {percent(num(process.metrics,"cpu_percent"))}</span><span>RSS {bytes(num(process.metrics,"rss_bytes"))}</span><span>峰值 RSS {bytes(num(process.metrics,"rss_peak_bytes"))}</span><span>虚拟内存 {bytes(num(process.metrics,"virtual_bytes"))}</span><span>读 {integer(num(process.metrics,"read_bytes_per_second"))} B/s</span><span>写 {integer(num(process.metrics,"write_bytes_per_second"))} B/s</span><span>Minor faults {integer(num(process.metrics,"minor_faults_per_second"))}/s</span><span>Major faults {integer(num(process.metrics,"major_faults_per_second"))}/s</span></div></Panel>:null}
    <div className="console-grid two"><Panel title="磁盘 I/O"><EntityTable items={snapshot?.disks??[]} metric="read_bytes_per_second" suffix=" B/s"/></Panel><Panel title="网络接口"><EntityTable items={snapshot?.networks??[]} metric="rx_bytes_per_second" suffix=" B/s"/></Panel></div>
  </div>;
}
function EntityTable({items,metric,suffix}:{items:Entity[];metric:string;suffix:string}) { return <div className="console-entity-list">{items.slice(0,12).map((item)=><div key={item.id}><span>{item.label}</span><strong>{integer(num(item.metrics,metric))}{suffix}</strong></div>)}</div>; }
