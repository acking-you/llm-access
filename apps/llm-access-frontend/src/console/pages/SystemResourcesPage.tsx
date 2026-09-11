import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { RefreshCw } from "lucide-react";
import { fetchWithLifecycle } from "../../request-lifecycle";
import "./system-resources.css";
import { gatewayApi } from "../gateway-api";
import { ErrorNotice, PageHeader, Panel, Pill, StatStrip, Toolbar } from "../components";
import { formatBytes } from "../model";

type Metrics = Record<string, number | null>;
type Entity = { id: string; label: string; metrics: Metrics };
type Process = Entity & { pid: number; ppid: number; name: string; service: string; state: string; started_at_ms: number; cgroup?: string | null };
type Snapshot = { host: string; kernel: string; sampled_at_ms: number; sample_duration_ms: number; cpu_count: number; metrics: Metrics; processes: Process[]; cgroups: Entity[]; disks: Entity[]; networks: Entity[]; filesystems: Entity[]; warnings: string[] };
type Point = { sampled_at_ms: number; metrics: Metrics };

const windows: Record<string, number> = { "15m": 900_000, "1h": 3_600_000, "6h": 21_600_000, "24h": 86_400_000 };
const num = (metrics: Metrics | undefined, key: string) => { const value = metrics?.[key]; return typeof value === "number" && Number.isFinite(value) ? value : null; };
const percent = (value: number | null) => value == null ? "—" : `${value.toFixed(1)}%`;
const integer = (value: number | null) => value == null ? "—" : Math.round(value).toLocaleString();
const bytes = (value: number | null) => value == null ? "—" : formatBytes(value);

function tokenHeaders(): HeadersInit { const token = gatewayApi.getAdminToken(); return token ? { "x-admin-token": token } : {}; }
async function monitorFetch<T>(path: string, signal: AbortSignal): Promise<T> { const response = await fetchWithLifecycle(path, { headers: tokenHeaders(), credentials: "same-origin", signal }, { timeoutMs: 10000 }); if (!response.ok) throw new Error(`${response.status} ${response.statusText}`); return response.json() as Promise<T>; }

function MiniChart({ points, metric, color }: { points: Point[]; metric: string; color: string }) {
  const values = points.map((p) => num(p.metrics, metric));
  const known = values.filter((v): v is number => v != null);
  if (known.length < 2) return <div className="console-empty-state">等待两个采样点</div>;
  const min = Math.min(...known); const max = Math.max(...known); const span = max - min || 1;
  const start = points[0].sampled_at_ms;
  const duration = Math.max(1, points[points.length - 1].sampled_at_ms - start);
  let connected = false;
  const path = values.map((v, i) => {
    if (v == null) { connected = false; return ""; }
    const command = connected ? "L" : "M";
    connected = true;
    return `${command}${((points[i].sampled_at_ms - start) / duration) * 100},${96 - ((v - min) / span) * 88}`;
  }).join(" ");
  return <svg className="llm-resource-chart" viewBox="0 0 100 100" role="img" aria-label={`${metric} history`}><path fill="none" stroke={color} strokeWidth="1.5" d={path}/><text x="1" y="99">{min.toFixed(1)}</text><text x="72" y="10">{max.toFixed(1)}</text></svg>;

}

export function SystemResourcesPage() {
  const [snapshot, setSnapshot] = useState<Snapshot | null>(null); const [points, setPoints] = useState<Point[]>([]); const [windowKey, setWindowKey] = useState("1h"); const [selected, setSelected] = useState<string | null>(null); const [loading, setLoading] = useState(true); const [error, setError] = useState<string | null>(null);
  const pending = useRef<AbortController | null>(null);
  const load = useCallback(async () => {
    if (pending.current) return;
    const controller = new AbortController();
    pending.current = controller;
    setLoading(true);
    const now = Date.now();
    try {
      const results = await Promise.allSettled([
        monitorFetch<Snapshot>("/admin/host-monitor/snapshot", controller.signal),
        monitorFetch<Point[]>(`/admin/host-monitor/history?from_ms=${now-(windows[windowKey]??windows["1h"])}&to_ms=${now}&points=180`, controller.signal),
      ]);
      if (controller.signal.aborted) return;
      if (results[0].status === "fulfilled") setSnapshot(results[0].value);
      if (results[1].status === "fulfilled") setPoints(results[1].value);
      const failure = results.find((r) => r.status === "rejected");
      setError(failure?.status === "rejected" ? String(failure.reason) : null);
    } finally {
      if (pending.current === controller) { pending.current = null; setLoading(false); }
    }
  }, [windowKey]);
  useEffect(() => {
    void load();
    const timer = window.setInterval(() => { if (!document.hidden) void load(); }, 5000);
    return () => { window.clearInterval(timer); pending.current?.abort(); pending.current = null; };
  }, [load]);
  const process = useMemo(() => snapshot?.processes.find((item) => item.id === selected) ?? null, [selected, snapshot]);
  if (error && !snapshot) return <><PageHeader eyebrow="可观测性" title="主机与进程" description="llm-access 独立资源监视器" actions={<button className="ghost" type="button" onClick={() => void load()}><RefreshCw size={15}/>重试</button>} /><ErrorNotice error={`监视器暂不可用：${error}。请确认 llm-access-monitor 正在运行。`} /></>;
  const m=snapshot?.metrics; const stale=snapshot ? Date.now()-snapshot.sampled_at_ms>15000 : false;
  return <div className="console-page llm-resources"><PageHeader eyebrow="可观测性" title="主机与进程" meta={snapshot ? `${snapshot.host} · ${snapshot.cpu_count} 核 · ${new Date(snapshot.sampled_at_ms).toLocaleTimeString()}` : "等待首次采样"} description={snapshot ? `${snapshot.host} · ${snapshot.cpu_count} 核 · 采样于 ${new Date(snapshot.sampled_at_ms).toLocaleTimeString()}` : "llm-access 独立资源监视器"} actions={<button className="ghost" type="button" onClick={() => void load()} disabled={loading}><RefreshCw size={15}/>刷新</button>} />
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
    <div className="console-grid two"><Panel title="整机 CPU" meta="Linux 主机总利用率；与下方服务 CPU 分开统计"><MiniChart points={points} metric="cpu_percent" color="#48a6ff"/><div className="console-kv-grid"><span>用户 {percent(num(m,"cpu_user_percent"))}</span><span>系统 {percent(num(m,"cpu_system_percent"))}</span><span>I/O 等待 {percent(num(m,"cpu_iowait_percent"))}</span><span>Steal {percent(num(m,"cpu_steal_percent"))}</span></div></Panel><Panel title="整机内存" meta="MemAvailable 口径；与服务 RSS 分开统计"><MiniChart points={points} metric="memory_used_percent" color="#be7bff"/><div className="console-kv-grid"><span>已用 {bytes(num(m,"memory_used_bytes"))}</span><span>可用 {bytes(num(m,"memory_available_bytes"))}</span><span>Swap {bytes(num(m,"swap_used_bytes"))}</span><span>PSI {num(m,"psi_memory_some_avg10") == null ? "—" : `${num(m,"psi_memory_some_avg10")!.toFixed(2)}%`}</span></div></Panel></div>
    <div className="console-grid two"><Panel title="llm-access 服务资源" meta="API、Usage Worker、Cursor/Image 等 llm-access systemd 服务进程"><MiniChart points={points} metric="llm_access_cpu_percent" color="#16a085"/><div className="console-kv-grid"><span>CPU {percent(num(m,"llm_access_cpu_percent"))}</span><span>RSS {bytes(num(m,"llm_access_rss_bytes"))}</span><span>PSS {bytes(num(m,"llm_access_pss_bytes"))}</span><span>进程 {integer(num(m,"llm_access_process_count"))}</span></div></Panel><Panel title="JuiceFS 服务资源" meta="control 与 usage 两个 JuiceFS 挂载服务进程"><MiniChart points={points} metric="juicefs_cpu_percent" color="#d35400"/><div className="console-kv-grid"><span>CPU {percent(num(m,"juicefs_cpu_percent"))}</span><span>RSS {bytes(num(m,"juicefs_rss_bytes"))}</span><span>PSS {bytes(num(m,"juicefs_pss_bytes"))}</span><span>进程 {integer(num(m,"juicefs_process_count"))}</span></div></Panel></div>
    <Panel title="时间范围" className="console-resource-toolbar"><Toolbar><select value={windowKey} onChange={(e)=>setWindowKey(e.target.value)}>{Object.keys(windows).map((key)=><option key={key}>{key}</option>)}</select><span className="muted">历史最多 180 个点 · SQLite 本地保留</span></Toolbar></Panel>
    <Panel title="llm-access / JuiceFS 进程" meta="按可执行文件、systemd cgroup 及其子进程发现；服务列区分资源归属"><div className="console-table-wrap"><table className="console-table"><thead><tr><th>进程</th><th>服务</th><th>CPU</th><th>RSS / PSS</th><th>线程</th><th>FD</th><th>状态</th></tr></thead><tbody>{(snapshot?.processes??[]).map((p)=><tr key={p.id} className={selected===p.id?"selected":""} onClick={()=>setSelected(p.id)}><td><button type="button" className="ghost" onClick={()=>setSelected(p.id)}><strong>{p.name}</strong><small> PID {p.pid}</small></button></td><td>{p.service}</td><td>{percent(num(p.metrics,"cpu_percent"))}</td><td>{bytes(num(p.metrics,"rss_bytes"))} / {bytes(num(p.metrics,"pss_bytes"))}</td><td>{integer(num(p.metrics,"threads"))}</td><td>{integer(num(p.metrics,"open_fds"))}</td><td><Pill tone={p.state==="Z"?"danger":"success"}>{p.state}</Pill></td></tr>)}</tbody></table></div>{snapshot?.processes.length===0?<div className="console-empty-state">当前没有发现 llm-access 或 JuiceFS 进程</div>:null}</Panel>
    {process ? <Panel title={`${process.name} · PID ${process.pid}`} meta={process.cgroup ?? "未关联 cgroup"}><div className="console-kv-grid wide"><span>CPU {percent(num(process.metrics,"cpu_percent"))}</span><span>RSS {bytes(num(process.metrics,"rss_bytes"))}</span><span>峰值 RSS {bytes(num(process.metrics,"rss_peak_bytes"))}</span><span>虚拟内存 {bytes(num(process.metrics,"virtual_bytes"))}</span><span>读 {integer(num(process.metrics,"read_bytes_per_second"))} B/s</span><span>写 {integer(num(process.metrics,"write_bytes_per_second"))} B/s</span><span>Minor faults {integer(num(process.metrics,"minor_faults_per_second"))}/s</span><span>Major faults {integer(num(process.metrics,"major_faults_per_second"))}/s</span></div></Panel>:null}
    <div className="console-grid two"><Panel title="磁盘 I/O"><EntityTable items={snapshot?.disks??[]} metric="read_bytes_per_second" suffix=" B/s"/></Panel><Panel title="网络接口"><EntityTable items={snapshot?.networks??[]} metric="rx_bytes_per_second" suffix=" B/s"/></Panel></div>
  </div>;
}
function EntityTable({items,metric,suffix}:{items:Entity[];metric:string;suffix:string}) { return <div className="console-entity-list">{items.slice(0,12).map((item)=><div key={item.id}><span>{item.label}</span><strong>{integer(num(item.metrics,metric))}{suffix}</strong></div>)}</div>; }
