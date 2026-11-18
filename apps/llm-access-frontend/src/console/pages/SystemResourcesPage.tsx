import { Fragment, useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { ReactNode } from "react";
import { Activity, ArrowDownLeft, ArrowUpRight, ChevronDown, ChevronRight, Clock3, Cpu, HardDrive, MemoryStick, Network, Pause, Play, RefreshCw, Search, Server, X } from "lucide-react";
import { fetchWithLifecycle } from "../../request-lifecycle";
import { gatewayApi } from "../gateway-api";
import { ErrorNotice, Pill } from "../components";
import type { Tone } from "../model";
import { formatBytes } from "../model";
import { chartCeiling, chartSegments, filterProcesses, historyPointCount, metric, nearestPoint, resolutions, windows } from "./system-resources-model";
import type { Entity, Point, Process, ProcessSort, Snapshot, WindowKey } from "./system-resources-model";
import "./system-resources.css";

const percent = (value: number | null) => value == null ? "—" : `${value.toFixed(1)}%`;
const integer = (value: number | null) => value == null ? "—" : Math.round(value).toLocaleString();
const bytes = (value: number | null) => value == null ? "—" : formatBytes(value);
const rateBytes = (value: number | null) => value == null ? "—" : `${formatBytes(value)}/s`;
const time = (value: number) => new Date(value).toLocaleTimeString("zh-CN", { hour12: false, hour: "2-digit", minute: "2-digit" });
const resolutionLabels: Record<string, string> = { auto: "自动 · 最多 180 点", "1m": "1 分钟", "5m": "5 分钟", "15m": "15 分钟", "1h": "1 小时", "6h": "6 小时", "1d": "1 天" };
const processStates: Record<string, { label: string; tone: Tone }> = {
  R: { label: "运行", tone: "success" }, S: { label: "休眠", tone: "neutral" }, I: { label: "空闲", tone: "neutral" },
  D: { label: "I/O 等待", tone: "warning" }, T: { label: "已停止", tone: "warning" }, t: { label: "调试停止", tone: "warning" },
  Z: { label: "僵尸", tone: "danger" }, X: { label: "已退出", tone: "danger" },
};

async function monitorFetch<T>(path: string, signal: AbortSignal): Promise<T> {
  const token = gatewayApi.getAdminToken();
  const response = await fetchWithLifecycle(path, {
    headers: token ? { "x-admin-token": token } : {}, credentials: "same-origin", signal,
  }, { timeoutMs: 10000 });
  if (!response.ok) throw new Error(`${response.status} ${response.statusText}`);
  return response.json() as Promise<T>;
}

type ChartSeries = { metric: string; label: string; color: string };
type History = { points: Point[]; from: number; to: number; key: string };
type ChartProps = {
  points: Point[]; from: number; to: number; hoverAt: number | null; onHoverAt: (value: number | null) => void;
  series: ChartSeries[]; label: string; format?: (value: number | null) => string; minimum?: number; loading: boolean;
};

function ResourceChart({ points, from, to, hoverAt, onHoverAt, series, label, format = percent, minimum = 1, loading }: ChartProps) {
  const plotRef = useRef<SVGSVGElement>(null);
  const geometry = useMemo(() => {
    const values = series.flatMap((item) => points.map((point) => metric(point.metrics, item.metric)));
    const ceiling = chartCeiling(values, minimum);
    return { ceiling, hasData: values.some((value) => value !== null), paths: series.map((item) => chartSegments(points, item.metric, from, to, ceiling)) };
  }, [points, series, from, to, minimum]);
  const hover = hoverAt === null ? null : nearestPoint(points, hoverAt);
  const activePoint = hover === null ? null : points[hover];
  const hoverX = activePoint ? (activePoint.sampled_at_ms - from) / Math.max(1, to - from) * 100 : null;
  const moveHover = (clientX: number) => {
    const rect = plotRef.current?.getBoundingClientRect();
    if (!rect) return;
    const ratio = Math.max(0, Math.min(1, (clientX - rect.left) / rect.width));
    onHoverAt(from + ratio * (to - from));
  };
  return <div className="llm-resource-chart-wrap">
    <div className="llm-resource-chart-readout">
      <div className="llm-resource-chart-legend">{series.map((item) => <span key={item.metric}>
        <i style={{ background: item.color }} />{item.label}
        {activePoint ? <strong>{format(metric(activePoint.metrics, item.metric))}</strong> : null}
      </span>)}</div>
      <span className="llm-resource-chart-time">{activePoint ? new Date(activePoint.sampled_at_ms).toLocaleString("zh-CN", { hour12: false }) : "悬停查看 · 方向键定位"}</span>
    </div>
    <div className="llm-resource-chart-area">
      <div className="llm-resource-chart-y" aria-hidden="true">{[1, .5, 0].map((ratio) => <span key={ratio}>{format(geometry.ceiling * ratio)}</span>)}</div>
      <svg ref={plotRef} className="llm-resource-chart" viewBox="0 0 100 100" preserveAspectRatio="none"
        role="img" tabIndex={geometry.hasData ? 0 : -1} aria-label={`${label}历史趋势，使用左右方向键查看采样值`}
        onPointerMove={(event) => { if (event.pointerType !== "touch") moveHover(event.clientX); }}
        onPointerDown={(event) => moveHover(event.clientX)} onPointerLeave={() => onHoverAt(null)} onBlur={() => onHoverAt(null)}
        onKeyDown={(event) => {
          if (event.key === "Escape") { onHoverAt(null); return; }
          if (!["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key) || !points.length) return;
          event.preventDefault();
          const next = event.key === "Home" ? 0 : event.key === "End" ? points.length - 1
            : Math.max(0, Math.min(points.length - 1, (hover ?? points.length - 1) + (event.key === "ArrowLeft" ? -1 : 1)));
          onHoverAt(points[next].sampled_at_ms);
        }}>
        {[0, 50, 100].map((y) => <line className="llm-resource-chart-gridline" key={y} x1="0" x2="100" y1={y} y2={y} vectorEffect="non-scaling-stroke" />)}
        {series.map((item, index) => <g key={item.metric}>
          {geometry.paths[index].map((segment, segmentIndex) => {
            const path = segment.map((point, i) => `${i ? "L" : "M"}${point.x},${point.y}`).join(" ");
            return <g key={segmentIndex}>
              {series.length === 1 && segment.length > 1 ? <path d={`${path}L${segment[segment.length - 1].x},100L${segment[0].x},100Z`} fill={item.color} opacity=".06" /> : null}
              <path d={segment.length === 1 ? `${path}h0` : path} fill="none" stroke={item.color} strokeWidth={segment.length === 1 ? 4 : 1.7} strokeLinecap="round" strokeLinejoin="round" vectorEffect="non-scaling-stroke" />
            </g>;
          })}
        </g>)}
        {hoverX !== null ? <line x1={hoverX} x2={hoverX} y1="0" y2="100" stroke="var(--border-strong, var(--border))" strokeDasharray="3 4" vectorEffect="non-scaling-stroke" /> : null}
        {activePoint ? series.map((item) => {
          const value = metric(activePoint.metrics, item.metric);
          return value === null ? null : <path key={item.metric} d={`M${hoverX},${100 - value / geometry.ceiling * 100}h0`} stroke={item.color} strokeWidth="6" strokeLinecap="round" vectorEffect="non-scaling-stroke" />;
        }) : null}
      </svg>
      {activePoint && hoverX !== null ? (
        <div
          className="llm-resource-chart-tooltip"
          style={{ left: `clamp(144px, calc(74px + (100% - 74px) * ${(hoverX / 100).toFixed(4)}), calc(100% - 82px))` }}
          aria-hidden="true"
        >
          <time>{new Date(activePoint.sampled_at_ms).toLocaleTimeString("zh-CN", { hour12: false })}</time>
          {series.map((item) => (
            <div key={item.metric}>
              <span><i style={{ background: item.color }} />{item.label}</span>
              <strong>{format(metric(activePoint.metrics, item.metric))}</strong>
            </div>
          ))}
        </div>
      ) : null}
      {!geometry.hasData ? <div className="llm-resource-chart-empty"><Activity size={20} /><span>{loading ? "正在读取历史采样…" : "此时间范围暂无有效采样"}</span></div> : null}
    </div>
    <div className="llm-resource-chart-x" aria-hidden="true"><span>{time(from)}</span><span>{time((from + to) / 2)}</span><span>{time(to)}</span></div>
  </div>;
}

function MetricDetails({ items }: { items: Array<{ label: string; value: ReactNode }> }) {
  return <dl className="llm-resource-details">{items.map((item) => <div key={item.label}><dt>{item.label}</dt><dd>{item.value}</dd></div>)}</dl>;
}

function ResourceSection({ title, icon, description, value, children, className = "" }: {
  title: string; icon: ReactNode; description: string; value?: ReactNode; children: ReactNode; className?: string;
}) {
  return <section className={`llm-resource-section ${className}`} aria-label={title}>
    <div className="llm-resource-section-head"><div><h2>{icon}{title}</h2><p>{description}</p></div>{value}</div>
    {children}
  </section>;
}

function ProcessDetail({ process, onClose }: { process: Process; onClose: () => void }) {
  return <div className="llm-resource-process-detail">
    <div className="llm-resource-process-detail-head"><strong>{process.name} <span>PID {process.pid} · PPID {process.ppid}</span></strong><button type="button" className="ghost icon-btn" aria-label="收起进程详情" onClick={onClose}><X size={15} /></button></div>
    <MetricDetails items={[
      { label: "CPU", value: percent(metric(process.metrics, "cpu_percent")) },
      { label: "RSS / PSS", value: `${bytes(metric(process.metrics, "rss_bytes"))} / ${bytes(metric(process.metrics, "pss_bytes"))}` },
      { label: "峰值 RSS", value: bytes(metric(process.metrics, "rss_peak_bytes")) },
      { label: "虚拟内存", value: bytes(metric(process.metrics, "virtual_bytes")) },
      { label: "磁盘读取", value: rateBytes(metric(process.metrics, "read_bytes_per_second")) },
      { label: "磁盘写入", value: rateBytes(metric(process.metrics, "write_bytes_per_second")) },
      { label: "Minor faults", value: `${integer(metric(process.metrics, "minor_faults_per_second"))}/s` },
      { label: "Major faults", value: `${integer(metric(process.metrics, "major_faults_per_second"))}/s` },
    ]} />
    <div className="llm-resource-process-path"><span>CGROUP</span><code>{process.cgroup || "未关联 cgroup"}</code></div>
    <div className="llm-resource-process-path"><span>启动时间</span>{process.started_at_ms > 0 ? new Date(process.started_at_ms).toLocaleString("zh-CN", { hour12: false }) : "—"}</div>
  </div>;
}

function DeviceList({ items, kind }: { items: Entity[]; kind: "disk" | "network" }) {
  const disk = kind === "disk";
  const [expanded, setExpanded] = useState(false);
  return <section className="llm-resource-devices">
    <button type="button" className="llm-resource-device-toggle" aria-expanded={expanded} onClick={() => setExpanded((current) => !current)}>
      <span>{disk ? <HardDrive size={16} /> : <Network size={16} />}<strong>{disk ? "磁盘 I/O" : "网络接口"}</strong><small>{items.length} 个设备</small></span>
      <span className="llm-resource-device-toggle-label">{expanded ? "收起" : "查看明细"}<ChevronDown size={15} /></span>
    </button>
    {expanded ? <div className="llm-resource-device-body">
      <div className="llm-resource-device-row heading"><span>设备</span><span>{disk ? "读取" : "接收"}</span><span>{disk ? "写入" : "发送"}</span></div>
      {items.map((item) => <div className="llm-resource-device-row" key={item.id}><span title={item.label}>{item.label}</span><strong>{rateBytes(metric(item.metrics, disk ? "read_bytes_per_second" : "rx_bytes_per_second"))}</strong><strong>{rateBytes(metric(item.metrics, disk ? "write_bytes_per_second" : "tx_bytes_per_second"))}</strong></div>)}
      {!items.length ? <p className="llm-resource-muted">暂无设备采样</p> : null}
      {!disk ? <p className="llm-resource-muted">接口明细含内部接口；上方流量趋势仅统计外部网络。</p> : null}
    </div> : null}
  </section>;
}

export function SystemResourcesPage() {
  const [snapshot, setSnapshot] = useState<Snapshot | null>(null);
  const [history, setHistory] = useState<History | null>(null);
  const [windowKey, setWindowKey] = useState<WindowKey>("1h");
  const [resolutionKey, setResolutionKey] = useState("auto");
  const [hoverAt, setHoverAt] = useState<number | null>(null);
  const [selected, setSelected] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [query, setQuery] = useState("");
  const [family, setFamily] = useState("all");
  const [sort, setSort] = useState<ProcessSort>("cpu_percent");
  const pending = useRef<AbortController | null>(null);
  const queryKey = `${windowKey}/${resolutionKey}`;
  const load = useCallback(async () => {
    pending.current?.abort();
    const controller = new AbortController();
    pending.current = controller;
    setLoading(true);
    const to = Date.now(), from = to - windows[windowKey];
    try {
      const results = await Promise.allSettled([
        monitorFetch<Snapshot>("/admin/host-monitor/snapshot", controller.signal),
        monitorFetch<Point[]>(`/admin/host-monitor/history?from_ms=${from}&to_ms=${to}&points=${historyPointCount(windowKey, resolutionKey)}`, controller.signal),
      ]);
      if (controller.signal.aborted) return;
      if (results[0].status === "fulfilled") setSnapshot(results[0].value);
      if (results[1].status === "fulfilled") setHistory({ points: results[1].value, from, to, key: queryKey });
      const failures = results.flatMap((result, index) => result.status === "rejected" ? [`${index === 0 ? "实时快照" : "历史趋势"}：${String(result.reason)}`] : []);
      setError(failures.length ? failures.join("；") : null);
    } finally {
      if (pending.current === controller) { pending.current = null; setLoading(false); }
    }
  }, [windowKey, resolutionKey, queryKey]);

  useEffect(() => {
    setHoverAt(null);
    void load();
    return () => { pending.current?.abort(); pending.current = null; };
  }, [load]);
  useEffect(() => {
    if (!autoRefresh) return;
    const timer = window.setInterval(() => { if (!document.hidden && !pending.current) void load(); }, 10000);
    return () => window.clearInterval(timer);
  }, [autoRefresh, load]);

  const processes = useMemo(() => filterProcesses(snapshot?.processes ?? [], query, family, sort), [snapshot, query, family, sort]);
  const activeHistory = history?.key === queryKey ? history : null;
  const to = activeHistory?.to ?? Date.now();
  const chartProps = { points: activeHistory?.points ?? [], from: activeHistory?.from ?? to - windows[windowKey], to, hoverAt, onHoverAt: setHoverAt, loading };
  const metrics = snapshot?.metrics;
  const stale = snapshot ? Date.now() - snapshot.sampled_at_ms > 30000 : false;
  const memoryPercent = metric(metrics, "memory_used_percent");
  const status = error ? "更新异常" : !snapshot ? "正在连接" : !autoRefresh ? "自动更新已暂停" : stale ? "采样已过期" : "实时采样";
  const changeWindow = (next: WindowKey) => {
    setWindowKey(next);
    if (resolutionKey !== "auto" && Math.ceil(windows[next] / resolutions[resolutionKey]) > 360) setResolutionKey("auto");
  };

  return <div className="console-page llm-resources">
    <header className="llm-resource-header">
      <div className="llm-resource-host"><span className="llm-resource-host-icon"><Server size={20} /></span><div>
        <span className="llm-resource-eyebrow">HOST &amp; PROCESS TELEMETRY</span>
        <div className="llm-resource-host-title"><h1>主机与进程</h1><span className={`llm-resource-status ${error || stale ? "warning" : !autoRefresh || !snapshot ? "paused" : "live"}`} role="status"><i />{status}</span></div>
        <div className="llm-resource-host-meta"><span>{snapshot?.host ?? "等待主机采样"}</span>{snapshot ? <><span>{snapshot.cpu_count} 核 CPU</span><span>{bytes(metric(metrics, "memory_total_bytes"))} 内存</span></> : null}</div>
      </div></div>
      <div className="llm-resource-refresh"><span><Clock3 size={13} />{snapshot ? `${time(snapshot.sampled_at_ms)} 更新` : "每 10 秒更新"}</span>
        <button type="button" className="ghost icon-btn" aria-label={autoRefresh ? "暂停自动更新" : "恢复自动更新"} aria-pressed={!autoRefresh} title={autoRefresh ? "每 10 秒更新 · 点击暂停" : "恢复每 10 秒自动更新"} onClick={() => setAutoRefresh((current) => !current)}>{autoRefresh ? <Pause size={15} /> : <Play size={15} />}</button>
        <button className="ghost" type="button" onClick={() => void load()} disabled={loading}><RefreshCw size={14} className={loading ? "spin" : undefined} />刷新</button>
      </div>
    </header>
    {error ? <ErrorNotice error={`${error}${snapshot ? "。保留最近一次成功采样。" : "。请检查监视器连接后重试。"}`} /> : null}
    {stale ? <p className="llm-resource-warning">最近一次快照已超过 30 秒，当前数值可能已经变化。</p> : null}
    {snapshot?.warnings.length ? <details className="llm-resource-warning"><summary>采样提示 · {snapshot.warnings.length} 项</summary><ul>{snapshot.warnings.map((warning, index) => <li key={index}>{warning}</li>)}</ul></details> : null}

    <div className="llm-resource-toolbar"><div className="llm-resource-section-label"><Activity size={15} /><h2>资源趋势</h2><span>{activeHistory ? `${activeHistory.points.length} 个采样点` : "读取中"}</span></div>
      <div className="llm-resource-range-controls"><div className="llm-resource-ranges" role="group" aria-label="历史时间范围">{(Object.keys(windows) as WindowKey[]).map((key) => <button type="button" key={key} aria-pressed={windowKey === key} onClick={() => changeWindow(key)}>{key}</button>)}</div>
        <label className="llm-resource-select"><span>粒度</span><select aria-label="采样粒度" value={resolutionKey} onChange={(event) => setResolutionKey(event.target.value)}>{Object.entries(resolutionLabels).map(([key, label]) => <option key={key} value={key} disabled={key !== "auto" && Math.ceil(windows[windowKey] / resolutions[key]) > 360}>{label}</option>)}</select><ChevronDown size={12} /></label>
      </div>
    </div>

    <div className="llm-resource-trends">
      <ResourceSection title="整机 CPU" icon={<Cpu size={16} />} description="主机总利用率" value={<div className="llm-resource-value">{percent(metric(metrics, "cpu_percent"))}<small>{snapshot?.cpu_count ?? "—"} 核</small></div>}>
        <ResourceChart {...chartProps} label="整机 CPU" minimum={10} series={[{ metric: "cpu_percent", label: "CPU 利用率", color: "var(--resource-host-cpu)" }]} />
        <MetricDetails items={[
          { label: "用户", value: percent(metric(metrics, "cpu_user_percent")) }, { label: "系统", value: percent(metric(metrics, "cpu_system_percent")) },
          { label: "I/O 等待", value: percent(metric(metrics, "cpu_iowait_percent")) }, { label: "Steal", value: percent(metric(metrics, "cpu_steal_percent")) },
        ]} />
      </ResourceSection>
      <ResourceSection title="整机内存" icon={<MemoryStick size={16} />} description="已用内存 · 按 MemAvailable 统计" value={<div className="llm-resource-value">{bytes(metric(metrics, "memory_used_bytes"))}<small>{percent(memoryPercent)}</small></div>}>
        <ResourceChart {...chartProps} label="整机内存" minimum={100} series={[{ metric: "memory_used_percent", label: "内存利用率", color: "var(--resource-memory)" }]} />
        <MetricDetails items={[
          { label: "可用", value: bytes(metric(metrics, "memory_available_bytes")) }, { label: "Swap 已用", value: bytes(metric(metrics, "swap_used_bytes")) },
          { label: "内存 PSI · 10s", value: percent(metric(metrics, "psi_memory_some_avg10")) }, { label: "总量", value: bytes(metric(metrics, "memory_total_bytes")) },
        ]} />
      </ResourceSection>
      <ResourceSection title="服务资源" icon={<Server size={16} />} description="服务 CPU 合计 · 100% = 1 个 CPU 核心">
        <ResourceChart {...chartProps} label="服务 CPU" minimum={10} series={[
          { metric: "llm_access_cpu_percent", label: "llm-access", color: "var(--resource-llm-cpu)" },
          { metric: "juicefs_cpu_percent", label: "JuiceFS", color: "var(--resource-juicefs-cpu)" },
          { metric: "http_client_cli_cpu_percent", label: "HTTP CLI 代理", color: "var(--resource-http-client-cpu)" },
        ]} />
        <div className="llm-resource-service-table"><div className="llm-resource-service-row heading"><span>服务</span><span>CPU</span><span>RSS / PSS</span><span>进程</span></div>
          {[{ key: "llm_access", label: "llm-access", color: "var(--resource-llm-cpu)" }, { key: "juicefs", label: "JuiceFS", color: "var(--resource-juicefs-cpu)" }, { key: "http_client_cli", label: "HTTP CLI 代理", color: "var(--resource-http-client-cpu)" }].map((service) => <div className="llm-resource-service-row" key={service.key}>
            <span><i style={{ background: service.color }} />{service.label}</span><strong>{percent(metric(metrics, `${service.key}_cpu_percent`))}</strong><span>{bytes(metric(metrics, `${service.key}_rss_bytes`))}<small> / {bytes(metric(metrics, `${service.key}_pss_bytes`))}</small></span><span>{integer(metric(metrics, `${service.key}_process_count`))}</span>
          </div>)}
        </div>
      </ResourceSection>
      <ResourceSection title="外部网络" icon={<Network size={16} />} description="外部接口合计 · 排除回环、容器与网桥流量">
        <ResourceChart {...chartProps} label="外部网络流量" format={rateBytes} series={[
          { metric: "network_external_rx_bytes_per_second", label: "入口", color: "var(--resource-network-rx)" },
          { metric: "network_external_tx_bytes_per_second", label: "出口", color: "var(--resource-network-tx)" },
        ]} />
        <div className="llm-resource-network-current"><div><span><ArrowDownLeft size={14} />入口</span><strong>{rateBytes(metric(metrics, "network_external_rx_bytes_per_second"))}</strong></div><div><span><ArrowUpRight size={14} />出口</span><strong>{rateBytes(metric(metrics, "network_external_tx_bytes_per_second"))}</strong></div></div>
      </ResourceSection>
    </div>

    <section className="llm-resource-processes" aria-label="受监视进程">
      <div className="llm-resource-process-toolbar"><div className="llm-resource-section-label"><Cpu size={16} /><h2>受监视进程</h2><span>{processes.length} / {snapshot?.processes.length ?? 0}</span></div><p>展开进程查看内存、I/O 与 cgroup</p></div>
      <div className="llm-resource-filters"><label className="llm-resource-search"><Search size={15} /><input aria-label="搜索进程" placeholder="搜索进程、服务或 PID…" value={query} onChange={(event) => setQuery(event.target.value)} />{query ? <button type="button" aria-label="清空搜索" onClick={() => setQuery("")}><X size={13} /></button> : null}</label>
        <label className="llm-resource-select"><span>服务</span><select aria-label="筛选服务" value={family} onChange={(event) => setFamily(event.target.value)}><option value="all">全部服务</option><option value="llm-access">llm-access</option><option value="juicefs">JuiceFS</option><option value="http-client-cli">HTTP CLI 代理</option></select><ChevronDown size={12} /></label>
        <label className="llm-resource-select"><span>排序</span><select aria-label="进程排序" value={sort} onChange={(event) => setSort(event.target.value as ProcessSort)}><option value="cpu_percent">CPU 从高到低</option><option value="rss_bytes">内存从高到低</option><option value="name">进程名称</option></select><ChevronDown size={12} /></label>
      </div>
      <div className="llm-resource-table-wrap"><table className="llm-resource-process-table"><thead><tr><th scope="col">进程 / PID</th><th scope="col">所属服务</th><th scope="col" className="num">CPU <small>单核 100%</small></th><th scope="col" className="num">RSS <span>/ PSS</span></th><th scope="col" className="num">线程 / FD</th><th scope="col">状态</th></tr></thead>
        <tbody>{processes.map((process) => {
          const state = processStates[process.state] ?? { label: process.state, tone: "neutral" as const };
          const cpu = metric(process.metrics, "cpu_percent");
          const expanded = selected === process.id;
          return <Fragment key={process.id}><tr className={expanded ? "selected" : ""}>
            <td><button type="button" className="llm-resource-process-trigger" aria-label={`${expanded ? "收起" : "展开"} ${process.name} PID ${process.pid}`} aria-expanded={expanded} onClick={() => setSelected(expanded ? null : process.id)}><ChevronRight size={14} /><span><strong>{process.name}</strong><small>{process.pid}</small></span></button></td>
            <td><span className="llm-resource-service-name" title={process.service}>{process.service.replace(/\.service$/, "")}</span></td>
            <td className="llm-resource-numeric"><div className="llm-resource-cpu-cell"><strong>{percent(cpu)}</strong><span className="llm-resource-cpu-bar" aria-hidden="true"><i style={{ width: `${cpu === null ? 0 : Math.min(100, cpu / Math.max(1, snapshot?.cpu_count ?? 1))}%` }} /></span></div></td>
            <td className="llm-resource-numeric">{bytes(metric(process.metrics, "rss_bytes"))}<span className="llm-resource-muted"> / {bytes(metric(process.metrics, "pss_bytes"))}</span></td>
            <td className="llm-resource-numeric">{integer(metric(process.metrics, "threads"))}<span className="llm-resource-muted"> / {integer(metric(process.metrics, "open_fds"))}</span></td>
            <td><Pill tone={state.tone}>{state.label}</Pill></td>
          </tr>{expanded ? <tr className="llm-resource-detail-row"><td colSpan={6}><ProcessDetail process={process} onClose={() => setSelected(null)} /></td></tr> : null}</Fragment>;
        })}</tbody>
      </table></div>
      {!processes.length ? <div className="llm-resource-process-empty"><Search size={22} /><strong>{loading && !snapshot ? "正在读取进程…" : query || family !== "all" ? "没有匹配的进程" : "暂无受监视进程"}</strong><span>{query || family !== "all" ? "试试其他关键词，或查看全部服务。" : "发现的 http-client-cli / http-proxy-cli、llm-access 与 JuiceFS 进程会显示在这里。"}</span>{query || family !== "all" ? <button type="button" className="ghost" onClick={() => { setQuery(""); setFamily("all"); }}>清除筛选</button> : null}</div> : null}
    </section>
    <div className="llm-resource-device-grid"><DeviceList kind="disk" items={snapshot?.disks ?? []} /><DeviceList kind="network" items={snapshot?.networks ?? []} /></div>
    <footer className="llm-resource-footer"><span><i />llm-access monitor</span><span>{snapshot ? `采样耗时 ${snapshot.sample_duration_ms} ms` : "等待首次采样"}{autoRefresh ? " · 每 10 秒自动更新" : " · 自动更新已暂停"}</span></footer>
  </div>;
}
