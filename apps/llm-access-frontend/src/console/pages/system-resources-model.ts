export type Metrics = Record<string, number | null>;
export type Point = { sampled_at_ms: number; metrics: Metrics };
export type Entity = { id: string; label: string; metrics: Metrics };
export type Process = Entity & {
  pid: number;
  ppid: number;
  name: string;
  service: string;
  state: string;
  started_at_ms: number;
  cgroup?: string | null;
};
export type Snapshot = {
  host: string;
  kernel: string;
  sampled_at_ms: number;
  sample_duration_ms: number;
  cpu_count: number;
  metrics: Metrics;
  processes: Process[];
  cgroups: Entity[];
  disks: Entity[];
  networks: Entity[];
  filesystems: Entity[];
  warnings: string[];
};

export const windows = { "15m": 900_000, "1h": 3_600_000, "6h": 21_600_000, "24h": 86_400_000 };
export type WindowKey = keyof typeof windows;
export const resolutions: Record<string, number> = { auto: 0, "1m": 60_000, "5m": 300_000, "15m": 900_000, "1h": 3_600_000, "6h": 21_600_000, "1d": 86_400_000 };
export const historyPointCount = (range: WindowKey, resolution: string) => resolution === "auto"
  ? 180 : Math.min(360, Math.max(2, Math.ceil(windows[range] / resolutions[resolution])));

export function metric(metrics: Metrics | undefined, key: string): number | null {
  const value = metrics?.[key];
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

export function nearestPoint(points: Point[], timestamp: number): number | null {
  if (!points.length) return null;
  return points.reduce((closest, point, index) => Math.abs(point.sampled_at_ms - timestamp) < Math.abs(points[closest].sampled_at_ms - timestamp) ? index : closest, 0);
}

export function chartCeiling(values: Array<number | null>, minimum = 1): number {
  const peak = Math.max(minimum, ...values.filter((value): value is number => value !== null && Number.isFinite(value)));
  const magnitude = 10 ** Math.floor(Math.log10(peak));
  return Math.ceil(peak / magnitude / .5) * magnitude * .5;
}

// A missing measurement is a gap. It must never become a zero or join two runs.
export function chartSegments(points: Point[], key: string, from: number, to: number, ceiling: number) {
  const segments: Array<Array<{ x: number; y: number }>> = [];
  let current: Array<{ x: number; y: number }> = [];
  for (const point of points) {
    const value = metric(point.metrics, key);
    if (value === null) {
      if (current.length) segments.push(current);
      current = [];
    } else {
      current.push({ x: (point.sampled_at_ms - from) / Math.max(1, to - from) * 100, y: 100 - value / ceiling * 100 });
    }
  }
  if (current.length) segments.push(current);
  return segments;
}

export function processFamily(process: Process): "llm-access" | "juicefs" | "http-client-cli" | "other" {
  if (process.service.startsWith("juicefs-") || process.name === "juicefs") return "juicefs";
  if ((process.name === "http-client-cli" || process.name === "http-proxy-cli")
    || process.service.startsWith("http-client-cli") || process.service.startsWith("http-proxy-cli")) return "http-client-cli";
  if (process.service.startsWith("llm-access") || process.name.startsWith("llm-access")) return "llm-access";
  return "other";
}

export type ProcessSort = "cpu_percent" | "rss_bytes" | "name";
export function filterProcesses(processes: Process[], query: string, family: string, sort: ProcessSort): Process[] {
  const words = query.trim().toLowerCase().split(/\s+/).filter(Boolean);
  return processes.filter((process) => (family === "all" || processFamily(process) === family)
    && words.every((word) => `${process.name} ${process.service} ${process.pid}`.toLowerCase().includes(word)))
    .sort((a, b) => sort === "name" ? a.name.localeCompare(b.name) || a.pid - b.pid
      : (metric(b.metrics, sort) ?? -Infinity) - (metric(a.metrics, sort) ?? -Infinity) || a.pid - b.pid);
}
