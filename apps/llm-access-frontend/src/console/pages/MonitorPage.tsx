import { useCallback, useEffect, useMemo, useState } from "react";
import { gatewayApi } from "../gateway-api";
import type { JsonObject } from "../model";
import {
  compactNumber,
  formatBytes,
  formatDuration,
  listAt,
  numberValue,
  pathValue,
  text,
} from "../model";
import {
  type Column,
  DataTable,
  ErrorNotice,
  LineChart,
  PageHeader,
  Panel,
  Pill,
  RefreshButton,
  StatStrip,
  Toolbar,
} from "../components";

const WINDOWS: Record<string, number> = {
  "15m": 15 * 60_000,
  "1h": 60 * 60_000,
  "6h": 6 * 60 * 60_000,
  "24h": 24 * 60 * 60_000,
  "7d": 7 * 24 * 60 * 60_000,
};

const TRAFFIC_TIME_FORMAT = new Intl.DateTimeFormat("zh-CN", {
  month: "2-digit",
  day: "2-digit",
  hour: "2-digit",
  minute: "2-digit",
  hour12: false,
});

function rankingColumns(): Column[] {
  return [
    { key: "label", label: "对象", className: "strong" },
    { key: "request_count", label: "请求", render: (row) => compactNumber(row.request_count) },
    { key: "non_ok_count", label: "非 2xx", render: (row) => compactNumber(row.non_ok_count) },
    { key: "avg_first_token_ms", label: "平均首字", render: (row) => formatDuration(row.avg_first_token_ms) },
    { key: "avg_routing_wait_ms", label: "平均路由", render: (row) => formatDuration(row.avg_routing_wait_ms) },
    { key: "failover_request_count", label: "Failover", render: (row) => compactNumber(row.failover_request_count) },
    { key: "downstream_disconnect_count", label: "断流", render: (row) => compactNumber(row.downstream_disconnect_count) },
  ];
}

const RANKINGS = [
  ["首字延迟 Top 账号", "按平均 first token latency 排序。", "top_first_token_accounts"],
  ["首字延迟 Top 代理", "定位高延迟出口与代理链路。", "top_first_token_proxies"],
  ["异常请求 Top 账号", "按非 2xx 请求量排序。", "top_non_ok_accounts"],
  ["异常请求 Top 代理", "观察失败是否集中于单一出口。", "top_non_ok_proxies"],
  ["路由等待 Top 账号", "账号选择与限流等待的聚合时间。", "top_routing_wait_accounts"],
  ["路由等待 Top 代理", "按平均 routing wait 排序。", "top_routing_wait_proxies"],
  ["Failover Top 账号", "发生配额或健康切换的账号。", "top_failover_accounts"],
  ["Failover Top 代理", "发生 failover 的代理出口。", "top_failover_proxies"],
  ["断流 Top 账号", "客户端在流结束前断开的账号。", "top_disconnect_accounts"],
  ["断流 Top 代理", "客户端断流关联的代理出口。", "top_disconnect_proxies"],
] as const;

export function MonitorPage() {
  const [windowKey, setWindowKey] = useState("1h");
  const [source, setSource] = useState("all");
  const [provider, setProvider] = useState("all");
  const [proxyConfigId, setProxyConfigId] = useState("");
  const [metrics, setMetrics] = useState<JsonObject>({});
  const [traffic, setTraffic] = useState<JsonObject>({});
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    const endMs = Date.now();
    const span = WINDOWS[windowKey] ?? WINDOWS["1h"];
    const bucketMs = Math.max(60_000, Math.floor(span / 48));
    const results = await Promise.allSettled([
      gatewayApi.metrics(provider, source, windowKey),
      gatewayApi.proxyTraffic({
        providerType: provider,
        source,
        startMs: endMs - span,
        endMs,
        bucketMs,
        proxyConfigId: proxyConfigId.trim() || undefined,
      }),
    ]);
    if (results[0].status === "fulfilled") setMetrics(results[0].value);
    if (results[1].status === "fulfilled") setTraffic(results[1].value);
    const errors = results.filter((result) => result.status === "rejected");
    if (errors.length > 0) {
      const first = errors[0] as PromiseRejectedResult;
      setError(first.reason instanceof Error ? first.reason.message : String(first.reason));
    }
    setLoading(false);
  }, [provider, proxyConfigId, source, windowKey]);

  useEffect(() => void load(), [load]);
  useEffect(() => {
    const timer = window.setInterval(() => void load(), 15_000);
    return () => window.clearInterval(timer);
  }, [load]);

  const summary = pathValue(metrics, "summary") as JsonObject | undefined;
  const total = numberValue(summary?.total_requests);
  const ok = numberValue(summary?.ok_requests);
  const successRate = total > 0 ? (ok / total) * 100 : 100;
  const trafficPoints = listAt(traffic, "points");
  const trafficLabels = trafficPoints.map((point) => {
    const timestamp = numberValue(point.bucket_start_ms);
    return timestamp > 0 ? TRAFFIC_TIME_FORMAT.format(new Date(timestamp)) : "未知时间";
  });
  const series = useMemo(
    () => [
      {
        key: "request",
        label: "Request bytes",
        color: "var(--chart-1)",
        values: trafficPoints.map((point) => numberValue(point.request_bytes)),
      },
      {
        key: "response",
        label: "Response bytes",
        color: "var(--chart-2)",
        values: trafficPoints.map((point) => numberValue(point.response_bytes)),
      },
    ],
    [trafficPoints],
  );

  const nonOkCodes = listAt(metrics, "non_ok_status_codes");
  const maxCodeCount = Math.max(1, ...nonOkCodes.map((row) => numberValue(row.request_count)));

  return (
    <div className="console-page">
      <PageHeader
        eyebrow="OBSERVABILITY"
        title="流量与故障监控"
        description="将延迟、状态码、路由等待、failover、断流和代理流量放在同一时间窗口内观察。"
        meta={<><Pill tone="info">15 秒自动刷新</Pill><span>source: {text(metrics.source, source)}</span></>}
        actions={<RefreshButton loading={loading} onClick={() => void load()} />}
      />

      <Toolbar>
        <label className="console-compact-field"><span>时间范围</span><select value={windowKey} onChange={(event) => setWindowKey(event.target.value)}>{Object.keys(WINDOWS).map((key) => <option key={key}>{key}</option>)}</select></label>
        <label className="console-compact-field"><span>Provider</span><select value={provider} onChange={(event) => setProvider(event.target.value)}><option value="all">全部</option><option value="codex">Codex</option><option value="kiro">Kiro</option></select></label>
        <label className="console-compact-field"><span>Source</span><select value={source} onChange={(event) => setSource(event.target.value)}><option value="all">全部</option><option value="journal">Journal</option><option value="analytics">Analytics</option></select></label>
        <label className="console-compact-field"><span>Proxy ID</span><input value={proxyConfigId} onChange={(event) => setProxyConfigId(event.target.value)} placeholder="全部出口" /></label>
      </Toolbar>

      {error ? <ErrorNotice error={error} onRetry={() => void load()} /> : null}

      <StatStrip
        loading={loading}
        items={[
          { label: "总请求", value: compactNumber(total), hint: `${compactNumber(summary?.distinct_accounts)} 个账号`, tone: "info" },
          { label: "成功率", value: `${successRate.toFixed(2)}%`, hint: `${compactNumber(summary?.non_ok_requests)} 非 2xx`, tone: successRate >= 99 ? "success" : "warning" },
          { label: "平均首字", value: formatDuration(summary?.avg_first_token_ms), hint: `max ${formatDuration(summary?.max_first_token_ms)}` },
          { label: "平均延迟", value: formatDuration(summary?.avg_latency_ms), hint: `路由 ${formatDuration(summary?.avg_routing_wait_ms)}` },
          { label: "Failover", value: compactNumber(summary?.failover_request_count), hint: `${compactNumber(summary?.total_quota_failovers)} quota hops`, tone: numberValue(summary?.failover_request_count) > 0 ? "warning" : "neutral" },
          { label: "断流", value: compactNumber(summary?.downstream_disconnect_count), hint: "downstream disconnect", tone: numberValue(summary?.downstream_disconnect_count) > 0 ? "warning" : "neutral" },
          { label: "Usage 缺失", value: compactNumber(summary?.usage_missing_count), hint: "missing provider usage", tone: numberValue(summary?.usage_missing_count) > 0 ? "warning" : "success" },
          { label: "Credit 缺失", value: compactNumber(summary?.credit_usage_missing_count), hint: `${compactNumber(summary?.distinct_proxies)} proxies`, tone: numberValue(summary?.credit_usage_missing_count) > 0 ? "warning" : "success" },
        ]}
      />

      <div className="console-dashboard-grid wide-left">
        <Panel title="代理流量趋势" description={`${formatBytes(pathValue(traffic, "totals.total_bytes"))} total · ${compactNumber(pathValue(traffic, "totals.event_count"))} events`}>
          <LineChart
            series={series}
            labels={trafficLabels}
            valueFormatter={formatBytes}
            ariaLabel="代理请求与响应流量趋势"
            emptyLabel="代理流量查询可能仍在准备分段数据。"
          />
        </Panel>
        <Panel title="非 2xx 分布" description="只显示当前窗口内出现过的状态码。">
          {nonOkCodes.length > 0 ? (
            <div className="console-bar-list">
              {nonOkCodes.map((row) => {
                const count = numberValue(row.request_count);
                return (
                  <div key={text(row.status_code)}>
                    <span><Pill tone="danger">{text(row.status_code)}</Pill></span>
                    <i><b style={{ width: `${(count / maxCodeCount) * 100}%` }} /></i>
                    <strong>{compactNumber(count)}</strong>
                  </div>
                );
              })}
            </div>
          ) : <div className="console-good-state"><Pill tone="success">clean</Pill><span>当前窗口没有非 2xx 记录。</span></div>}
        </Panel>
      </div>

      <div className="console-dashboard-grid">
        {RANKINGS.map(([title, description, key]) => (
          <Panel key={key} title={title} description={description} flush>
            <DataTable rows={listAt(metrics, key)} columns={rankingColumns()} />
          </Panel>
        ))}
      </div>
    </div>
  );
}
