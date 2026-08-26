import { useCallback, useEffect, useMemo, useState } from "react";
import { gatewayApi } from "../gateway-api";
import type { JsonObject } from "../model";
import {
  compactNumber,
  formatBytes,
  formatTime,
  listAt,
  numberValue,
  pathValue,
  text,
} from "../model";
import {
  type Column,
  DataTable,
  ErrorNotice,
  KeyValueGrid,
  LatencyValue,
  LineChart,
  PageHeader,
  Panel,
  Pill,
  ProgressBar,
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
    { key: "avg_first_token_ms", label: "平均首字", render: (row) => <LatencyValue value={row.avg_first_token_ms} kind="first" /> },
    { key: "avg_routing_wait_ms", label: "平均路由", render: (row) => <LatencyValue value={row.avg_routing_wait_ms} kind="phase" /> },
    { key: "failover_request_count", label: "Failover", render: (row) => compactNumber(row.failover_request_count) },
    { key: "downstream_disconnect_count", label: "断流", render: (row) => compactNumber(row.downstream_disconnect_count) },
  ];
}

const RANKINGS = [
  ["首字延迟 Top 账号", "top_first_token_accounts"],
  ["首字延迟 Top 代理", "top_first_token_proxies"],
  ["异常请求 Top 账号", "top_non_ok_accounts"],
  ["异常请求 Top 代理", "top_non_ok_proxies"],
  ["路由等待 Top 账号", "top_routing_wait_accounts"],
  ["路由等待 Top 代理", "top_routing_wait_proxies"],
  ["Failover Top 账号", "top_failover_accounts"],
  ["Failover Top 代理", "top_failover_proxies"],
  ["断流 Top 账号", "top_disconnect_accounts"],
  ["断流 Top 代理", "top_disconnect_proxies"],
] as const;

export function MonitorPage() {
  const [windowKey, setWindowKey] = useState("1h");
  const [source, setSource] = useState("all");
  const [provider, setProvider] = useState("all");
  const [proxyConfigId, setProxyConfigId] = useState("");
  const [metrics, setMetrics] = useState<JsonObject>({});
  const [traffic, setTraffic] = useState<JsonObject>({});
  const [dispatchCache, setDispatchCache] = useState<JsonObject>({});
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
      gatewayApi.dispatchCache(),
    ]);
    if (results[0].status === "fulfilled") setMetrics(results[0].value);
    if (results[1].status === "fulfilled") setTraffic(results[1].value);
    if (results[2].status === "fulfilled") setDispatchCache(results[2].value);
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
          { label: "平均首字", value: <LatencyValue value={summary?.avg_first_token_ms} kind="first" variant="plain" />, hint: <><span>max</span><LatencyValue value={summary?.max_first_token_ms} kind="first" variant="plain" /></> },
          { label: "平均延迟", value: <LatencyValue value={summary?.avg_latency_ms} kind="total" variant="plain" />, hint: <><span>路由</span><LatencyValue value={summary?.avg_routing_wait_ms} kind="phase" variant="plain" /></> },
          { label: "Failover", value: compactNumber(summary?.failover_request_count), hint: `${compactNumber(summary?.total_quota_failovers)} quota hops`, tone: numberValue(summary?.failover_request_count) > 0 ? "warning" : "neutral" },
          { label: "断流", value: compactNumber(summary?.downstream_disconnect_count), hint: "downstream disconnect", tone: numberValue(summary?.downstream_disconnect_count) > 0 ? "warning" : "neutral" },
          { label: "Usage 缺失", value: compactNumber(summary?.usage_missing_count), hint: "missing provider usage", tone: numberValue(summary?.usage_missing_count) > 0 ? "warning" : "success" },
          { label: "Credit 缺失", value: compactNumber(summary?.credit_usage_missing_count), hint: `${compactNumber(summary?.distinct_proxies)} proxies`, tone: numberValue(summary?.credit_usage_missing_count) > 0 ? "warning" : "success" },
        ]}
      />

      <DispatchCachePanel payload={dispatchCache} loading={loading} onReload={() => void load()} />

      <div className="console-dashboard-grid wide-left">
        <Panel title="代理流量趋势" meta={`${formatBytes(pathValue(traffic, "totals.total_bytes"))} total · ${compactNumber(pathValue(traffic, "totals.event_count"))} events`}>
          <LineChart
            series={series}
            labels={trafficLabels}
            valueFormatter={formatBytes}
            ariaLabel="代理请求与响应流量趋势"
            emptyLabel="代理流量查询可能仍在准备分段数据。"
          />
        </Panel>
        <Panel title="非 2xx 分布">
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
        {RANKINGS.map(([title, key]) => (
          <Panel key={key} title={title} flush>
            <DataTable rows={listAt(metrics, key)} columns={rankingColumns()} />
          </Panel>
        ))}
      </div>
    </div>
  );
}

/** Live dispatch replica: working-set budget, layer fills, LRU, and actor jobs. */
function DispatchCachePanel(props: { payload: JsonObject; loading: boolean; onReload: () => void }) {
  const stats = (pathValue(props.payload, "stats") as JsonObject | undefined) ?? props.payload;
  const algorithm = (pathValue(props.payload, "algorithm") as JsonObject | undefined) ?? {};
  const jobs = listAt(props.payload, "jobs");
  const bytes = numberValue(stats.estimated_bytes);
  const cap = numberValue(stats.max_bytes);
  const pct = cap > 0 ? (bytes / cap) * 100 : 0;
  const postgresInventory = numberValue(stats.inventory_lists_postgres);
  const attached = props.payload.attached !== false && Boolean(text(stats.algorithm, ""));
  const [budgetMiB, setBudgetMiB] = useState("");
  const [budgetSaving, setBudgetSaving] = useState(false);
  const [budgetError, setBudgetError] = useState<string | null>(null);

  useEffect(() => {
    if (cap > 0) setBudgetMiB(String(Math.round(cap / (1024 * 1024))));
  }, [cap]);

  const saveBudget = async () => {
    const mib = Number(budgetMiB);
    if (!Number.isFinite(mib)) {
      setBudgetError("预算必须是数字，单位 MiB。");
      return;
    }
    const bytesValue = Math.round(mib * 1024 * 1024);
    setBudgetSaving(true);
    setBudgetError(null);
    try {
      await gatewayApi.updateConfig({ dispatch_cache_max_bytes: bytesValue });
      props.onReload();
    } catch (error) {
      setBudgetError(error instanceof Error ? error.message : String(error));
    } finally {
      setBudgetSaving(false);
    }
  };

  return (
    <Panel
      title="Dispatch cache"
      meta={
        <>
          <Pill tone={attached ? "info" : "neutral"}>{text(stats.algorithm, "detached")}</Pill>
          <span>{text(algorithm.pinned ?? stats.pinned, "key_hashes")} pinned</span>
        </>
      }
    >
      <StatStrip
        loading={props.loading}
        items={[
          { label: "工作集", value: formatBytes(bytes), hint: `of ${formatBytes(cap)}`, tone: pct > 85 ? "warning" : "info" },
          { label: "Memory 命中", value: compactNumber(stats.auth_hits), hint: `${compactNumber(stats.auth_misses)} miss` },
          { label: "Valkey fill", value: compactNumber(stats.valkey_fills), hint: `${compactNumber(stats.valkey_fill_ms)} ms` },
          { label: "Postgres fill", value: compactNumber(stats.postgres_fills), hint: `${compactNumber(stats.postgres_fill_ms)} ms`, tone: numberValue(stats.postgres_fills) > 0 ? "warning" : "success" },
          { label: "Hydrate", value: compactNumber(stats.hydrates), hint: `${text(stats.last_hydrate_source, "idle")} · ${compactNumber(stats.hydrate_skips)} skip` },
          { label: "淘汰", value: compactNumber(stats.evictions), hint: text(stats.last_eviction_reason, "—") },
          { label: "Inventory PG", value: compactNumber(postgresInventory), hint: `${compactNumber(stats.inventory_lists_local)} local / ${compactNumber(stats.inventory_lists_valkey)} valkey`, tone: postgresInventory > 0 ? "warning" : "success" },
          { label: "滞后", value: `${compactNumber(stats.routing_lag_ms)} ms`, hint: text(stats.last_hydrate_error, "ok"), tone: numberValue(stats.routing_lag_ms) > 180_000 ? "warning" : "neutral" },
        ]}
      />
      <div className="console-progress-stack" style={{ marginTop: 12 }}>
        <div>
          <div className="console-progress-label">
            <span>工作集占用</span>
            <strong>{pct.toFixed(1)}%</strong>
          </div>
          <ProgressBar value={pct} tone={pct > 85 ? "warning" : "info"} />
        </div>
      </div>
      <div className="console-dashboard-grid" style={{ marginTop: 16 }}>
        <Panel title="查询层" meta={<span>上次穿透 {text(stats.last_fill_layer, "local_memory")}</span>}>
          <KeyValueGrid
            items={[
              { label: "Auth hit / miss", value: `${compactNumber(stats.auth_hits)} / ${compactNumber(stats.auth_misses)}` },
              { label: "Resolve hit / miss", value: `${compactNumber(stats.resolve_hits)} / ${compactNumber(stats.resolve_misses)}` },
              { label: "Valkey fill", value: `${compactNumber(stats.valkey_fills)} · ${compactNumber(stats.valkey_fill_ms)} ms`, tone: numberValue(stats.valkey_fills) > 0 ? "info" : "neutral" },
              { label: "Postgres fill", value: `${compactNumber(stats.postgres_fills)} · ${compactNumber(stats.postgres_fill_ms)} ms`, tone: numberValue(stats.postgres_fills) > 0 ? "warning" : "success" },
              { label: "上次 fill", value: formatTime(stats.last_fill_at_ms) },
            ]}
          />
        </Panel>
        <Panel title="LRU 算法" meta={<Pill tone="info">{text(algorithm.name, "lru_tokens_and_views")}</Pill>}>
          <KeyValueGrid
            items={[
              { label: "Pinned", value: text(algorithm.pinned, "key_hashes") },
              { label: "可淘汰", value: Array.isArray(algorithm.evicts) ? algorithm.evicts.join(" / ") : "kiro_token / codex_token / kiro_view / codex_view" },
              { label: "上次淘汰", value: text(algorithm.last_evicted_kind ?? stats.last_evicted_kind, "—") },
              { label: "淘汰原因", value: text(algorithm.last_eviction_reason ?? stats.last_eviction_reason, "—") },
              { label: "淘汰时间", value: formatTime(algorithm.last_eviction_at_ms ?? stats.last_eviction_at_ms) },
              { label: "keys / kiro / codex / tokens", value: `${compactNumber(stats.keys)} / ${compactNumber(stats.kiro_accounts)} / ${compactNumber(stats.codex_accounts)} / ${compactNumber(stats.tokens)}` },
            ]}
          />
        </Panel>
      </div>
      <Panel title="后台任务" meta={<span>catch-up 2min / token dirty ZSET 15s（每个账号一条）/ token scan 15min / valkey SET。稳态 last_hydrate_source 应为 skipped 或 mirror</span>}>
        <DataTable
          rows={jobs}
          columns={[
            { key: "name", label: "任务", className: "strong" },
            { key: "ok", label: "成功", render: (row) => compactNumber(row.ok) },
            { key: "errors", label: "失败", render: (row) => compactNumber(row.errors) },
            { key: "last_ms", label: "上次耗时", render: (row) => <LatencyValue value={row.last_ms} kind="phase" /> },
            { key: "last_ok_at_ms", label: "上次成功", render: (row) => formatTime(row.last_ok_at_ms) },
            { key: "last_error", label: "上次错误", render: (row) => text(row.last_error, "—") },
          ]}
          emptyTitle="还没有后台任务样本"
          emptyDescription="进程启动后 hydrate / token reconcile 会写到这里。"
        />
      </Panel>
      <div className="console-compact-field" style={{ marginTop: 12, maxWidth: 280 }}>
        <span>工作集预算（MiB）</span>
        <div style={{ display: "flex", gap: 8 }}>
          <input
            value={budgetMiB}
            onChange={(event) => setBudgetMiB(event.target.value)}
            inputMode="numeric"
            min={8}
            max={1024}
            step={1}
          />
          <button type="button" className="primary" disabled={budgetSaving || !budgetMiB} onClick={() => void saveBudget()}>
            {budgetSaving ? "保存中…" : "立即生效"}
          </button>
        </div>
        {budgetError ? <ErrorNotice error={budgetError} /> : <span className="console-muted">8–1024 MiB，保存后立即按 LRU 淘汰。Valkey 仍保存完整共享面。</span>}
      </div>
    </Panel>
  );
}
