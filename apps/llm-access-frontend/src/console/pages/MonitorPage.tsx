import { useCallback, useEffect, useMemo, useState } from "react";
import { gatewayApi } from "../gateway-api";
import type { JsonObject } from "../model";
import {
  compactNumber,
  formatBytes,
  formatMicroseconds,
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
import "./monitor.css";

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
    { key: "request_count", label: "请求", className: "num", render: (row) => compactNumber(row.request_count) },
    { key: "non_ok_count", label: "非 2xx", className: "num", render: (row) => compactNumber(row.non_ok_count) },
    { key: "avg_first_token_ms", label: "平均首字", className: "num", render: (row) => <LatencyValue value={row.avg_first_token_ms} kind="first" /> },
    { key: "avg_routing_wait_ms", label: "平均路由", className: "num", render: (row) => <LatencyValue value={row.avg_routing_wait_ms} kind="phase" /> },
    { key: "failover_request_count", label: "Failover", className: "num", render: (row) => compactNumber(row.failover_request_count) },
    { key: "downstream_disconnect_count", label: "断流", className: "num", render: (row) => compactNumber(row.downstream_disconnect_count) },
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
  const [dispatchLoading, setDispatchLoading] = useState(false);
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

  const loadDispatchCache = useCallback(async () => {
    setDispatchLoading(true);
    try {
      setDispatchCache(await gatewayApi.dispatchCache());
    } catch (loadError) {
      setError(loadError instanceof Error ? loadError.message : String(loadError));
    } finally {
      setDispatchLoading(false);
    }
  }, []);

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
  const cooldownReasons = listAt(metrics, "summary.cooldown_reasons");
  const routeRejectionReasons = listAt(metrics, "summary.route_rejection_reasons");
  const retryReasons = listAt(metrics, "summary.retry_reasons");
  const totalRouteRejections = Math.max(1, routeRejectionReasons.reduce((total, row) => total + numberValue(row.event_count), 0));

  return (
    <div className="console-page console-monitor-page">
      <PageHeader
        eyebrow="OBSERVABILITY"
        title="流量与故障监控"
        description="将延迟、状态码、路由等待、failover、断流和代理流量放在同一时间窗口内观察。"
        meta={<><Pill tone="info">15 秒自动刷新</Pill><span className="mono">source: {text(metrics.source, source)}</span></>}
        actions={<RefreshButton loading={loading} onClick={() => void load()} />}
      />

      <Toolbar>
        <div className="monitor-window-field">
          <span>时间范围</span>
          <div className="console-segments monitor-window-segments" role="group" aria-label="时间范围">
            {Object.keys(WINDOWS).map((key) => (
              <button
                key={key}
                type="button"
                aria-pressed={windowKey === key}
                className={windowKey === key ? "active" : ""}
                onClick={() => setWindowKey(key)}
              >
                {key}
              </button>
            ))}
          </div>
        </div>
        <label className="console-compact-field"><span>Provider</span><select value={provider} onChange={(event) => setProvider(event.target.value)}><option value="all">全部</option><option value="codex">Codex</option><option value="kiro">Kiro</option><option value="cursor">Cursor</option><option value="antigravity">Antigravity</option><option value="opencode">OpenCode</option></select></label>
        <label className="console-compact-field"><span>Source</span><select value={source} onChange={(event) => setSource(event.target.value)}><option value="all">全部</option><option value="journal">Journal</option><option value="analytics">Analytics</option></select></label>
        <label className="console-compact-field"><span>Proxy ID</span><input value={proxyConfigId} onChange={(event) => setProxyConfigId(event.target.value)} placeholder="全部出口" /></label>
      </Toolbar>

      {error ? <ErrorNotice error={error} onRetry={() => void load()} /> : null}

      <StatStrip
        loading={loading}
        items={[
          { label: "Usage 记录", value: compactNumber(total), hint: "含审核及上游节点，并非来源请求数", tone: "info" },
          { label: "记录成功率", value: `${successRate.toFixed(2)}%`, hint: `${compactNumber(summary?.non_ok_requests)} 条非 2xx 记录`, tone: successRate >= 99 ? "success" : "warning" },
          { label: "平均首字", value: <LatencyValue value={summary?.avg_first_token_ms} kind="first" variant="plain" />, hint: <><span>max</span><LatencyValue value={summary?.max_first_token_ms} kind="first" variant="plain" /></> },
          { label: "平均延迟", value: <LatencyValue value={summary?.avg_latency_ms} kind="total" variant="plain" />, hint: <><span>路由</span><LatencyValue value={summary?.avg_routing_wait_ms} kind="phase" variant="plain" /></> },
          { label: "Failover", value: compactNumber(summary?.failover_request_count), hint: `${compactNumber(summary?.total_quota_failovers)} quota hops`, tone: numberValue(summary?.failover_request_count) > 0 ? "warning" : "neutral" },
          { label: "Cooldown", value: compactNumber(summary?.cooldown_request_count), hint: `${compactNumber(summary?.cooldown_event_count)} 次触发`, tone: numberValue(summary?.cooldown_request_count) > 0 ? "warning" : "success" },
          { label: "断流", value: compactNumber(summary?.downstream_disconnect_count), hint: "downstream disconnect", tone: numberValue(summary?.downstream_disconnect_count) > 0 ? "warning" : "neutral" },
          { label: "Usage 缺失", value: compactNumber(summary?.usage_missing_count), hint: "missing provider usage", tone: numberValue(summary?.usage_missing_count) > 0 ? "warning" : "success" },
          { label: "Credit 缺失", value: compactNumber(summary?.credit_usage_missing_count), hint: `${compactNumber(summary?.distinct_proxies)} proxies`, tone: numberValue(summary?.credit_usage_missing_count) > 0 ? "warning" : "success" },
        ]}
      />

      <details className="console-disclosure" onToggle={(event) => { if (event.currentTarget.open && Object.keys(dispatchCache).length === 0) void loadDispatchCache(); }}>
        <summary>Dispatch cache 诊断 <span>缓存命中、LRU、共享层穿透与后台任务</span></summary>
        <DispatchCachePanel payload={dispatchCache} loading={dispatchLoading} onReload={() => void loadDispatchCache()} />
      </details>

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
            <div className="console-bar-list tone-danger">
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
        <Panel title="Cooldown 原因">
          {cooldownReasons.length > 0 ? (
            <div className="console-bar-list tone-warning">
              {cooldownReasons.map((row) => (
                <div key={text(row.reason)}>
                  <span><Pill tone="warning">{text(row.reason)}</Pill></span>
                  <i><b style={{ width: `${Math.min(100, (numberValue(row.event_count) / Math.max(1, numberValue(summary?.cooldown_event_count))) * 100)}%` }} /></i>
                  <strong>{compactNumber(row.event_count)} 次 · {compactNumber(row.request_count)} 请求</strong>
                </div>
              ))}
            </div>
          ) : <div className="console-good-state"><Pill tone="success">clean</Pill><span>当前窗口没有 cooldown 触发记录。</span></div>}
        </Panel>
        <Panel title="路由拒绝原因">
          {routeRejectionReasons.length > 0 ? (
            <div className="console-bar-list tone-taupe">
              {routeRejectionReasons.map((row) => (
                <div key={text(row.reason)}>
                  <span><Pill tone="warning">{text(row.reason)}</Pill></span>
                  <i><b style={{ width: `${Math.min(100, (numberValue(row.event_count) / totalRouteRejections) * 100)}%` }} /></i>
                  <strong>{compactNumber(row.event_count)} 次 · {compactNumber(row.request_count)} 请求</strong>
                </div>
              ))}
            </div>
          ) : <div className="console-good-state"><Pill tone="success">clean</Pill><span>当前窗口没有路由拒绝记录。</span></div>}
        </Panel>
        <Panel title="同账号重试原因">
          {retryReasons.length > 0 ? (
            <div className="console-bar-list tone-info">
              {retryReasons.map((row) => (
                <div key={text(row.reason)}>
                  <span><Pill tone="info">{text(row.reason)}</Pill></span>
                  <i><b style={{ width: `${Math.min(100, (numberValue(row.event_count) / Math.max(1, numberValue(summary?.total_requests))) * 100)}%` }} /></i>
                  <strong>{compactNumber(row.event_count)} 次 · {compactNumber(row.request_count)} 请求</strong>
                </div>
              ))}
            </div>
          ) : <div className="console-good-state"><span>当前窗口没有同账号重试。</span></div>}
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
  const peakBytes = numberValue(stats.peak_estimated_bytes);
  const peakPct = cap > 0 ? (peakBytes / cap) * 100 : 0;
  const memory = (stats.memory as JsonObject | undefined) ?? {};
  const memoryRows: JsonObject[] = [
    ["Token / auth JSON", "token_bytes"],
    ["Key 路由对象", "key_bytes"],
    ["Key hash 索引", "key_hash_index_bytes"],
    ["Kiro 账号视图", "kiro_account_bytes"],
    ["Codex 账号视图", "codex_account_bytes"],
    ["账号组", "group_bytes"],
    ["Anthropic channels", "anthropic_channel_bytes"],
    ["Tombstones", "tombstone_bytes"],
    ["Runtime config", "runtime_bytes"],
    ["Codex rate limit", "codex_rate_limit_bytes"],
    ["Replica 固定结构", "base_bytes"],
  ].map(([label, key]) => ({ label, bytes: numberValue(memory[key]) }));
  const resolveLayers = listAt(stats, "resolve_layers");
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
          { label: "缓存估算内存", value: formatBytes(bytes), hint: `${pct.toFixed(1)}% of budget`, tone: pct > 85 ? "warning" : "info" },
          { label: "内存预算", value: formatBytes(cap), hint: `剩余 ${formatBytes(Math.max(0, cap - bytes))}` },
          { label: "工作集峰值", value: formatBytes(peakBytes), hint: `${peakPct.toFixed(1)}% of budget`, tone: peakPct > 85 ? "warning" : "neutral" },
          { label: "Memory 命中", value: compactNumber(stats.auth_hits), hint: `${compactNumber(stats.auth_misses)} miss` },
          { label: "Valkey fill", value: compactNumber(stats.valkey_fills), hint: `avg ${formatMicroseconds(numberValue(stats.valkey_fill_us) / Math.max(1, numberValue(stats.valkey_fills)))}` },
          { label: "Postgres fill", value: compactNumber(stats.postgres_fills), hint: `avg ${formatMicroseconds(numberValue(stats.postgres_fill_us) / Math.max(1, numberValue(stats.postgres_fills)))}`, tone: numberValue(stats.postgres_fills) > 0 ? "warning" : "success" },
          { label: "Hydrate", value: compactNumber(stats.hydrates), hint: `${text(stats.last_hydrate_source, "idle")} · ${compactNumber(stats.hydrate_skips)} skip` },
          { label: "淘汰", value: compactNumber(stats.evictions), hint: text(stats.last_eviction_reason, "—") },
          { label: "Inventory PG", value: compactNumber(postgresInventory), hint: `${compactNumber(stats.inventory_lists_local)} local / ${compactNumber(stats.inventory_lists_valkey)} valkey`, tone: postgresInventory > 0 ? "warning" : "success" },
          { label: "滞后", value: `${compactNumber(stats.routing_lag_ms)} ms`, hint: text(stats.last_hydrate_error, "ok"), tone: numberValue(stats.routing_lag_ms) > 180_000 ? "warning" : "neutral" },
        ]}
      />
      <div className="console-progress-stack monitor-progress-stack">
        <div>
          <div className="console-progress-label">
            <span>工作集占用</span>
            <strong>{pct.toFixed(1)}%</strong>
          </div>
          <ProgressBar value={pct} tone={pct > 85 ? "warning" : "info"} />
        </div>
        <div>
          <div className="console-progress-label">
            <span>工作集峰值</span>
            <strong>{peakPct.toFixed(1)}%</strong>
          </div>
          <ProgressBar value={peakPct} tone={peakPct > 85 ? "warning" : "neutral"} />
        </div>
      </div>
      <div className="console-dashboard-grid monitor-cache-grid">
        <Panel title="查询层" meta={<span>上次穿透 {text(stats.last_fill_layer, "local_memory")}</span>}>
          <KeyValueGrid
            items={[
              { label: "Auth hit / miss", value: `${compactNumber(stats.auth_hits)} / ${compactNumber(stats.auth_misses)}` },
              { label: "Auth lookup avg / max / last", value: `${formatMicroseconds(stats.auth_lookup_avg_us)} / ${formatMicroseconds(stats.auth_lookup_max_us)} / ${formatMicroseconds(stats.auth_lookup_last_us)}` },
              { label: "Resolve hit / miss", value: `${compactNumber(stats.resolve_hits)} / ${compactNumber(stats.resolve_misses)}` },
              { label: "Resolve avg / max / last", value: `${formatMicroseconds(stats.resolve_avg_us)} / ${formatMicroseconds(stats.resolve_max_us)} / ${formatMicroseconds(stats.resolve_last_us)}` },
              { label: "Valkey fill", value: `${compactNumber(stats.valkey_fills)} · avg ${formatMicroseconds(numberValue(stats.valkey_fill_us) / Math.max(1, numberValue(stats.valkey_fills)))} · max ${formatMicroseconds(stats.valkey_fill_max_us)}`, tone: numberValue(stats.valkey_fills) > 0 ? "info" : "neutral" },
              { label: "Postgres fill", value: `${compactNumber(stats.postgres_fills)} · avg ${formatMicroseconds(numberValue(stats.postgres_fill_us) / Math.max(1, numberValue(stats.postgres_fills)))} · max ${formatMicroseconds(stats.postgres_fill_max_us)}`, tone: numberValue(stats.postgres_fills) > 0 ? "warning" : "success" },
              { label: "上次 fill", value: formatTime(stats.last_fill_at_ms) },
            ]}
          />
        </Panel>
        <Panel title="内存构成" meta={<span>与 LRU 预算使用同一估算口径</span>}>
          <DataTable
            rows={memoryRows}
            columns={[
              { key: "label", label: "对象", className: "strong" },
              { key: "bytes", label: "估算占用", className: "num", render: (row) => formatBytes(row.bytes) },
              { key: "share", label: "占当前工作集", className: "num", render: (row) => `${bytes > 0 ? (numberValue(row.bytes) / bytes * 100).toFixed(1) : "0.0"}%` },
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
      <Panel title="请求穿透层指标" meta={<span>每次 resolve 的逐层访问；terminal 表示请求最终在哪一层得到可用数据</span>}>
        <DataTable
          rows={resolveLayers}
          columns={[
            { key: "layer", label: "层", className: "strong", render: (row) => text(row.layer) === "local_memory" ? "本地内存" : text(row.layer) === "postgres" ? "PostgreSQL" : text(row.layer) },
            { key: "visits", label: "访问", className: "num", render: (row) => compactNumber(row.visits) },
            { key: "hits", label: "Hit", className: "num", render: (row) => compactNumber(row.hits) },
            { key: "misses", label: "Miss", className: "num", render: (row) => compactNumber(row.misses) },
            { key: "terminal_hits", label: "终止于此", className: "num", render: (row) => compactNumber(row.terminal_hits) },
            { key: "avg_us", label: "平均", className: "num", render: (row) => formatMicroseconds(row.avg_us) },
            { key: "max_us", label: "最大", className: "num", render: (row) => formatMicroseconds(row.max_us) },
            { key: "last_us", label: "最近", className: "num", render: (row) => formatMicroseconds(row.last_us) },
          ]}
          emptyTitle="还没有请求穿透样本"
          emptyDescription="新请求完成候选解析后会按层累计。"
        />
      </Panel>
      <Panel title="后台任务" meta={<span>catch-up 2min / token dirty ZSET 15s（每个账号一条）/ token scan 15min / valkey SET。稳态 last_hydrate_source 应为 skipped 或 mirror</span>}>
        <DataTable
          rows={jobs}
          columns={[
            { key: "name", label: "任务", className: "strong" },
            { key: "ok", label: "成功", className: "num", render: (row) => compactNumber(row.ok) },
            { key: "errors", label: "失败", className: "num", render: (row) => compactNumber(row.errors) },
            { key: "last_ms", label: "上次耗时", className: "num", render: (row) => <LatencyValue value={row.last_ms} kind="phase" /> },
            { key: "last_ok_at_ms", label: "上次成功", className: "num", render: (row) => formatTime(row.last_ok_at_ms) },
            { key: "last_error", label: "上次错误", render: (row) => text(row.last_error, "—") },
          ]}
          emptyTitle="还没有后台任务样本"
          emptyDescription="进程启动后 hydrate / token reconcile 会写到这里。"
        />
      </Panel>
      <div className="monitor-budget-form">
        <label htmlFor="dispatch-cache-budget-mib">工作集预算（MiB）</label>
        <div className="monitor-budget-row">
          <input
            id="dispatch-cache-budget-mib"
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
