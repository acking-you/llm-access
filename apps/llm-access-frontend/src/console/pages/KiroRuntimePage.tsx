import "./editorial-pages.css";
import { useCallback, useEffect, useState } from "react";
import {
  ErrorNotice,
  KeyValueGrid,
  PageHeader,
  Panel,
  Pill,
  ProgressBar,
  RefreshButton,
  StatStrip,
} from "../components";
import { gatewayApi } from "../gateway-api";
import type { JsonObject } from "../model";
import { compactNumber, formatBytes, numberValue, pathValue, text } from "../model";

export function KiroRuntimePage(props: { onNavigate: (route: string) => void }) {
  const [stats, setStats] = useState<JsonObject>({});
  const [config, setConfig] = useState<JsonObject>({});
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [nextStats, nextConfig] = await Promise.all([gatewayApi.cacheStats(), gatewayApi.config()]);
      setStats(nextStats);
      setConfig(nextConfig);
    } catch (loadError) {
      setError(loadError instanceof Error ? loadError.message : String(loadError));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => void load(), [load]);

  const resident = numberValue(pathValue(stats, "prefix_tree.resident_tokens"));
  const maxTokens = numberValue(pathValue(stats, "prefix_tree.max_tokens"));
  const cachePercent = maxTokens > 0 ? (resident / maxTokens) * 100 : 0;
  const anchors = numberValue(pathValue(stats, "conversation_anchors.entries"));
  const maxAnchors = numberValue(pathValue(stats, "conversation_anchors.max_entries"));
  const anchorPercent = maxAnchors > 0 ? (anchors / maxAnchors) * 100 : 0;
  const cgroup = numberValue(pathValue(stats, "process_memory.cgroup_current_bytes"));
  const cgroupMax = numberValue(pathValue(stats, "process_memory.cgroup_max_bytes"));
  const memoryPercent = cgroupMax > 0 ? (cgroup / cgroupMax) * 100 : 0;

  const kiroConfig = Object.fromEntries(Object.entries(config).filter(([key]) => key.startsWith("kiro_"))) as JsonObject;

  return (
    <div className="console-page">
      <PageHeader
        eyebrow="KIRO RUNTIME"
        title="Kiro 缓存与运行状态"
        description="把 Prefix Tree、会话锚点、进程内存和当前全局 Kiro 策略放在同一运行视图。"
        meta={<><Pill tone="info">mode {text(stats.mode)}</Pill><span>page size {compactNumber(stats.page_size_tokens)} tokens</span></>}
        actions={<><RefreshButton loading={loading} onClick={() => void load()} /><button type="button" className="primary" onClick={() => props.onNavigate("runtime-settings")}>编辑 Kiro 配置</button></>}
      />

      {error ? <ErrorNotice error={error} onRetry={() => void load()} /> : null}

      <StatStrip loading={loading} items={[
        { label: "Resident tokens", value: compactNumber(resident), hint: `of ${compactNumber(maxTokens)}`, tone: cachePercent > 85 ? "warning" : "info" },
        { label: "Tree nodes", value: compactNumber(pathValue(stats, "prefix_tree.node_count")), hint: `${compactNumber(pathValue(stats, "prefix_tree.edge_count"))} edges` },
        { label: "Leaves", value: compactNumber(pathValue(stats, "prefix_tree.leaf_count")), hint: `capacity ${compactNumber(pathValue(stats, "prefix_tree.child_capacity"))}` },
        { label: "Anchors", value: compactNumber(anchors), hint: `of ${compactNumber(maxAnchors)}`, tone: anchorPercent > 85 ? "warning" : "neutral" },
        { label: "Runtime RSS", value: formatBytes(pathValue(stats, "process_memory.rss_bytes")), hint: `${memoryPercent.toFixed(1)}% cgroup`, tone: memoryPercent > 85 ? "danger" : "neutral" },
      ]} />

      <div className="console-dashboard-grid">
        <Panel title="容量水位">
          <div className="console-progress-stack">
            <div><div className="console-progress-label"><span>Prefix Tree tokens</span><strong>{cachePercent.toFixed(1)}%</strong></div><ProgressBar value={cachePercent} tone={cachePercent > 85 ? "warning" : "info"} /></div>
            <div><div className="console-progress-label"><span>Conversation anchors</span><strong>{anchorPercent.toFixed(1)}%</strong></div><ProgressBar value={anchorPercent} tone={anchorPercent > 85 ? "warning" : "info"} /></div>
            <div><div className="console-progress-label"><span>Cgroup memory</span><strong>{memoryPercent.toFixed(1)}%</strong></div><ProgressBar value={memoryPercent} tone={memoryPercent > 85 ? "danger" : "success"} /></div>
          </div>
        </Panel>
        <Panel title="估算内存">
          <KeyValueGrid items={[
            { label: "Prefix Tree", value: formatBytes(pathValue(stats, "prefix_tree.estimated_memory_bytes")) },
            { label: "Anchors", value: formatBytes(pathValue(stats, "conversation_anchors.estimated_memory_bytes")) },
            { label: "Virtual memory", value: formatBytes(pathValue(stats, "process_memory.virtual_bytes")) },
            { label: "Cgroup peak", value: formatBytes(pathValue(stats, "process_memory.cgroup_peak_bytes")) },
          ]} />
        </Panel>
      </div>

      <Panel title="当前 Kiro 配置摘要" meta={<button type="button" className="ghost" onClick={() => props.onNavigate("runtime-settings")}>在运行时配置中编辑</button>}>
        <KeyValueGrid items={[
          { label: "Prefix cache mode", value: text(kiroConfig.kiro_prefix_cache_mode, "—") },
          { label: "Prefix cache max tokens", value: compactNumber(kiroConfig.kiro_prefix_cache_max_tokens) },
          { label: "Context usage min request tokens", value: compactNumber(kiroConfig.kiro_context_usage_min_request_tokens) },
          { label: "Compact trigger tokens", value: compactNumber(kiroConfig.kiro_compact_trigger_tokens) },
          { label: "Auth refresh concurrency", value: compactNumber(kiroConfig.kiro_auth_refresh_max_concurrency) },
          { label: "账号限流冷却", value: `${compactNumber(kiroConfig.kiro_rate_limit_cooldown_seconds)} 秒` },
          { label: "Upstream headers timeout", value: `${compactNumber(kiroConfig.kiro_upstream_headers_timeout_ms)} ms` },
        ]} />
      </Panel>
    </div>
  );
}
