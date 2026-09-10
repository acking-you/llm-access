import {
  Activity,
  ArrowRight,
  Bot,
  Boxes,
  DatabaseZap,
  Gauge,
  KeyRound,
  RadioTower,
  ServerCog,
  ShieldCheck,
  Users,
} from "lucide-react";
import { useCallback, useEffect, useMemo, useState } from "react";
import { gatewayApi } from "../gateway-api";
import { fetchWithLifecycle } from "../../request-lifecycle";
import type { JsonObject } from "../model";
import {
  compactNumber,
  formatBytes,
  numberValue,
  pathValue,
  statusTone,
  text,
} from "../model";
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

interface Snapshot {
  health: JsonObject;
  codexKeys: JsonObject;
  codexAccounts: JsonObject;
  kiroKeys: JsonObject;
  kiroAccounts: JsonObject;
  metrics: JsonObject;
  cache: JsonObject;
  journal: JsonObject;
  dispatchCache: JsonObject;
  aiReviewHealthy: boolean;
}

const EMPTY: Snapshot = {
  health: {},
  codexKeys: {},
  codexAccounts: {},
  kiroKeys: {},
  kiroAccounts: {},
  metrics: {},
  cache: {},
  journal: {},
  dispatchCache: {},
  aiReviewHealthy: false,
};

interface OverviewPageProps {
  onNavigate: (route: string) => void;
}

function settledObject(result: PromiseSettledResult<JsonObject>): JsonObject {
  return result.status === "fulfilled" ? result.value : {};
}

export function OverviewPage(props: OverviewPageProps) {
  const [snapshot, setSnapshot] = useState<Snapshot>(EMPTY);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    const loadSection = (key: Exclude<keyof Snapshot, "aiReviewHealthy">, request: Promise<JsonObject>) =>
      request.then((value) => {
        setSnapshot((current) => ({ ...current, [key]: value }));
        return value;
      });
    const results = await Promise.allSettled([
      loadSection("health", gatewayApi.health()),
      loadSection("codexKeys", gatewayApi.keys("codex", "?limit=1&offset=0")),
      loadSection("codexAccounts", gatewayApi.accounts("codex", "?limit=1&offset=0")),
      loadSection("kiroKeys", gatewayApi.keys("kiro", "?limit=1&offset=0")),
      loadSection("kiroAccounts", gatewayApi.accounts("kiro", "?limit=1&offset=0")),
      loadSection("metrics", gatewayApi.metrics("all", "all", "1h")),
      loadSection("cache", gatewayApi.cacheStats()),
      loadSection("journal", gatewayApi.journalStatus()),
      loadSection("dispatchCache", gatewayApi.dispatchCache()),
      fetchWithLifecycle("/api/ai-review/health").then(async (response) => {
        if (!response.ok) throw new Error("AI Review unavailable");
        const health = (await response.json()) as JsonObject;
        setSnapshot((current) => ({ ...current, aiReviewHealthy: true }));
        return health;
      }),
    ]);
    const failures = results.filter((result) => result.status === "rejected");
    setSnapshot({
      health: settledObject(results[0]),
      codexKeys: settledObject(results[1]),
      codexAccounts: settledObject(results[2]),
      kiroKeys: settledObject(results[3]),
      kiroAccounts: settledObject(results[4]),
      metrics: settledObject(results[5]),
      cache: settledObject(results[6]),
      journal: settledObject(results[7]),
      dispatchCache: settledObject(results[8]),
      aiReviewHealthy: results[9].status === "fulfilled",
    });
    if (failures.length > 0) {
      setError(`有 ${failures.length} 个数据源暂时不可用，其余区域仍显示最新结果。`);
    }
    setLoading(false);
  }, []);

  useEffect(() => void load(), [load]);

  const totalRequests = numberValue(pathValue(snapshot.metrics, "summary.total_requests"));
  const okRequests = numberValue(pathValue(snapshot.metrics, "summary.ok_requests"));
  const successRate = totalRequests > 0 ? (okRequests / totalRequests) * 100 : 100;
  const activeCodex = numberValue(pathValue(snapshot.codexAccounts, "summary.active_count"));
  const totalCodex = numberValue(pathValue(snapshot.codexAccounts, "summary.total"));
  const activeKiro = numberValue(pathValue(snapshot.kiroAccounts, "summary.active_count"));
  const totalKiro = numberValue(pathValue(snapshot.kiroAccounts, "summary.total"));
  const journalProgress = numberValue(pathValue(snapshot.journal, "worker.progress_percent"));
  const residentTokens = numberValue(pathValue(snapshot.cache, "prefix_tree.resident_tokens"));
  const maxTokens = numberValue(pathValue(snapshot.cache, "prefix_tree.max_tokens"));
  const cachePercent = maxTokens > 0 ? (residentTokens / maxTokens) * 100 : 0;
  const dispatchStats = (pathValue(snapshot.dispatchCache, "stats") as JsonObject | undefined) ?? snapshot.dispatchCache;
  const dispatchBytes = numberValue(dispatchStats.estimated_bytes);
  const dispatchCap = numberValue(dispatchStats.max_bytes);
  const dispatchPercent = dispatchCap > 0 ? (dispatchBytes / dispatchCap) * 100 : 0;
  const dispatchPostgres = numberValue(dispatchStats.inventory_lists_postgres);

  const healthSignals = useMemo(
    () => [
      {
        label: "llm-access API",
        value: text(snapshot.health.status, "unavailable"),
        tone: statusTone(snapshot.health.status),
      },
      {
        label: "AI Review",
        value: snapshot.aiReviewHealthy ? "healthy" : "unavailable",
        tone: snapshot.aiReviewHealthy ? ("success" as const) : ("danger" as const),
      },
      {
        label: "Usage Worker",
        value: text(pathValue(snapshot.journal, "worker.state"), "unknown"),
        tone: statusTone(pathValue(snapshot.journal, "worker.state")),
      },
      {
        label: "Runtime role",
        value: text(pathValue(snapshot.journal, "cluster.runtime_role")),
        tone: "info" as const,
      },
      {
        label: "Dispatch cache",
        value: text(dispatchStats.algorithm, snapshot.dispatchCache.attached === false ? "detached" : "unknown"),
        tone: dispatchPostgres > 0 || numberValue(dispatchStats.postgres_fills) > 0 ? ("warning" as const) : ("success" as const),
      },
    ],
    [dispatchPostgres, dispatchStats.algorithm, dispatchStats.postgres_fills, snapshot],
  );

  const workspaces = [
    {
      title: "流量与故障监控",
      description: "聚合首字延迟、非 2xx、重试、failover 与代理流量。",
      route: "monitor",
      icon: Gauge,
    },
    {
      title: "Codex 账号池",
      description: "账号状态、限流窗口、刷新策略、权重与代理绑定。",
      route: "codex-accounts",
      icon: Users,
    },
    {
      title: "Kiro 运行面",
      description: "学生额度、缓存、账号健康与 Anthropic 上游通道。",
      route: "kiro-accounts",
      icon: Bot,
    },
    {
      title: "审核策略",
      description: "封禁会话、关键词、白名单、分类与人工复核。",
      route: "moderation",
      icon: ShieldCheck,
    },
  ];

  return (
    <div className="console-page">
      <PageHeader
        eyebrow="CONTROL PLANE"
        title="LLM Access"
        description="Codex、Kiro、用量分析和审核策略共用的一体化运维控制台。"
        meta={
          <Pill tone="success">local control plane</Pill>
        }
        actions={<RefreshButton loading={loading} onClick={() => void load()} />}
      />

      {error ? <ErrorNotice error={error} onRetry={() => void load()} /> : null}

      <StatStrip
        loading={loading && Object.keys(snapshot.metrics).length === 0}
        items={[
          {
            label: "1 小时请求",
            value: compactNumber(totalRequests),
            hint: `${compactNumber(numberValue(pathValue(snapshot.metrics, "summary.non_ok_requests")))} 非 2xx`,
            tone: "info",
          },
          {
            label: "成功率",
            value: `${successRate.toFixed(2)}%`,
            hint: `${compactNumber(okRequests)} 成功`,
            tone: successRate >= 99 ? "success" : successRate >= 95 ? "warning" : "danger",
          },
          {
            label: "Codex 池",
            value: `${activeCodex} / ${totalCodex}`,
            hint: "活跃账号",
            tone: activeCodex > 0 ? "success" : "danger",
          },
          {
            label: "Kiro 池",
            value: `${activeKiro} / ${totalKiro}`,
            hint: "活跃账号",
            tone: activeKiro > 0 ? "success" : "danger",
          },
        ]}
      />

      <div className="console-dashboard-grid">
        <Panel title="运行信号">
          <div className="console-signal-list">
            {healthSignals.map((signal) => (
              <div key={signal.label}>
                <span>{signal.label}</span>
                <Pill tone={signal.tone}>{signal.value}</Pill>
              </div>
            ))}
          </div>
        </Panel>

        <Panel title="后台处理">
          <div className="console-progress-stack">
            <div>
              <div className="console-progress-label">
                <span>Journal 导入进度</span>
                <strong>{journalProgress.toFixed(1)}%</strong>
              </div>
              <ProgressBar value={journalProgress} tone={journalProgress >= 99 ? "success" : "info"} />
            </div>
            <div>
              <div className="console-progress-label">
                <span>Kiro Prefix Tree</span>
                <strong>{cachePercent.toFixed(1)}%</strong>
              </div>
              <ProgressBar value={cachePercent} tone={cachePercent > 85 ? "warning" : "info"} />
            </div>
            <div>
              <div className="console-progress-label">
                <span>Dispatch replica</span>
                <strong>{dispatchPercent.toFixed(1)}%</strong>
              </div>
              <ProgressBar value={dispatchPercent} tone={dispatchPercent > 85 ? "warning" : "info"} />
            </div>
          </div>
          <KeyValueGrid
            items={[
              {
                label: "Worker memory",
                value: formatBytes(pathValue(snapshot.journal, "worker.process_memory.rss_bytes")),
              },
              { label: "Processed events", value: compactNumber(pathValue(snapshot.journal, "worker.processed_events")) },
              { label: "Prefix nodes", value: compactNumber(pathValue(snapshot.cache, "prefix_tree.node_count")) },
              { label: "Anchors", value: compactNumber(pathValue(snapshot.cache, "conversation_anchors.entries")) },
              { label: "Dispatch working set", value: `${formatBytes(dispatchBytes)} / ${formatBytes(dispatchCap)}` },
              { label: "Dispatch PG fill", value: compactNumber(dispatchStats.postgres_fills) },
            ]}
          />
        </Panel>
      </div>

      <Panel title="工作区" flush>
        <div className="console-workspace-links">
          {workspaces.map((workspace) => {
            const Icon = workspace.icon;
            return (
              <button key={workspace.route} type="button" onClick={() => props.onNavigate(workspace.route)}>
                <span className="console-workspace-icon"><Icon size={18} /></span>
                <span>
                  <strong>{workspace.title}</strong>
                  <small>{workspace.description}</small>
                </span>
                <ArrowRight size={16} />
              </button>
            );
          })}
        </div>
      </Panel>

      <div className="console-dashboard-grid three">
        <Panel title="访问面">
          <div className="console-icon-metric">
            <KeyRound size={18} />
            <span><strong>{compactNumber(pathValue(snapshot.codexKeys, "summary.total"))}</strong> Codex keys</span>
          </div>
          <div className="console-icon-metric">
            <RadioTower size={18} />
            <span><strong>{compactNumber(pathValue(snapshot.kiroKeys, "summary.total"))}</strong> Kiro keys</span>
          </div>
        </Panel>
        <Panel title="路由面">
          <div className="console-icon-metric">
            <Boxes size={18} />
            <span><strong>{compactNumber(pathValue(snapshot.metrics, "summary.distinct_accounts"))}</strong> accounts / 1h</span>
          </div>
          <div className="console-icon-metric">
            <Activity size={18} />
            <span><strong>{compactNumber(pathValue(snapshot.metrics, "summary.failover_request_count"))}</strong> failovers / 1h</span>
          </div>
        </Panel>
        <Panel title="存储面">
          <div className="console-icon-metric">
            <DatabaseZap size={18} />
            <span><strong>{formatBytes(pathValue(snapshot.journal, "sealed_bytes"))}</strong> sealed journal</span>
          </div>
          <div className="console-icon-metric">
            <ServerCog size={18} />
            <span><strong>{compactNumber(pathValue(snapshot.journal, "sealed_file_count"))}</strong> sealed files</span>
          </div>
        </Panel>
      </div>
    </div>
  );
}
