import "./editorial-pages.css";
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
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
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
  cursorKeys: JsonObject;
  cursorAccounts: JsonObject;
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
  cursorKeys: {},
  cursorAccounts: {},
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

interface AnomalyItem {
  id: string;
  tone: "danger" | "warning";
  title: string;
  detail: string;
  metric?: string;
  route?: string;
  routeLabel?: string;
}

function settledObject(result: PromiseSettledResult<JsonObject>): JsonObject {
  return result.status === "fulfilled" ? result.value : {};
}

export function OverviewPage(props: OverviewPageProps) {
  const [snapshot, setSnapshot] = useState<Snapshot>(EMPTY);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const loadRevision = useRef(0);
  const load = useCallback(async () => {
    const revision = ++loadRevision.current;
    setLoading(true);
    setError(null);
    const [health, kiroKeys, kiroAccounts, cursorKeys, cursorAccounts, metrics, cache, journal, dispatchCache, aiReview] = await Promise.allSettled([
      gatewayApi.health(),
      gatewayApi.keys("kiro", "limit=1&offset=0"),
      gatewayApi.accounts("kiro", "?limit=1&offset=0"),
      gatewayApi.keys("cursor", "limit=1&offset=0"),
      gatewayApi.accounts("cursor", "?limit=1&offset=0"),
      gatewayApi.metrics("all", "all", "1h"),
      gatewayApi.cacheStats(),
      gatewayApi.journalStatus(),
      gatewayApi.dispatchCache(),
      fetchWithLifecycle("/api/ai-review/health"),
    ]);
    if (revision !== loadRevision.current) return;
    const aiReviewHealthy = aiReview.status === "fulfilled" && aiReview.value.ok;
    const sources = { health, kiroKeys, kiroAccounts, cursorKeys, cursorAccounts, metrics, cache, journal, dispatchCache };
    const failed = Object.values(sources).filter((result) => result.status === "rejected").length + Number(!aiReviewHealthy);
    setSnapshot({
      health: settledObject(health),
      kiroKeys: settledObject(kiroKeys),
      kiroAccounts: settledObject(kiroAccounts),
      cursorKeys: settledObject(cursorKeys),
      cursorAccounts: settledObject(cursorAccounts),
      metrics: settledObject(metrics),
      cache: settledObject(cache),
      journal: settledObject(journal),
      dispatchCache: settledObject(dispatchCache),
      aiReviewHealthy,
    });
    if (failed > 0) setError(`有 ${failed} 个数据源暂时不可用，其余区域仍显示最新结果。`);
    setLoading(false);
  }, []);

  useEffect(() => {
    void load();
    return () => { loadRevision.current += 1; };
  }, [load]);

  const totalRequests = numberValue(pathValue(snapshot.metrics, "summary.total_requests"));
  const okRequests = numberValue(pathValue(snapshot.metrics, "summary.ok_requests"));
  const nonOkRequests = numberValue(pathValue(snapshot.metrics, "summary.non_ok_requests"));
  const successRate = totalRequests > 0 ? (okRequests / totalRequests) * 100 : 100;
  const activeCursor = numberValue(pathValue(snapshot.cursorAccounts, "summary.active_count"));
  const totalCursor = numberValue(pathValue(snapshot.cursorAccounts, "summary.total"));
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
  const dispatchPgFills = numberValue(dispatchStats.postgres_fills);

  const healthSignals = useMemo(
    () => [
      {
        label: "llm-access API",
        hint: "主网关控制与请求准入",
        value: text(snapshot.health.status, "unavailable"),
        tone: statusTone(snapshot.health.status),
      },
      {
        label: "AI Review",
        hint: "异步审核复核服务",
        value: snapshot.aiReviewHealthy ? "healthy" : "unavailable",
        tone: snapshot.aiReviewHealthy ? ("success" as const) : ("danger" as const),
      },
      {
        label: "Usage Worker",
        hint: "热日志消费与归档分段",
        value: text(pathValue(snapshot.journal, "worker.state"), "unknown"),
        tone: statusTone(pathValue(snapshot.journal, "worker.state")),
      },
      {
        label: "Runtime role",
        hint: "当前集群角色",
        value: text(pathValue(snapshot.journal, "cluster.runtime_role")),
        tone: "info" as const,
      },
      {
        label: "Dispatch cache",
        hint: "账号与路由副本缓存",
        value: text(dispatchStats.algorithm, snapshot.dispatchCache.attached === false ? "detached" : "unknown"),
        tone: dispatchPostgres > 0 || dispatchPgFills > 0 ? ("warning" as const) : ("success" as const),
      },
    ],
    [dispatchPgFills, dispatchPostgres, dispatchStats.algorithm, snapshot],
  );

  const anomalies = useMemo<AnomalyItem[]>(() => {
    if (loading) return [];
    const list: AnomalyItem[] = [];
    const apiTone = statusTone(snapshot.health.status);
    if (apiTone === "danger" || apiTone === "warning") {
      list.push({
        id: "api-health",
        tone: apiTone,
        title: "主控制面健康异常",
        detail: "llm-access /healthz 未处于正常状态",
        metric: text(snapshot.health.status, "unavailable"),
        route: "monitor",
        routeLabel: "查看监控",
      });
    }
    if (!snapshot.aiReviewHealthy) {
      list.push({
        id: "ai-review",
        tone: "warning",
        title: "AI Review 复核服务离线",
        detail: "同步关键词门禁仍正常拦截，异步 AI 复核暂不可达",
        route: "moderation",
        routeLabel: "审核策略",
      });
    }
    if (totalCursor > 0 && activeCursor === 0) {
      list.push({
        id: "cursor-empty",
        tone: "danger",
        title: "Cursor 账号池无可用活跃账号",
        detail: "候选池内启用账号为 0，新请求将直接触发回退或拒绝",
        metric: `0 / ${totalCursor}`,
        route: "cursor-accounts",
        routeLabel: "检查账号池",
      });
    }
    if (totalKiro > 0 && activeKiro === 0) {
      list.push({
        id: "kiro-empty",
        tone: "danger",
        title: "Kiro 账号池无可用活跃账号",
        detail: "候选池内启用账号为 0，请检查令牌刷新或额度状态",
        metric: `0 / ${totalKiro}`,
        route: "kiro-accounts",
        routeLabel: "检查账号池",
      });
    }
    if (totalRequests > 0 && successRate < 99) {
      list.push({
        id: "success-rate",
        tone: successRate < 95 ? "danger" : "warning",
        title: "最近 1 小时成功率偏低",
        detail: `共 ${compactNumber(nonOkRequests)} 次非 2xx 响应，建议排查上游限流或超时`,
        metric: `${successRate.toFixed(2)}%`,
        route: "monitor",
        routeLabel: "流量监控",
      });
    }
    if (cachePercent > 85) {
      list.push({
        id: "kiro-cache",
        tone: "warning",
        title: "Kiro Prefix Tree 水位偏高",
        detail: "缓存接近容量上限，可能加速前缀淘汰",
        metric: `${cachePercent.toFixed(1)}%`,
        route: "kiro-runtime",
        routeLabel: "Kiro 运行面",
      });
    }
    if (dispatchPercent > 85 || dispatchPostgres > 0 || dispatchPgFills > 0) {
      list.push({
        id: "dispatch-cache",
        tone: "warning",
        title: "Dispatch 缓存发生回源或高水位",
        detail: dispatchPgFills > 0 ? `已记录 ${compactNumber(dispatchPgFills)} 次 Postgres 回源填充` : "副本缓存占用超过 85%",
        metric: `${dispatchPercent.toFixed(1)}%`,
        route: "monitor",
        routeLabel: "查看详情",
      });
    }
    return list;
  }, [
    activeCursor,
    activeKiro,
    cachePercent,
    dispatchPercent,
    dispatchPgFills,
    dispatchPostgres,
    loading,
    nonOkRequests,
    snapshot.aiReviewHealthy,
    snapshot.health.status,
    successRate,
    totalCursor,
    totalKiro,
    totalRequests,
  ]);

  const summaryLine = loading && Object.keys(snapshot.metrics).length === 0
    ? "正在读取网关运行信号、1 小时流量快照与多提供商账号池状态…"
    : `近 1 小时处理 ${compactNumber(totalRequests)} 次请求${totalRequests ? `（成功率 ${successRate.toFixed(2)}%）` : ""}，活跃池 Kiro ${activeKiro}/${totalKiro} · Cursor ${activeCursor}/${totalCursor}${anomalies.length > 0 ? ` · ${anomalies.length} 项异常待关注` : " · 核心链路平稳"}。`;

  const workspaces = [
    {
      title: "流量与故障监控",
      description: "首字延迟、非 2xx、重试、Failover 与代理出口流量。",
      route: "monitor",
      icon: Gauge,
    },
    {
      title: "Cursor 账号池",
      description: "管理 Cursor 和 Grok Build 的账号、额度与代理。",
      route: "cursor-accounts",
      icon: Users,
    },
    {
      title: "Kiro 运行面",
      description: "Prefix Tree 缓存、会话锚点、内存水位与全局策略。",
      route: "kiro-runtime",
      icon: Bot,
    },
    {
      title: "审核策略",
      description: "同步关键词门禁、白名单、分类目录与封禁复核。",
      route: "moderation",
      icon: ShieldCheck,
    },
  ];

  const hasCritical = anomalies.some((item) => item.tone === "danger");

  return (
    <div className="console-page">
      <PageHeader
        eyebrow="Control Plane"
        title="LLM Access 运维总览"
        description={summaryLine}
        meta={
          <Pill tone={hasCritical ? "danger" : anomalies.length > 0 ? "warning" : "success"}>
            {loading && Object.keys(snapshot.health).length === 0
              ? "读取快照中"
              : anomalies.length > 0
                ? `${anomalies.length} 项需关注`
                : "核心服务正常"}
          </Pill>
        }
        actions={<RefreshButton loading={loading} onClick={() => void load()} />}
      />

      {error ? <ErrorNotice error={error} onRetry={() => void load()} /> : null}

      {anomalies.length > 0 ? (
        <section className="overview-anomaly-stack" aria-label="运行异常提醒">
          {anomalies.map((item) => (
            <div key={item.id} className={`overview-anomaly-banner ${item.tone}`} role="status">
              <div className="overview-anomaly-main">
                <i className="overview-anomaly-dot" aria-hidden="true" />
                <div className="overview-anomaly-copy">
                  <strong>{item.title}</strong>
                  <span>{item.detail}</span>
                  {item.metric ? <code>{item.metric}</code> : null}
                </div>
              </div>
              {item.route ? (
                <button
                  type="button"
                  className="overview-anomaly-action"
                  onClick={() => props.onNavigate(item.route!)}
                >
                  {item.routeLabel ?? "查看"}
                  <ArrowRight size={13} />
                </button>
              ) : null}
            </div>
          ))}
        </section>
      ) : null}

      <StatStrip
        loading={loading && Object.keys(snapshot.metrics).length === 0}
        items={[
          {
            label: "1 小时请求",
            value: compactNumber(totalRequests),
            hint: `${compactNumber(nonOkRequests)} 非 2xx`,
            tone: "info",
          },
          {
            label: "1 小时成功率",
            value: totalRequests ? `${successRate.toFixed(2)}%` : "—",
            hint: `${compactNumber(okRequests)} 成功响应`,
            tone: !totalRequests ? "neutral" : successRate >= 99 ? "success" : successRate >= 95 ? "warning" : "danger",
          },
          {
            label: "Kiro 账号池",
            value: `${activeKiro} / ${totalKiro}`,
            hint: "当前可路由账号",
            tone: totalKiro === 0 ? "neutral" : activeKiro > 0 ? "success" : "danger",
          },
          {
            label: "Cursor 账号池",
            value: `${activeCursor} / ${totalCursor}`,
            hint: "当前可路由账号",
            tone: totalCursor === 0 ? "neutral" : activeCursor > 0 ? "success" : "danger",
          },
        ]}
      />

      <div className="console-dashboard-grid">
        <Panel title="健康与服务信号">
          <div>
            {healthSignals.map((signal) => (
              <div className="overview-signal-row" key={signal.label}>
                <span className="overview-signal-label">
                  <strong>{signal.label}</strong>
                  <small>{signal.hint}</small>
                </span>
                <Pill tone={signal.tone}>{signal.value}</Pill>
              </div>
            ))}
          </div>
        </Panel>

        <Panel title="后台任务与缓存水位">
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
                <span>Dispatch 副本缓存</span>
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
              { label: "Dispatch PG fill", value: compactNumber(dispatchPgFills) },
            ]}
          />
        </Panel>
      </div>

      <section className="overview-planes-grid" aria-label="控制面分区摘要">
        <div className="overview-plane-card">
          <div className="overview-plane-head">
            <h3>访问与凭证</h3>
            <span>Access</span>
          </div>
          <div className="overview-plane-metrics">
            <div className="overview-plane-metric">
              <span><KeyRound size={15} />Cursor Keys</span>
              <strong>{compactNumber(pathValue(snapshot.cursorKeys, "summary.total"))}</strong>
            </div>
            <div className="overview-plane-metric">
              <span><RadioTower size={15} />Kiro Keys</span>
              <strong>{compactNumber(pathValue(snapshot.kiroKeys, "summary.total"))}</strong>
            </div>
          </div>
        </div>

        <div className="overview-plane-card">
          <div className="overview-plane-head">
            <h3>路由与容灾</h3>
            <span>Routing · 1h</span>
          </div>
          <div className="overview-plane-metrics">
            <div className="overview-plane-metric">
              <span><Boxes size={15} />参与路由账号</span>
              <strong>{compactNumber(pathValue(snapshot.metrics, "summary.distinct_accounts"))}</strong>
            </div>
            <div className="overview-plane-metric">
              <span><Activity size={15} />Failover 切换</span>
              <strong>{compactNumber(pathValue(snapshot.metrics, "summary.failover_request_count"))}</strong>
            </div>
          </div>
        </div>

        <div className="overview-plane-card">
          <div className="overview-plane-head">
            <h3>日志与归档</h3>
            <span>Journal</span>
          </div>
          <div className="overview-plane-metrics">
            <div className="overview-plane-metric">
              <span><DatabaseZap size={15} />已封存容量</span>
              <strong>{formatBytes(pathValue(snapshot.journal, "sealed_bytes"))}</strong>
            </div>
            <div className="overview-plane-metric">
              <span><ServerCog size={15} />已封存分段</span>
              <strong>{compactNumber(pathValue(snapshot.journal, "sealed_file_count"))}</strong>
            </div>
          </div>
        </div>
      </section>

      <Panel title="快速入口" flush>
        <div className="overview-quick-grid">
          {workspaces.map((workspace) => {
            const Icon = workspace.icon;
            return (
              <button
                key={workspace.route}
                type="button"
                className="overview-quick-link"
                onClick={() => props.onNavigate(workspace.route)}
              >
                <span className="overview-quick-icon"><Icon size={16} /></span>
                <span className="overview-quick-body">
                  <strong>{workspace.title}</strong>
                  <small>{workspace.description}</small>
                </span>
                <ArrowRight size={15} className="overview-quick-arrow" />
              </button>
            );
          })}
        </div>
      </Panel>
    </div>
  );
}
