import {
  Activity,
  Coins,
  MessagesSquare,
  ArrowLeftRight,
  Cpu,
  Bot,
  Boxes,
  BrainCircuit,
  DatabaseZap,
  BadgeDollarSign,
  Gauge,
  Orbit,
  Grid2X2,
  KeyRound,
  Menu,
  Moon,
  Network,
  PanelLeftClose,
  PanelLeftOpen,
  Search,
  Settings2,
  ShieldCheck,
  ShieldHalf,
  Sparkles,
  Sun,
  X,
  type LucideIcon,
} from "lucide-react";
import { Component, lazy, Suspense, type ReactNode, useCallback, useEffect, useLayoutEffect, useMemo, useState } from "react";
import { createPortal } from "react-dom";
import { abortPendingRouteRequests } from "../request-lifecycle";
import { useTheme } from "../theme";
import { gatewayApi } from "./gateway-api";
import type { InventoryKind } from "./pages/InventoryPage";
import { OverviewPage } from "./pages/OverviewPage";

const FallbackPage = lazy(() => import("./pages/FallbackPage"));
const ModelMappingsPage = lazy(() => import("./pages/ModelMappingsPage"));
const AiReviewConsole = lazy(() => import("../App").then(module => ({ default: module.App })));
const InventoryPage = lazy(() => import("./pages/InventoryPage").then(module => ({ default: module.InventoryPage })));
const JournalPage = lazy(() => import("./pages/JournalPage").then(module => ({ default: module.JournalPage })));
const KiroRuntimePage = lazy(() => import("./pages/KiroRuntimePage").then(module => ({ default: module.KiroRuntimePage })));
const ReviewPoolPage = lazy(() => import("./pages/ReviewPoolPage"));
const GrokBuildPage = lazy(() => import("./pages/GrokBuildPage"));
const CreditsPage = lazy(() => import("./pages/CreditsPage"));
const ChatPage = lazy(() => import("./pages/ChatPage"));
const KiroRefusalsPage = lazy(() => import("./pages/KiroRefusalsPage"));
const ClaudeAccessPage = lazy(() => import("./pages/ClaudeAccessPage"));
const ModerationPage = lazy(() => import("./pages/ModerationPage").then(module => ({ default: module.ModerationPage })));
const MonitorPage = lazy(() => import("./pages/MonitorPage").then(module => ({ default: module.MonitorPage })));
const ProxiesPage = lazy(() => import("./pages/ProxiesPage").then(module => ({ default: module.ProxiesPage })));
const PricingPage = lazy(() => import("./pages/PricingPage").then(module => ({ default: module.PricingPage })));
const RequestsPage = lazy(() => import("./pages/RequestsPage").then(module => ({ default: module.RequestsPage })));
const SettingsPage = lazy(() => import("./pages/SettingsPage").then(module => ({ default: module.SettingsPage })));
const SystemResourcesPage = lazy(() => import("./pages/SystemResourcesPage").then(module => ({ default: module.SystemResourcesPage })));
const UsagePage = lazy(() => import("./pages/UsagePage").then(module => ({ default: module.UsagePage })));

// A failed page chunk should leave navigation and the connection dialog usable.
class PageBoundary extends Component<{ children: ReactNode }, { failed: boolean }> {
  state = { failed: false };

  static getDerivedStateFromError() {
    return { failed: true };
  }

  render() {
    if (!this.state.failed) return this.props.children;
    return <section className="console-page" role="alert">
      <h2>页面暂时无法显示</h2>
      <p>可以重新加载当前页，或从侧栏切换到其他功能。</p>
      <div><button className="ghost" type="button" onClick={() => location.reload()}>重新加载</button></div>
    </section>;
  }
}

type RouteId =
  | "dashboard"
  | "monitor"
  | "resources"
  | "usage"
  | "journal"
  | "requests"
  | "kiro-runtime"
  | "kiro-accounts"
  | "claude-access"
  | "kiro-refusals"
  | "kiro-credits"
  | "grok-build"
  | "kiro-chat"
  | "kiro-status"
  | "kiro-keys"
  | "kiro-groups"
  | "kiro-models"
  | "kiro-upstreams"
  | "fallback"
  | "model-mappings"
  | "review-pool"
  | "moderation"
  | "ai-review"
  | "runtime-settings"
  | "model-pricing"
  | "proxies";

interface RouteDefinition {
  id: RouteId;
  path: string;
  label: string;
  description: string;
  icon: LucideIcon;
  group: "概览" | "可观测性" | "Kiro" | "Grok" | "审核与路由" | "系统";
}

const ROUTES: RouteDefinition[] = [
  { id: "dashboard", path: "/console", label: "运行总览", description: "Kiro 请求、审核和回退", icon: Gauge, group: "概览" },
  { id: "monitor", path: "/console/observability", label: "流量与故障", description: "延迟、状态码、failover 与代理流量", icon: Activity, group: "可观测性" },
  { id: "resources", path: "/console/system/resources", label: "主机与进程", description: "整机资源与 llm-access 进程指标", icon: Cpu, group: "可观测性" },
  { id: "usage", path: "/console/usage", label: "请求追踪", description: "全局请求、Token、Credits 与路由明细", icon: DatabaseZap, group: "可观测性" },
  { id: "journal", path: "/console/journal", label: "日志归档", description: "热日志、Worker 与文件预览", icon: Boxes, group: "可观测性" },
  { id: "requests", path: "/console/requests", label: "申请与赞助", description: "审核 Kiro 密钥申请与赞助记录", icon: ShieldCheck, group: "Kiro" },
  { id: "kiro-runtime", path: "/console/kiro/runtime", label: "运行与缓存", description: "Prefix Tree、anchors 与进程内存", icon: BrainCircuit, group: "Kiro" },
  { id: "kiro-credits", path: "/console/kiro/credits", label: "积分看板", description: "账号余额、Claude 权限与每日 Key 消耗", icon: Coins, group: "Kiro" },
  { id: "kiro-chat", path: "/console/kiro/chat", label: "模型对话", description: "选择 Kiro Key 和模型，发送对话", icon: MessagesSquare, group: "Kiro" },
  { id: "kiro-refusals", path: "/console/kiro/refusals", label: "拒答与冷却", description: "账号冷却、历史保护和拒答样本", icon: ShieldHalf, group: "Kiro" },
  { id: "claude-access", path: "/console/kiro/claude-access", label: "账号看板", description: "Claude 权限、登录方式与最近请求", icon: Grid2X2, group: "Kiro" },
  { id: "kiro-accounts", path: "/console/kiro/accounts", label: "账号池", description: "学生额度、通道限制和代理", icon: Bot, group: "Kiro" },
  { id: "kiro-status", path: "/console/kiro/health", label: "账号健康", description: "面向故障定位的状态视图", icon: Activity, group: "Kiro" },
  { id: "kiro-keys", path: "/console/kiro/keys", label: "访问密钥", description: "缓存、模型、fallback 和路由", icon: KeyRound, group: "Kiro" },
  { id: "kiro-groups", path: "/console/kiro/groups", label: "账号组", description: "Kiro 路由候选集合", icon: Boxes, group: "Kiro" },
  { id: "kiro-models", path: "/console/kiro/models", label: "模型目录", description: "内置覆盖与自定义模型", icon: Sparkles, group: "Kiro" },
  { id: "kiro-upstreams", path: "/console/kiro/upstreams", label: "Anthropic 通道", description: "直连通道、权重、模型和使用量", icon: Network, group: "Kiro" },
  { id: "grok-build", path: "/console/grok/accounts", label: "Grok Build", description: "多账号登录、实时 RPM 和周期额度", icon: Orbit, group: "Grok" },
  { id: "fallback", path: "/console/policy/fallback", label: "Fallback 链", description: "按密钥编排模型路由和重试策略", icon: Network, group: "审核与路由" },
  { id: "model-mappings", path: "/console/policy/model-mappings", label: "系列映射", description: "统一管理 Claude 和 GPT 系列的目标模型", icon: ArrowLeftRight, group: "审核与路由" },
  { id: "review-pool", path: "/console/policy/review-pool", label: "审核池", description: "无 Claude 权限账号、模型优先级与审核验证", icon: ShieldHalf, group: "审核与路由" },
  { id: "moderation", path: "/console/policy/moderation", label: "同步审核", description: "封禁、关键词、白名单与分类", icon: ShieldCheck, group: "审核与路由" },
  { id: "ai-review", path: "/console/policy/ai-review", label: "AI 复核", description: "模型复核、任务、提示词和事件", icon: BrainCircuit, group: "审核与路由" },
  { id: "runtime-settings", path: "/console/system/runtime", label: "运行时配置", description: "完整 llm-access 运行参数", icon: Settings2, group: "系统" },
  { id: "model-pricing", path: "/console/system/model-pricing", label: "模型价格", description: "按模型配置 Token 美元单价", icon: BadgeDollarSign, group: "系统" },
  { id: "proxies", path: "/console/system/proxies", label: "代理与绑定", description: "代理槽位、Provider 绑定与检查", icon: Network, group: "系统" },
];

const GROUPS: RouteDefinition["group"][] = ["概览", "审核与路由", "Kiro", "Grok", "可观测性", "系统"];

function routeFromPath(pathname: string): RouteId {
  const normalized = pathname === "/" ? "/console" : pathname.replace(/\/+$/, "");
  if (normalized === "/console/usage/kiro" || normalized === "/console/usage/cursor" || normalized === "/console/usage/opencode") return "usage";
  // Existing OAuth manager deep links use the legacy combined account path.
  if (normalized === "/console/cursor/accounts" && new URLSearchParams(location.search).has("account")) return "grok-build";
  return ROUTES.find((route) => route.path === normalized)?.id ?? "dashboard";
}

function routeDefinition(id: RouteId): RouteDefinition {
  return ROUTES.find((route) => route.id === id) ?? ROUTES[0];
}

function inventoryKind(route: RouteId): InventoryKind | null {
  const inventoryRoutes: InventoryKind[] = [
    "kiro-keys", "kiro-accounts",
    "kiro-status", "kiro-groups", "kiro-models", "kiro-upstreams",
  ];
  return inventoryRoutes.includes(route as InventoryKind) ? (route as InventoryKind) : null;
}

export function ConsoleApp() {
  const [route, setRoute] = useState<RouteId>(() => routeFromPath(window.location.pathname));
  const [sidebarOpen, setSidebarOpen] = useState(false);
  const [sidebarCollapsed, setSidebarCollapsed] = useState(() => localStorage.getItem("llm-access-sidebar") === "collapsed");
  const [searchOpen, setSearchOpen] = useState(false);
  const [query, setQuery] = useState("");
  const [connectionOpen, setConnectionOpen] = useState(false);
  const [adminToken, setAdminToken] = useState(() => gatewayApi.getAdminToken());
  const [healthy, setHealthy] = useState<boolean | null>(null);
  const [, setTheme, activeTheme] = useTheme();

  const navigate = useCallback((id: string) => {
    const next = routeDefinition(id as RouteId);
    if (routeFromPath(window.location.pathname) !== next.id) {
      if (!window.dispatchEvent(new Event("console-navigate", { cancelable: true }))) return;
      abortPendingRouteRequests();
      window.history.pushState({}, "", next.path);
      setRoute(next.id);
    }
    setSidebarOpen(false);
    setSearchOpen(false);
    setQuery("");
    document.getElementById("main-content")?.scrollTo({ top: 0, behavior: "auto" });
    window.scrollTo({ top: 0, behavior: "auto" });
  }, []);

  useEffect(() => {
    const onPopState = () => {
      if (!window.dispatchEvent(new Event("console-navigate", { cancelable: true }))) {
        window.history.pushState({}, "", routeDefinition(route).path);
        return;
      }
      abortPendingRouteRequests();
      setRoute(routeFromPath(window.location.pathname));
    };
    window.addEventListener("popstate", onPopState);
    return () => {
      window.removeEventListener("popstate", onPopState);
    };
  }, [route]);

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        setSearchOpen(true);
      }
      if (event.key === "Escape") {
        setSearchOpen(false);
        setSidebarOpen(false);
        setConnectionOpen(false);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  useEffect(() => {
    localStorage.setItem("llm-access-sidebar", sidebarCollapsed ? "collapsed" : "expanded");
  }, [sidebarCollapsed]);

  useLayoutEffect(() => {
    document.documentElement.classList.toggle("console-sidebar-collapsed", sidebarCollapsed);
    return () => document.documentElement.classList.remove("console-sidebar-collapsed");
  }, [sidebarCollapsed]);

  useEffect(() => {
    if (!sidebarOpen) return;
    const root = document.documentElement;
    root.classList.add("console-drawer-locked");
    const onResize = () => {
      if (window.innerWidth >= 1024) setSidebarOpen(false);
    };
    window.addEventListener("resize", onResize);
    return () => {
      root.classList.remove("console-drawer-locked");
      window.removeEventListener("resize", onResize);
    };
  }, [sidebarOpen]);

  const dailyDashboard = route === "grok-build" || route === "claude-access" || route === "kiro-refusals" || route === "kiro-credits" || route === "kiro-chat";
  useEffect(() => {
    let cancelled = false;
    const check = () => gatewayApi.health().then(() => !cancelled && setHealthy(true)).catch(() => !cancelled && setHealthy(false));
    void check();
    if (dailyDashboard) return () => { cancelled = true; };
    const timer = window.setInterval(() => void check(), 30_000);
    return () => { cancelled = true; window.clearInterval(timer); };
  }, [connectionOpen, dailyDashboard]);

  const filteredRoutes = useMemo(() => {
    const normalized = query.trim().toLowerCase();
    if (!normalized) return ROUTES;
    return ROUTES.filter((item) => `${item.label} ${item.description} ${item.group}`.toLowerCase().includes(normalized));
  }, [query]);

  const activeDefinition = routeDefinition(route);
  const healthTone = healthy === null ? "pending" : healthy ? "ok" : "failed";

  return (
    <div className={`llm-console ${sidebarCollapsed ? "sidebar-collapsed" : ""}`}>
      <header className="console-app-header">
        <button
          type="button"
          className="icon-btn ghost console-mobile-menu"
          aria-label="打开导航"
          aria-expanded={sidebarOpen}
          onClick={() => setSidebarOpen(true)}
        >
          <Menu size={18} />
        </button>

        <button type="button" className="console-brand" onClick={() => navigate("dashboard")}>
          <Network size={19} color="var(--primary)" />
          <span className="console-brand-copy">
            <strong>LLM Access</strong>
          </span>
        </button>

        <nav className="console-top-context" aria-label="当前位置">
          <span>{activeDefinition.group}</span>
          <span className="console-breadcrumb-sep" aria-hidden="true">/</span>
          <strong>{activeDefinition.label}</strong>
        </nav>

        <div className="console-header-actions">
          <button
            type="button"
            className="console-command-trigger"
            aria-keyshortcuts="Meta+K Control+K"
            onClick={() => setSearchOpen(true)}
          >
            <Search size={14} />
            <span>快速跳转</span>
            <kbd>⌘K</kbd>
          </button>

          <button
            type="button"
            className={`console-health-button ${healthTone}`}
            title="管理端连接状态与 Session Token"
            onClick={() => setConnectionOpen(true)}
          >
            <i className={healthTone} aria-hidden="true" />
            <span>{healthy === null ? "检查中" : healthy ? "网关在线" : "网关离线"}</span>
          </button>

          <button
            type="button"
            className="icon-btn ghost console-theme-toggle"
            aria-label={activeTheme === "dark" ? "切换为明亮模式" : "切换为暗黑模式"}
            title={activeTheme === "dark" ? "切换为明亮模式" : "切换为暗黑模式"}
            onClick={(event) => setTheme(activeTheme === "dark" ? "light" : "dark", event)}
          >
            <span className="console-theme-icon" aria-hidden="true">
              <Sun className={activeTheme === "light" ? "active" : ""} size={16} />
              <Moon className={activeTheme === "dark" ? "active" : ""} size={16} />
            </span>
          </button>
        </div>
      </header>

      <div className="console-app-body">
        {sidebarOpen ? (
          <div className="console-mobile-scrim" aria-hidden="true" onClick={() => setSidebarOpen(false)} />
        ) : null}

        <aside className={`console-sidebar ${sidebarOpen ? "mobile-open" : ""}`} aria-label="控制台导航">
          <div className="console-sidebar-mobile-head">
            <span className="console-sidebar-mobile-brand">
              <Network size={19} color="var(--primary)" />
              <span>LLM Access</span>
            </span>
            <button type="button" className="icon-btn ghost" aria-label="关闭导航" onClick={() => setSidebarOpen(false)}>
              <X size={17} />
            </button>
          </div>

          <nav>
            {GROUPS.map((group) => (
              <div className="console-nav-group" key={group}>
                <span className="console-nav-label">{group}</span>
                {ROUTES.filter((item) => item.group === group).map((item) => {
                  const Icon = item.icon;
                  const active = route === item.id;
                  return (
                    <button
                      key={item.id}
                      type="button"
                      className={active ? "active" : ""}
                      aria-current={active ? "page" : undefined}
                      title={sidebarCollapsed ? `${item.group} / ${item.label}` : undefined}
                      onClick={() => navigate(item.id)}
                    >
                      <Icon size={16} strokeWidth={1.75} />
                      <span>{item.label}</span>
                    </button>
                  );
                })}
              </div>
            ))}
          </nav>

          <button
            type="button"
            className="console-sidebar-collapse"
            title={sidebarCollapsed ? "展开侧栏" : "收起侧栏"}
            onClick={() => setSidebarCollapsed((value) => !value)}
          >
            {sidebarCollapsed ? <PanelLeftOpen size={16} /> : <PanelLeftClose size={16} />}
            <span>{sidebarCollapsed ? "展开侧栏" : "收起侧栏"}</span>
          </button>
        </aside>

        <main className={`console-main ${route === "ai-review" ? "embedded-review" : ""}`} id="main-content">
          <div className="console-route" key={route}>
            <PageBoundary>
              <Suspense fallback={<div className="console-route-loading" role="status">正在加载{activeDefinition.label}…</div>}>
                {renderRoute(route, navigate)}
              </Suspense>
            </PageBoundary>
          </div>
        </main>
      </div>

      {searchOpen
        ? createPortal(
            <div className="console-command-overlay" onMouseDown={() => setSearchOpen(false)}>
              <div
                className="console-command"
                role="dialog"
                aria-modal="true"
                aria-label="快速跳转"
                onMouseDown={(event) => event.stopPropagation()}
              >
                <label>
                  <Search size={16} />
                  <input
                    autoFocus
                    value={query}
                    onChange={(event) => setQuery(event.target.value)}
                    onKeyDown={(event) => {
                      if (event.key === "Enter" && filteredRoutes[0]) {
                        event.preventDefault();
                        navigate(filteredRoutes[0].id);
                      }
                    }}
                    placeholder="搜索页面、Provider 或运维能力…"
                  />
                  <kbd>ESC</kbd>
                </label>
                <div className="console-command-results">
                  {filteredRoutes.map((item) => {
                    const Icon = item.icon;
                    const active = item.id === route;
                    return (
                      <button
                        key={item.id}
                        type="button"
                        className={active ? "active" : undefined}
                        onClick={() => navigate(item.id)}
                      >
                        <span className="console-command-icon"><Icon size={16} strokeWidth={1.75} /></span>
                        <span>
                          <strong>{item.label}</strong>
                          <small>{item.description}</small>
                        </span>
                        <em>{item.group}</em>
                      </button>
                    );
                  })}
                  {filteredRoutes.length === 0 ? <div className="console-command-empty">没有匹配页面</div> : null}
                </div>
              </div>
            </div>,
            document.body,
          )
        : null}

      {connectionOpen
        ? createPortal(
            <div className="console-command-overlay" onMouseDown={() => setConnectionOpen(false)}>
              <div
                className="console-connection"
                role="dialog"
                aria-modal="true"
                aria-label="连接设置"
                onMouseDown={(event) => event.stopPropagation()}
              >
                <div className="console-connection-head">
                  <span><Network size={16} />连接设置</span>
                  <button type="button" className="icon-btn ghost" aria-label="关闭" onClick={() => setConnectionOpen(false)}>
                    <X size={16} />
                  </button>
                </div>
                <p>控制台通过同源代理访问管理接口。令牌仅保存在当前标签页，刷新页面后仍可使用。</p>
                <label className="console-field">
                  <span>Session-only Admin Token（完整值）</span>
                  <input
                    type="password"
                    value={adminToken}
                    onChange={(event) => setAdminToken(event.target.value)}
                    placeholder="输入管理端令牌"
                  />
                </label>
                <div className="console-connection-actions">
                  <button
                    type="button"
                    className="ghost"
                    onClick={() => {
                      gatewayApi.setAdminToken("");
                      setAdminToken("");
                    }}
                  >
                    清除
                  </button>
                  <button
                    type="button"
                    className="primary"
                    onClick={() => {
                      gatewayApi.setAdminToken(adminToken);
                      setConnectionOpen(false);
                    }}
                  >
                    保存到 Session
                  </button>
                </div>
              </div>
            </div>,
            document.body,
          )
        : null}
    </div>
  );
}

function renderRoute(route: RouteId, navigate: (route: string) => void): ReactNode {
  const inventory = inventoryKind(route);
  if (inventory) return <InventoryPage kind={inventory} />;
  switch (route) {
    case "dashboard": return <OverviewPage onNavigate={navigate} />;
    case "monitor": return <MonitorPage />;
    case "resources": return <SystemResourcesPage />;
    case "usage": return <UsagePage />;
    case "journal": return <JournalPage />;
    case "requests": return <RequestsPage />;
    case "kiro-runtime": return <KiroRuntimePage onNavigate={navigate} />;
    case "fallback": return <FallbackPage />;
    case "model-mappings": return <ModelMappingsPage />;
    case "review-pool": return <ReviewPoolPage />;
    case "grok-build": return <GrokBuildPage />;
    case "kiro-refusals": return <KiroRefusalsPage />;
    case "kiro-credits": return <CreditsPage />;
    case "kiro-chat": return <ChatPage />;
    case "claude-access": return <ClaudeAccessPage />;
    case "moderation": return <ModerationPage />;
    case "ai-review": return <AiReviewConsole />;
    case "runtime-settings": return <SettingsPage />;
    case "model-pricing": return <PricingPage />;
    case "proxies": return <ProxiesPage />;
    default: return <OverviewPage onNavigate={navigate} />;
  }
}
