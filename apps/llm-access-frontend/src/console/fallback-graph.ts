import type { JsonObject } from "./model";

// The API port uses a namespace that cannot collide with a valid stage ID.
export const API_ENTRY = "api:entry";

export interface ModelRule {
  model: string;
  upstream_model: string | null;
  weight: number | null;
  enabled: boolean;
}
export interface NodePolicy {
  retries: number;
  retry_delay_ms: number;
  exponential_backoff: boolean;
  headers_timeout_seconds: number | null;
  body_idle_timeout_seconds: number;
  total_timeout_seconds: number | null;
  reasoning_effort: string | null;
  retry_statuses: number[];
  fallback_statuses: number[];
}
export type RoutingStrategy = "weighted" | "ordered" | "round_robin";
export interface ManagedRoute {
  id: string;
  provider: "cursor" | "grok" | "grok_bot" | "antigravity";
  model: string;
  enabled: boolean;
  weight: number;
}
export interface ManagedRouting {
  strategy: RoutingStrategy;
  routes: ManagedRoute[];
}
export interface RouteNode {
  id: string;
  name: string;
  provider_type: "codex" | "kiro" | "custom" | "cursor" | "antigravity";
  service_id: string | null;
  enabled: boolean;
  priority: number;
  weight: number;
  models: ModelRule[];
  policy: NodePolicy;
  managed_routing: ManagedRouting | null;
}
export interface RouteStage {
  id: string;
  name: string;
  next: string | null;
  strategy: RoutingStrategy;
  nodes: RouteNode[];
}
export interface RouteGraph {
  start_from_graph?: boolean;
  entry: string;
  stages: RouteStage[];
  continue_after_stream_failure: boolean;
}
export interface Service {
  id: string;
  name: string;
  base_url: string;
  protocol: "responses" | "chat_completions" | "anthropic_messages";
  has_api_key: boolean;
  api_key?: string;
}

export const nodePolicy = (): NodePolicy => ({
  retries: 0,
  retry_delay_ms: 500,
  exponential_backoff: true,
  headers_timeout_seconds: null,
  body_idle_timeout_seconds: 300,
  total_timeout_seconds: null,
  reasoning_effort: null,
  retry_statuses: [429, 500, 502, 503, 504],
  fallback_statuses: [],
});
export const graphId = (prefix: string) => `${prefix}-${crypto.randomUUID()}`;
export function newNode(
  provider: RouteNode["provider_type"] = "custom",
): RouteNode {
  return {
    id: graphId("node"),
    name:
      provider === "codex"
        ? "Codex 账号池"
        : provider === "kiro"
          ? "Kiro 账号池"
          : provider === "custom"
            ? "自定义服务"
            : provider === "cursor"
              ? "Cursor"
              : "Antigravity",
    provider_type: provider,
    service_id: null,
    enabled: true,
    priority: 0,
    weight: 100,
    models:
      provider === "custom"
        ? []
        : [{ model: "*", upstream_model: null, weight: null, enabled: true }],
    policy: nodePolicy(),
    managed_routing: null,
  };
}
export function graphFromConfig(value: JsonObject): RouteGraph {
  if (
    value.graph &&
    typeof value.graph === "object" &&
    !Array.isArray(value.graph)
  ) {
    const graph = value.graph as unknown as RouteGraph;
    return {
      ...graph,
      continue_after_stream_failure:
        graph.continue_after_stream_failure ?? true,
      stages: graph.stages.map((stage) => ({
        ...stage,
        next: stage.next ?? null,
        strategy: stage.strategy ?? "weighted",
        nodes: stage.nodes.map((node) => ({
          ...node,
          name: node.name ?? "",
          priority: node.priority ?? 0,
          weight: node.weight ?? 100,
          enabled: node.enabled ?? true,
          service_id: node.service_id ?? null,
          managed_routing: node.managed_routing
            ? {
                strategy: node.managed_routing.strategy ?? "weighted",
                routes: node.managed_routing.routes.map((route) => ({
                  ...route,
                  enabled: route.enabled ?? true,
                })),
              }
            : null,
          policy: {
            ...nodePolicy(),
            ...node.policy,
            retry_statuses: [
              ...(node.policy?.retry_statuses ?? nodePolicy().retry_statuses),
            ],
            fallback_statuses: [...(node.policy?.fallback_statuses ?? [])],
          },
          models: node.models.map((rule) => ({
            ...rule,
            enabled: rule.enabled ?? true,
            weight: rule.weight ?? null,
            upstream_model: rule.upstream_model ?? null,
          })),
        })),
      })),
    };
  }
  const targets = (
    Array.isArray(value.targets) ? value.targets : []
  ) as JsonObject[];
  const stages = targets.map((target, index): RouteStage => {
    const node = newNode(
      target.provider_type === "antigravity" ? "antigravity" : "cursor",
    );
    // Conversion is explicit: the old forced model becomes a visible node alias.
    node.models = [
      {
        model: "*",
        upstream_model: String(target.model ?? ""),
        weight: null,
        enabled: true,
      },
    ];
    return {
      id: graphId("stage"),
      name: `第 ${index + 1} 层`,
      next: null,
      strategy: "weighted",
      nodes: [node],
    };
  });
  if (!stages.length)
    stages.push({
      id: graphId("stage"),
      name: "第 1 层",
      next: null,
      strategy: "weighted",
      nodes: [newNode()],
    });
  stages.forEach((stage, i) => {
    stage.next = stages[i + 1]?.id ?? null;
  });
  return { entry: stages[0].id, stages, continue_after_stream_failure: true };
}
export function orderedStages(graph: RouteGraph): RouteStage[] {
  const seen = new Set<string>();
  const stages: RouteStage[] = [];
  let id: string | null = graph.entry;
  while (id && !seen.has(id)) {
    seen.add(id);
    const stage = graph.stages.find((stage) => stage.id === id);
    if (!stage) break;
    stages.push(stage);
    id = stage.next;
  }
  return stages;
}
const idPattern = /^[A-Za-z0-9_-]{1,100}$/;
const modelPattern = /^[\x21-\x7e]{1,200}$/;
const integer = (value: number, min: number, max: number) =>
  Number.isInteger(value) && value >= min && value <= max;
export function graphErrors(graph: RouteGraph, services?: Service[]): string[] {
  const errors: string[] = [];
  const ids = new Set<string>();
  const stageIds = new Set<string>();
  const native = graph.stages
    .flatMap((stage) => stage.nodes)
    .filter((node) => isNativeNode(node));
  if (!graph.stages.length || graph.stages.length - native.length > 16)
    errors.push("最多 16 个外部路由层及 1 个原生账号池。");
  if (native.length > 1 || (native.length && !graph.start_from_graph))
    errors.push("显式入口图中只能有一个原生账号池。");
  for (const stage of graph.stages) {
    if (!idPattern.test(stage.id) || stageIds.has(stage.id))
      errors.push("路由层 ID 无效或重复。");
    stageIds.add(stage.id);
    if (new TextEncoder().encode(stage.name).length > 200)
      errors.push("路由层名称不能超过 200 字节。");
    if (!["weighted", "ordered", "round_robin"].includes(stage.strategy))
      errors.push("路由层选择策略无效。");
    if (!stage.nodes.length || stage.nodes.length > 16)
      errors.push(`${stage.name}：需要 1–16 个节点。`);
    for (const node of stage.nodes) {
      const label = node.name || "未命名节点";
      if (!idPattern.test(node.id) || ids.has(node.id))
        errors.push(`${label}：节点 ID 无效或重复。`);
      ids.add(node.id);
      if (new TextEncoder().encode(node.name).length > 200)
        errors.push(`${label}：节点名称不能超过 200 字节。`);
      if (
        !["codex", "kiro", "custom", "cursor", "antigravity"].includes(
          node.provider_type,
        )
      )
        errors.push(`${label}：节点类型无效。`);
      if (
        !integer(node.priority, 0, 65535) ||
        !integer(node.weight, 0, 1000000)
      )
        errors.push(`${label}：优先级或权重超出范围。`);
      if (
        node.provider_type === "custom" &&
        (!node.service_id ||
          (services &&
            !services.some((service) => service.id === node.service_id)))
      )
        errors.push(`${label}：请选择已保存的服务连接。`);
      if (!node.models.length || node.models.length > 256)
        errors.push(`${label}：需要选择 1–256 个请求模型。`);
      const models = new Set<string>();
      for (const rule of node.models) {
        if (
          !modelPattern.test(rule.model) ||
          models.has(rule.model) ||
          (node.provider_type === "custom" && rule.model === "*")
        )
          errors.push(
            `${label}：请求模型必须有效且不重复，自定义服务需要明确模型名。`,
          );
        models.add(rule.model);
        if (
          rule.upstream_model !== null &&
          (!modelPattern.test(rule.upstream_model) ||
            rule.upstream_model === "*")
        )
          errors.push(`${label}：上游别名无效。`);
        if (rule.weight !== null && !integer(rule.weight, 0, 1000000))
          errors.push(`${label}：模型权重需要为 0–1000000 的整数。`);
      }
      if (
        isNativeNode(node) &&
        (stage.nodes.length !== 1 ||
          node.managed_routing ||
          node.service_id ||
          node.priority !== 0 ||
          node.weight !== 100 ||
          node.models.length !== 1 ||
          node.models[0].model !== "*" ||
          !node.models[0].enabled ||
          node.models[0].upstream_model !== null ||
          node.models[0].weight !== null ||
          Object.entries(nodePolicy()).some(
            ([key, value]) =>
              JSON.stringify(node.policy[key as keyof NodePolicy]) !==
              JSON.stringify(value),
          ))
      )
        errors.push(`${label}：账号池独占一层，继承 Key 的账号与重试策略。`);
      if (node.managed_routing) errors.push(...managedRoutingErrors(node));
      const policy = node.policy;
      if (
        !integer(policy.retries, 0, 5) ||
        !integer(policy.retry_delay_ms, 0, 60000) ||
        !integer(policy.body_idle_timeout_seconds, 1, 3600) ||
        (policy.headers_timeout_seconds !== null &&
          !integer(policy.headers_timeout_seconds, 1, 600)) ||
        (policy.total_timeout_seconds !== null &&
          !integer(policy.total_timeout_seconds, 1, 3600))
      )
        errors.push(`${label}：重试次数或超时设置超出范围。`);
      for (const statuses of [policy.retry_statuses, policy.fallback_statuses])
        if (
          statuses.length > 64 ||
          statuses.some(
            (status) => !integer(status, 400, 599) || status === 499,
          )
        )
          errors.push(
            `${label}：状态码应为 400–599，客户端取消 499 不能重试。`,
          );
    }
  }
  if (ids.size - native.length > 64) errors.push("整张图最多 64 个节点。");
  const ordered = orderedStages(graph);
  if (
    !ordered.length ||
    ordered.length !== graph.stages.length ||
    ordered.at(-1)?.next
  )
    errors.push("请从入口连接全部路由层，并移除环路或无效连线。");
  return [...new Set(errors)];
}
export function configGraphErrors(value: JsonObject): string[] {
  if (!value.graph) return [];
  try {
    return graphErrors(graphFromConfig(value));
  } catch {
    return ["路由图格式无效。"];
  }
}
export function matchingRule(
  node: RouteNode,
  model: string,
): ModelRule | undefined {
  const rule =
    node.models.find((rule) => rule.model === model) ??
    node.models.find((rule) => rule.model === "*");
  return node.enabled &&
    rule?.enabled &&
    (rule.weight ?? node.weight) > 0 &&
    (!node.managed_routing ||
      node.managed_routing.routes.some(
        (route) => route.enabled && route.weight > 0,
      ))
    ? rule
    : undefined;
}
export function previewStage(stage: RouteStage, model: string) {
  const matches = stage.nodes.flatMap((node) => {
    const rule = matchingRule(node, model);
    return rule ? [{ node, rule, weight: rule.weight ?? node.weight }] : [];
  });
  return stage.nodes.map((node) => {
    const match = matches.find((match) => match.node.id === node.id);
    const peers = matches.filter(
      (match) => match.node.priority === node.priority,
    );
    const share = !match
      ? 0
      : stage.strategy === "ordered"
        ? peers[0]?.node.id === node.id
          ? 1
          : 0
        : stage.strategy === "round_robin"
          ? 1 / peers.length
          : match.weight / peers.reduce((sum, peer) => sum + peer.weight, 0);
    return {
      id: node.id,
      eligible: !!match,
      weight: match?.weight ?? 0,
      share,
      upstream: node.managed_routing
        ? node.managed_routing.routes
            .filter((route) => route.enabled && route.weight > 0)
            .map(managedUpstreamModel)
            .join(" / ")
        : (match?.rule.upstream_model ?? model),
      standby:
        !!match && matches.some((peer) => peer.node.priority < node.priority),
    };
  });
}
// Copy only changed containers. Model catalogs and policies are immutable and
// can be shared when moving a node, even for a full 64-node / 16K-model graph.
export function moveNode(
  graph: RouteGraph,
  nodeId: string,
  stageId: string,
): RouteGraph {
  const source = graph.stages.find((stage) =>
    stage.nodes.some((node) => node.id === nodeId),
  );
  const target = graph.stages.find((stage) => stage.id === stageId);
  if (!source || !target || source === target || target.nodes.length >= 16)
    return graph;
  const node = source.nodes.find((node) => node.id === nodeId)!;
  if (
    isNativeNode(node) ||
    target.nodes.some((n) => isNativeNode(n))
  )
    return graph;
  return {
    ...graph,
    stages: graph.stages.map((stage) =>
      stage === source
        ? { ...stage, nodes: stage.nodes.filter((node) => node.id !== nodeId) }
        : stage === target
          ? { ...stage, nodes: [...stage.nodes, node] }
          : stage,
    ),
  };
}

export function patchNode(
  graph: RouteGraph,
  nodeId: string,
  patch: Partial<RouteNode>,
): RouteGraph {
  return {
    ...graph,
    stages: graph.stages.map((stage) =>
      stage.nodes.some((node) => node.id === nodeId)
        ? {
            ...stage,
            nodes: stage.nodes.map((node) =>
              node.id === nodeId ? { ...node, ...patch } : node,
            ),
          }
        : stage,
    ),
  };
}

export function parseStatusCodes(value: string): number[] | null {
  if (!value.trim()) return [];
  if (!/^\s*\d{3}(\s*,\s*\d{3})*\s*$/.test(value)) return null;
  const codes = value.split(",").map(Number);
  return codes.length <= 64 &&
    codes.every((code) => code >= 400 && code <= 599 && code !== 499)
    ? codes
    : null;
}

export function isNativeNode(node: Pick<RouteNode, "provider_type">): boolean {
  return node.provider_type === "codex" || node.provider_type === "kiro";
}

export function providerName(node: Pick<RouteNode, "provider_type">): string {
  return isNativeNode(node)
    ? `${node.provider_type === "kiro" ? "Kiro" : "Codex"} 账号池`
    : node.provider_type === "custom"
      ? "自定义服务"
      : node.provider_type === "cursor"
        ? "Cursor"
        : "Antigravity";
}

export const managedProviderNames = {
  cursor: "Cursor",
  grok: "Grok Build",
  grok_bot: "Grok Bot",
  antigravity: "Antigravity",
};
export function managedUpstreamModel(
  route: Pick<ManagedRoute, "provider" | "model">,
): string {
  const prefix = {
    cursor: "cursor:",
    grok: "grok:",
    grok_bot: "grok-bot:",
    antigravity: "",
  }[route.provider];
  return route.model.includes(":") ? route.model : prefix + route.model;
}
export function newManagedRoute(
  provider: ManagedRoute["provider"],
): ManagedRoute {
  return {
    id: graphId("route"),
    provider,
    model:
      provider === "grok_bot"
        ? "grok-4.6"
        : provider === "antigravity"
          ? ""
          : "grok-4.7",
    enabled: true,
    weight: 100,
  };
}
export function managedRoutingErrors(node: RouteNode): string[] {
  const routing = node.managed_routing;
  if (!routing) return [];
  const label = node.name || "未命名节点";
  const errors: string[] = [];
  if (
    node.provider_type === "custom" ||
    !routing.routes.length ||
    routing.routes.length > 8
  )
    errors.push(`${label}：托管节点内需要 1–8 条路由。`);
  if (node.models.some((rule) => rule.upstream_model !== null))
    errors.push(`${label}：节点内路由已指定模型，请先清空请求模型的上游别名。`);
  const ids = new Set<string>(),
    models = new Set<string>();
  for (const route of routing.routes) {
    const [prefix, model] = route.model.split(":");
    const allowed =
      node.provider_type === "cursor"
        ? ["cursor", "grok", "grok_bot"]
        : ["antigravity"];
    const validPrefix =
      !route.model.includes(":") ||
      (!!model &&
        (
          {
            cursor: ["cursor", "cursor-agent", "cursor-plan", "cursor-ask"],
            grok: ["grok"],
            grok_bot: ["grok-bot"],
            antigravity: [],
          }[route.provider] ?? []
        ).some((value) => value === prefix));
    const identity = `${route.provider}/${managedUpstreamModel(route)}`;
    if (
      !allowed.includes(route.provider) ||
      !validPrefix ||
      !idPattern.test(route.id) ||
      ids.has(route.id) ||
      !modelPattern.test(route.model) ||
      route.model === "*" ||
      models.has(identity) ||
      !integer(route.weight, 0, 1000000)
    )
      errors.push(
        `${label}：节点内模型不能为空、重复或跨渠道，权重应为 0–1000000。`,
      );
    ids.add(route.id);
    models.add(identity);
  }
  return errors;
}
export function previewManagedRoutes(routing: ManagedRouting) {
  const eligible = routing.routes.filter(
    (route) => route.enabled && route.weight > 0,
  );
  const total = eligible.reduce((sum, route) => sum + route.weight, 0);
  return routing.routes.map((route) => ({
    ...route,
    upstream: managedUpstreamModel(route),
    share: !eligible.includes(route)
      ? 0
      : routing.strategy === "ordered"
        ? route === eligible[0]
          ? 1
          : 0
        : routing.strategy === "round_robin"
          ? 1 / eligible.length
          : route.weight / total,
  }));
}

/** Opening an old draft preserves its native-first execution explicitly. */
export function explicitGraph(
  graph: RouteGraph,
  provider: "codex" | "kiro" = "codex",
): RouteGraph {
  if (graph.start_from_graph) return graph;
  const stage = nativeStage(provider);
  stage.next = graph.entry;
  return {
    ...graph,
    start_from_graph: true,
    entry: stage.id,
    stages: [stage, ...graph.stages],
  };
}
export function nativeStage(provider: "codex" | "kiro" = "codex"): RouteStage {
  return {
    id: graphId("stage"),
    name: providerName({ provider_type: provider }),
    strategy: "ordered",
    next: null,
    nodes: [newNode(provider)],
  };
}

/** Reconnecting inserts one stage after the source, retaining every other stage.
 * Moving the API entry is the same operation with no predecessor. */
export function connectStages(
  graph: RouteGraph,
  source: string,
  target: string,
): RouteGraph {
  if (
    source === target ||
    !graph.stages.some((s) => s.id === target) ||
    (source !== API_ENTRY && !graph.stages.some((s) => s.id === source))
  )
    return graph;
  const connected = orderedStages(graph);
  const stages = [
    ...connected,
    ...graph.stages.filter((s) => !connected.includes(s)),
  ].filter((s) => s.id !== target);
  const index =
    source === API_ENTRY ? 0 : stages.findIndex((s) => s.id === source) + 1;
  stages.splice(index, 0, graph.stages.find((s) => s.id === target)!);
  return {
    ...graph,
    entry: stages[0].id,
    stages: stages.map((s, i) => ({ ...s, next: stages[i + 1]?.id ?? null })),
  };
}
