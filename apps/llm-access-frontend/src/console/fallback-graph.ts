import type { JsonObject } from "./model";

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
export interface RouteNode {
  id: string;
  name: string;
  provider_type: "custom" | "cursor" | "antigravity";
  service_id: string | null;
  enabled: boolean;
  priority: number;
  weight: number;
  models: ModelRule[];
  policy: NodePolicy;
}
export interface RouteStage {
  id: string;
  name: string;
  next: string | null;
  strategy: "weighted" | "ordered" | "round_robin";
  nodes: RouteNode[];
}
export interface RouteGraph {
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
      provider === "custom"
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
  if (!graph.stages.length || graph.stages.length > 16)
    errors.push("需要 1–16 个路由层。");
  for (const stage of graph.stages) {
    if (!idPattern.test(stage.id) || stageIds.has(stage.id))
      errors.push("路由层 ID 无效或重复。");
    stageIds.add(stage.id);
    if (!stage.nodes.length || stage.nodes.length > 16)
      errors.push(`${stage.name}：需要 1–16 个节点。`);
    for (const node of stage.nodes) {
      const label = node.name || "未命名节点";
      if (!idPattern.test(node.id) || ids.has(node.id))
        errors.push(`${label}：节点 ID 无效或重复。`);
      ids.add(node.id);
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
  if (ids.size > 64) errors.push("整张图最多 64 个节点。");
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
  return node.enabled && rule?.enabled && (rule.weight ?? node.weight) > 0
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
      upstream: match?.rule.upstream_model ?? model,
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

export function providerName(node: Pick<RouteNode, "provider_type">): string {
  return node.provider_type === "custom"
    ? "自定义服务"
    : node.provider_type === "cursor"
      ? "Cursor"
      : "Antigravity";
}
