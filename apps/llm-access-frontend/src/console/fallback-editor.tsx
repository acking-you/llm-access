import {
  Check,
  Copy,
  GitBranch,
  Plus,
  RefreshCw,
  Server,
  Settings2,
  Trash2,
  X,
} from "lucide-react";
import { useEffect, useMemo, useRef, useState } from "react";
import { gatewayApi } from "./gateway-api";
import { asArray, type JsonObject } from "./model";
import {
  API_ENTRY,
  graphErrors,
  explicitGraph,
  nativeStage,
  connectStages,
  graphId,
  matchingRule,
  moveNode,
  newNode,
  orderedStages,
  patchNode,
  providerName,
  isNativeNode,
  parseStatusCodes,
  type ModelRule,
  type NodePolicy,
  type RouteGraph,
  type RouteNode,
  type RouteStage,
  type Service,
} from "./fallback-graph";
import { ManagedRoutesFields } from "./fallback-managed-routes";
import { FallbackCanvas } from "./fallback-canvas";
import { inventoryOf, previewAlias, type MappingInventory } from "./model-families";
import { ReviewChain, type ReviewChainState } from "./review-chain";
import {
  Field,
  NumberField,
  NodePolicyFields,
  type StatusDraft,
} from "./fallback-policy-fields";

const json = (value: unknown) => value as JsonObject;

export default function GraphEditor({
  initial,
  review,
  onRetryReview,
  legacy,
  terminalSol = false,
  onClose,
  onApply,
}: {
  initial: RouteGraph;
  review: ReviewChainState;
  onRetryReview?: () => void;
  legacy: boolean;
  terminalSol?: boolean;
  onClose: () => void;
  onApply: (graph: RouteGraph) => void;
}) {
  const [graph, setGraph] = useState(() => explicitGraph(initial));
  const [selected, setSelected] = useState(
    initial.stages[0]?.nodes[0]?.id ?? "",
  );
  const [stageSelection, setStageSelection] = useState(initial.entry);
  const [tab, setTab] = useState<"models" | "routing" | "policy" | "managed">(
    "models",
  );
  const [model, setModel] = useState("");
  const [services, setServices] = useState<Service[]>([]);
  const [inventory, setInventory] = useState<MappingInventory | null>(null);
  const alias = previewAlias(inventory, model);
  const [servicesLoaded, setServicesLoaded] = useState(false);
  const [error, setError] = useState("");
  const [serviceDraft, setServiceDraft] = useState<Service | null>(null);
  const [savingService, setSavingService] = useState(false);
  const [discovering, setDiscovering] = useState(false);
  const busy = savingService || discovering;
  const [discovered, setDiscovered] = useState<string[]>([]);
  const [modelSearch, setModelSearch] = useState("");
  const [connectFrom, setConnectFrom] = useState<string | null>(null);
  const [showErrors, setShowErrors] = useState(false);
  const [statusDrafts, setStatusDrafts] = useState<Record<string, StatusDraft>>(
    {},
  );
  const discoveryRequest = useRef(0);
  const catalogRevision = useRef(0);
  const discoveryAbort = useRef<AbortController | null>(null);
  const dialog = useRef<HTMLDialogElement>(null);
  const selectedStage =
    graph.stages.find((stage) =>
      stage.nodes.some((node) => node.id === selected),
    ) ??
    graph.stages.find((stage) => stage.id === stageSelection) ??
    graph.stages[0];
  const node = selectedStage?.nodes.find((node) => node.id === selected);
  const selectedService = services.find(
    (service) => service.id === node?.service_id,
  );
  const errors = useMemo(
    () => [
      ...graphErrors(graph, servicesLoaded ? services : undefined),
      ...graph.stages.flatMap((stage) =>
        stage.nodes.flatMap((node) =>
          Object.values(statusDrafts[node.id] ?? {}).some(
            (draft) => parseStatusCodes(draft) === null,
          )
            ? [
                `${node.name || "未命名节点"}：状态码格式无效，请使用逗号分隔的 400–599（不含 499）。`,
              ]
            : [],
        ),
      ),
    ],
    [graph, services, servicesLoaded, statusDrafts],
  );
  const ordered = useMemo(() => orderedStages(graph), [graph]);
  const models = useMemo(
    () =>
      [
        ...new Set(
          graph.stages.flatMap((stage) =>
            stage.nodes.flatMap((node) =>
              node.models.map((rule) => rule.model),
            ),
          ),
        ),
      ].filter((model) => model !== "*"),
    [graph],
  );
  const count = graph.stages.reduce(
    (sum, stage) =>
      sum + stage.nodes.filter((node) => !isNativeNode(node)).length,
    0,
  );

  useEffect(() => {
    const active = document.activeElement as HTMLElement | null;
    dialog.current?.showModal();
    return () => {
      active?.focus();
    };
  }, []);
  useEffect(() => {
    const controller = new AbortController();
    const revision = catalogRevision.current;
    gatewayApi
      .request<JsonObject>("/admin/llm-gateway/fallback-services", {
        signal: controller.signal,
      })
      .then((result) => {
        if (
          !controller.signal.aborted &&
          revision === catalogRevision.current
        ) {
          setServices(asArray(result.services) as unknown as Service[]);
          setInventory(inventoryOf(result));
          setServicesLoaded(true);
        }
      })
      .catch((cause) => {
        if (!controller.signal.aborted && revision === catalogRevision.current)
          setError(`服务目录加载失败：${String(cause)}`);
      });
    return () => controller.abort();
  }, []);
  useEffect(() => {
    discoveryRequest.current += 1;
    setDiscovered([]);
    setModelSearch("");
    setDiscovering(false);
    return () => {
      discoveryAbort.current?.abort();
      discoveryRequest.current += 1;
    };
  }, [node?.id, node?.service_id]);

  const updateNode = (patch: Partial<RouteNode>) =>
    setGraph((current) => patchNode(current, selected, patch));
  const updatePolicy = (patch: Partial<NodePolicy>) => {
    if (node) updateNode({ policy: { ...node.policy, ...patch } });
  };
  const updateStatus = (field: keyof StatusDraft, draft: string) => {
    if (!node) return;
    setStatusDrafts((current) => ({
      ...current,
      [node.id]: { ...current[node.id], [field]: draft },
    }));
    const parsed = parseStatusCodes(draft);
    if (parsed !== null) updatePolicy({ [field]: parsed });
  };
  const updateStage = (id: string, patch: Partial<RouteStage>) =>
    setGraph((current) => ({
      ...current,
      stages: current.stages.map((stage) =>
        stage.id === id ? { ...stage, ...patch } : stage,
      ),
    }));
  const select = (stage: RouteStage, node?: RouteNode) => {
    if (node?.provider_type === "custom")
      setTab((current) => (current === "managed" ? "models" : current));
    setStageSelection(stage.id);
    setSelected(node?.id ?? "");
    setServiceDraft(null);
  };
  const addNode = (stageId: string, provider: RouteNode["provider_type"]) => {
    const next = newNode(provider);
    updateStage(stageId, {
      nodes: [
        ...(graph.stages.find((stage) => stage.id === stageId)?.nodes ?? []),
        next,
      ],
    });
    setSelected(next.id);
    setStageSelection(stageId);
    setTab("models");
    setServiceDraft(null);
  };
  const addStage = () => {
    const item: RouteStage = {
      id: graphId("stage"),
      name: `第 ${graph.stages.length + 1} 层`,
      next: null,
      strategy: "weighted",
      nodes: [newNode()],
    };
    const last = ordered.at(-1);
    setGraph((current) => ({
      ...current,
      stages: [
        ...current.stages.map((stage) =>
          stage.id === last?.id ? { ...stage, next: item.id } : stage,
        ),
        item,
      ],
    }));
    setSelected(item.nodes[0].id);
    setStageSelection(item.id);
    setServiceDraft(null);
  };
  const removeStage = (id: string) => {
    const stage = graph.stages.find((stage) => stage.id === id);
    if (!stage || graph.stages.length <= 1) return;
    const next = stage.next;
    setGraph((current) => ({
      ...current,
      entry:
        current.entry === id
          ? (next ?? current.stages.find((stage) => stage.id !== id)!.id)
          : current.entry,
      stages: current.stages
        .filter((stage) => stage.id !== id)
        .map((stage) => (stage.next === id ? { ...stage, next } : stage)),
    }));
    setSelected("");
    setStageSelection(next ?? "");
  };
  const connect = (target: string, source = connectFrom) => {
    if (!source) {
      setStageSelection(target);
      setSelected("");
      return;
    }
    if (source === target) {
      setError("不能连接到自身。");
      setConnectFrom(null);
      return;
    }
    setGraph((current) => connectStages(current, source, target));
    setConnectFrom(null);
  };
  const saveService = async () => {
    if (!serviceDraft) return;
    setSavingService(true);
    setError("");
    try {
      const result = await gatewayApi.mutate(
        "/admin/llm-gateway/fallback-services",
        "POST",
        json(serviceDraft),
      );
      // A delayed initial GET must not overwrite this newer saved catalog.
      catalogRevision.current += 1;
      setServices(asArray(result.services) as unknown as Service[]);
      setInventory(inventoryOf(result));
      setServicesLoaded(true);
      discoveryAbort.current?.abort();
      discoveryRequest.current += 1;
      setDiscovered([]);
      setDiscovering(false);
      setGraph((current) => {
        const original = current.stages
          .flatMap((stage) => stage.nodes)
          .find((item) => item.id === selected);
        return original && original.service_id === node?.service_id
          ? patchNode(current, selected, { service_id: serviceDraft.id })
          : current;
      });
      // Preserve edits made while the save was in flight, even on another node.
      setServiceDraft((current) => (current === serviceDraft ? null : current));
    } catch (cause) {
      setError(String(cause));
    } finally {
      setSavingService(false);
    }
  };
  const discover = async () => {
    if (!node?.service_id) return;
    discoveryAbort.current?.abort();
    const controller = new AbortController();
    discoveryAbort.current = controller;
    const requestId = ++discoveryRequest.current;
    setDiscovering(true);
    setError("");
    try {
      const result = await gatewayApi.request<JsonObject>(
        `/admin/llm-gateway/fallback-services/${encodeURIComponent(node.service_id)}/models`,
        {
          method: "POST",
          body: "{}",
          signal: controller.signal,
        },
      );
      if (requestId === discoveryRequest.current)
        setDiscovered([
          ...new Set(
            asArray(result.models).filter(
              (item): item is string => typeof item === "string",
            ),
          ),
        ]);
    } catch (cause) {
      if (!controller.signal.aborted && requestId === discoveryRequest.current)
        setError(String(cause));
    } finally {
      if (requestId === discoveryRequest.current) setDiscovering(false);
    }
  };
  const filteredModels = discovered.filter((model) =>
    model.toLowerCase().includes(modelSearch.toLowerCase()),
  );
  const addModel = (name = "") => {
    if (
      node &&
      node.models.length < 256 &&
      !node.models.some((rule) => rule.model === name)
    )
      updateNode({
        models: [
          ...node.models,
          { model: name, upstream_model: null, weight: null, enabled: true },
        ],
      });
  };
  const modelRow = (index: number, patch: Partial<ModelRule>) => {
    if (node)
      updateNode({
        models: node.models.map((rule, i) =>
          i === index ? { ...rule, ...patch } : rule,
        ),
      });
  };

  return (
    <dialog
      ref={dialog}
      className="fb-dialog"
      aria-labelledby="fb-title"
      onCancel={(event) => {
        event.preventDefault();
        if (connectFrom) setConnectFrom(null);
        else onClose();
      }}
    >
      <div className="fb-workspace">
        <header className="fb-header">
          <span className="fb-brand-icon" aria-hidden="true">
            <GitBranch size={20} />
          </span>
          <div className="fb-header-copy">
            <div className="fb-eyebrow">MODEL ROUTING</div>
            <h2 id="fb-title">推理 Fallback 编排</h2>
          </div>
          <span className="fb-counter">
            {graph.stages.length} 层 /{" "}
            {graph.stages.reduce((sum, stage) => sum + stage.nodes.length, 0)}{" "}
            节点
          </span>
          <button
            type="button"
            className="icon-btn"
            aria-label="关闭编排画布"
            onClick={onClose}
          >
            <X size={18} />
          </button>
        </header>
        {review.status === "ready" || review.status === "disabled" ? (
          <details className="fb-review-disclosure">
            <summary>
              Thinking Guard · {review.status === "ready" ? review.reviewerName : "未启用"}
              {review.unsaved ? " · 未保存" : ""}
            </summary>
            <ReviewChain state={review} onRetry={onRetryReview} />
          </details>
        ) : <ReviewChain state={review} onRetry={onRetryReview} />}
        <div className="fb-toolbar">
          <label>
            <span>请求模型预览</span>
            <input
              aria-label="请求模型预览"
              value={model}
              onChange={(event) => setModel(event.target.value)}
              placeholder="输入真实请求 model，查看各渠道分流"
              list="fb-models"
            />
          </label>
          <datalist id="fb-models">
            {models.map((model) => (
              <option key={model} value={model} />
            ))}
          </datalist>
          <button
            type="button"
            className="ghost"
            disabled={
              graph.stages.filter(
                (stage) =>
                  !stage.nodes.some((node) => isNativeNode(node)),
              ).length >= 16 || count >= 64
            }
            onClick={addStage}
          >
            <Plus size={15} />
            添加 fallback 层
          </button>
          {!graph.stages.some((stage) =>
            stage.nodes.some((node) => isNativeNode(node)),
          ) && (
            <button
              type="button"
              className="ghost"
              onClick={() => {
                const stage = nativeStage();
                const last = ordered.at(-1);
                setGraph((current) => ({
                  ...current,
                  stages: [
                    ...current.stages.map((s) =>
                      s.id === last?.id ? { ...s, next: stage.id } : s,
                    ),
                    stage,
                  ],
                }));
                setSelected(stage.nodes[0].id);
                setStageSelection(stage.id);
              }}
            >
              添加 Kiro 账号池
            </button>
          )}
          <label className="fb-toggle">
            <input
              type="checkbox"
              checked={graph.continue_after_stream_failure}
              onChange={(event) =>
                setGraph((current) => ({
                  ...current,
                  continue_after_stream_failure: event.target.checked,
                }))
              }
            />
            首次输出前，流式失败继续切换
          </label>
        </div>
        {error && (
          <div className="fb-error" role="alert">
            <span>{error}</span>
            <button
              type="button"
              aria-label="关闭错误提示"
              onClick={() => setError("")}
            >
              <X size={14} />
            </button>
          </div>
        )}
        <div className="fb-body">
          <FallbackCanvas
            entryLabel="Kiro API"
            terminalSol={terminalSol}
            alias={alias}
            graph={graph}
            model={model}
            selected={selected}
            stageSelection={stageSelection}
            connectFrom={connectFrom}
            onConnectFrom={setConnectFrom}
            onConnect={connect}
            onSelect={select}
            onMoveNode={(id, stageId) => {
              setGraph((current) => moveNode(current, id, stageId));
              setStageSelection(stageId);
            }}
            onRemoveStage={removeStage}
            onAddNode={addNode}
          />
          <aside className="fb-inspector" aria-label="节点配置">
            {serviceDraft ? (
              <>
                <div className="fb-inspector-head">
                  <Server size={18} />
                  <h3>
                    {serviceDraft.has_api_key ? "编辑服务连接" : "新建服务连接"}
                  </h3>
                  <button
                    type="button"
                    className="icon-btn"
                    aria-label="取消服务编辑"
                    onClick={() => setServiceDraft(null)}
                  >
                    <X size={17} />
                  </button>
                </div>
                <div className="fb-inspector-content">
                  <p className="fb-muted">
                    服务连接可供多个节点和 Key 引用。保存连接不会修改当前 Key
                    的路由。
                  </p>
                  <Field label="服务名称">
                    <input
                      aria-label="服务名称"
                      value={serviceDraft.name}
                      onChange={(event) =>
                        setServiceDraft({
                          ...serviceDraft,
                          name: event.target.value,
                        })
                      }
                    />
                  </Field>
                  <Field
                    label="Base URL"
                    hint="填写 API 根地址，例如 https://example.com/v1；保留自定义路径。"
                  >
                    <input
                      aria-label="Base URL"
                      type="url"
                      value={serviceDraft.base_url}
                      onChange={(event) =>
                        setServiceDraft({
                          ...serviceDraft,
                          base_url: event.target.value,
                        })
                      }
                      placeholder="https://example.com/v1"
                    />
                  </Field>
                  <Field label="API 协议">
                    <select
                      aria-label="API 协议"
                      value={serviceDraft.protocol}
                      onChange={(event) =>
                        setServiceDraft({
                          ...serviceDraft,
                          protocol: event.target.value as Service["protocol"],
                        })
                      }
                    >
                      <option value="responses">OpenAI Responses</option>
                      <option value="chat_completions">
                        OpenAI Chat Completions
                      </option>
                      <option value="anthropic_messages">
                        Anthropic Messages
                      </option>
                    </select>
                  </Field>
                  <Field
                    label="API key"
                    hint={
                      serviceDraft.has_api_key
                        ? "已保存凭据；留空保留，填写新值替换。"
                        : "凭据保存在服务端，模型节点仅引用此连接。"
                    }
                  >
                    <input
                      aria-label="服务 API key"
                      type="password"
                      autoComplete="new-password"
                      value={serviceDraft.api_key ?? ""}
                      onChange={(event) =>
                        setServiceDraft({
                          ...serviceDraft,
                          api_key: event.target.value,
                        })
                      }
                    />
                  </Field>
                  <button
                    type="button"
                    className="fb-primary-button"
                    disabled={
                      busy ||
                      !serviceDraft.name.trim() ||
                      !serviceDraft.base_url.trim() ||
                      (!serviceDraft.has_api_key &&
                        !serviceDraft.api_key?.trim())
                    }
                    onClick={() => void saveService()}
                  >
                    {busy ? "保存中…" : "保存服务连接"}
                  </button>
                </div>
              </>
            ) : node && isNativeNode(node) ? (
              <>
                <div className="fb-inspector-head">
                  <Server size={18} />
                  <h3>{providerName(node)}</h3>
                </div>
                <div className="fb-inspector-content">
                  <p className="fb-native-note">
                    此节点使用当前 Key 的账号组、账号选择、冷却与 RPM 设置。
                    账号池独占一层；遇到可直接切层的错误时进入下一层，其余可重试错误按账号池策略处理。
                  </p>
                  <label className="fb-toggle">
                    <input
                      type="checkbox"
                      checked={node.enabled}
                      onChange={(event) =>
                        updateNode({ enabled: event.target.checked })
                      }
                    />
                    启用 {providerName(node)}
                  </label>
                  <button
                    type="button"
                    className="ghost"
                    onClick={() =>
                      setGraph((current) =>
                        connectStages(current, API_ENTRY, selectedStage.id),
                      )
                    }
                  >
                    设为 API 入口
                  </button>
                  <Field label="下一 fallback 层">
                    <select
                      aria-label="Kiro 下一 fallback 层"
                      value={selectedStage.next ?? ""}
                      onChange={(event) =>
                        event.target.value
                          ? connect(event.target.value, selectedStage.id)
                          : updateStage(selectedStage.id, { next: null })
                      }
                    >
                      <option value="">结束 / 断开</option>
                      {graph.stages
                        .filter((s) => s.id !== selectedStage.id)
                        .map((s) => (
                          <option key={s.id} value={s.id}>
                            {s.name}
                          </option>
                        ))}
                    </select>
                  </Field>
                  <p className="fb-muted">
                    从 API
                    入口拖线到自定义服务可将它提前。拖动本层输出端口可调整后续顺序。关闭节点后请求会跳过账号池。
                  </p>
                  <button
                    type="button"
                    className="ghost fb-danger-outline"
                    disabled={graph.stages.length <= 1}
                    onClick={() => removeStage(selectedStage.id)}
                  >
                    移除 Kiro 账号池
                  </button>
                </div>
              </>
            ) : node ? (
              <>
                <div className="fb-inspector-head">
                  <span className={`fb-provider-dot ${node.provider_type}`} />
                  <h3>{node.name || "节点配置"}</h3>
                  <button
                    type="button"
                    className="icon-btn"
                    aria-label="复制节点"
                    disabled={count >= 64 || selectedStage.nodes.length >= 16}
                    onClick={() => {
                      const copy = structuredClone(node);
                      copy.id = graphId("node");
                      copy.name += " 副本";
                      updateStage(selectedStage.id, {
                        nodes: [...selectedStage.nodes, copy],
                      });
                      setSelected(copy.id);
                    }}
                  >
                    <Copy size={16} />
                  </button>
                  <button
                    type="button"
                    className="icon-btn"
                    aria-label="删除节点"
                    onClick={() => {
                      updateStage(selectedStage.id, {
                        nodes: selectedStage.nodes.filter(
                          (item) => item.id !== node.id,
                        ),
                      });
                      setSelected("");
                    }}
                  >
                    <Trash2 size={16} />
                  </button>
                </div>
                <div className="fb-tabs" role="tablist">
                  {(
                    [
                      ["models", "服务与模型"],
                      ["routing", "路由与权重"],
                      ...(node.provider_type === "cursor"
                        ? [["managed", "节点内路由"] as const]
                        : []),
                      ["policy", "审核与重试"],
                    ] as const
                  ).map(([id, label]) => (
                    <button
                      type="button"
                      role="tab"
                      aria-selected={tab === id}
                      key={id}
                      onClick={() => setTab(id)}
                    >
                      {label}
                    </button>
                  ))}
                </div>
                <div className="fb-inspector-content" role="tabpanel">
                  <Field label="节点名称">
                    <input
                      aria-label="节点名称"
                      value={node.name}
                      maxLength={200}
                      onChange={(event) =>
                        updateNode({ name: event.target.value })
                      }
                    />
                  </Field>
                  <label className="fb-toggle">
                    <input
                      type="checkbox"
                      checked={node.enabled}
                      onChange={(event) =>
                        updateNode({ enabled: event.target.checked })
                      }
                    />
                    启用此节点
                  </label>
                  {tab === "managed" && node.provider_type === "cursor" && (
                    <ManagedRoutesFields
                      key={node.id}
                      node={node}
                      onChange={updateNode}
                    />
                  )}
                  {tab === "models" && (
                    <>
                      {node.provider_type === "custom" ? (
                        <>
                          <Field label="服务连接">
                            <select
                              aria-label="服务连接"
                              value={node.service_id ?? ""}
                              onChange={(event) =>
                                updateNode({
                                  service_id: event.target.value || null,
                                })
                              }
                            >
                              <option value="">选择已保存的服务</option>
                              {services.map((service) => (
                                <option key={service.id} value={service.id}>
                                  {service.name}
                                </option>
                              ))}
                            </select>
                          </Field>
                          <div className="fb-button-row">
                            <button
                              type="button"
                              onClick={() =>
                                setServiceDraft({
                                  id: graphId("service"),
                                  name: "",
                                  base_url: "",
                                  protocol: "responses",
                                  has_api_key: false,
                                  api_key: "",
                                })
                              }
                            >
                              <Plus size={14} />
                              新建服务
                            </button>
                            <button
                              type="button"
                              disabled={!selectedService}
                              onClick={() =>
                                selectedService &&
                                setServiceDraft({
                                  ...selectedService,
                                  api_key: "",
                                })
                              }
                            >
                              编辑连接
                            </button>
                          </div>
                          {selectedService && (
                            <div className="fb-service-caption">
                              <Server size={13} />
                              <span>
                                {selectedService.base_url}
                                <small>{selectedService.protocol}</small>
                              </span>
                            </div>
                          )}
                        </>
                      ) : (
                        <p className="fb-muted">
                          连接使用已配置的 {providerName(node)}{" "}
                          账号池。账号选择和池内重试沿用渠道策略。
                        </p>
                      )}
                      {node.provider_type === "custom" && (
                        <>
                          <button
                            type="button"
                            className="ghost"
                            disabled={!selectedService || busy}
                            onClick={() => void discover()}
                          >
                            <RefreshCw size={14} />
                            {discovering ? "读取中…" : "从服务读取可选模型"}
                          </button>
                          {discovered.length > 0 && (
                            <div className="fb-discovery">
                              <input
                                aria-label="筛选可选模型"
                                placeholder="搜索服务返回的模型"
                                value={modelSearch}
                                onChange={(event) =>
                                  setModelSearch(event.target.value)
                                }
                              />
                              <div className="fb-discovery-actions">
                                <span>
                                  {filteredModels.length} 个候选 · 已选{" "}
                                  {node.models.length}/256
                                </span>
                                <button
                                  type="button"
                                  disabled={node.models.length >= 256}
                                  onClick={() =>
                                    updateNode({
                                      models: [
                                        ...node.models,
                                        ...filteredModels
                                          .filter(
                                            (model) =>
                                              !node.models.some(
                                                (rule) => rule.model === model,
                                              ),
                                          )
                                          .slice(0, 256 - node.models.length)
                                          .map((model) => ({
                                            model,
                                            upstream_model: null,
                                            weight: null,
                                            enabled: true,
                                          })),
                                      ],
                                    })
                                  }
                                >
                                  选择筛选结果
                                </button>
                                <button
                                  type="button"
                                  onClick={() =>
                                    updateNode({
                                      models: node.models.filter(
                                        (rule) =>
                                          !filteredModels.includes(rule.model),
                                      ),
                                    })
                                  }
                                >
                                  移除筛选结果
                                </button>
                              </div>
                              <div
                                className="fb-discovery-options"
                                aria-label="可选模型列表"
                              >
                                {!filteredModels.length && (
                                  <p className="fb-muted">没有匹配的模型</p>
                                )}
                                {filteredModels.map((model) => (
                                  <label key={model}>
                                    <input
                                      type="checkbox"
                                      disabled={
                                        node.models.length >= 256 &&
                                        !node.models.some(
                                          (rule) => rule.model === model,
                                        )
                                      }
                                      checked={node.models.some(
                                        (rule) => rule.model === model,
                                      )}
                                      onChange={(event) =>
                                        event.target.checked
                                          ? addModel(model)
                                          : updateNode({
                                              models: node.models.filter(
                                                (rule) => rule.model !== model,
                                              ),
                                            })
                                      }
                                    />
                                    <span>{model}</span>
                                  </label>
                                ))}
                              </div>
                            </div>
                          )}
                          <small className="fb-muted">
                            读取清单不会自动启用模型；未列出的模型也可以手动添加。
                          </small>
                        </>
                      )}
                      <div className="fb-section-label">
                        <strong>承接的请求模型</strong>
                        <button
                          type="button"
                          disabled={node.models.length >= 256}
                          onClick={() => addModel()}
                        >
                          <Plus size={14} />
                          手动添加
                        </button>
                      </div>
                      <p className="fb-muted">
                        仅匹配启用的请求模型。别名留空原样传递；模型权重覆盖节点默认权重。
                      </p>
                      <div className="fb-model-list">
                        {node.models.map((rule, index) => (
                          <div
                            key={index}
                            className={`fb-model-row ${!rule.enabled ? "disabled" : ""}`}
                          >
                            <div className="fb-model-row-head">
                              <label>
                                <input
                                  type="checkbox"
                                  aria-label={`启用模型 ${index + 1}`}
                                  checked={rule.enabled}
                                  onChange={(event) =>
                                    modelRow(index, {
                                      enabled: event.target.checked,
                                    })
                                  }
                                />
                                <span>模型 {index + 1}</span>
                              </label>
                              <button
                                type="button"
                                className="icon-btn"
                                aria-label={`删除模型 ${index + 1}`}
                                onClick={() =>
                                  updateNode({
                                    models: node.models.filter(
                                      (_, i) => i !== index,
                                    ),
                                  })
                                }
                              >
                                <X size={13} />
                              </button>
                            </div>
                            <Field label="请求模型">
                              <input
                                aria-label={`请求模型 ${index + 1}`}
                                value={rule.model}
                                maxLength={200}
                                placeholder={
                                  node.provider_type === "custom"
                                    ? "精确模型 ID"
                                    : "精确模型 ID 或 *"
                                }
                                onChange={(event) =>
                                  modelRow(index, { model: event.target.value })
                                }
                              />
                            </Field>
                            <Field
                              label="上游别名"
                              hint={
                                node.managed_routing
                                  ? "已启用节点内路由，请到该页配置每个渠道的模型。"
                                  : undefined
                              }
                            >
                              <input
                                aria-label={`上游别名 ${index + 1}`}
                                disabled={!!node.managed_routing}
                                value={rule.upstream_model ?? ""}
                                maxLength={200}
                                placeholder="留空，使用原始请求模型"
                                onChange={(event) =>
                                  modelRow(index, {
                                    upstream_model: event.target.value || null,
                                  })
                                }
                              />
                            </Field>
                            <NumberField
                              label={`模型权重 ${index + 1}`}
                              value={rule.weight}
                              placeholder={`继承节点权重 ${node.weight}`}
                              onChange={(weight) => modelRow(index, { weight })}
                            />
                          </div>
                        ))}
                      </div>
                    </>
                  )}
                  {tab === "routing" && (
                    <>
                      <Field label="所在路由层">
                        <select
                          aria-label="所在路由层"
                          value={selectedStage.id}
                          onChange={(event) => {
                            setGraph((current) =>
                              moveNode(current, node.id, event.target.value),
                            );
                            setStageSelection(event.target.value);
                          }}
                        >
                          {graph.stages.map((stage) => (
                            <option
                              key={stage.id}
                              value={stage.id}
                              disabled={
                                stage.id !== selectedStage.id &&
                                stage.nodes.length >= 16
                              }
                            >
                              {stage.name}
                            </option>
                          ))}
                        </select>
                      </Field>
                      <NumberField
                        label="优先级"
                        value={node.priority}
                        max={65535}
                        hint="数字越小越优先；同优先级候选耗尽后才降级。"
                        onChange={(priority) =>
                          updateNode({ priority: priority ?? 0 })
                        }
                      />
                      <NumberField
                        label="节点默认权重"
                        value={node.weight}
                        hint="只用于没有独立权重的模型。权重 0 暂停对应流量。"
                        onChange={(weight) =>
                          updateNode({ weight: weight ?? 100 })
                        }
                      />
                      <div className="fb-button-row">
                        <button
                          type="button"
                          disabled={selectedStage.nodes[0].id === node.id}
                          onClick={() => {
                            const nodes = [...selectedStage.nodes];
                            const index = nodes.findIndex(
                              (item) => item.id === node.id,
                            );
                            [nodes[index - 1], nodes[index]] = [
                              nodes[index],
                              nodes[index - 1],
                            ];
                            updateStage(selectedStage.id, { nodes });
                          }}
                        >
                          节点前移
                        </button>
                        <button
                          type="button"
                          disabled={selectedStage.nodes.at(-1)?.id === node.id}
                          onClick={() => {
                            const nodes = [...selectedStage.nodes];
                            const index = nodes.findIndex(
                              (item) => item.id === node.id,
                            );
                            [nodes[index + 1], nodes[index]] = [
                              nodes[index],
                              nodes[index + 1],
                            ];
                            updateStage(selectedStage.id, { nodes });
                          }}
                        >
                          节点后移
                        </button>
                      </div>
                      <Field label="本层同级选择策略">
                        <select
                          aria-label="本层同级选择策略"
                          value={selectedStage.strategy}
                          onChange={(event) =>
                            updateStage(selectedStage.id, {
                              strategy: event.target
                                .value as RouteStage["strategy"],
                            })
                          }
                        >
                          <option value="weighted">按模型有效权重分流</option>
                          <option value="ordered">按节点顺序尝试</option>
                          <option value="round_robin">同级轮询</option>
                        </select>
                      </Field>
                      {model && (
                        <div className="fb-preview-note">
                          <strong>{model}</strong>
                          {matchingRule(node, model) ? (
                            <p>
                              有效权重{" "}
                              {matchingRule(node, model)?.weight ?? node.weight}
                              ，上游模型{" "}
                              {node.managed_routing
                                ? "由节点内路由选择"
                                : (matchingRule(node, model)?.upstream_model ??
                                  alias(node) ??
                                  model)}
                              。
                            </p>
                          ) : (
                            <p>此节点不承接该请求模型。</p>
                          )}
                          <small>
                            比例为同优先级基础分配；前一节点失败后会从剩余候选继续选择。
                          </small>
                        </div>
                      )}
                    </>
                  )}
                  {tab === "policy" && (
                    <NodePolicyFields
                      node={node}
                      onChange={updatePolicy}
                      drafts={statusDrafts[node.id] ?? {}}
                      onStatusChange={updateStatus}
                    />
                  )}
                </div>
              </>
            ) : selectedStage ? (
              <>
                <div className="fb-inspector-head">
                  <Settings2 size={18} />
                  <h3>路由层设置</h3>
                </div>
                <div className="fb-inspector-content">
                  <Field label="路由层名称">
                    <input
                      aria-label="路由层名称"
                      maxLength={200}
                      value={selectedStage.name}
                      onChange={(event) =>
                        updateStage(selectedStage.id, {
                          name: event.target.value,
                        })
                      }
                    />
                  </Field>
                  <Field label="下一 fallback 层">
                    <select
                      aria-label="下一 fallback 层"
                      value={selectedStage.next ?? ""}
                      onChange={(event) =>
                        event.target.value
                          ? connect(event.target.value, selectedStage.id)
                          : updateStage(selectedStage.id, { next: null })
                      }
                    >
                      <option value="">结束</option>
                      {graph.stages
                        .filter((stage) => stage.id !== selectedStage.id)
                        .map((stage) => (
                          <option key={stage.id} value={stage.id}>
                            {stage.name}
                          </option>
                        ))}
                    </select>
                  </Field>
                  <Field label="同级选择策略">
                    <select
                      value={selectedStage.strategy}
                      onChange={(event) =>
                        updateStage(selectedStage.id, {
                          strategy: event.target
                            .value as RouteStage["strategy"],
                        })
                      }
                    >
                      <option value="weighted">按模型有效权重</option>
                      <option value="ordered">按节点顺序</option>
                      <option value="round_robin">同级轮询</option>
                    </select>
                  </Field>
                  <button
                    type="button"
                    className="ghost"
                    onClick={() =>
                      setGraph((current) =>
                        connectStages(current, API_ENTRY, selectedStage.id),
                      )
                    }
                  >
                    设为 API 入口层
                  </button>
                  <p className="fb-muted">
                    此层中，模型匹配的节点按优先级与策略依次尝试，全部无法完成后进入下一层。
                  </p>
                </div>
              </>
            ) : null}
          </aside>
        </div>
        <footer className="fb-footer">
          <div>
            {errors.length ? (
              <button
                type="button"
                className="fb-validation"
                onClick={() => setShowErrors(!showErrors)}
              >
                {errors.length} 项待完善
              </button>
            ) : (
              <span className="fb-valid">
                <Check size={15} />
                路由图校验通过
              </span>
            )}
            <small>
              {legacy
                ? "转换后的原有目标模型将作为显式别名保留。"
                : "应用后还需保存 Key，才会更新服务端路由。"}
            </small>
          </div>
          <button type="button" className="ghost" onClick={onClose}>
            取消
          </button>
          <button
            type="button"
            className="fb-primary-button"
            disabled={errors.length > 0 || busy}
            onClick={() => onApply(graph)}
          >
            应用到 Key 草稿
          </button>
        </footer>
        {showErrors && errors.length > 0 && (
          <div className="fb-validation-list" role="alert">
            <strong>保存前需要完善</strong>
            <ul>
              {errors.map((error) => (
                <li key={error}>{error}</li>
              ))}
            </ul>
          </div>
        )}
      </div>
    </dialog>
  );
}
