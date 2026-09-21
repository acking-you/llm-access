import { ArrowDown, Check, Copy, GitBranch, GripVertical, Link2, Maximize2, Plus, RefreshCw, Server, Settings2, Trash2, X } from "lucide-react";
import { useEffect, useLayoutEffect, useRef, useState, type ReactNode } from "react";
import { createPortal } from "react-dom";
import { gatewayApi } from "./gateway-api";
import { asArray, asObject, text, type JsonObject } from "./model";
import { graphErrors, graphFromConfig, graphId, matchingRule, moveNode, newNode, orderedStages, previewStage,
  type ModelRule, type NodePolicy, type RouteGraph, type RouteNode, type RouteStage, type Service } from "./fallback-graph";
import "./fallback-graph.css";

export function defaultCodexFallback(): JsonObject {
  return { enabled: false, first_output_timeout_seconds: 10, graph: null, targets: [
    { provider_type: "cursor", model: "grok-4.6" }, { provider_type: "antigravity", model: "gemini-3.8-flash-tiered" },
  ] };
}

const json = (value: unknown) => value as JsonObject;
const providerName = (node: RouteNode) => node.provider_type === "custom" ? "自定义服务" : node.provider_type === "cursor" ? "Cursor" : "Antigravity";
function Field({ label, children, hint }: { label: string; children: ReactNode; hint?: string }) {
  return <label className="fb-field"><span>{label}</span>{children}{hint && <small>{hint}</small>}</label>;
}
function NumberField({ label, value, onChange, min = 0, max = 1000000, placeholder, hint }: {
  label: string; value: number | null; onChange: (value: number | null) => void; min?: number; max?: number; placeholder?: string; hint?: string;
}) {
  return <Field label={label} hint={hint}><input aria-label={label} type="number" min={min} max={max} step="1" value={value ?? ""} placeholder={placeholder}
    onChange={event => onChange(event.target.value === "" ? null : Number(event.target.value))} /></Field>;
}

export function CodexFallbackEditor({ value, onChange }: { value: JsonObject; onChange: (value: JsonObject) => void }) {
  const [open, setOpen] = useState(false);
  const graph = value.graph ? graphFromConfig(value) : null;
  const stages = graph ? orderedStages(graph) : [];
  return <section className="fb-summary">
    <div className="fb-summary-head"><span className="fb-brand-icon"><GitBranch size={22} /></span><div><h3>Fallback 路由编排</h3><p>按请求模型分流，在渠道之间有序回退。</p></div>
      <button type="button" className="ghost" onClick={() => setOpen(true)}><Maximize2 size={15} />{graph ? "打开编排画布" : "转换并编辑路由图"}</button></div>
    <div className="fb-summary-chain"><span>Codex 主账号池</span><ArrowDown size={15} />{graph ? stages.map(stage => <span key={stage.id}>{stage.name} · {stage.nodes.length} 个节点</span>)
      : asArray(value.targets).map((target, i) => <span key={i}>{text(asObject(target).provider_type)} / {text(asObject(target).model)}</span>)}</div>
    <p className="fb-muted">{graph ? "节点之间始终传递原始请求模型；别名仅在当前节点调用上游时生效。" : "当前使用顺序模型链。转换时会将原有目标模型显示为节点别名，应用并保存 Key 后生效。"}</p>
    {open && createPortal(<GraphEditor initial={graphFromConfig(value)} legacy={!graph} onClose={() => setOpen(false)} onApply={next => {
      onChange({ ...value, graph: json(next), targets: [] }); setOpen(false);
    }} />, document.body)}
  </section>;
}

function GraphEditor({ initial, legacy, onClose, onApply }: { initial: RouteGraph; legacy: boolean; onClose: () => void; onApply: (graph: RouteGraph) => void }) {
  const [graph, setGraph] = useState(initial);
  const [selected, setSelected] = useState(initial.stages[0]?.nodes[0]?.id ?? "");
  const [stageSelection, setStageSelection] = useState(initial.entry);
  const [tab, setTab] = useState<"models" | "routing" | "policy">("models");
  const [model, setModel] = useState("");
  const [services, setServices] = useState<Service[]>([]);
  const [servicesLoaded, setServicesLoaded] = useState(false);
  const [error, setError] = useState("");
  const [serviceDraft, setServiceDraft] = useState<Service | null>(null);
  const [busy, setBusy] = useState(false);
  const [discovered, setDiscovered] = useState<string[]>([]);
  const [modelSearch, setModelSearch] = useState("");
  const [connectFrom, setConnectFrom] = useState<string | null>(null);
  const [showErrors, setShowErrors] = useState(false);
  const [paths, setPaths] = useState<{ from: string; to: string; d: string }[]>([]);
  const discoveryRequest = useRef(0);
  const dialog = useRef<HTMLDialogElement>(null);
  const scene = useRef<HTMLDivElement>(null);
  const selectedStage = graph.stages.find(stage => stage.nodes.some(node => node.id === selected)) ?? graph.stages.find(stage => stage.id === stageSelection) ?? graph.stages[0];
  const node = selectedStage?.nodes.find(node => node.id === selected);
  const selectedService = services.find(service => service.id === node?.service_id);
  const errors = graphErrors(graph, servicesLoaded ? services : undefined);
  const ordered = orderedStages(graph);
  const visibleStages = [...ordered, ...graph.stages.filter(stage => !ordered.includes(stage))];
  const count = graph.stages.reduce((sum, stage) => sum + stage.nodes.length, 0);

  useEffect(() => {
    const active = document.activeElement as HTMLElement | null;
    dialog.current?.showModal();
    return () => { active?.focus(); };
  }, []);
  useEffect(() => {
    let active = true;
    gatewayApi.request<JsonObject>("/admin/llm-gateway/fallback-services").then(result => {
      if (active) { setServices(asArray(result.services) as unknown as Service[]); setServicesLoaded(true); }
    }).catch(cause => { if (active) setError(`服务目录加载失败：${String(cause)}`); });
    return () => { active = false; };
  }, []);
  useEffect(() => { discoveryRequest.current += 1; setDiscovered([]); setModelSearch(""); }, [node?.service_id]);
  useLayoutEffect(() => {
    const root = scene.current; if (!root) return;
    const measure = () => {
      const rect = root.getBoundingClientRect();
      const points = new Map<string, { x: number; y: number }>();
      root.querySelectorAll<HTMLElement>("[data-port]").forEach(element => { const box = element.getBoundingClientRect(); points.set(element.dataset.port!, { x: box.left + box.width / 2 - rect.left, y: box.top + box.height / 2 - rect.top }); });
      const links = [{ from: "entry", to: graph.entry }, ...graph.stages.flatMap(stage => stage.next ? [{ from: stage.id, to: stage.next }] : [])];
      setPaths(links.flatMap(link => { const start = points.get(`${link.from}:out`); const end = points.get(`${link.to}:in`); if (!start || !end) return [];
        const bend = Math.max(30, Math.abs(end.y - start.y) / 2); return [{ ...link, d: `M ${start.x} ${start.y} C ${start.x} ${start.y + bend}, ${end.x} ${end.y - bend}, ${end.x} ${end.y}` }]; }));
    };
    const observer = new ResizeObserver(measure); observer.observe(root); root.querySelectorAll(".fb-stage").forEach(stage => observer.observe(stage)); measure();
    return () => observer.disconnect();
  }, [graph, model]);

  const updateNode = (patch: Partial<RouteNode>) => setGraph(current => ({ ...current, stages: current.stages.map(stage => ({ ...stage, nodes: stage.nodes.map(item => item.id === selected ? { ...item, ...patch } : item) })) }));
  const updatePolicy = (patch: Partial<NodePolicy>) => { if (node) updateNode({ policy: { ...node.policy, ...patch } }); };
  const updateStage = (id: string, patch: Partial<RouteStage>) => setGraph(current => ({ ...current, stages: current.stages.map(stage => stage.id === id ? { ...stage, ...patch } : stage) }));
  const select = (stage: RouteStage, node?: RouteNode) => { setStageSelection(stage.id); setSelected(node?.id ?? ""); setServiceDraft(null); };
  const addNode = (stageId: string, provider: RouteNode["provider_type"]) => {
    const next = newNode(provider); updateStage(stageId, { nodes: [...(graph.stages.find(stage => stage.id === stageId)?.nodes ?? []), next] }); setSelected(next.id); setStageSelection(stageId); setTab("models"); setServiceDraft(null);
  };
  const addStage = () => {
    const item: RouteStage = { id: graphId("stage"), name: `第 ${graph.stages.length + 1} 层`, next: null, strategy: "weighted", nodes: [newNode()] };
    const last = ordered.at(-1);
    setGraph(current => ({ ...current, stages: [...current.stages.map(stage => stage.id === last?.id ? { ...stage, next: item.id } : stage), item] }));
    setSelected(item.nodes[0].id); setStageSelection(item.id); setServiceDraft(null);
  };
  const removeStage = (id: string) => {
    const stage = graph.stages.find(stage => stage.id === id); if (!stage || graph.stages.length <= 1) return;
    const next = stage.next; setGraph(current => ({ ...current, entry: current.entry === id ? next ?? current.stages.find(stage => stage.id !== id)!.id : current.entry,
      stages: current.stages.filter(stage => stage.id !== id).map(stage => stage.next === id ? { ...stage, next } : stage) }));
    setSelected(""); setStageSelection(next ?? "");
  };
  const connect = (target: string) => {
    if (!connectFrom) { setStageSelection(target); setSelected(""); return; }
    if (connectFrom === "entry") setGraph(current => ({ ...current, entry: target }));
    else updateStage(connectFrom, { next: target });
    setConnectFrom(null);
  };
  const saveService = async () => {
    if (!serviceDraft) return; setBusy(true); setError("");
    try {
      const result = await gatewayApi.mutate("/admin/llm-gateway/fallback-services", "POST", json(serviceDraft));
      setServices(asArray(result.services) as unknown as Service[]); setServicesLoaded(true); updateNode({ service_id: serviceDraft.id }); setServiceDraft(null);
    } catch (cause) { setError(String(cause)); } finally { setBusy(false); }
  };
  const discover = async () => {
    if (!node?.service_id) return; const requestId = ++discoveryRequest.current; setBusy(true); setError("");
    try { const result = await gatewayApi.mutate(`/admin/llm-gateway/fallback-services/${encodeURIComponent(node.service_id)}/models`, "POST", {}); if (requestId === discoveryRequest.current) setDiscovered(asArray(result.models).filter((item): item is string => typeof item === "string")); }
    catch (cause) { setError(String(cause)); } finally { setBusy(false); }
  };
  const addModel = (name = "") => { if (node && !node.models.some(rule => rule.model === name)) updateNode({ models: [...node.models, { model: name, upstream_model: null, weight: null, enabled: true }] }); };
  const modelRow = (index: number, patch: Partial<ModelRule>) => { if (node) updateNode({ models: node.models.map((rule, i) => i === index ? { ...rule, ...patch } : rule) }); };

  return <dialog ref={dialog} className="fb-dialog" aria-labelledby="fb-title" onCancel={event => { event.preventDefault(); onClose(); }}>
    <div className="fb-workspace">
      <header className="fb-header"><span className="fb-brand-icon"><GitBranch size={24} /></span><div><div className="fb-eyebrow">MODEL ROUTING</div><h2 id="fb-title">Fallback 编排</h2></div>
        <span className="fb-counter">{graph.stages.length} 层 / {count} 节点</span><button type="button" className="icon-btn" aria-label="关闭编排画布" onClick={onClose}><X size={20} /></button></header>
      <div className="fb-toolbar"><label><span>请求模型预览</span><input aria-label="请求模型预览" value={model} onChange={event => setModel(event.target.value)} placeholder="输入真实请求 model，查看各渠道分流" list="fb-models" /></label>
        <datalist id="fb-models">{[...new Set(graph.stages.flatMap(stage => stage.nodes.flatMap(node => node.models.map(rule => rule.model))))].filter(model => model !== "*").map(model => <option key={model} value={model} />)}</datalist>
        <button type="button" className="ghost" disabled={graph.stages.length >= 16} onClick={addStage}><Plus size={15} />添加 fallback 层</button>
        <label className="fb-toggle"><input type="checkbox" checked={graph.continue_after_stream_failure} onChange={event => setGraph(current => ({ ...current, continue_after_stream_failure: event.target.checked }))} />流式失败后继续切换</label></div>
      {error && <div className="fb-error" role="alert">{error}<button type="button" aria-label="关闭错误提示" onClick={() => setError("")}><X size={14} /></button></div>}
      <div className="fb-body">
        <div className="fb-canvas" aria-label="Fallback 路由画布">
          <div className="fb-canvas-help">{connectFrom ? <><Link2 size={14} />点击目标层的输入端口完成连接。<button type="button" onClick={() => setConnectFrom(null)}>取消连线</button></>
            : <><GripVertical size={14} />拖动节点可更换所在层；连接端口决定 fallback 顺序。同层每次只选择一个节点。</>}</div>
          <div className="fb-scene" ref={scene}>
            <svg className="fb-connections" aria-hidden="true"><defs><marker id="fb-arrow" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto"><path d="M 0 0 L 10 5 L 0 10 z" /></marker></defs>{paths.map(path => <path key={`${path.from}:${path.to}`} d={path.d} markerEnd="url(#fb-arrow)" />)}</svg>
            <div className="fb-primary"><span className="fb-node-kicker">PRIMARY · 固定入口</span><strong>Codex 账号池</strong><small>先尝试原生账号池，无法完成后进入 fallback</small><button type="button" data-port="entry:out" aria-label="连接 Codex 入口" className={`fb-port out ${connectFrom === "entry" ? "active" : ""}`} onClick={() => setConnectFrom(connectFrom === "entry" ? null : "entry")} /></div>
            {visibleStages.map((stage, stageIndex) => {
              const preview = previewStage(stage, model); const detached = !ordered.includes(stage);
              return <section key={stage.id} className={`fb-stage ${stageSelection === stage.id ? "selected" : ""} ${detached ? "detached" : ""}`}
                onDragOver={event => { if (event.dataTransfer.types.includes("application/x-fallback-node")) event.preventDefault(); }}
                onDrop={event => { event.preventDefault(); const id = event.dataTransfer.getData("application/x-fallback-node"); if (id && stage.nodes.length < 16) { setGraph(current => moveNode(current, id, stage.id)); setStageSelection(stage.id); } }}>
                <button type="button" data-port={`${stage.id}:in`} aria-label={`连接到 ${stage.name}`} className={`fb-port in ${connectFrom ? "ready" : ""}`} onClick={() => connect(stage.id)} />
                <div className="fb-stage-head"><button type="button" className="fb-stage-title" onClick={() => select(stage)}><span>{String(stageIndex + 1).padStart(2, "0")}</span><strong>{stage.name}</strong><Settings2 size={14} /></button>
                  <span className="fb-stage-meta">{detached ? "未连接" : stage.strategy === "weighted" ? "按模型加权" : stage.strategy === "ordered" ? "按节点顺序" : "同级轮询"}</span>
                  <button type="button" className="icon-btn" disabled={graph.stages.length <= 1} aria-label={`删除 ${stage.name}`} onClick={() => removeStage(stage.id)}><Trash2 size={14} /></button></div>
                <div className="fb-node-grid">{stage.nodes.map(item => {
                  const state = preview.find(preview => preview.id === item.id)!;
                  return <button type="button" draggable key={item.id} className={`fb-node ${selected === item.id ? "selected" : ""} ${!item.enabled || (model && !state.eligible) ? "excluded" : ""}`}
                    onDragStart={event => { event.dataTransfer.setData("application/x-fallback-node", item.id); event.dataTransfer.effectAllowed = "move"; }} onClick={() => select(stage, item)}>
                    <div className="fb-node-top"><span className={`fb-provider-dot ${item.provider_type}`} /><span className="fb-node-kicker">{providerName(item)}</span><GripVertical size={13} /></div>
                    <strong>{item.name || providerName(item)}</strong><span className="fb-node-model">{model ? state.eligible ? `${model}${state.upstream !== model ? ` → ${state.upstream}` : ""}` : "不承接此模型" : item.models.slice(0, 2).map(rule => `${rule.model}${rule.upstream_model ? ` → ${rule.upstream_model}` : ""}`).join(" · ") || "请选择模型"}</span>
                    <div className="fb-node-bottom"><span>P{item.priority}</span><span>{model && state.eligible ? `${state.standby ? "后备 · " : ""}${(state.share * 100).toFixed(1)}%` : `默认权重 ${item.weight}`}</span><span>{item.policy.retries ? `重试 ${item.policy.retries}` : "单次尝试"}</span></div>
                  </button>;
                })}</div>
                <div className="fb-stage-add"><span>添加同层节点</span>{(["custom", "cursor", "antigravity"] as const).map(provider => <button type="button" key={provider} disabled={stage.nodes.length >= 16 || count >= 64} onClick={() => addNode(stage.id, provider)}><Plus size={13} />{provider === "custom" ? "自定义服务" : provider === "cursor" ? "Cursor" : "Antigravity"}</button>)}</div>
                <button type="button" data-port={`${stage.id}:out`} aria-label={`从 ${stage.name} 连接下一层`} className={`fb-port out ${connectFrom === stage.id ? "active" : ""}`} onClick={() => setConnectFrom(connectFrom === stage.id ? null : stage.id)} />
              </section>;
            })}
            <div className="fb-end"><span />全部匹配渠道耗尽后返回最终错误</div>
          </div>
        </div>
        <aside className="fb-inspector" aria-label="节点配置">
          {serviceDraft ? <><div className="fb-inspector-head"><Server size={18} /><h3>{serviceDraft.has_api_key ? "编辑服务连接" : "新建服务连接"}</h3><button type="button" className="icon-btn" aria-label="取消服务编辑" onClick={() => setServiceDraft(null)}><X size={17} /></button></div>
            <div className="fb-inspector-content"><p className="fb-muted">服务连接可供多个节点和 Key 引用。保存连接不会修改当前 Key 的路由。</p>
              <Field label="服务名称"><input aria-label="服务名称" value={serviceDraft.name} onChange={event => setServiceDraft({ ...serviceDraft, name: event.target.value })} /></Field>
              <Field label="Base URL" hint="填写 API 根地址，例如 https://example.com/v1；保留自定义路径。"><input aria-label="Base URL" type="url" value={serviceDraft.base_url} onChange={event => setServiceDraft({ ...serviceDraft, base_url: event.target.value })} placeholder="https://example.com/v1" /></Field>
              <Field label="API 协议"><select aria-label="API 协议" value={serviceDraft.protocol} onChange={event => setServiceDraft({ ...serviceDraft, protocol: event.target.value as Service["protocol"] })}><option value="responses">OpenAI Responses</option><option value="chat_completions">OpenAI Chat Completions</option><option value="anthropic_messages">Anthropic Messages</option></select></Field>
              <Field label="API key" hint={serviceDraft.has_api_key ? "已保存凭据；留空保留，填写新值替换。" : "凭据保存在服务端，模型节点仅引用此连接。"}><input aria-label="服务 API key" type="password" autoComplete="new-password" value={serviceDraft.api_key ?? ""} onChange={event => setServiceDraft({ ...serviceDraft, api_key: event.target.value })} /></Field>
              <button type="button" className="fb-primary-button" disabled={busy || !serviceDraft.name.trim() || !serviceDraft.base_url.trim() || (!serviceDraft.has_api_key && !serviceDraft.api_key?.trim())} onClick={() => void saveService()}>{busy ? "保存中…" : "保存服务连接"}</button>
            </div></> : node ? <>
            <div className="fb-inspector-head"><span className={`fb-provider-dot ${node.provider_type}`} /><h3>{node.name || "节点配置"}</h3><button type="button" className="icon-btn" aria-label="复制节点" disabled={count >= 64 || selectedStage.nodes.length >= 16} onClick={() => { const copy = structuredClone(node); copy.id = graphId("node"); copy.name += " 副本"; updateStage(selectedStage.id, { nodes: [...selectedStage.nodes, copy] }); setSelected(copy.id); }}><Copy size={16} /></button><button type="button" className="icon-btn" aria-label="删除节点" onClick={() => { updateStage(selectedStage.id, { nodes: selectedStage.nodes.filter(item => item.id !== node.id) }); setSelected(""); }}><Trash2 size={16} /></button></div>
            <div className="fb-tabs" role="tablist">{([["models", "服务与模型"], ["routing", "路由与权重"], ["policy", "重试与超时"]] as const).map(([id, label]) => <button type="button" role="tab" aria-selected={tab === id} key={id} onClick={() => setTab(id)}>{label}</button>)}</div>
            <div className="fb-inspector-content" role="tabpanel">
              <Field label="节点名称"><input aria-label="节点名称" value={node.name} maxLength={200} onChange={event => updateNode({ name: event.target.value })} /></Field>
              <label className="fb-toggle"><input type="checkbox" checked={node.enabled} onChange={event => updateNode({ enabled: event.target.checked })} />启用此节点</label>
              {tab === "models" && <>
                {node.provider_type === "custom" ? <><Field label="服务连接"><select aria-label="服务连接" value={node.service_id ?? ""} onChange={event => updateNode({ service_id: event.target.value || null })}><option value="">选择已保存的服务</option>{services.map(service => <option key={service.id} value={service.id}>{service.name}</option>)}</select></Field>
                  <div className="fb-button-row"><button type="button" onClick={() => setServiceDraft({ id: graphId("service"), name: "", base_url: "", protocol: "responses", has_api_key: false, api_key: "" })}><Plus size={14} />新建服务</button><button type="button" disabled={!selectedService} onClick={() => selectedService && setServiceDraft({ ...selectedService, api_key: "" })}>编辑连接</button></div>
                  {selectedService && <div className="fb-service-caption"><Server size={13} /><span>{selectedService.base_url}<small>{selectedService.protocol}</small></span></div>}
                </> : <p className="fb-muted">连接使用已配置的 {providerName(node)} 账号池。账号选择和池内重试沿用渠道策略。</p>}
                <div className="fb-section-label"><strong>承接的请求模型</strong><button type="button" disabled={node.models.length >= 256} onClick={() => addModel()}><Plus size={14} />手动添加</button></div>
                <p className="fb-muted">仅匹配启用的请求模型。别名留空原样传递；模型权重覆盖节点默认权重。</p>
                <div className="fb-model-list">{node.models.map((rule, index) => <div key={index} className={`fb-model-row ${!rule.enabled ? "disabled" : ""}`}>
                  <div className="fb-model-row-head"><label><input type="checkbox" aria-label={`启用模型 ${index + 1}`} checked={rule.enabled} onChange={event => modelRow(index, { enabled: event.target.checked })} /><span>模型 {index + 1}</span></label><button type="button" className="icon-btn" aria-label={`删除模型 ${index + 1}`} onClick={() => updateNode({ models: node.models.filter((_, i) => i !== index) })}><X size={13} /></button></div>
                  <Field label="请求模型"><input aria-label={`请求模型 ${index + 1}`} value={rule.model} maxLength={200} placeholder={node.provider_type === "custom" ? "精确模型 ID" : "精确模型 ID 或 *"} onChange={event => modelRow(index, { model: event.target.value })} /></Field>
                  <Field label="上游别名"><input aria-label={`上游别名 ${index + 1}`} value={rule.upstream_model ?? ""} maxLength={200} placeholder="留空，使用原始请求模型" onChange={event => modelRow(index, { upstream_model: event.target.value || null })} /></Field>
                  <NumberField label={`模型权重 ${index + 1}`} value={rule.weight} placeholder={`继承节点权重 ${node.weight}`} onChange={weight => modelRow(index, { weight })} />
                </div>)}</div>
                {node.provider_type === "custom" && <><button type="button" className="ghost" disabled={!selectedService || busy} onClick={() => void discover()}><RefreshCw size={14} />{busy ? "读取中…" : "从服务读取可选模型"}</button>
                  {discovered.length > 0 && <div className="fb-discovery"><input aria-label="筛选可选模型" placeholder="搜索服务返回的模型" value={modelSearch} onChange={event => setModelSearch(event.target.value)} />{discovered.filter(model => model.toLowerCase().includes(modelSearch.toLowerCase())).map(model => <label key={model}><input type="checkbox" checked={node.models.some(rule => rule.model === model)} onChange={event => event.target.checked ? addModel(model) : updateNode({ models: node.models.filter(rule => rule.model !== model) })} /><span>{model}</span></label>)}</div>}
                  <small className="fb-muted">读取清单不会自动启用模型；未列出的模型也可以手动添加。</small></>}
              </>}
              {tab === "routing" && <>
                <Field label="所在路由层"><select aria-label="所在路由层" value={selectedStage.id} onChange={event => { setGraph(current => moveNode(current, node.id, event.target.value)); setStageSelection(event.target.value); }}>{graph.stages.map(stage => <option key={stage.id} value={stage.id}>{stage.name}</option>)}</select></Field>
                <NumberField label="优先级" value={node.priority} max={65535} hint="数字越小越优先；同优先级候选耗尽后才降级。" onChange={priority => updateNode({ priority: priority ?? 0 })} />
                <NumberField label="节点默认权重" value={node.weight} hint="只用于没有独立权重的模型。权重 0 暂停对应流量。" onChange={weight => updateNode({ weight: weight ?? 100 })} />
                <div className="fb-button-row"><button type="button" disabled={selectedStage.nodes[0].id === node.id} onClick={() => { const nodes = [...selectedStage.nodes]; const index = nodes.findIndex(item => item.id === node.id); [nodes[index - 1], nodes[index]] = [nodes[index], nodes[index - 1]]; updateStage(selectedStage.id, { nodes }); }}>节点前移</button><button type="button" disabled={selectedStage.nodes.at(-1)?.id === node.id} onClick={() => { const nodes = [...selectedStage.nodes]; const index = nodes.findIndex(item => item.id === node.id); [nodes[index + 1], nodes[index]] = [nodes[index], nodes[index + 1]]; updateStage(selectedStage.id, { nodes }); }}>节点后移</button></div>
                <Field label="本层同级选择策略"><select aria-label="本层同级选择策略" value={selectedStage.strategy} onChange={event => updateStage(selectedStage.id, { strategy: event.target.value as RouteStage["strategy"] })}><option value="weighted">按模型有效权重分流</option><option value="ordered">按节点顺序尝试</option><option value="round_robin">同级轮询</option></select></Field>
                {model && <div className="fb-preview-note"><strong>{model}</strong>{matchingRule(node, model) ? <p>有效权重 {matchingRule(node, model)?.weight ?? node.weight}，上游模型 {matchingRule(node, model)?.upstream_model ?? model}。</p> : <p>此节点不承接该请求模型。</p>}<small>比例为同优先级基础分配；前一节点失败后会从剩余候选继续选择。</small></div>}
              </>}
              {tab === "policy" && <>
                <Field label="思考等级"><select aria-label="节点思考等级" value={node.policy.reasoning_effort ?? ""} onChange={event => updatePolicy({ reasoning_effort: event.target.value || null })}><option value="">{node.provider_type === "custom" ? "保留请求参数" : "继承 Key 策略"}</option>{["low", "medium", "high", "xhigh", "max"].map(effort => <option key={effort}>{effort}</option>)}</select></Field>
                <NumberField label="节点额外重试次数" value={node.policy.retries} max={5} hint="不含首次调用。托管节点每次调用仍由渠道执行池内账号选择。" onChange={retries => updatePolicy({ retries: retries ?? 0 })} />
                <NumberField label="重试间隔（毫秒）" value={node.policy.retry_delay_ms} max={60000} onChange={retry_delay_ms => updatePolicy({ retry_delay_ms: retry_delay_ms ?? 0 })} />
                <label className="fb-toggle"><input type="checkbox" checked={node.policy.exponential_backoff} onChange={event => updatePolicy({ exponential_backoff: event.target.checked })} />指数退避，上限 60 秒</label>
                <NumberField label="响应头超时（秒）" value={node.policy.headers_timeout_seconds} min={1} max={600} placeholder="继承渠道 / 不额外限制" hint="限制当前节点整次调用等待响应头的时间。" onChange={headers_timeout_seconds => updatePolicy({ headers_timeout_seconds })} />
                <NumberField label="正文空闲超时（秒）" value={node.policy.body_idle_timeout_seconds} min={1} max={3600} onChange={body_idle_timeout_seconds => updatePolicy({ body_idle_timeout_seconds: body_idle_timeout_seconds ?? 300 })} />
                <NumberField label="节点总耗时预算（秒）" value={node.policy.total_timeout_seconds} min={1} max={3600} placeholder="不额外限制" hint="包含重试、等待和正文读取。" onChange={total_timeout_seconds => updatePolicy({ total_timeout_seconds })} />
                <StatusCodes label="允许重试的状态码" values={node.policy.retry_statuses} onChange={retry_statuses => updatePolicy({ retry_statuses })} />
                <StatusCodes label="允许切换下一节点的状态码" values={node.policy.fallback_statuses} hint="留空允许所有上游失败切换；客户端取消始终结束请求。" onChange={fallback_statuses => updatePolicy({ fallback_statuses })} />
              </>}
            </div>
          </> : selectedStage ? <><div className="fb-inspector-head"><Settings2 size={18} /><h3>路由层设置</h3></div><div className="fb-inspector-content">
            <Field label="路由层名称"><input aria-label="路由层名称" maxLength={200} value={selectedStage.name} onChange={event => updateStage(selectedStage.id, { name: event.target.value })} /></Field>
            <Field label="下一 fallback 层"><select aria-label="下一 fallback 层" value={selectedStage.next ?? ""} onChange={event => updateStage(selectedStage.id, { next: event.target.value || null })}><option value="">结束</option>{graph.stages.filter(stage => stage.id !== selectedStage.id).map(stage => <option key={stage.id} value={stage.id}>{stage.name}</option>)}</select></Field>
            <Field label="同级选择策略"><select value={selectedStage.strategy} onChange={event => updateStage(selectedStage.id, { strategy: event.target.value as RouteStage["strategy"] })}><option value="weighted">按模型有效权重</option><option value="ordered">按节点顺序</option><option value="round_robin">同级轮询</option></select></Field>
            <button type="button" className="ghost" onClick={() => setGraph(current => ({ ...current, entry: selectedStage.id }))}>设为 Codex 后的入口层</button>
            <p className="fb-muted">此层中，模型匹配的节点按优先级与策略依次尝试，全部无法完成后进入下一层。</p>
          </div></> : null}
        </aside>
      </div>
      <footer className="fb-footer"><div>{errors.length ? <button type="button" className="fb-validation" onClick={() => setShowErrors(!showErrors)}>{errors.length} 项待完善</button> : <span className="fb-valid"><Check size={15} />路由图校验通过</span>}<small>{legacy ? "转换后的原有目标模型将作为显式别名保留。" : "应用后还需保存 Key，才会更新服务端路由。"}</small></div>
        <button type="button" className="ghost" onClick={onClose}>取消</button><button type="button" className="fb-primary-button" disabled={errors.length > 0 || busy} onClick={() => onApply(graph)}>应用到 Key 草稿</button></footer>
      {showErrors && errors.length > 0 && <div className="fb-validation-list" role="alert"><strong>保存前需要完善</strong><ul>{errors.map(error => <li key={error}>{error}</li>)}</ul></div>}
    </div>
  </dialog>;
}

function StatusCodes({ label, values, onChange, hint }: { label: string; values: number[]; onChange: (values: number[]) => void; hint?: string }) {
  const [draft, setDraft] = useState(values.join(", "));
  useEffect(() => setDraft(values.join(", ")), [values]);
  return <Field label={label} hint={hint}><input aria-label={label} value={draft} placeholder="例如 429, 502, 503, 504" onChange={event => {
    const next = event.target.value; setDraft(next);
    if (!next.trim()) onChange([]);
    else if (/^\s*\d{3}(\s*,\s*\d{3})*\s*$/.test(next)) onChange(next.split(",").map(Number));
  }} onBlur={() => setDraft(values.join(", "))} /></Field>;
}
