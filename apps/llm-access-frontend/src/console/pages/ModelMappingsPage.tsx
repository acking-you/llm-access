import { useCallback, useEffect, useState } from "react";
import { ArrowRight, ArrowUpRight, RefreshCw, RotateCcw, Save } from "lucide-react";
import { ErrorNotice, PageHeader, Pill } from "../components";
import { gatewayApi } from "../gateway-api";
import type { JsonObject } from "../model";
import {
  changeTarget, claudeFamilies, familyLabel, familyOf, inventoryOf, liftgate, mappedTarget, sameMappings,
  sourceLabel, validTarget, type Mapping, type MappingInventory,
} from "../model-families";
import { useConsoleLoad } from "../use-console-load";
import "../model-mappings.css";

async function fetchInventory(signal: AbortSignal) {
  const data = await gatewayApi.request<JsonObject>("/admin/llm-gateway/fallback-services", { signal });
  const inventory = inventoryOf(data);
  if (!inventory) throw Error("当前网关未返回完整的系列映射，请确认服务版本。");
  return inventory;
}

function Rules({ inventory, reload }: { inventory: MappingInventory; reload: () => void }) {
  const [saved, setSaved] = useState(inventory);
  const [draft, setDraft] = useState(saved.model_mappings);
  const [destination, setDestination] = useState(liftgate);
  const [claude, setClaude] = useState(true);
  const [example, setExample] = useState("claude-fable-5.2");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const protectedNode = destination === liftgate;
  const dirty = !sameMappings(saved.model_mappings, draft);
  const invalid = draft.find(row => !validTarget(row.destination, row.target, saved.liftgate.catalog));
  const destinations = [
    { id: liftgate, name: "Liftgate Claude Code" },
    { id: "cursor", name: "Cursor" },
    ...saved.services.map(s => ({ id: "custom:" + s.id, name: s.name })),
  ];
  const catalog = saved.liftgate.catalog;
  const custom = draft.filter(r => r.destination === destination);
  const family = familyOf(example);
  const preview = mappedTarget(catalog, draft, destination, family, example.trim());
  const matches = (id: string) => claudeFamilies.includes(id) === claude;
  const rows = saved.families.filter(matches);

  useEffect(() => {
    if (!dirty) return;
    const unload = (event: BeforeUnloadEvent) => { event.preventDefault(); event.returnValue = ""; };
    const leave = (event: Event) => {
      if (busy || !confirm("要放弃所有节点尚未保存的系列映射吗？")) event.preventDefault();
    };
    window.addEventListener("beforeunload", unload);
    window.addEventListener("console-navigate", leave);
    return () => {
      window.removeEventListener("beforeunload", unload);
      window.removeEventListener("console-navigate", leave);
    };
  }, [dirty, busy]);

  function edit(value: Mapping[]) {
    setDraft(value);
    setError("");
    setNotice("");
  }
  async function save() {
    if (!dirty || busy || invalid) return;
    setBusy(true);
    setError("");
    try {
      const result = inventoryOf(await gatewayApi.mutate("/admin/llm-gateway/fallback-model-mappings",
        "POST", { previous: saved.model_mappings, mappings: draft }));
      if (!result || !sameMappings(result.model_mappings, draft)) throw Error("服务端返回的映射与草稿不一致，请重新读取。");
      setSaved(result);
      setDraft(result.model_mappings);
      setNotice("已保存全部映射，并核对了网关返回的规则。");
    } catch (failure) {
      setError(String(failure).includes("Model mappings changed") ?
        "其他窗口已修改映射。本次未覆盖，请保留需要的改动后重新读取。" : String(failure));
    } finally {
      setBusy(false);
    }
  }
  return <div className="console-page family-page">
    <PageHeader eyebrow="MODEL ROUTING" title="系列映射"
      description="按原始请求的模型系列，为每个回退节点指定目标。规则对使用该节点的所有密钥生效。"
      actions={<>
        <button disabled={busy} onClick={() => { if (!dirty || confirm("放弃草稿并重新读取全部映射？")) reload(); }}><RefreshCw size={14}/>重新读取</button>
        <button disabled={busy || !dirty} onClick={() => edit(saved.model_mappings)}>撤销修改</button>
        <button className="primary" disabled={busy || !dirty || !!invalid || draft.length > 512} onClick={() => void save()}>
          <Save size={15}/>{busy ? "正在保存…" : "保存全部映射"}
        </button>
      </>}/>
    {error && <ErrorNotice error={error}/>}
    {notice && <p className="family-saved" role="status">{notice}</p>}
    {invalid && <ErrorNotice error={(destinations.find(d => d.id === invalid.destination)?.name || invalid.destination)
      + " · " + familyLabel(invalid.family) + (invalid.destination === liftgate ? " 请选择当前实例目录中可用的 Claude 模型。" : " 请填写有效的上游模型 ID。")}/>}
    {draft.length > 512 && <ErrorNotice error="所有节点合计最多可保存 512 条自定义规则。"/>}
    <div className="family-layout" inert={busy}>
      <section className="ops-card family-rules">
        <div className="family-bar">
          <label>目标节点
            <select value={destination} onChange={e => setDestination(e.target.value)}>
              {destinations.map(d => <option key={d.id} value={d.id}>{d.name}</option>)}
            </select>
          </label>
          <Pill tone={dirty ? "warning" : "neutral"}>{dirty ? "有未保存的修改" : "已同步"}</Pill>
        </div>
        <div className="family-switch" role="group" aria-label="模型类别">
          {[true, false].map(isClaude => <button key={String(isClaude)} aria-pressed={isClaude === claude}
            onClick={() => { setClaude(isClaude); setExample(isClaude ? "claude-fable-5.2" : "gpt-5.6-sol"); }}>
            {isClaude ? "Claude" : "GPT"} <span>{saved.families.filter(f => claudeFamilies.includes(f) === isClaude).length}</span>
          </button>)}
          <small>此节点已自定义 {custom.length} 项</small>
        </div>
        <div className="family-grid family-titles" aria-hidden="true"><span>请求系列</span><span>映射规则</span><span>当前目标</span><span/></div>
        {rows.map(id => {
          const name = familyLabel(id);
          const { baseline, target, model, source } = mappedTarget(catalog, draft, destination, id);
          const fixed = target !== undefined && (!protectedNode || !target.startsWith("latest:"));
          const change = (value?: string) => edit(changeTarget(draft, destination, id, value));
          const bad = target !== undefined && !validTarget(destination, target, catalog);
          return <div key={id} className="family-grid family-row">
            <div><strong>{name}</strong><small>{target === undefined ? "默认" : "自定义"}</small></div>
            <div>
              <select aria-label={name + " 映射规则"} value={fixed ? "fixed" : target ?? "default"}
                onChange={e => change(e.target.value === "default" ? undefined : e.target.value === "fixed" ? (model || "") : e.target.value)}>
                <option value="default">{protectedNode ? "默认 · 最新 " + familyLabel(baseline.slice(7)) : "默认 · 跟随请求"}</option>
                {protectedNode && !fixed && target && bad && <option value={target} disabled>目标已下架</option>}
                {protectedNode && claudeFamilies.filter(tier => catalog.latest[tier]).map(tier => <option value={"latest:" + tier} key={tier}>最新 {familyLabel(tier)}</option>)}
                <option value="fixed">固定模型 ID</option>
              </select>
              {fixed && <input aria-label={name + " 固定模型"} aria-invalid={bad} list={protectedNode ? "family-models" : undefined}
                value={target} placeholder={protectedNode ? catalog.latest.opus || "选择目录中的模型" : "填写上游模型 ID"} maxLength={200}
                onChange={e => change(e.target.value.trim())}/>}
            </div>
            <div className="family-target"><code>{bad ? "请选择可用模型" : model || (protectedNode ? "无可用模型，跳过" : "原始模型")}</code>
              {model && !bad && <small>{sourceLabel(source)}</small>}</div>
            <button className="ghost" disabled={target === undefined} title={"恢复 " + name + " 默认规则"}
              aria-label={"恢复 " + name + " 默认规则"} onClick={() => change()}><RotateCcw size={15}/></button>
          </div>;
        })}
        <datalist id="family-models">{catalog.models.map(id => <option key={id} value={id}/>)}</datalist>
      </section>
      <aside>
        <section className="ops-card family-preview">
          <h2>映射预演 <Pill tone="info">本地计算</Pill></h2>
          <label>原始模型 ID
            <input maxLength={256} placeholder="输入请求模型" value={example} onChange={e => setExample(e.target.value)}/>
          </label>
          <output aria-live="polite">
            {example.trim() ? <><span>{familyLabel(family)} <ArrowRight size={14}/> {preview.target === undefined ? "默认" : "自定义"}</span>
              <code>{preview.target !== undefined && !validTarget(destination, preview.target, catalog) ? "请补全映射" : preview.model || "无可用模型，跳过"}</code></> : "等待输入"}
          </output>
          <p>使用当前草稿，不发起模型请求。每条请求只映射一次。</p>
        </section>
        <section className="ops-card family-notes">
          <h2>生效条件</h2>
          {protectedNode ? <>
            {!saved.liftgate.enabled && <Pill tone="warning">节点未启用</Pill>}
            <p>仅在 Grok 前尝试。内容关键词未命中时走规则审批，命中时须通过模型复核。全局阻断和共享限额仍生效。</p>
            <p>默认将 Fable 发送到最新 Opus。GPT 和其他未识别系列默认使用最新 Sonnet。</p>
            <p>首次同步前使用内置目录。同步后仅可选择实例列出的模型。模型下架时将跳过本节点。</p>
          </> : <p>仅适用于路由图中已匹配的透传节点。节点自定别名和加权子路由优先。未映射时保留原始模型。</p>}
          <p>映射不会改变节点顺序、模型权限或价格配置。</p>
          <a href="/console/policy/fallback">查看 Fallback 链 <ArrowUpRight size={14}/></a>
        </section>
      </aside>
    </div>
  </div>;
}

export default function ModelMappingsPage() {
  const [data, setData] = useState<MappingInventory | null>(null);
  const apply = useCallback((inventory: MappingInventory) => setData(inventory), []);
  const { load, loading, error } = useConsoleLoad(fetchInventory, apply);
  if (error) return <ErrorNotice error={error} onRetry={() => void load()}/>;
  if (loading || !data) return <p role="status">正在读取系列映射…</p>;
  return <Rules inventory={data} reload={() => void load()}/>;
}
