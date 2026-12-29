import { useCallback, useEffect, useMemo, useState } from "react";
import { ArrowLeft, Save } from "lucide-react";
import { gatewayApi } from "../gateway-api";
import { ErrorNotice, PageHeader, Pager, Pill, Toolbar } from "../components";
import { KiroFallbackEditor } from "../key-fallback";
import { graphFromConfig, orderedStages, previewStage } from "../fallback-graph";
import { asObject, boolValue, isObject, listAt, numberValue, text, type JsonObject } from "../model";
import { useConsoleLoad } from "../use-console-load";

const limit = 20;

function Preview({ value }: { value: JsonObject }) {
  const [model, setModel] = useState("");
  const graph = useMemo(() => graphFromConfig(value), [value]);
  return <section className="ops-card">
    <h2>模型路由预演</h2>
    <p>按原始模型检查规则，不调用上游。百分比为同一优先级内的首选份额。实际执行还取决于服务配置与可用性。</p>
    <input aria-label="请求模型" placeholder="输入原始请求模型" maxLength={200} value={model} onChange={event => setModel(event.target.value)} />
    {model.trim() && <ol className="policy-steps">
      {!graph.start_from_graph && <li><b>Kiro 主账号池</b><span>{model.trim()}</span></li>}
      {orderedStages(graph).map(stage => {
        const matches = previewStage(stage, model.trim()).filter(row => row.eligible);
        return <li key={stage.id}><b>{stage.name}</b>
          {!matches.length && <span>跳过 · 无匹配节点</span>}
          {matches.map(row => <span key={row.id}>
            {stage.nodes.find(node => node.id === row.id)?.name} → {row.upstream}
            {row.standby ? " · 后备" : ""} · {Math.round(row.share * 100)}%
          </span>)}
        </li>;
      })}
    </ol>}
  </section>;
}

function Editor({ item, onBack }: { item: JsonObject; onBack: () => void }) {
  const [saved, setSaved] = useState(asObject(item.fallback));
  const [draft, setDraft] = useState(saved);
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState("");
  const [error, setError] = useState("");
  const dirty = draft !== saved;
  const timeout = draft.first_output_timeout_seconds;
  const invalid = timeout != null && (typeof timeout !== "number" || !Number.isInteger(timeout) || timeout < 1 || timeout > 300);
  const guard = boolValue(item.kiro_thinking_guard_enabled);
  useEffect(() => {
    if (!dirty) return;
    const warn = (event: BeforeUnloadEvent) => { event.preventDefault(); event.returnValue = ""; };
    const navigate = (event: Event) => {
      if (busy || !confirm("放弃未保存的路由修改？")) event.preventDefault();
    };
    window.addEventListener("beforeunload", warn);
    window.addEventListener("console-navigate", navigate);
    return () => {
      window.removeEventListener("beforeunload", warn);
      window.removeEventListener("console-navigate", navigate);
    };
  }, [dirty, busy]);
  const save = async () => {
    setBusy(true);
    setError("");
    try {
      const result = await gatewayApi.mutate("/admin/kiro-gateway/keys/" + encodeURIComponent(text(item.id)), "PATCH", { fallback: draft });
      if (result.id !== item.id || !isObject(result.fallback)) throw Error("未收到对应密钥的配置，请重新读取后确认。");
      setSaved(result.fallback);
      setDraft(result.fallback);
      setNotice("已保存并载入服务端返回的路由。");
    } catch (cause) {
      setError(String(cause));
    } finally {
      setBusy(false);
    }
  };
  return <div className="console-page">
    <PageHeader eyebrow="FALLBACK" title={text(item.name)} description={text(item.id)}
      actions={<>
        <button disabled={busy} onClick={() => { if (!dirty || confirm("放弃未保存的路由修改？")) onBack(); }}><ArrowLeft size={15}/>密钥列表</button>
        <button disabled={!dirty || busy} onClick={() => { setDraft(saved); setError(""); }}>撤销修改</button>
        <button className="primary" disabled={!dirty || busy || invalid} onClick={() => void save()}><Save size={15}/>{busy ? "保存中…" : "保存路由"}</button>
      </>} />
    {invalid && <ErrorNotice error="响应头超时必须为 1 至 300 的整数或留空。" />}
    {error && <ErrorNotice error={error} />}
    {notice && <p role="status">{notice}</p>}
    <div className="route-context">
      <span>入口审核 · {item.moderation_enabled ? "已开启" : "未开启"}</span>
      <span>审核拒绝后转发 · {item.moderation_enabled && item.moderation_fallback_enabled ? "已开启" : "未生效"}</span>
      <a href="/console/policy/review-pool">审核池</a>
      <a href="/console/system/runtime">全局审核配置</a>
      <a href={"/console/usage?provider=kiro&key=" + encodeURIComponent(text(item.id))} target="_blank" rel="noreferrer">此密钥的请求追踪 ↗</a>
    </div>
    <div className="ops-split" inert={busy}>
      <KiroFallbackEditor value={draft} guardEnabled={guard} guardSavedEnabled={guard}
        onChange={value => { setDraft(value); setNotice(""); setError(""); }} />
      <div className="route-tools">
        <Preview value={draft} />
        {!draft.graph && <section className="ops-card">
          <h2>顺序链响应头超时</h2>
          <p>每次尝试等待上游响应头的秒数，留空关闭。转换为路由图后，超时由各节点控制。</p>
          <input aria-label="响应头超时秒数" type="number" min={1} max={300} step={1}
            value={text(draft.first_output_timeout_seconds, "")}
            onChange={event => {
              setDraft({ ...draft, first_output_timeout_seconds: event.target.value === "" ? null : event.target.valueAsNumber });
              setNotice("");
              setError("");
            }} />
        </section>}
      </div>
    </div>
  </div>;
}

export default function FallbackPage() {
  const [query, setQuery] = useState("");
  const [offset, setOffset] = useState(0);
  const [page, setPage] = useState<JsonObject>({});
  const applyPage = useCallback((data: JsonObject) => {
    const keys = listAt(data, "keys").map(key => ({
      id: key.id,
      name: key.name,
      fallback: key.fallback,
      moderation_enabled: key.moderation_enabled,
      moderation_fallback_enabled: key.moderation_fallback_enabled,
      kiro_thinking_guard_enabled: key.kiro_thinking_guard_enabled,
    }));
    setPage({ keys, total: data.total });
  }, []);
  const [selected, setSelected] = useState<JsonObject | null>(null);
  const fetchPage = useCallback((signal: AbortSignal) => gatewayApi.keys("kiro",
    new URLSearchParams({ q: query.trim(), limit: String(limit), offset: String(offset) }).toString(), signal), [query, offset]);
  const { load, loading, error } = useConsoleLoad(fetchPage, applyPage);
  if (selected) return <Editor item={selected} onBack={() => { setSelected(null); void load(); }} />;
  const keys = listAt(page, "keys");
  return <div className="console-page">
    <PageHeader eyebrow="ROUTING" title="Fallback 链" description="选择 Kiro 密钥，检查审核依赖、预演模型匹配或编辑推理路由。" />
    <section className="ops-card">
      <Toolbar search={query} searchPlaceholder="搜索密钥名称或 ID" onSearch={value => { setOffset(0); setQuery(value); }}>
        <a href="/console/usage">查看实际请求 ↗</a>
      </Toolbar>
      {loading ? <p role="status">正在读取路由…</p> : error ? <ErrorNotice error={error} onRetry={() => void load()} /> : <>
        {!keys.length && <p>没有匹配的密钥。<a href="/console/kiro/keys">管理访问密钥</a></p>}
        {keys.map(key => {
          const config = asObject(key.fallback);
          const graph = config.graph ? graphFromConfig(config) : null;
          const steps = graph ? orderedStages(graph).map(stage => stage.name) : listAt(config, "targets").map(target => text(target.model));
          return <button className="route-record" key={text(key.id)} disabled={!key.id || !isObject(key.fallback)} onClick={() => setSelected(key)}>
            <span><b>{text(key.name)}</b><small>{text(key.id)}</small></span>
            <span>{[graph?.start_from_graph ? "API" : "Kiro", ...steps].join(" → ")}</span>
            <Pill tone={key.kiro_thinking_guard_enabled ? "info" : "neutral"}>{key.kiro_thinking_guard_enabled ? "Guard 已开" : "Guard 已关"}</Pill>
            <span>{graph ? "路由图" : "顺序配置"} →</span>
          </button>;
        })}
        <Pager limit={limit} offset={offset} total={numberValue(page.total)} onChange={setOffset} />
      </>}
    </section>
  </div>;
}
