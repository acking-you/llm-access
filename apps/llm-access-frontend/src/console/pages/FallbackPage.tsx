import { useCallback, useEffect, useMemo, useState } from "react";
import { ArrowLeft, Save } from "lucide-react";
import { withLiftgate } from "../liftgate";
import { claudeFamilies, familyLabel, familyOf, inventoryOf, liftgate, mappedTarget, previewAlias, type MappingInventory } from "../model-families";
import "../model-mappings.css";
import { gatewayApi } from "../gateway-api";
import { ErrorNotice, PageHeader, Pager, Pill, Toolbar } from "../components";
import { KiroFallbackEditor } from "../key-fallback";
import { graphFromConfig, orderedStages, previewStage } from "../fallback-graph";
import { asObject, boolValue, isObject, listAt, numberValue, text, type JsonObject } from "../model";
import { useConsoleLoad } from "../use-console-load";

const limit = 20;

function Preview({ value, protectedRoute, inventory }: { value: JsonObject; protectedRoute: boolean; inventory: MappingInventory | null }) {
  const [model, setModel] = useState("");
  const graph = useMemo(() => graphFromConfig(value), [value]);
  const alias = previewAlias(inventory, model.trim());
  const selected = inventory && mappedTarget(inventory.liftgate.catalog, inventory.model_mappings, liftgate, familyOf(model)).model;
  return <section className="ops-card">
    <h2>模型路由预演</h2>
    <p>按原始模型检查规则，不调用上游。百分比为同一优先级内的首选份额。实际执行还取决于服务配置与可用性。</p>
    <input aria-label="请求模型" placeholder="输入原始请求模型" maxLength={200} value={model} onChange={event => setModel(event.target.value)} />
    {model.trim() && <ol className="policy-steps">
      {!graph.start_from_graph && <li><b>Kiro 主账号池</b><span>{model.trim()}</span></li>}
      {orderedStages(graph).map(stage => {
        const matches = previewStage(stage, model.trim(), alias).filter(row => row.eligible);
        return <li key={stage.id}><b>{stage.name}</b>
          {!matches.length && <span>跳过 · 无匹配节点</span>}
          {matches.map(row => <span key={row.id}>
            {stage.nodes.find(node => node.id === row.id)?.name} → {withLiftgate([row.upstream], protectedRoute, selected || undefined).join(" → ")}
            {row.standby ? " · 后备" : ""} · {Math.round(row.share * 100)}%
          </span>)}
        </li>;
      })}
      {value.sol_pool_fallback === true && <li><b>Sol 末级</b><span>gpt-5.6-sol · 前序失败且尚未输出</span></li>}
    </ol>}
  </section>;
}

function ProtectedRoute({ policy, inventory }: { policy: JsonObject; inventory: MappingInventory | null }) {
  const quota = asObject(policy?.quota);
  const reset = numberValue(quota.reset_ms);
  const [expired, setExpired] = useState(0);
  const closed = reset !== expired && reset > Date.now() && reset <= Date.now() + 8 * 86_400_000 &&
    ["liftgate_quota_window", "liftgate_upstream_429"].includes(text(quota.reason));
  useEffect(() => {
    if (!closed) return;
    const timer = window.setTimeout(() => setExpired(reset), Math.max(0, reset - Date.now()) + 1);
    return () => window.clearTimeout(timer);
  }, [closed, reset]);
  if (!policy?.enabled) return null;
  return <section className="ops-card">
    <h2>Liftgate Claude Code <Pill tone="info">Grok 前置</Pill></h2>
    {closed && <p role="status"><Pill tone="warning">{quota.window === "five_hour" ? "5 小时额度耗尽" : quota.window === "seven_day" ? "7 天额度耗尽" : "上游限流"}</Pill>{" "}
      已跳过此节点，预计 {new Date(reset).toLocaleString("zh-CN", { hour12: false })} 恢复。其余节点照常处理。</p>}
    {inventory ? <div className="family-overview">{claudeFamilies.map(id => {
      const rule = mappedTarget(inventory.liftgate.catalog, inventory.model_mappings, liftgate, id);
      return <div key={id}><small>{familyLabel(id)} · {rule.target ? "自定义" : "默认"}</small><code>{rule.model}</code></div>;
    })}</div> : <b>{text(policy.model)}</b>}
    <p>所有 Key、协议与重试共享每 {numberValue(policy.window_seconds)} 秒 {numberValue(policy.rpm)} 次上限。</p>
    <p>通常在 Grok 之前尝试。已核验归属的工具回传优先交给原会话，额度耗尽时直接跳过。{policy.review_trigger === "keyword_hit"
      ? "先查内容关键词。未命中时直接通过规则检查，命中才调用审核模型，已复核通过的结果会复用。词库不可用、审核关闭、拒绝、超时、出错或超限时跳过。"
      : "内容审核明确通过才可转发，未审核、拒绝、超时、出错或超限时跳过。"}{policy.content_only ? "节点仅做内容审核，不使用 Thinking Guard 判定。" : ""}全局阻断仍然生效。</p>
  </section>;
}

function Editor({ item, data, onBack }: { item: JsonObject; data: JsonObject; onBack: () => void }) {
  const policy = asObject(data.liftgate);
  const inventory = inventoryOf(data);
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
      <span>审核拒绝后转发 · {item.moderation_fallback_enabled
        ? item.moderation_enabled ? "已开启" : "已开启 · 仅已有判定" : "已关闭"}</span>
      <a href={"/console/usage?review_routes=true&source=all&provider=kiro&key=" + encodeURIComponent(text(item.id))} target="_blank" rel="noreferrer">审核分流记录 ↗</a>
      <a href="/console/policy/review-pool">审核池</a>
      <a href="/console/system/runtime">全局审核配置</a>
      <a href={"/console/usage?provider=kiro&key=" + encodeURIComponent(text(item.id))} target="_blank" rel="noreferrer">此密钥的请求追踪 ↗</a>
    </div>
    <div className="ops-split" inert={busy}>
      <KiroFallbackEditor value={draft} guardEnabled={guard} guardSavedEnabled={guard}
        protectedRoute={!!policy.enabled && !!item.moderation_enabled}
        onChange={value => { setDraft(value); setNotice(""); setError(""); }} />
      <div className="route-tools">
        <section className="ops-card">
          <h2>内容审核拒绝后</h2>
          {!item.moderation_enabled && <p>入口审核关闭，仍会检查已有的封禁。</p>}
          <p>{!item.moderation_fallback_enabled ? "此 Key 不转发被拒绝的请求。"
            : draft.graph ? "按请求模型匹配，只交给明确允许接收的节点。"
            : listAt(draft, "targets").some(t => t.provider_type === "cursor" && /^(?:grok:)?grok(?:[-.][^:/]+)?$/i.test(text(t.model)))
              ? "本次拒绝或沿用已确认判定时，跳过 Kiro 与 Liftgate Claude，只尝试已有的 Grok Build。"
              : "当前顺序链没有 Grok Build，拒绝后就地停止。"}</p>
          <p className="console-muted">人工封禁、全局阻断和审核故障均不会转发。Key 与接收节点的限额继续生效。</p>
        </section>
        <ProtectedRoute policy={policy} inventory={inventory} />
        <Preview value={draft} inventory={inventory} protectedRoute={!!policy.enabled && !!item.moderation_enabled} />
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
  const [data, setData] = useState<JsonObject>({});
  const policy = asObject(data.liftgate);
  const inventory = inventoryOf(data);
  const [unavailable, setUnavailable] = useState(false);
  useEffect(() => {
    const controller = new AbortController();
    void gatewayApi.request<JsonObject>("/admin/llm-gateway/fallback-services", { signal: controller.signal })
      .then(result => { if (!controller.signal.aborted) setData(result); })
      .catch(() => { if (!controller.signal.aborted) setUnavailable(true); });
    return () => controller.abort();
  }, []);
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
  if (selected) return <Editor item={selected} data={data} onBack={() => { setSelected(null); void load(); }} />;
  const keys = listAt(page, "keys");
  return <div className="console-page">
    <PageHeader eyebrow="ROUTING" title="Fallback 链" description="选择 Kiro 密钥，检查审核依赖、预演模型匹配或编辑推理路由。"
      actions={inventory && <a href="/console/policy/model-mappings">管理系列映射 ↗</a>}/>
    {unavailable && <p role="status">暂时无法读取受保护节点的策略，以下仅展示密钥配置。</p>}
    <ProtectedRoute policy={policy} inventory={inventory} />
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
            <span>{[graph?.start_from_graph ? "API" : "Kiro", ...withLiftgate(steps, !!policy?.enabled && !!key.moderation_enabled && !graph), ...(config.sol_pool_fallback ? ["gpt-5.6-sol"] : [])].join(" → ")}</span>
            <Pill tone={key.kiro_thinking_guard_enabled ? "info" : "neutral"}>{key.kiro_thinking_guard_enabled ? "Guard 已开" : "Guard 已关"}</Pill>
            <span>{graph ? "路由图" : "顺序配置"} →</span>
          </button>;
        })}
        <Pager limit={limit} offset={offset} total={numberValue(page.total)} onChange={setOffset} />
      </>}
    </section>
  </div>;
}
