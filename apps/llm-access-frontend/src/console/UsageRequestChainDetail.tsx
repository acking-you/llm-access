import { useEffect, useState } from "react";
import { gatewayApi } from "./gateway-api";
import { CopyValue, KeyValueGrid, Pill } from "./components";
import { asObject, text, type JsonObject } from "./model";
import { requestChainIds, requestChainOutcome, requestChainRole, usageDiagnostics } from "./usage-chain";

export function UsageRequestChainDetail({ chain, event, onOpenEvent }: {
  chain: JsonObject; event: JsonObject; onOpenEvent: (id: string) => void;
}) {
  const [rows, setRows] = useState<JsonObject[]>([event]);
  const [loading, setLoading] = useState(false);
  const [missing, setMissing] = useState(false);
  const [revision, setRevision] = useState(0);
  const eventId = text(event.id, "");
  const ids = requestChainIds(chain);
  const signature = ids.join("|");
  useEffect(() => {
    let active = true;
    setLoading(true);
    setRows([event]);
    const others = ids.filter(id => id !== eventId);
    void Promise.allSettled(others.map((id) => gatewayApi.usageDetail(undefined, id))).then((results) => {
      if (!active) return;
      const found = new Map<string, JsonObject>([[eventId, event]]);
      results.forEach((result, index) => { if (result.status === "fulfilled") found.set(others[index], { ...result.value, id: others[index] }); });
      setRows(ids.flatMap(id => found.has(id) ? [found.get(id)!] : []));
      setMissing(!found.has(text(chain.request_usage_event_id, "")));
    }).finally(() => { if (active) setLoading(false); });
    return () => { active = false; };
  }, [signature, event, revision]);
  const owner = text(chain.request_usage_event_id, "");
  const previous = text(chain.previous_usage_event_id, "");
  const outcome = requestChainOutcome(rows);
  return <section className="console-usage-section" aria-label="完整请求与 fallback 链">
    <div className="console-fallback-heading"><h3>整条请求结果与 fallback 链</h3><button disabled={loading} onClick={() => setRevision(value => value + 1)}>{loading ? "正在读取链路…" : "刷新链路"}</button></div>
    <div className="console-chain-outcome" role="status">
      <Pill tone={loading ? "info" : outcome.tone}>{loading ? "正在确认整条请求结果" : outcome.label}</Pill>
      {!loading ? <p>{outcome.description}</p> : null}
      {!loading && outcome.eventId && outcome.eventId !== eventId ? <button onClick={() => onOpenEvent(outcome.eventId!)}>查看最终结果 Usage</button> : null}
    </div>
    <p className="console-muted">每条 Usage 记录一次尝试，主链 HTTP 503 不代表最终失败。完整请求只保存在首条记录；未执行或尚未同步的记录不会被当作失败。</p>
    <KeyValueGrid items={[{ label: "请求链 ID", value: text(chain.chain_id) }, { label: "完整请求 Usage ID", value: owner }]} />
    <div className="console-fallback-event-links">
      {owner && owner !== eventId ? <button onClick={() => onOpenEvent(owner)}>查看唯一完整请求</button> : <Pill tone="info">原始请求记录</Pill>}
      {previous ? <button onClick={() => onOpenEvent(previous)}>查看上一次尝试</button> : null}
    </div>
    {missing ? <p className="console-muted">首条记录暂不可读取，可能尚未同步或已过保留期；完整请求 Usage ID 已保留。</p> : null}
    <ol className="console-fallback-route-list">
      {rows.map((row, index) => {
        const diagnostics = usageDiagnostics(row);
        const trace = asObject(asObject(diagnostics.moderation_fallback).trace);
        const providerId = text(trace.cursor_usage_event_id, "");
        return <li key={text(row.id)} className="console-fallback-route-step">
          <div className="console-fallback-route-marker">{index + 1}</div>
          <div className="console-fallback-route-body">
            <strong>{requestChainRole(row)} · {text(row.mapped_model, text(row.model))} · 本次 HTTP {text(row.status_code)}</strong>
            <p>{text(row.error_message, "")}</p>
            <CopyValue value={row.id} label="Usage ID" />
            <button onClick={() => onOpenEvent(text(row.id))}>查看此次 Usage</button>
            {providerId ? <button onClick={() => onOpenEvent(providerId)}>查看实际 Provider 调用</button> : null}
          </div>
        </li>;
      })}
    </ol>
  </section>;
}
