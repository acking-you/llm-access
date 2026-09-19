import { useEffect, useState } from "react";
import { gatewayApi } from "./gateway-api";
import { KeyValueGrid, Pill } from "./components";
import { asObject, text, type JsonObject } from "./model";

/** The preallocated IDs bound discovery; absent IDs are unexecuted attempts. */
export function UsageRequestChainDetail({ chain, eventId, onOpenEvent }: {
  chain: JsonObject; eventId: string; onOpenEvent: (id: string) => void;
}) {
  const [rows, setRows] = useState<JsonObject[]>([]);
  const [loading, setLoading] = useState(false);
  const [missing, setMissing] = useState(false);
  const ids = Array.isArray(chain.attempt_usage_event_ids) ? chain.attempt_usage_event_ids.map((id) => text(id, "")).filter(Boolean).slice(0, 9) : [];
  const signature = ids.join("|");
  useEffect(() => {
    let active = true;
    setLoading(true);
    void Promise.allSettled(ids.map((id) => gatewayApi.usageDetail(undefined, id))).then((results) => {
      if (!active) return;
      setRows(results.flatMap((result, index) => result.status === "fulfilled" ? [{ ...result.value, id: ids[index] }] : []));
      setMissing(results[0]?.status === "rejected");
    }).finally(() => { if (active) setLoading(false); });
    return () => { active = false; };
  }, [signature]);
  const owner = text(chain.request_usage_event_id, "");
  const previous = text(chain.previous_usage_event_id, "");
  return <section className="console-usage-section" aria-label="完整请求与 fallback 链">
    <h3>完整请求与 fallback 链</h3>
    <p className="console-muted">完整请求仅保存在首条 Usage。其余记录通过 Usage ID 关联；下面只显示已读取到的尝试。未执行或尚未同步的记录不会被当作失败。</p>
    <KeyValueGrid items={[{ label: "请求链 ID", value: text(chain.chain_id) }, { label: "完整请求 Usage ID", value: owner }]} />
    <div className="console-fallback-event-links">
      {owner && owner !== eventId ? <button onClick={() => onOpenEvent(owner)}>查看唯一完整请求</button> : <Pill tone="info">原始请求记录</Pill>}
      {previous ? <button onClick={() => onOpenEvent(previous)}>查看上一次尝试</button> : null}
    </div>
    {loading ? <p role="status">正在读取完整链条…</p> : null}
    {missing ? <p className="console-muted">首条记录暂不可读取，可能尚未同步或已过保留期；完整请求 Usage ID 已保留。</p> : null}
    <ol className="console-fallback-route-list">
      {rows.map((row, index) => {
        let diagnostics: JsonObject = {};
        try { diagnostics = typeof row.routing_diagnostics_json === "string" ? asObject(JSON.parse(row.routing_diagnostics_json)) : asObject(row.routing_diagnostics_json); } catch { /* malformed historical diagnostics */ }
        const trace = asObject(asObject(diagnostics.moderation_fallback).trace);
        const providerId = text(trace.cursor_usage_event_id, "");
        return <li key={text(row.id)} className="console-fallback-route-step">
          <div className="console-fallback-route-marker">{index + 1}</div>
          <div className="console-fallback-route-body">
            <strong>{index === 0 && !trace.source_usage_event_id ? "Codex 主链路" : "独立模型链"} · {text(row.mapped_model, text(row.model))} · HTTP {text(row.status_code)}</strong>
            <p>{text(row.error_message, "")}</p>
            <div className="mono">{text(row.id)}</div>
            <button onClick={() => onOpenEvent(text(row.id))}>查看此次 Usage</button>
            {providerId ? <button onClick={() => onOpenEvent(providerId)}>查看实际 Provider 调用</button> : null}
          </div>
        </li>;
      })}
    </ol>
  </section>;
}
