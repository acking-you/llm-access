import { Drawer, ErrorNotice } from "./components";
import { asObject, numberValue, text, type JsonObject } from "./model";

export function TurnStateProxyEditor({ group, proxies, pending, error, onChange, onClose, onSubmit }: {
  group: JsonObject | null; proxies: JsonObject[]; pending: boolean; error: string | null;
  onChange: (group: JsonObject) => void; onClose: () => void; onSubmit: () => void;
}) {
  const value = group ?? {};
  const ids = Array.isArray(value.proxy_config_ids) ? value.proxy_config_ids.map((id) => text(id)) : [];
  const weights = asObject(value.proxy_weights);
  const weight = (id: string) => numberValue(weights[id], 1);
  const rows = [...proxies, ...ids.filter((id) => !proxies.some((proxy) => proxy.id === id)).map((id) => ({ id, name: id, status: "missing" }))];
  const total = rows.reduce((sum, row) => sum + (ids.includes(text(row.id)) && row.status === "active" ? weight(text(row.id)) : 0), 0);
  return <Drawer open={group !== null} title="采集代理组与权重" description="每次按可用成员的权重随机抽取，允许连续抽中同一代理。默认权重为 1；0 表示不参与。停用和失效代理不参与概率计算。" onClose={onClose}
    footer={<><button className="ghost" disabled={pending} onClick={onClose}>取消</button><button className="primary" type="submit" form="turn-state-proxy-group" disabled={pending}>保存</button></>}>
    <form id="turn-state-proxy-group" className="console-typed-action" onSubmit={(event) => { event.preventDefault(); onSubmit(); }}>
      <label>组名称<input aria-label="组名称" required maxLength={256} value={text(value.name, "")} onChange={(event) => onChange({ ...value, name: event.target.value })} /></label>
      <label><input type="checkbox" checked={value.enabled === true} onChange={(event) => onChange({ ...value, enabled: event.target.checked })} />启用代理组</label>
      {rows.map((row) => {
        const id = text(row.id); const selected = ids.includes(id); const available = row.status === "active";
        return <div key={id} style={{ display: "flex", gap: 12, flexWrap: "wrap", alignItems: "center", padding: "8px 0" }}>
          <label style={{ flex: "1 1 180px" }}><input type="checkbox" checked={selected} onChange={(event) => {
            const nextWeights = { ...weights };
            if (!event.target.checked) delete nextWeights[id];
            onChange({ ...value, proxy_config_ids: event.target.checked ? [...ids, id] : ids.filter((item) => item !== id), proxy_weights: nextWeights });
          }} />{text(row.name)}{available ? "" : " · 不可用"}</label>
          <label>权重 <input aria-label={`${text(row.name)} 权重`} type="number" min={0} max={10000} step={1} required disabled={!selected} style={{ width: 85 }} value={weight(id)} onChange={(event) => onChange({ ...value, proxy_weights: { ...weights, [id]: Number(event.target.value) } })} /></label>
          <span className="muted small" style={{ width: 70 }}>{selected && available && total > 0 ? `${(100 * weight(id) / total).toFixed(1)}%` : "0%"}</span>
        </div>;
      })}
      {!rows.length ? <p className="muted">请先添加系统代理。</p> : null}
      {error ? <ErrorNotice error={error} /> : null}
    </form>
  </Drawer>;
}
