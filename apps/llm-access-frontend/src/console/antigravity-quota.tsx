import { Pill } from "./components";
import { formatTime, isObject, listAt, text, type JsonObject } from "./model";

export function antigravityRemaining(model: JsonObject): number | null {
  const value = isObject(model.quota) ? model.quota.remaining_fraction : undefined;
  return typeof value === "number" && Number.isFinite(value) && value >= 0 && value <= 1 ? value * 100 : null;
}

export function antigravityQuotaReset(model: JsonObject): string {
  const raw = isObject(model.quota) ? text(model.quota.reset_at, "") : "";
  const timestamp = Date.parse(raw);
  return Number.isFinite(timestamp) ? formatTime(timestamp) : "未报告";
}

export function AntigravityModelQuota({ model }: { model: JsonObject }) {
  const remaining = antigravityRemaining(model);
  return remaining === null ? <span>未报告</span> : <Pill tone={remaining === 0 ? "danger" : remaining < 20 ? "warning" : "success"}>{remaining.toFixed(2)}%</Pill>;
}

export function AntigravityQuotaSummary({ account }: { account: JsonObject }) {
  const models = listAt(account.upstream_snapshot, "models");
  const remaining = models.map(antigravityRemaining).filter((value): value is number => value !== null);
  if (remaining.length === 0) return <span className="muted">尚无额度快照</span>;
  const low = Math.min(...remaining);
  const high = Math.max(...remaining);
  return <details className="antigravity-quota-summary" onClick={(event) => event.stopPropagation()}>
    <summary><strong className="tabular">{low === high ? `${low.toFixed(2)}%` : `${low.toFixed(2)}–${high.toFixed(2)}%`}</strong><small>{remaining.length}/{models.length} 个模型已报告</small></summary>
    <div className="antigravity-quota-models">
      {models.map((model) => <div key={text(model.model_id)}><span className="mono small">{text(model.model_id)}</span><AntigravityModelQuota model={model} /><small>重置：{antigravityQuotaReset(model)}</small></div>)}
      <small>更新时间：{formatTime(account.upstream_snapshot_at_ms)}；各模型独立展示，不合计额度。</small>
      {account.upstream_snapshot_error ? <small>最近刷新失败，以上为上次成功快照。</small> : null}
    </div>
  </details>;
}
