import { catalogSources } from "./usage-chain";
import "./usage-catalog.css";

/** One snapshot per selection, never a count of wire requests. */
export function UsageCatalog({ value, title = "模型目录" }: { value: unknown; title?: string }) {
  const snapshot = catalogSources(value);
  if (!snapshot) return null;
  const { candidates, segments, ready, known, due } = snapshot;
  return <section className="usage-catalog" aria-label="模型目录来源">
    <header><strong>{title}</strong><span>已知 <b>{known} / {candidates}</b></span>
      <span>可复用参数 <b>{ready}</b></span>
      {due > 0 && <span>待更新 <b>{due}</b></span>}</header>
    <div className="usage-catalog-meter" aria-hidden="true">
      {segments.filter(s => s.count > 0).map(s => <i data-tier={s.code} key={s.code} style={{flexGrow:s.count}} />)}
    </div>
    <div className="usage-catalog-labels">{segments.filter(s => s.count || s.code !== "skip").map(s =>
      <span key={s.code}><i data-tier={s.code} />{s.name} <b>{s.count}</b></span>)}</div>
    <small>按选路时的账号统计。{known > ready ? "旧目录保留候选资格，选中后再核验。" : ""}目录命中与提示词缓存分开计算。</small>
  </section>;
}
