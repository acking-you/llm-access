import { useMemo, useState } from "react";
import type { JsonObject } from "./model";
import { catalogFilters, matchesTool, readToolCatalog } from "./usage-tool-catalog";
import "./UsageToolCatalog.css";

export function UsageToolCatalog({ diagnostics, detail, count }: {
  diagnostics: JsonObject; detail: JsonObject; count: number;
}) {
  const [expanded, setExpanded] = useState(false);
  const [filter, setFilter] = useState("all");
  const [query, setQuery] = useState("");
  const catalog = useMemo(() => readToolCatalog(diagnostics, detail, expanded), [diagnostics, detail, expanded]);
  if (!count && !catalog) return null;
  const rows = catalog?.rows ?? [];
  const missing = rows.filter(item => item.nonNative).length;
  const invalid = rows.filter(item => item.action === "invalid").length;
  const visible = expanded ? rows.filter(item => matchesTool(item,filter,query)) : [];
  return <details className="usage-original-tools" aria-label="原始工具清单" onToggle={e => setExpanded(e.currentTarget.open)}>
    <summary>原始工具清单 <b>{catalog?.total ?? count}</b>
      {missing > 0 && <span>无内置映射 {missing}</span>}
      {invalid > 0 && <strong>校验失败 {invalid}</strong>}
    </summary>
    {expanded && (!catalog ? <p>这条记录未保存工具清单，当前也没有可还原名称的客户端请求。已有的汇总数字仍可查看。</p> : <>
      {catalog.historical ? <p>从已留存的客户端请求还原名称。历史记录没有逐项转换回执。</p> :
        <p>按客户端声明顺序排列。{catalog.error ? "主池未采用这份目录，" + catalog.error + "。" :
          missing ? "无内置映射的工具按下方策略处理。MCP 调用由客户端授权执行。" :
          rows.every(r => r.action === "uncompiled") ? "本次未记录逐项转换结果。" : "转换结果不代表工具已执行。"}</p>}
      <div className="usage-tools-select">
        {!catalog.historical && catalogFilters.map(([key,label]) => {
          const amount = rows.filter(item => matchesTool(item,key,"")).length;
          return amount > 0 && <button type="button" key={key} aria-pressed={filter === key} onClick={() => setFilter(key)}>{label} {amount}</button>;
        })}
        <input type="search" value={query} aria-label="查找工具名" placeholder="查找原名或目标名" maxLength={512} onChange={e => setQuery(e.target.value)} />
      </div>
      <ol aria-label="逐项工具去向">{visible.map(item => <li key={item.position} data-action={item.action}>
        <span>{item.position}</span>
        <code>{item.name || "名称已隐藏"}</code>
        <span>{item.label}</span>
        <code>{item.target || item.reason}</code>
      </li>)}</ol>
      {!visible.length && <p>没有符合条件的工具。</p>}
      {catalog.total > rows.length && <p>清单达到记录上限，仅保留前 {rows.length} 项，共 {catalog.total} 项。</p>}
    </>)}
  </details>;
}
