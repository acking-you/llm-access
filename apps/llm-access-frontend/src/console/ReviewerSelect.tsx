import { useEffect, useState } from "react";
import { gatewayApi } from "./gateway-api";
import "./reviewer-select.css";

type Page = Awaited<ReturnType<typeof gatewayApi.reviewKeys>>;

export function ReviewerSelect({ id, provider, value, onChange }: {
  id: string;
  provider: "kiro" | "opencode";
  value: string;
  onChange: (id: string) => void;
}) {
  const [search, setSearch] = useState("");
  const [offsets, setOffsets] = useState([0]);
  const [retry, setRetry] = useState(0);
  const [page, setPage] = useState<Page | null>(null);
  const [failed, setFailed] = useState(false);
  const offset = offsets[offsets.length - 1];
  const label = provider === "kiro" ? "Kiro" : "OpenCode";

  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;
    setFailed(false);
    setPage(null);
    const timer = window.setTimeout(() => {
      gatewayApi.reviewKeys(signal, { provider, id: value, q: search.trim(), offset })
        .then(data => { if (!signal.aborted) setPage(data); })
        .catch(() => { if (!signal.aborted) setFailed(true); });
    }, search ? 200 : 0);
    return () => {
      window.clearTimeout(timer);
      controller.abort();
    };
  }, [provider, value, search, offset, retry]);

  const current = page?.selected;
  const next = page?.next_offset;
  const unavailable = page && value && !current;
  const hint = `${id}-status`;
  return <div className="reviewer-select">
    <select id={id} value={value} aria-describedby={hint} disabled={!page}
      onChange={event => onChange(event.target.value)}>
      <option value="">{provider === "kiro" ? "不指定共享审核 Key" : "直接使用 Kiro 审核"}</option>
      {value && <option value={value}>{current
        ? `${current.name} · ${current.id}${current.id !== value ? "（历史关联）" : ""}`
        : `${value}${unavailable ? "（不可用）" : ""}`}</option>}
      {page?.choices.filter(key => key.id !== value).map(key =>
        <option key={key.id} value={key.id}>{key.name} · {key.id}</option>)}
    </select>
    <div className="reviewer-search">
      <input type="search" aria-label={`查找 ${label} 审核 Key`} placeholder="按名称或 ID 查找" value={search}
        onChange={event => { setSearch(event.target.value); setOffsets([0]); }} />
      {offsets.length > 1 && <button type="button" className="ghost"
        onClick={() => setOffsets(offsets.slice(0, -1))}>上一页</button>}
      {next != null && next > offset && <button type="button" className="ghost"
        onClick={() => setOffsets([...offsets, next])}>下一页</button>}
    </div>
    <small id={hint} role="status">
      {failed ? <>暂时无法读取候选项。<button className="ghost" type="button"
        onClick={() => setRetry(retry + 1)}>重试</button></>
        : !page ? "正在读取可用 Key…"
        : unavailable ? "原 Key 已删除或不符合审核条件，请重新选择。"
        : !page.choices.length ? "本页没有符合条件的私有 Key。"
        : `本页有 ${page.choices.length} 个符合条件的私有 Key。`}
    </small>
  </div>;
}
