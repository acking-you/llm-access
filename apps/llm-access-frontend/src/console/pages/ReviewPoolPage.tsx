import { useEffect, useRef, useState } from "react";
import { ArrowDown, ArrowUp, ArrowUpRight, ListChecks, Plus, Save, X } from "lucide-react";
import { ErrorNotice, InlineNotice, LoadingBlock, PageHeader, Panel, Pill, StatStrip } from "../components";
import { gatewayApi } from "../gateway-api";
import { formatCredit, formatDuration, text } from "../model";
import { evidence, memberLabels, modelError, moveModel, sampleCases, type PoolView, type ReviewSample, type SampleResponse } from "../review-pool";
import "./review-pool.css";

type Activity = "read" | "scan" | "save" | "sample" | null;
const snapshot = (view: PoolView) => JSON.stringify([view.enabled, view.policy.models, view.reviewer_id]);
const sourceLabels = { live: "已核验", valkey: "Valkey 恢复", postgres: "PostgreSQL 恢复" };

function catalogAge(seconds: number) {
  if (seconds < 60) return seconds + " 秒前";
  if (seconds < 3600) return Math.floor(seconds / 60) + " 分钟前";
  if (seconds < 86400) return Math.floor(seconds / 3600) + " 小时前";
  return Math.floor(seconds / 86400) + " 天前";
}

function Membership({ view }: { view: PoolView }) {
  const s = view.summary;
  const [query, setQuery] = useState("");
  const [tab, setTab] = useState("eligible");
  const [limit, setLimit] = useState(12);
  const filtered = view.accounts.filter(row => (
    tab === "all" || row.state === tab || (tab === "other" && !["unknown", "eligible", "has_claude"].includes(row.state))
  ) && [row.account_name, ...row.models].some(item => item.toLowerCase().includes(query.trim().toLowerCase())));
  const segments = [
    ["eligible", "已入池", s.eligible],
    ["has_claude", "保有 Claude", s.has_claude],
    ["unknown", "待核验", s.unknown],
    ["other", "其余", s.no_credit + s.no_model + s.restricted],
  ] as const;
  return <Panel title="账号分布" meta={s.candidates + " 个候选身份"} className="rp-members">
    {!!s.credit_skipped_count && <p className="subtle">选池前已跳过 {s.credit_skipped_count} 个余额不足或未确认的账号，未向它们请求模型。</p>}
    <div className="rp-track" aria-hidden="true">
      {segments.map(([key,,count]) => count ? <span key={key} className={key} style={{ flex: count }} /> : null)}
    </div>
    <div className="rp-filters">
      {[...segments, ["all", "全部", s.candidates] as const].map(([key, name, count]) =>
        <button className="ghost" aria-pressed={tab === key} key={key} onClick={() => { setTab(key); setLimit(12); }}>
          {key !== "all" && <i className={key} />}{name} <b>{count}</b>
        </button>)}
      <input type="search" placeholder="搜索账号或模型" aria-label="搜索账号或模型" value={query} onChange={e => { setQuery(e.target.value); setLimit(12); }} />
    </div>
    {filtered.length > 0 ? <div className="rp-scroll">
      <table><thead><tr><th>账号</th><th>状态</th><th>剩余积分</th><th>首选模型</th><th>候选数</th><th>目录更新</th></tr></thead>
        <tbody>{filtered.slice(0, limit).map(row => <tr key={row.account_name}>
          <td><code>{row.account_name}</code></td>
          <td><Pill tone={row.blocked_by ? "warning" : row.state === "eligible" ? "success" : "neutral"}>{memberLabels[row.blocked_by || row.state] ?? row.state}</Pill></td>
          <td data-label="剩余积分">{row.remaining === null ? "—" : formatCredit(row.remaining)}</td>
          <td data-label="首选模型"><code>{row.models[0] ?? "—"}</code></td>
          <td data-label="候选数">{row.models.length > 0 ? <details><summary>{row.models.length} 个</summary><small>{row.models.join(" · ")}</small></details> : "—"}</td>
          <td data-label="目录更新">{row.catalog_age_seconds == null ? "—" : catalogAge(row.catalog_age_seconds)}
            {row.catalog_source && <small>{sourceLabels[row.catalog_source]}{row.refresh_due ? " · 待更新" : row.runtime_ready === false ? " · 选中后核验" : row.runtime_ready && " · 可复用"}</small>}</td>
        </tr>)}</tbody>
      </table>
    </div> : <p className="rp-empty">当前条件下没有账号。可核验目录或切换筛选条件。</p>}
    <div className="rp-foot"><span>显示 {Math.min(limit, filtered.length)} / {filtered.length}
      {s.restored != null && <> · Valkey 恢复 {s.from_valkey ?? 0} · PostgreSQL 恢复 {s.from_postgres ?? 0}
        {s.runtime_ready != null && <> · 可复用 {s.runtime_ready} 份</>} · 待更新 {s.refresh_due ?? 0} 份，保留原有候选资格</>}</span>
      {limit < filtered.length && <button className="ghost" onClick={() => setLimit(limit + 24)}>加载更多</button>}</div>
  </Panel>;
}

function Ranking({ view, models, change, locked }: { locked: boolean; view: PoolView; models: string[]; change: (models: string[]) => void }) {
  const [extra, setExtra] = useState("");
  const [open, setOpen] = useState(false);
  const issue = modelError([...models, extra.trim()]);
  const byModel = view.summary.by_model;
  const selected = view.summary.selected_model;
  const displayed = open ? models : models.slice(0, 4);
  return <Panel title="模型优先级" meta="从上到下选择" className="rp-ranking"
    actions={<button className="ghost" disabled={locked} onClick={() => change(view.defaults.models)}>恢复推荐顺序</button>}>
    <div className="rp-scroll">
      <table><thead><tr><th>顺位与模型</th><th>发布日期</th><th>参数量 <small>总量 / 激活</small></th><th>AA 综合分</th><th>可用账号</th><th>调整</th></tr></thead>
        <tbody>{displayed.map((id, i) => {
          const item = evidence[id];
          return <tr key={id} className={id === selected ? "rp-current" : ""}>
            <td><span className="rp-ordinal">{i + 1}</span><code>{id}</code>{id === selected && <i className="rp-live-dot" title="当前可用首选" />}</td>
            <td data-label="发布">{item ? <a href={item.source} target="_blank" rel="noreferrer">{item.date}</a> : "—"}</td>
            <td data-label="总量 / 激活">{item?.parameters ?? "—"}</td>
            <td data-label="AA 综合分">{item?.score ? <a className="rp-score" href={item.assessment} title={item.edition} target="_blank" rel="noreferrer">{item.score} <ArrowUpRight size={12} /></a> : "—"}</td>
            <td data-label="可用账号">{view.policy.models.includes(id) ? (byModel[id] ?? 0) : "保存后核对"}</td>
            <td><div className="rp-sort">
              <button className="ghost" aria-label={"上移 " + id} disabled={locked || i === 0} onClick={() => change(moveModel(models, i, -1))}><ArrowUp size={14} /></button>
              <button className="ghost" aria-label={"下移 " + id} disabled={locked || i === models.length - 1} onClick={() => { setOpen(true); change(moveModel(models, i, 1)); }}><ArrowDown size={14} /></button>
              <button className="ghost" aria-label={"移除 " + id} disabled={locked || models.length === 1} onClick={() => change(models.filter(m => m !== id))}><X size={14} /></button>
            </div></td>
          </tr>;
        })}</tbody>
      </table>
    </div>
    <div className="rp-foot">
      <button className="ghost" onClick={() => setOpen(!open)} aria-expanded={open}>{open ? "收起" : "查看全部 " + models.length + " 款并添加模型"}</button>
      <details><summary>排序依据</summary><p>优先看同批次 Artificial Analysis 综合评测，结合发布时间、公开参数规模和本池实测调整。不同版本的分数仅作参考，综合分不能代表审核准确率。GPT‑5.6 采用最高推理档成绩，Kiro 实际参数由上游决定。点击日期或分数可查看来源。</p></details>
    </div>
    {open && <form className="rp-add" onSubmit={event => { event.preventDefault(); if (!issue) { change([...models, extra.trim()]); setExtra(""); } }}>
      <input disabled={locked} aria-label="添加模型 ID" placeholder="输入具体模型 ID" maxLength={128} value={extra} onChange={event => setExtra(event.target.value)} />
      <button disabled={locked || !!issue} type="submit"><Plus size={14} />添加</button>
      {extra && issue && <small>{issue}</small>}
    </form>}
  </Panel>;
}

export default function ReviewPoolPage() {
  const [view, setView] = useState<PoolView | null>(null);
  const [models, setModels] = useState<string[]>([]);
  const [enabled, setEnabled] = useState(false);
  const [busy, setBusy] = useState<Activity>("read");
  const [note, setNote] = useState("");
  const [error, setError] = useState("");
  const [kind, setKind] = useState<ReviewSample>("thinking_guard");
  const [result, setResult] = useState<SampleResponse | null>(null);
  const controller = useRef<AbortController | null>(null);
  const dirty = !!view && (enabled !== view.enabled || (enabled && JSON.stringify(models) !== JSON.stringify(view.policy.models)));
  const invalid = modelError(models);
  const action = async (activity: Exclude<Activity, null>) => {
    controller.current?.abort();
    const active = new AbortController();
    controller.current = active;
    const { signal } = active;
    setBusy(activity); setNote(""); setError("");
    try {
      if (activity === "sample") {
        setResult(null);
        const run = await gatewayApi.reviewSample(kind);
        if (!signal.aborted) setResult(run);
        return;
      }
      if (activity === "save" && view) {
        const saved = await gatewayApi.saveReviewPool(view, enabled, models);
        if (saved.reviewer_id !== view.reviewer_id || JSON.stringify(saved.policy?.models ?? null) !== JSON.stringify(enabled ? models : null)) {
          throw Error("审核池配置回读不一致，请刷新后核对。");
        }
      }
      let offset: number | undefined = activity === "scan" ? 0 : undefined;
      let checked = 0;
      for (;;) {
        const data: PoolView = await gatewayApi.reviewPool(signal, offset);
        if (signal.aborted) return;
        if (view && activity === "scan" && snapshot(view) !== snapshot(data)) throw Error("审核设置已变动，请重新读取。");
        if (activity === "save" && (data.enabled !== enabled || (enabled && JSON.stringify(data.policy.models) !== JSON.stringify(models)))) {
          throw Error("配置已写入，运行时缓存尚未同步，请稍后刷新核对。");
        }
        checked += data.checked;
        setView(data); setEnabled(data.enabled); setModels(data.policy.models);
        if (activity !== "scan" || data.next_offset === null) break;
        if (data.next_offset <= (offset ?? 0) || data.next_offset > 4096) throw Error("账号列表分页异常");
        offset = data.next_offset;
        setNote("已处理 " + offset + " / " + data.summary.candidates + " 个身份");
      }
      if (activity === "save") setNote("审核池设置已保存并完成回读。");
      if (activity === "scan") setNote("本轮核验 " + checked + " 份目录。有效缓存已复用，余额不足和繁忙账号已跳过。");
    } catch (cause) {
      if (!signal.aborted) setError(String(cause));
    } finally {
      if (!signal.aborted) setBusy(null);
    }
  };
  useEffect(() => { void action("read"); return () => controller.current?.abort(); }, []);
  useEffect(() => {
    if (!dirty) return;
    const leave = (event: Event) => { if (busy || !window.confirm("放弃审核池修改？")) event.preventDefault(); };
    const unload = (event: BeforeUnloadEvent) => { event.preventDefault(); event.returnValue = ""; };
    window.addEventListener("console-navigate", leave);
    window.addEventListener("beforeunload", unload);
    return () => { window.removeEventListener("console-navigate", leave); window.removeEventListener("beforeunload", unload); };
  }, [dirty, busy]);
  const s = view?.summary;
  const test = sampleCases[kind];
  return <div className="console-page rp-page">
    <PageHeader eyebrow="KIRO · REVIEW" title="审核池" description="将有积分、目录中没有 Claude 的账号用于内容审核与 Thinking Guard。"
      actions={<>
        <a href="/console/kiro/claude-access">全量账号看板</a>
        {busy === "scan" ? <button onClick={() => { controller.current?.abort(); setBusy(null); setNote("已停止后续核验。"); }}>停止核验</button> :
          <button disabled={!!busy || dirty || !view} onClick={() => void action("scan")}><ListChecks size={15} />核验目录</button>}
        <button disabled={!!busy || dirty} onClick={() => void action("read")}>刷新</button>
        <button className="primary" disabled={!!busy || !dirty || !!invalid} onClick={() => void action("save")}><Save size={15} />{busy === "save" ? "保存中…" : "保存设置"}</button>
      </>} />
    {error && <ErrorNotice error={error} />}
    {note && <div role="status"><InlineNotice>{note}</InlineNotice></div>}
    {!view && busy && <LoadingBlock label="正在读取审核池" />}
    {!view && !busy && <a href="/console/system/runtime">检查共享审核 Key 配置</a>}
    {view && s && <>
      <StatStrip items={[
        { label: "可用账号", value: s.ready, hint: "已入池 " + s.eligible + " · 繁忙 " + s.busy, tone: s.ready ? "success" : "warning" },
        { label: "当前首选模型", value: s.selected_model ?? "待核验", hint: s.selected_candidates + " 个账号可用" },
        { label: "保有 Claude", value: s.has_claude, hint: "继续用于原有业务" },
        { label: "待核验", value: s.unknown, hint: "尚无完整目录" },
      ]} />
      <div className="rp-flow">
        <div className="rp-head"><label><input type="checkbox" checked={enabled} disabled={!!busy} onChange={e => setEnabled(e.target.checked)} />优先使用审核池</label>
          <Pill tone={dirty ? "warning" : view.enabled ? "success" : "neutral"}>{dirty ? "待保存" : view.enabled ? "已启用" : "未启用"}</Pill>
          <a href="/console/system/runtime">共享审核 Key ↗</a></div>
        <p>内容审核和 Thinking Guard 共用本池。新池不可用时，内容审核交给 Kiro 分类器，Guard 回到原有审核链。审核无法完成时拦截请求。</p>
        <div className="rp-foot"><span>按账号使用各自代理，共用 RPM 与并发限制。核验目录不会调用生成模型。</span>
          <a href="/console/policy/fallback">配置节点回退 ↗</a></div>
      </div>
      {invalid && <ErrorNotice error={invalid} />}
      <Ranking locked={!!busy || !enabled} view={view} models={models} change={setModels} />
      <Membership view={view} />
      <Panel title="单次审核验证" meta="使用固定样例，不转发业务请求">
        <div className="rp-sample">
          <select aria-label="审核样例" disabled={!!busy} value={kind} onChange={event => { setKind(event.target.value as ReviewSample); setResult(null); }}>
            {Object.entries(sampleCases).map(([value, item]) => <option key={value} value={value}>{item.label}</option>)}
          </select>
          <span>{test.prompt}<small>预期 {test.expected} · 最多调用一次模型，不重试，不进入原审核链。会消耗积分。</small></span>
          <button disabled={!!busy || dirty || !s.ready} onClick={() => void action("sample")}>{busy === "sample" ? "判定中…" : "运行一次"}</button>
        </div>
        {result && <div role="status" className="rp-head">
          <Pill tone={result.completed && result.review_outcome === test.expected ? "success" : "warning"}>{result.review_outcome || text(result.review_pool.fallback_reason, "未完成")}</Pill>
          <code>{text(result.review_pool.model)}</code><span>{formatDuration(result.review_pool.latency_ms)}</span>
          {result.usage_event_id && <a href={"/console/usage?usage_id=" + encodeURIComponent(result.usage_event_id)}>查看 Usage ↗</a>}
        </div>}
      </Panel>
    </>}
  </div>;
}
