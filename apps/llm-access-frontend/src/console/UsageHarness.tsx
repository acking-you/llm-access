import { ChevronDown, CircleHelp, Clock3, Fingerprint, ListFilter, Monitor, Plug, Search, Server, Wrench, X } from "lucide-react";
import { useState } from "react";
import { formatBytes, formatTime, type JsonObject } from "./model";
import { harnesses, harnessIds, harnessScope, readHarness, unknownSources, type HarnessInfo, type HarnessScope } from "./usage-harness";
import { UsageRewrite } from "./UsageRewrite";
import "./UsageHarness.css";

function HarnessMark({ info }: { info: HarnessInfo }) {
  if (info.mark) return <img alt="" width={16} height={16} src={`/harness/${info.mark}.svg`} />;
  const Icon = info.id === "unknown" ? CircleHelp : info.id === "internal" ? Server
    : info.id === "no_tools" ? Plug : Clock3;
  return <Icon aria-hidden size={15} />;
}

export function HarnessBadge({ info }: { info: HarnessInfo }) {
  const suffix = info.saved ? ` · 已精简 ${formatBytes(info.saved)}` : "";
  return (
    <span className="usage-harness-badge" data-harness={info.id} title={`${info.reason}${suffix}`}>
      <HarnessMark info={info} />
      <span>{info.label}</span>
    </span>
  );
}

export function UsageHarnessDetail({ diagnostics, detail, onScope }: {
  diagnostics: JsonObject;
  detail: JsonObject;
  onScope: (scope: HarnessScope) => void;
}) {
  const info = readHarness(diagnostics);
  return (
    <section className="usage-harness-detail" aria-label="客户端识别与提示词处理" data-harness={info.id}>
      <header><span>客户端</span><HarnessBadge info={info} />
        {info.tools > 0 && <span><Wrench size={13} aria-hidden />{info.tools} 个工具</span>}
      </header>
      <p>{info.reason}{info.id === "unknown" ? "，不套用客户端优化。" : ""}</p>
      {info.decision && <p className="harness-decision" data-blocked={info.decision.blocked}>
        <strong>{info.decision.label}</strong>　{info.decision.detail}
      </p>}
      {info.identities > 0 && <p>已清理 {info.identities} 处独立的客户端身份声明。</p>}
      {info.shape && <div className="harness-evidence harness-shape" aria-label="工具参数匹配" data-confirmed={info.shape.confirmed}>
        <span>{info.shape.confirmed ? "参数匹配" : "仅作候选"} <b>{info.shape.candidate}</b></span>
        <span title="只统计直接声明的客户端工具，排除 MCP、命名空间和内置服务工具">
          直接声明的工具命中 <b>{info.shape.matched} / {info.shape.considered}</b>
        </span>
        <span title="至少匹配三个参数的工具">强匹配 {info.shape.strong}</span>
        <span>其他客户端最多命中 {info.shape.next}</span>
      </div>}
      {info.signature && <div className="harness-fingerprint">
        <Fingerprint size={14} aria-hidden />工具指纹 <code>{info.signature}</code>
        {info.id === "unknown" && <button type="button" className="ghost"
          onClick={() => onScope(harnessScope("unknown", info.signature))}>
          <ListFilter size={14} aria-hidden />筛选同类请求
        </button>}
      </div>}
      <UsageRewrite info={info} detail={detail} />
    </section>
  );
}

type Props = {
  snapshot: JsonObject;
  applied: HarnessScope;
  pageUnknown: number;
  loading: boolean;
  onScope: (scope: HarnessScope) => void;
  onExample: (id: string) => void;
};

function SourceGroups({ snapshot, onScope, onExample }: Props) {
  const [expanded, setExpanded] = useState(false);
  const groups = unknownSources(snapshot);
  const matching = typeof snapshot.total === "number" ? snapshot.total : 0;
  const remaining = matching - groups.reduce((total, item) => total + item.requests, 0);
  if (!matching) return <p className="harness-empty">筛选范围内未发现未知客户端。</p>;
  if (!groups.length) return <p className="harness-empty">当前数据没有可用的来源汇总。</p>;
  return (
    <section className="harness-sources" aria-label="未知来源汇总">
      <header>
        <strong>未知来源</strong><span>{matching.toLocaleString()} 条请求 · 跨页汇总</span>
        <span>按工具组合归类，点击请求查看系统指令来源及拦截判定</span>
      </header>
      <ul>
        {groups.slice(0, expanded ? groups.length : 4).map(group => (
          <li key={group.signature || "unavailable"}>
            <div className="harness-group-name">
              <Fingerprint size={16} aria-hidden />
              {group.signature ? <code title={group.signature}>{group.signature.slice(0, 12)}</code> : <span>无可用指纹</span>}
            </div>
            <div className="harness-group-meta">
              <b>{group.requests.toLocaleString()} 次</b>
              {group.signature && <span>{group.tools} 个工具</span>}
              <span>最近 {formatTime(group.lastSeen)}</span>
            </div>
            <div className="harness-group-actions">
              {group.signature && <button className="ghost" type="button" onClick={() => onScope(harnessScope("unknown", group.signature))}>
                <ListFilter size={14} />筛选同类
              </button>}
              <button className="ghost" type="button" title={group.example} onClick={() => onExample(group.example)}>
                <Search size={14} />代表请求
              </button>
            </div>
          </li>
        ))}
      </ul>
      {(groups.length > 4 || remaining > 0) && <footer>
        {groups.length > 4 && <button type="button" className="ghost" aria-expanded={expanded} onClick={() => setExpanded(!expanded)}>
          {expanded ? "收起" : `查看全部 ${groups.length} 组`}<ChevronDown size={14} />
        </button>}
        {remaining > 0 && <span>另有 {remaining.toLocaleString()} 条请求未列入这 {groups.length} 组。缩小时间范围可查看更多来源。</span>}
      </footer>}
    </section>
  );
}

export function UsageHarnessBar(props: Props) {
  const { applied, pageUnknown, onScope, loading } = props;
  const unknown = applied.harness === "unknown";
  const allUnknown = unknown && !applied.signature;
  return (
    <div className="usage-harness-bar">
      <div className="usage-harness-controls">
        <label><Monitor size={16} aria-hidden />客户端
          <select aria-label="客户端 Harness" value={applied.harness}
            onChange={event => onScope(harnessScope(event.target.value))}>
            <option value="">全部客户端</option>
            {harnessIds.map(id => <option key={id} value={id}>{harnesses[id].label}</option>)}
          </select>
        </label>
        <button className="ghost harness-watch" type="button" aria-pressed={allUnknown}
          onClick={() => onScope(harnessScope(allUnknown ? "" : "unknown"))}>
          <CircleHelp size={15} aria-hidden />{applied.signature ? "返回未知来源" : "未知来源"}
          {!unknown && pageUnknown > 0 && !loading && <span>本页 {pageUnknown} 条</span>}
        </button>
        {applied.signature && <button type="button" className="ghost harness-selected" title={applied.signature}
          onClick={() => onScope(harnessScope("unknown"))} aria-label="取消指纹筛选">
          <Fingerprint size={15} /><code>{applied.signature.slice(0, 12)}</code><X size={14} />
        </button>}
        {!unknown && <span className="harness-note">按请求声明的工具识别</span>}
      </div>
      {allUnknown && !loading && <SourceGroups {...props} />}
    </div>
  );
}
