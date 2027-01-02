import { ArrowLeftRight, ChevronDown, CircleHelp, Clock3, Fingerprint, ListFilter, Monitor, Plug, Search, Server, Wrench, X } from "lucide-react";
import { useMemo, useState } from "react";
import { formatBytes, formatTime, type JsonObject } from "./model";
import { harnesses, harnessIds, harnessScope, pageToolMappings, readHarness, unknownSources, type HarnessInfo, type HarnessScope } from "./usage-harness";
import { UsageRewrite } from "./UsageRewrite";
import { UsageToolCatalog } from "./UsageToolCatalog";
import "./UsageHarness.css";

function HarnessMark({ info }: { info: HarnessInfo }) {
  if (info.mark) return <img alt="" width={16} height={16} src={`/harness/${info.mark}.svg`} />;
  const Icon = info.compatible ? ArrowLeftRight : info.id === "unknown" ? CircleHelp : info.id === "internal" ? Server
    : info.id === "no_tools" ? Plug : Clock3;
  return <Icon aria-hidden size={15} />;
}

export function HarnessBadge({ info }: { info: HarnessInfo }) {
  const suffix = info.compatible ? ` · ${info.decision?.label}` : info.saved ? ` · 已精简 ${formatBytes(info.saved)}` : "";
  return (
    <span className="usage-harness-badge" data-harness={info.id} title={`${info.reason}${suffix}`}>
      <HarnessMark info={info} />
      <span>{info.label}</span>
    </span>
  );
}

function ToolBindings({ info }: { info: HarnessInfo }) {
  const plan = info.native;
  if (!plan) return null;
  return (
    <section className="harness-tools" aria-label="Kiro 工具映射">
      <div className="harness-tools-title">
        <strong>{plan.claude ? "Claude 主池工具映射" : "Kiro 工具映射"}</strong>
        {plan.claude ? <>
          <span>声明 <b>{plan.total}</b></span>
          <span>内置 <b>{plan.mapped}</b></span>
          <span>MCP 兼容映射 <b>{plan.claude.mcp}</b></span>
          {plan.claude.hosted > 0 && <span>托管搜索 <b>{plan.claude.hosted}</b></span>}
          {plan.claude.excluded > 0 && <span>移除 <b>{plan.claude.excluded}</b></span>}
        </> : <span>已映射 <b>{plan.mapped} / {plan.total}</b></span>}
        {plan.custom && <span>自定义 <b>{plan.custom}</b> 个</span>}
        <span>已还原 <b>{plan.restored}</b> 次调用</span>
      </div>
      {plan.failure && <div className="harness-tools-error">未交付异常调用 · {plan.failure}</div>}
      {plan.bindings.length > 0 && <ul>
        {plan.bindings.map(binding => <li key={binding.target}>
          <div className="harness-binding">
            <code>{binding.source}</code><span aria-hidden>→</span><code>{binding.target}</code>
            {(binding.history > 0 || binding.restored > 0) && <small>
              {[binding.history ? `历史 ${binding.history} 次` : "", binding.restored ? `还原 ${binding.restored} 次` : ""].filter(Boolean).join(" · ")}
            </small>}
          </div>
          <div className="harness-binding-args">
            {binding.fields.length ? binding.fields.map(field => <code key={field}>{field}</code>) : "参数名不变"}
          </div>
        </li>)}
      </ul>}
      {plan.custom && <div className="harness-tools-retained">
        自定义调用已校验 {plan.customRestored} 次，执行交由客户端确认。
        {plan.clientSearch && <span>客户端 web_search 使用独立别名，返回时还原名称。</span>}
      </div>}
      {plan.claude && <div className="harness-tools-retained">
        {plan.claude.mcp > 0 && <span>已还原 {plan.claude.mcpRestored} 次调用，交由客户端授权执行。</span>}
        {plan.claude.placeholder > 0 && <span>已移除 Claude Code 的延迟加载占位项，保留 ToolSearch。</span>}
        {plan.claude.panel > 0 && <span>已移除 {plan.claude.panel} 个界面开关。</span>}
        {plan.claude.duplicate > 0 && <span>已移除 {plan.claude.duplicate} 个重复的工具发现入口。</span>}
        {plan.claude.historyOnly > 0 && <span>另有 {plan.claude.historyOnly} 个工具仅供历史引用，不能再次调用。</span>}
      </div>}
      {!plan.claude && !plan.custom && plan.total > plan.mapped && <div className="harness-tools-retained">
        保留原样 {plan.total - plan.mapped} 个{plan.skipped.length > 0 && " · " + plan.skipped.join(" · ")}
      </div>}
      {plan.mapped > 0 && <div>左侧为客户端声明，右侧为 Kiro 请求名。回包反向还原，执行仍需客户端授权。</div>}
    </section>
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
      <p>{info.reason}{info.id === "unknown" && (info.rewrite
        ? "。首个系统块使用通用模板，保留后续指令。"
        : "，不套用客户端优化模板。")}</p>
      {info.decision && <p className="harness-decision" data-blocked={info.decision.blocked} data-compatible={info.compatible}>
        <strong>{info.decision.label}</strong>　{info.decision.detail}
      </p>}
      {info.sessionSuite && <p>匹配 OpenClaw 的 4 项会话工具特征。实际客户端未确认，仅作排查线索。</p>}
      {info.checks && <section className="harness-checks" aria-label="工具兼容性检查">
        <div><strong>工具兼容性</strong><span>已检查 {info.checks.checked} / {info.checks.total}</span>
          <span>可映射 {info.checks.compatible}</span><b>不兼容 {info.checks.failed}</b></div>
        <ol>{info.checks.issues.map(issue => <li key={issue.position}>
          <span>#{issue.position}　{issue.category}</span><span>{issue.shape}</span><b>{issue.reason}</b>
          {issue.contract && <div className="harness-contract">
            <span>参数 {issue.contract.fields} · 必填 {issue.contract.required}
              {issue.contract.paths !== undefined && " · 必填路径 " + issue.contract.paths}</span>
            <span>单项指纹 <code>{issue.contract.signature}</code></span>
          </div>}
        </li>)}</ol>
        <small>只显示参数类别和前 6 个问题。{info.checks.checked < info.checks.total
          ? "已达到诊断上限，其余声明未检查。" : "所有工具均可双向转换时才能通过此项检查。"}</small>
      </section>}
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
      <UsageToolCatalog diagnostics={diagnostics} detail={detail} count={info.tools} key={String(detail.id ?? "")} />
      <ToolBindings info={info} />
      <UsageRewrite info={info} detail={detail} />
    </section>
  );
}

type Props = {
  snapshot: JsonObject;
  applied: HarnessScope;
  rows: ReadonlyArray<{ info: HarnessInfo; eventId: string }>;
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
        <span>按工具组合归类。每条拦截只计首个原因，查看代表请求可见检查详情。</span>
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
              {group.denials && <div className="harness-denials">
                <strong>已拦截 {group.denials.blocked.toLocaleString()}</strong>
                {group.denials.missing > 0 && <span>无等价工具 {group.denials.missing.toLocaleString()}</span>}
                {group.denials.collision > 0 && <span>映射冲突 {group.denials.collision.toLocaleString()}</span>}
                {group.denials.schema > 0 && <span>参数结构 {group.denials.schema.toLocaleString()}</span>}
                {group.denials.other > 0 && <span>其他或未记录 {group.denials.other.toLocaleString()}</span>}
              </div>}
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
  const { applied, rows, onScope, loading } = props;
  const pageUnknown = rows.filter(row => row.info.id === "unknown").length;
  const tools = useMemo(() => pageToolMappings(rows), [rows]);
  const [showTools, setShowTools] = useState(false);
  const unknown = applied.harness === "unknown";
  const allUnknown = unknown && !applied.signature;
  const hasTools = !unknown && !loading && tools.requests > 0;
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
        {hasTools ? <button className="ghost harness-tool-toggle" type="button" aria-expanded={showTools}
          onClick={() => setShowTools(open => !open)}>
          <Wrench aria-hidden size={14} />本页工具映射 {tools.requests} 条
          <span>还原 {tools.restored} 次</span>{tools.failures > 0 && <b>异常 {tools.failures}</b>}
          <ChevronDown aria-hidden size={14} />
        </button> : !unknown && <span className="harness-note">按请求声明的工具识别</span>}
      </div>
      {hasTools && showTools && <section className="harness-tool-groups" aria-label="本页工具映射汇总">
        {tools.groups.map(group => <div key={group.id}>
          <strong>{harnesses[group.id].mark
            ? <img src={`/harness/${harnesses[group.id].mark}.svg`} alt="" width={16} height={16} />
            : <CircleHelp size={16} aria-hidden />}
            {harnesses[group.id].label} · {group.requests} 条</strong>
          <span>声明 {group.total} · 内置 {group.mapped}
            {group.mcp != null && ` · MCP ${group.mcp}`}
            {!!group.hosted && ` · 托管 ${group.hosted}`}
            {!!group.excluded && ` · 移除 ${group.excluded}`}
            {!!group.custom && ` · 旧版自定义 ${group.custom}`}</span>
          <span>还原调用 {group.restored} 次</span>
          {group.failures > 0 && <b>还原异常 {group.failures} 条</b>}
          {group.example && <button type="button" className="ghost" onClick={() => props.onExample(group.example)}>
            {group.failures > 0 ? "查看异常" : "查看示例"}
          </button>}
        </div>)}
      </section>}
      {allUnknown && !loading && <SourceGroups {...props} />}
    </div>
  );
}
