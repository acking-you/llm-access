import { ArrowRight, FileText, Replace, ShieldCheck } from "lucide-react";
import { useMemo, useState } from "react";
import { formatBytes, type JsonObject } from "./model";
import { originalSlot, replacedSpan, type HarnessInfo } from "./usage-harness";

function delta(info: HarnessInfo) {
  const diff = info.after - info.before;
  return diff === 0 ? "等长" : `${diff > 0 ? "+" : "−"}${formatBytes(Math.abs(diff))}`;
}

function phase(info: HarnessInfo) {
  if (info.id === "unknown" && info.rewrite) return "通用首块模板";
  if (info.rewrite?.version === 2) return "统一身份";
  if (info.rewrite) return "首块替换";
  if (info.changed) return info.skills && !info.base ? "Skill 精简" : "指令精简";
  if (info.id === "legacy") return "无改写记录";
  if (info.id === "unavailable") return "未检查报文";
  return "未改写";
}

export function HarnessSummary({info}: {info: HarnessInfo}) {
  const other = info.client;
  const label = other?.name && other.name !== info.label ? other.name : "";
  const source = label ? `自报 ${label}` : !info.mark ? other?.library : other?.host;
  return (
    <span className="harness-summary" data-impact={info.decision?.blocked ? "blocked" : info.changed ? (info.saved ? "less" : "changed") : "none"}
      title={info.changed ? `${formatBytes(info.before)} → ${formatBytes(info.after)}` : info.retained || info.reason}>
      {info.changed && <Replace size={12} aria-hidden />}
      <span>{info.decision?.label ?? phase(info)}{info.changed && ` ${delta(info)}`}</span>
      {info.native && <span className="harness-tool-summary" data-error={!!info.native.failure}>
        {info.native.failure ? "工具还原异常" : info.native.custom
          ? `内置 ${info.native.mapped} · 自定义 ${info.native.custom} · 还原 ${info.native.restored}`
          : `工具 ${info.native.mapped}/${info.native.total} · 还原 ${info.native.restored}`}
      </span>}
      {source && <span className="harness-source-label">
        {label && other?.mark && <img src={`/harness/${other.mark}.svg`} alt="" width={12} height={12}/>}
        {source}
      </span>}
    </span>
  );
}

function TemplatePreview({detail, receipt}: {detail: JsonObject; receipt: NonNullable<HarnessInfo["rewrite"]>}) {
  const [expanded, setExpanded] = useState(false);
  const before = useMemo(() => expanded ? originalSlot(detail, receipt.path) : undefined,
    [expanded, detail, receipt.path]);
  const range = useMemo(() => before && (receipt.version === 1 || receipt.version === 2) ? replacedSpan(before, receipt.before) : undefined,
    [before, receipt.before, receipt.version]);
  const inserted = typeof detail.harness_prompt === "string" && detail.harness_prompt.length <= 1024 ?
    detail.harness_prompt : "";
  const hasOriginal = [detail.client_request_body_json, detail.full_request_json]
    .some(raw => typeof raw === "string" && raw.length > 0);
  return (
    <div className="harness-template">
      <div className="harness-template-title">
        <strong><FileText size={14} aria-hidden />插入的短模板</strong>
        <code>{receipt.path}</code>
        <span>v{receipt.version}</span>
      </div>
      {inserted ? <pre data-template-version={receipt.version}>{inserted}</pre> :
        <p>当前服务无法还原该版本的模板。</p>}
      <div className="harness-template-info">
        <span>入口模型 <b>{receipt.model}</b></span>
        <span>替换部分 {formatBytes(receipt.before)} → {formatBytes(receipt.after)}</span>
      </div>
      {hasOriginal ? <details className="harness-before"
        onToggle={event => setExpanded(event.currentTarget.open)}>
        <summary>对照原始系统块</summary>
        {expanded && (before ? range ? <>
          <p>高亮部分已替换为上方模板。</p>
          <pre>{before.slice(0, range[0])}<mark>{before.slice(range[0], range[1])}</mark>{before.slice(range[1])}</pre>
        </> : <pre>{before}</pre> :
          <p>原始报文较大或结构不匹配，请查看下方已有的请求报文。</p>)}
      </details> : <p>{detail.payload_deferred === true ?
        "原文尚未读取。可在下方加载完整报文后对照。" :
        "日志未保留可对照的原文，短模板由版本和入口模型还原。"}</p>}
    </div>
  );
}

export function UsageRewrite({info, detail}: {info: HarnessInfo; detail: JsonObject}) {
  const {client, rewrite, before, after} = info;
  const peak = Math.max(before, after, 1);
  const ratio = before ? Math.round(Math.abs(after - before) / before * 1000) / 10 : 0;
  return (
    <>
      {client && <div className="harness-evidence">
        <span>{client.source}{client.name && <b> · {client.name}</b>}</span>
        {client.host && <span>宿主 {client.host}</span>}
        {client.library && <span>{client.library}</span>}
        <span>仅作来源线索</span>
      </div>}
      {info.changed ? <div className="harness-compare" data-impact={info.saved ? "less" : "changed"}>
        <div className="harness-compare-title">
          <strong><Replace size={14} aria-hidden />{phase(info)}</strong>
          <span>{info.skills > 0 && "含 Skill 目录 · "}UTF-8 字节</span>
          <b>{delta(info)}{ratio > 0 && ` (${ratio}%)`}</b>
        </div>
        <div className="harness-bars">
          <span>改写前</span><div><i style={{width: `${100 * before / peak}%`}}/></div><b>{formatBytes(before)}</b>
          <span>改写后</span><div><i style={{width: `${100 * after / peak}%`}}/></div><b>{formatBytes(after)}</b>
        </div>
        {rewrite && <TemplatePreview detail={detail} receipt={rewrite} />}
        {rewrite && <div className="harness-policy"><ShieldCheck size={14} aria-hidden />
          <span>首个系统块 <ArrowRight size={12} aria-hidden /> 固定模板。首块中无标记的追加文字一并替换。保留已标记的项目指令、后续指令和 developer 内容。</span>
        </div>}
      </div> : (info.mark || info.retained) && <p className="harness-unchanged">{info.retained || "没有改写记录"}</p>}
    </>
  );
}
