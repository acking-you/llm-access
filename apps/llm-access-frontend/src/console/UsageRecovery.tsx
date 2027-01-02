import { useEffect, useRef, useState, type ReactNode } from "react";
import { ArrowRight, Database, ExternalLink, RefreshCw } from "lucide-react";
import { CopyValue, Pill } from "./components";
import { gatewayApi } from "./gateway-api";
import { formatBytes, formatDuration, formatTime, type JsonObject } from "./model";
import { protocolName } from "./usage-protocol";
import { nativeCacheHitRate, recoveryInfo } from "./usage-recovery";
import "./usage-recovery.css";

type Recovery = NonNullable<ReturnType<typeof recoveryInfo>>;
type OpenUsage = (id: string) => void;
const amount = (value: unknown) => typeof value === "number" && Number.isSafeInteger(value) && value >= 0
  ? value.toLocaleString("en-US") : "—";
const size = (n: unknown) => typeof n === "number" ? formatBytes(n) : "—";
const exact = (n: unknown) => typeof n === "number" ? amount(n) + " B" : "—";
const countSize = (n: unknown, bytes: unknown) => amount(n) + " 张 · " + size(bytes);

function Metric({ name, children }: { name: string; children: ReactNode }) {
  return <div><dt>{name}</dt><dd>{children}</dd></div>;
}

function SessionFacts({ data }: { data: Recovery }) {
  const t = data.transfer;
  const sample = t.native_usage as JsonObject | undefined;
  if (!data.method) return null;
  return <>
    <Metric name="恢复方式">{data.method}</Metric>
    <Metric name="匹配依据">{data.reuse || "—"}</Metric>
    <Metric name="前缀 / 新增消息">{amount(t.matched_messages)} / {amount(t.delta_messages)}</Metric>
    {sample && <>
      <Metric name="Claude Code 用量">{t.usage_shared ? "共享回复 · 只计一次" : "本次新增"}</Metric>
      <Metric name="普通输入 / 输出">{amount(sample.inputTokens)} / {amount(sample.outputTokens)}</Metric>
      <Metric name="缓存读 / 写">{amount(sample.cachedReadTokens)} / {amount(sample.cachedWriteTokens)}</Metric>
      <Metric name={t.usage_shared ? "共享回复缓存命中率" : "输入缓存命中率"}>{nativeCacheHitRate(sample)}</Metric>
    </>}
    {data.row.stage === "P0" && Number(t.pruned_prefix_images) > 0 &&
      <Metric name="裁剪前历史一致">沿用原会话，少传 {amount(t.pruned_prefix_images)} 张旧图</Metric>}
    <Metric name="历史图片 / Reader 调用">{amount(t.archived_images)} / {amount(t.reader_calls)}</Metric>
    <Metric name="首段摘要">{data.publicSummary}</Metric>
    <Metric name="首段正文">{data.textTime || (data.toolTime && data.row.stream_finished ? "本轮无正文" : "—")}</Metric>
    {data.toolTime && <Metric name="首个工具调用">{data.toolTime}</Metric>}
  </>;
}

function Facts({ data }: { data: Recovery }) {
  const { row, transfer: t, submitted, verified, sent, imported, trimCause, reading, loading } = data;
  const hasTransfer = verified && Object.keys(t).length > 0;
  const received = verified ? "已接收" : sent ? "已发起，回执未确认" : "未发送";
  const attachments = Number(t.image_count) > 0 || Number(t.prepared_count) > 0;
  const removed = Number(t.removed) > 0;
  const log = data.terminal;
  const flag = (v: unknown) => v === true ? "是" : v === false ? "否" : "—";
  return <>
    <dl className="lg-rc-grid">
      <Metric name="Liftgate">{received}</Metric>
      <Metric name="Claude Code">{data.cli}</Metric>
      <Metric name={sent ? "上游协议" : "计划协议"}>{protocolName(row.protocol) || "—"}</Metric>
      {verified && <>
        <SessionFacts data={data} />
        <Metric name="历史消息 / 工具声明">{amount(row.messages)} / {amount(row.tools)}</Metric>
        <Metric name="工具调用 / 结果">{amount(row.calls)} / {amount(row.results)}</Metric>
        <Metric name="估算 Token">{amount(row.estimated_tokens)}</Metric>
      </>}
      {hasTransfer && !data.beforePreparation && <>
        <Metric name="规范化输入 / 上限">{exact(t.normalized_bytes)} / {exact(t.input_limit)}</Metric>
        <Metric name={submitted ? "CLI 提示词" : "准备的提示词"}>{exact(t.prompt_bytes)}</Metric>
        <Metric name="加载耗时">{formatDuration(row.elapsed_ms)}</Metric>
        {Number(t.paste_limit) > 0 && <Metric name="直贴上限">{exact(t.paste_limit)}</Metric>}
        {typeof log.enter_sent === "boolean" && <>
          <Metric name="粘贴字节">{exact(log.pasted_bytes)}</Metric>
          {typeof log.hook_text_bytes === "number" && <>
            <Metric name="回执文本">{exact(log.hook_text_bytes)}</Metric>
            <Metric name="首个差异字节偏移">{exact(log.first_difference_byte)}</Metric>
          </>}
          <Metric name="准备 / 粘贴">{amount(log.prepare_ms)} ms / {amount(log.paste_ms)} ms</Metric>
          <Metric name="尾部可见 / 已回车">{flag(log.suffix_visible)} / {flag(log.enter_sent)}</Metric>
          <Metric name="回调 / 确认耗时">{flag(log.hook_received)} / {log.ack_ms == null ? "—" : amount(log.ack_ms) + " ms"}</Metric>
          {data.issue && <Metric name="交付异常">{data.issue}</Metric>}
        </>}
      </>}
      {imported && <>
        <Metric name="历史文件">{size(row.file_bytes)} · {data.fileState}</Metric>
        {reading && <Metric name="分段确认 / 总段数">{amount(t.confirmed_parts)} / {amount(t.reader_parts)} · {size(t.reader_bytes)}</Metric>}
        <Metric name="历史导入结果">{loading}</Metric>
      </>}
    </dl>
    {hasTransfer && <div className="lg-rc-media">
      <strong>图片</strong>
      {attachments ? <>
        <span>原始 {countSize(t.image_count, t.image_bytes)}</span>
        <ArrowRight size={13} aria-hidden="true" />
        <span>{submitted ? "提交 " + countSize(t.prepared_count, t.prepared_bytes) :
          data.cli === "未提交" ? "未提交" : "待确认 " + countSize(t.prepared_count, t.prepared_bytes)}</span>
        {removed && <Pill tone="warning">裁剪 {amount(t.removed)} 张 · {size(t.removed_bytes)}</Pill>}
        {Number(t.optimized) > 0 && <Pill tone="info">无损优化 {amount(t.optimized)} 张</Pill>}
        <span className="lg-rc-note">{trimCause ? trimCause + "超限 · " : ""}上限 {countSize(t.image_count_limit, t.image_bytes_limit)}
          {removed && " · 从最早的历史图片开始移除，原始请求不变"}</span>
      </> : <span>{data.beforePreparation ? "尚未检查 · 续接校验未通过" : "无附件"}</span>}
    </div>}
  </>;
}

function resolveError(error: unknown) {
  const message = error instanceof Error ? error.message : "";
  if (message.includes("expired or not found")) return "恢复记录已过期或不存在，仍可查看本次请求的快照。";
  if (message.includes("window full")) return "共享的 60 秒额度已满，请稍后再查。";
  return "暂时无法读取 Liftgate 详情，已保留 Usage 快照。";
}

function Panel({ snapshot, onOpenEvent }: { snapshot: Recovery; onOpenEvent: OpenUsage }) {
  const [live, setLive] = useState<Recovery | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const active = useRef<AbortController | null>(null);
  useEffect(() => () => active.current?.abort(), []);

  async function refresh() {
    if (active.current || !snapshot.detailPath) return;
    const controller = new AbortController();
    active.current = controller;
    setError("");
    setLoading(true);
    try {
      const row = await gatewayApi.request<JsonObject>(snapshot.detailPath, { signal: controller.signal });
      const next = recoveryInfo(row);
      if (!next?.verified || next.id !== snapshot.id || next.usage !== snapshot.usage ||
        row.model !== snapshot.row.model || row.protocol !== snapshot.row.protocol) throw new Error("Unmatched record");
      if (!controller.signal.aborted) setLive(next);
    } catch (e) {
      if (!controller.signal.aborted) setError(resolveError(e));
    } finally {
      active.current = null;
      if (!controller.signal.aborted) setLoading(false);
    }
  }

  const { row, transfer } = snapshot;
  const removed = Number(transfer.removed) > 0;
  return <section className="lg-rc" aria-label="Liftgate 会话恢复">
    <div className="lg-rc-head">
      <Database size={15} aria-hidden="true" />
      <strong>{snapshot.via && snapshot.via + " → "}{snapshot.stage}</strong>
      <Pill tone={snapshot.tone}>{snapshot.status}</Pill>
      {snapshot.method && <span>{snapshot.method}</span>}
      {snapshot.imported && <span>{snapshot.loading}</span>}
    </div>
    <div className="lg-rc-hop"><span>{snapshot.source}</span><ArrowRight size={14} aria-hidden="true" /><span>{snapshot.target}</span></div>
    {snapshot.recapFrom && <div className="lg-rc-context">会话回顾 · {snapshot.recapFrom} → {String(row.model)}</div>}
    {snapshot.delivery && snapshot.delivery.events.length > 0 && <div className="lg-rc-delivery">
      {snapshot.delivery.summary && <strong className={snapshot.delivery.mismatch ? "lg-rc-problem" : undefined}>
        {snapshot.delivery.summary}
      </strong>}
      <div className="lg-rc-timing" aria-label="首段输出时间">
        <span>首段输出</span><span>网关收到</span><span>SSE 发出</span>
        {snapshot.delivery.events.map(part => <div key={part.kind}>
          <strong>{part.kind}</strong><span>{part.received || "—"}</span><span>{part.sent || "—"}</span>
        </div>)}
      </div>
      <span className="lg-rc-note">从 Liftgate 接收请求开始计时。SSE 发出表示交给响应流，客户端显示时间未知。横线表示缺少记录。</span>
    </div>}
    {snapshot.directoryEchoes > 0 && <div className="lg-rc-context">已核对 {snapshot.directoryEchoes} 条 Bash 调用的原目录和完整参数，仅还原历史，未重新执行。</div>}
    {snapshot.trigger && <div className="lg-rc-context">{snapshot.trigger}
      {Number(transfer.input_limit) > 0 && <> · {size(transfer.normalized_bytes)} / {size(transfer.input_limit)}</>}
      {removed && <> · 裁剪 {amount(transfer.removed)} 张历史图片</>}
    </div>}
    {snapshot.failure && <div className="lg-rc-problem">{snapshot.mismatch ? (snapshot.verified ? "Liftgate 会话未匹配" : "网关归属校验未通过") : snapshot.failed ? "回退原因" : "状态说明"} · {snapshot.failure}</div>}
    <details className="lg-rc-details" open={snapshot.imported || snapshot.failed || removed ||
      (snapshot.verified && (transfer.usage_shared === true || Number(transfer.pruned_prefix_images) > 0))}>
      <summary>提交、用量、导入与附件明细</summary>
      <Facts data={snapshot} />
      {snapshot.session && <div className="lg-rc-id"><span>匿名会话</span><CopyValue value={snapshot.session} label="匿名会话" /></div>}
      <div className="lg-rc-id"><span>恢复 ID</span><CopyValue value={row.id} label="恢复 ID" /></div>
    </details>
    <div className="lg-rc-actions">
      {snapshot.sourceId && snapshot.sourceId !== snapshot.usage && <button type="button" className="ghost"
        onClick={() => onOpenEvent(snapshot.sourceId)}><ExternalLink size={13} />查看来源 Usage</button>}
      {snapshot.detailPath && <button type="button" className="ghost" disabled={loading} onClick={refresh}
        title="只读查询一次，共享 Liftgate 每分钟 20 次的限额"><RefreshCw size={13} />{loading ? "正在读取…" : live ? "刷新恢复详情" : "查看恢复详情"}</button>}
    </div>
    {error && <div role="alert" className="lg-rc-problem">{error}</div>}
    {live && <div role="status" className="lg-rc-live">
      <div className="lg-rc-head"><strong>Liftgate 当前记录</strong><Pill tone={live.tone}>{live.status}</Pill><span>{live.fileState}</span></div>
      {live.failure && <div className="lg-rc-problem">{live.failure}</div>}
      <dl className="lg-rc-grid">
        <Metric name="恢复阶段">{live.stage}</Metric>
        <SessionFacts data={live} />
        <Metric name="提交与加载">{live.cli}{live.imported && " · " + live.loading}</Metric>
        <Metric name="加载耗时">{formatDuration(live.row.elapsed_ms)}</Metric>
        {live.reading && <Metric name="已确认分段">{amount(live.transfer.confirmed_parts)} / {amount(live.transfer.reader_parts)}</Metric>}
        {live.imported && <Metric name="文件大小">{size(live.row.file_bytes)}</Metric>}
        {live.imported && <Metric name="确认时间">{formatTime(live.row.acknowledged_ms)}</Metric>}
        <Metric name="创建时间">{formatTime(live.row.created_ms)}</Metric>
        <Metric name="最后访问">{formatTime(live.row.accessed_ms)}</Metric>
        <Metric name={live.row.deleted_ms ? "文件回收时间" : "预计回收时间"}>{live.row.deleted_ms ? formatTime(live.row.deleted_ms)
          : live.row.reclaim_ms ? formatTime(live.row.reclaim_ms) : ["loading", "running", "waiting"].includes(String(live.row.status)) ? "会话受保护" : "—"}</Metric>
      </dl>
      <div className="lg-rc-note">时间以浏览器所在时区显示。可复制恢复 ID，在 Liftgate 会话恢复看板中管理回收策略和文件。</div>
    </div>}
  </section>;
}

export function UsageRecovery({ diagnostics, onOpenEvent }: { diagnostics: JsonObject; onOpenEvent: OpenUsage }) {
  const snapshot = recoveryInfo(diagnostics.liftgate_recovery);
  return snapshot ? <Panel key={snapshot.id} snapshot={snapshot} onOpenEvent={onOpenEvent} /> : null;
}
