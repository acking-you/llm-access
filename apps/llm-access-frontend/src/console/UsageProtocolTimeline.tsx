import { Pill } from "./components";
import { formatDuration, type JsonObject } from "./model";
import { protocolName, protocolTimeline } from "./usage-protocol";
import "./usage-protocol.css";

export function UsageProtocolTimeline({ diagnostics, showMissing = false }: { diagnostics: JsonObject; showMissing?: boolean }) {
  const calls = protocolTimeline(diagnostics);
  const omitted = diagnostics.protocol_attempts_omitted;
  if (!calls) {
    const last = protocolName(diagnostics.upstream_protocol);
    if (last) return <p className="console-muted">最后一次上游协议 · {last}</p>;
    return showMissing ? <p className="console-muted">本条记录未标注上游协议</p> : null;
  }
  if (!calls.length) return <p className="console-muted">本次未发出上游请求</p>;
  return <div className="usage-protocol">
    <div className="usage-protocol-title">
      <strong>上游发送记录</strong>
      <span>共 {calls.length} 次 · HTTP 状态与耗时截至响应头</span>
    </div>
    {typeof omitted === "number" && omitted > 0 && <p className="console-muted">另有 {omitted} 次较早的发送记录超出保留上限</p>}
    <ol aria-label="每次实际发送的协议">
      {calls.map((call, index) => <li key={index}>
        <span className="usage-protocol-number">#{call.number}</span>
        <div className="usage-protocol-target">
          <div><strong>{call.protocol}</strong>{call.managed && <span>托管转发</span>}</div>
          {call.endpoint && <code>{call.endpoint}</code>}
        </div>
        <div className="usage-protocol-target">
          {call.account && <span>{call.account}</span>}
          {call.model && <code>{call.model}</code>}
          {call.receipt && <span className={call.receipt.warning ? "usage-protocol-reason" : "console-muted"}>
            {call.receipt.text}
          </span>}
          {call.terminal && <>
            <span className={call.terminal.warning ? "usage-protocol-reason" : ""}>{call.terminal.text}</span>
            <code>{call.terminal.detail}</code>
          </>}
          {call.reason && <span className="usage-protocol-reason">{call.reason}</span>}
        </div>
        <div className="usage-protocol-result">
          <Pill tone={call.status.tone}>{call.status.text}</Pill>
          {call.elapsedMs !== null && <span>{formatDuration(call.elapsedMs)}</span>}
        </div>
      </li>)}
    </ol>
  </div>;
}
