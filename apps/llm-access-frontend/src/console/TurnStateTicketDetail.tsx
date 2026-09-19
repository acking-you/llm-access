import { useState } from "react";
import { Pill } from "./components";
import { asObject, text } from "./model";

export function TurnStateTicketDetail({ value }: { value: unknown }) {
  const ticket = asObject(value);
  const [copyState, setCopyState] = useState("");
  if (typeof ticket.value !== "string") return <span className="muted">未记录票据原文</span>;
  const raw = ticket.value;
  const shapeValid = ticket.format_valid === true && ticket.length_matches === true;
  return <div className="console-turn-state-ticket">
    <div><Pill tone={shapeValid ? "success" : "danger"}>{shapeValid ? "长度合格" : ticket.format_valid ? "长度不符" : "格式无效"}</Pill> <span className="mono">{text(ticket.observed_length)} / {text(ticket.expected_length)} 字符</span></div>
    {typeof ticket.canonical_length === "number" && ticket.canonical_length !== ticket.observed_length ? <div className="small">补齐 Base64 填充后：{text(ticket.canonical_length)} 字符</div> : null}
    <details><summary>完整票据与解析结果</summary>
      <div className="small">解码 {text(ticket.decoded_bytes)} 字节 · 密文块 {text(ticket.blocks)} / {text(ticket.expected_blocks)} · {ticket.format_valid ? "信封格式有效" : text(ticket.format_error, "信封格式无效")}</div>
      <textarea aria-label="票据原文" readOnly rows={4} value={raw} spellCheck={false} className="mono" style={{ width: "100%", minWidth: 0, boxSizing: "border-box", overflowWrap: "anywhere" }} />
      <button type="button" onClick={async () => { try { await navigator.clipboard.writeText(raw); setCopyState("已复制"); } catch { setCopyState("复制失败，可在文本框中全选复制"); } }}>复制票据原文</button>
      {copyState ? <span role="status" className="small"> {copyState}</span> : null}
    </details>
  </div>;
}
