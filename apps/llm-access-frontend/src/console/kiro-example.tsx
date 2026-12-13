import { useState } from "react";
import { CopyValue } from "./components";

const protocols = ["Responses", "Messages"] as const;
type Protocol = (typeof protocols)[number];

function example(protocol: Protocol, stream: boolean) {
  const model = "claude-sonnet-4-6";
  const input = "用一句话介绍 Rust。";
  const body = protocol === "Responses"
    ? { model, input, max_output_tokens: 256, store: false, stream }
    : { model, messages: [{ role: "user", content: input }], max_tokens: 256, stream };
  const auth = protocol === "Responses"
    ? '-H "Authorization: Bearer $KIRO_API_KEY"'
    : '-H "x-api-key: $KIRO_API_KEY" -H "anthropic-version: 2023-06-01"';
  return [
    `curl${stream ? " -N" : ""} "$KIRO_BASE_URL/${protocol.toLowerCase()}"`,
    auth,
    "-H 'Content-Type: application/json'",
    `-d '${JSON.stringify(body, null, 2)}'`,
  ].join(" \\\n  ");
}

export function KiroExample() {
  const [protocol, setProtocol] = useState<Protocol>("Responses");
  const [stream, setStream] = useState(false);
  return (
    <details className="console-key-section kiro-example">
      <summary>调用示例 · Responses / Messages</summary>
      <p>将 KIRO_BASE_URL 设为以 /v1 结尾的 Kiro 服务地址，将 KIRO_API_KEY 设为本机环境变量。示例不包含密钥。</p>
      <div className="console-filter-chips" role="group" aria-label="请求协议">
        {protocols.map((name) => <button type="button" key={name}
          className={`console-filter-chip ${protocol === name ? "is-active" : ""}`}
          aria-pressed={protocol === name} onClick={() => setProtocol(name)}>{name}</button>)}
        <label className="console-check">
          <input type="checkbox" checked={stream} onChange={(event) => setStream(event.target.checked)} />
          流式输出
        </label>
      </div>
      <CopyValue key={`${protocol}-${stream}`} value={example(protocol, stream)} label="调用示例" />
      {protocol === "Responses" && <small>当前支持无状态创建。请传入完整对话，不使用 previous_response_id。</small>}
    </details>
  );
}
