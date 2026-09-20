import type { JsonObject } from "./model";
import { asArray, asObject, text } from "./model";

export function defaultCodexFallback(): JsonObject {
  return { enabled: false, first_output_timeout_seconds: 10, targets: [
    { provider_type: "cursor", model: "grok-4.6" },
    { provider_type: "antigravity", model: "gemini-3.8-flash-tiered" },
  ] };
}

export function CodexFallbackEditor({ value, onChange }: { value: JsonObject; onChange: (value: JsonObject) => void }) {
  const targets = asArray(value.targets).map(asObject);
  const setTargets = (next: JsonObject[]) => onChange({ ...value, targets: next });
  const move = (index: number, offset: number) => {
    const next = [...targets];
    [next[index], next[index + offset]] = [next[index + offset], next[index]];
    setTargets(next);
  };
  return <fieldset className="console-typed-fieldset console-codex-fallback">
    <legend>独立模型链</legend>
    <p>所有请求先尝试 Codex 账号池。优先选择持有健康票据的账号，再尝试仅持有疑似失效票据的账号；账号缺票、RPM 已满、并发占满或请求失败时，先换池内其他可用账号；池内无法完成后才进入下面的独立模型链。独立链不消耗 Codex RPM，也不扣 Codex Key 额度；真实上游用量保留在关联 Usage 中。</p>
    <>
      <p>当前渠道账号池不可用、RPM 已满或请求失败时尝试下一项；流式输出中途失败也继续切换，整条链都失败才报错。已输出的文字保留，重试内容可能重复；工具调用在当前尝试成功结束后发出。支持 HTTP Responses、Messages 与 Chat Completions。</p>
      <label className="console-form-field"><span>Grok / Cursor HTTP 响应头超时（秒）</span><input type="number" min="1" max="300" placeholder="不限制" value={value.first_output_timeout_seconds === null ? "" : Number(value.first_output_timeout_seconds ?? 10)} onChange={event => onChange({ ...value, first_output_timeout_seconds: event.target.value === "" ? null : Number(event.target.value) })} /><small>默认每个账号 10 秒，仅限制等待实际上游 HTTP 响应头；超时后尝试同层下一个账号，整层耗时可以超过 10 秒。收到响应头后解除该限制，正文读取使用独立的 300 秒空闲超时，不限制整体生成时长；留空关闭响应头超时。非流式请求内部接收流式数据后组装为 JSON。</small></label>
      {targets.map((target, index) => <div className="console-codex-fallback-target" key={index}>
        <label className="console-form-field"><span>第 {index + 1} 项 · 账号池</span><select value={text(target.provider_type, "cursor")} onChange={event => setTargets(targets.map((item, i) => i === index ? { ...item, provider_type: event.target.value } : item))}><option value="cursor">Cursor</option><option value="antigravity">Antigravity</option></select></label>
        <label className="console-form-field"><span>模型 ID</span><input required maxLength={200} value={text(target.model, "")} onChange={event => setTargets(targets.map((item, i) => i === index ? { ...item, model: event.target.value } : item))} /></label>
        <div className="console-codex-fallback-actions"><button type="button" className="ghost" disabled={index === 0} onClick={() => move(index, -1)}>上移</button><button type="button" className="ghost" disabled={index === targets.length - 1} onClick={() => move(index, 1)}>下移</button><button type="button" className="ghost" disabled={targets.length <= 1} onClick={() => setTargets(targets.filter((_, i) => i !== index))}>删除</button></div>
      </div>)}
      <button type="button" className="ghost" disabled={targets.length >= 8} onClick={() => setTargets([...targets, { provider_type: "cursor", model: "" }])}>添加下一项</button>
      <small>连接信息使用全局 Fallback 配置中对应渠道的服务地址和凭据；模型与顺序仅对本 Key 生效。模型链支持 HTTP Responses（含 compact）、Messages 和 Chat Completions；WebSocket 客户端需回落 HTTP。</small>
    </>
  </fieldset>;
}
