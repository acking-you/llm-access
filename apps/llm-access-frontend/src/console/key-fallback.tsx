import type { JsonObject } from "./model";
import { asArray, asObject, boolValue, text } from "./model";

export function defaultCodexFallback(): JsonObject {
  return { enabled: false, first_output_timeout_seconds: 10, targets: [
    { provider_type: "cursor", model: "grok-4.6" },
    { provider_type: "antigravity", model: "gemini-3.8-flash-tiered" },
  ] };
}

export function CodexFallbackEditor({ value, onChange }: { value: JsonObject; onChange: (value: JsonObject) => void }) {
  const enabled = boolValue(value.enabled);
  const targets = asArray(value.targets).map(asObject);
  const setTargets = (next: JsonObject[]) => onChange({ ...value, targets: next });
  const move = (index: number, offset: number) => {
    const next = [...targets];
    [next[index], next[index + offset]] = [next[index + offset], next[index]];
    setTargets(next);
  };
  return <fieldset className="console-typed-fieldset console-codex-fallback">
    <legend>独立模型链</legend>
    <label className="console-typed-toggle"><input type="checkbox" checked={enabled} onChange={event => onChange({ ...value, enabled: event.target.checked })} /><span><b>所有请求直接使用独立模型链</b><small>开启后跳过网关内容审核与审核封禁检查，直接按下面的顺序调用；不使用 Codex 账号或账号组。关闭时先走 Codex；缺票、无可用账号、限流或其他主链路错误都会进入下面的模型链。回退不重复执行 Codex 的 Key 限流和内容审核。</small></span></label>
    <>
      <p>当前渠道账号池不可用、RPM 已满或请求失败时尝试下一项；流式输出中途失败也继续切换，整条链都失败才报错。已输出的文字保留，重试内容可能重复；工具调用在当前尝试成功结束后发出。支持 HTTP Responses、Messages 与 Chat Completions。</p>
      <label className="console-form-field"><span>Grok / Cursor 首包等待超时（秒）</span><input type="number" min="1" max="300" placeholder="不限制" value={value.first_output_timeout_seconds === null ? "" : Number(value.first_output_timeout_seconds ?? 10)} onChange={event => onChange({ ...value, first_output_timeout_seconds: event.target.value === "" ? null : Number(event.target.value) })} /><small>默认 10 秒，仅限制还没收到上游首个数据包的等待时间；思考、心跳等非空数据包均算已响应，此后不限制整体生成时长。首包超时转入后面的 Antigravity 链；留空关闭。非流式请求内部接收流式数据后组装为 JSON。</small></label>
      {targets.map((target, index) => <div className="console-codex-fallback-target" key={index}>
        <label className="console-form-field"><span>第 {index + 1} 项 · 账号池</span><select value={text(target.provider_type, "cursor")} onChange={event => setTargets(targets.map((item, i) => i === index ? { ...item, provider_type: event.target.value } : item))}><option value="cursor">Cursor</option><option value="antigravity">Antigravity</option></select></label>
        <label className="console-form-field"><span>模型 ID</span><input required maxLength={200} value={text(target.model, "")} onChange={event => setTargets(targets.map((item, i) => i === index ? { ...item, model: event.target.value } : item))} /></label>
        <div className="console-codex-fallback-actions"><button type="button" className="ghost" disabled={index === 0} onClick={() => move(index, -1)}>上移</button><button type="button" className="ghost" disabled={index === targets.length - 1} onClick={() => move(index, 1)}>下移</button><button type="button" className="ghost" disabled={targets.length <= 1} onClick={() => setTargets(targets.filter((_, i) => i !== index))}>删除</button></div>
      </div>)}
      <button type="button" className="ghost" disabled={targets.length >= 8} onClick={() => setTargets([...targets, { provider_type: "cursor", model: "" }])}>添加下一项</button>
      <small>连接信息使用全局 Fallback 配置中对应渠道的服务地址和凭据；模型与顺序仅对本 Key 生效。WebSocket 客户端需回落 HTTP；Codex 专用压缩、文件、实时和生图接口不可用。</small>
    </>
  </fieldset>;
}
