import { useState } from "react";
import { isObject, text, type JsonObject, type JsonValue } from "./model";

export function ModerationFallbackTargets(props: { value: JsonValue; onChange: (value: JsonValue) => void }) {
  const [visible, setVisible] = useState(false);
  const targets = Array.isArray(props.value) ? props.value.filter(isObject) : [];
  const update = (index: number, field: string, value: string) => {
    props.onChange(targets.map((target, at) => at === index ? { ...target, [field]: value } : target));
  };
  const move = (index: number, direction: number) => {
    const reordered = [...targets];
    [reordered[index], reordered[index + direction]] = [reordered[index + direction], reordered[index]];
    props.onChange(reordered);
  };
  return <div className="runtime-fallback-targets">
    {targets.map((target: JsonObject, index: number) => <fieldset key={index} className="runtime-fallback-target">
      <legend>第 {index + 2} 步</legend>
      <label>服务<select value={text(target.provider_type)} onChange={event => update(index, "provider_type", event.target.value)}>
        <option value="antigravity">Antigravity</option><option value="cursor">Cursor / Grok</option>
      </select></label>
      <label>服务地址<input value={text(target.base_url, "")} placeholder="http://127.0.0.1:19095" onChange={event => update(index, "base_url", event.target.value)} /></label>
      <label>模型<input value={text(target.model, "")} placeholder="gemini-3.8-flash-tiered" onChange={event => update(index, "model", event.target.value)} /></label>
      <label>API Key<input type={visible ? "text" : "password"} autoComplete="off" spellCheck={false} value={text(target.api_key, "")} onChange={event => update(index, "api_key", event.target.value)} /></label>
      <div className="runtime-fallback-actions">
        <button type="button" className="ghost" disabled={index === 0} onClick={() => move(index, -1)}>上移</button>
        <button type="button" className="ghost" disabled={index + 1 === targets.length} onClick={() => move(index, 1)}>下移</button>
        <button type="button" className="ghost" onClick={() => props.onChange(targets.filter((_, at) => at !== index))}>移除</button>
      </div>
    </fieldset>)}
    <div className="runtime-fallback-actions">
      <button type="button" className="ghost" disabled={targets.length >= 8} onClick={() => props.onChange([...targets, { provider_type: "antigravity", base_url: "http://127.0.0.1:19095", model: "", api_key: "" }])}>添加回退目标</button>
      {targets.length ? <button type="button" className="ghost" onClick={() => setVisible(current => !current)}>{visible ? "隐藏密钥" : "显示密钥"}</button> : null}
    </div>
  </div>;
}
