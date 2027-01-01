import { Check, ShieldCheck, TriangleAlert } from "lucide-react";
import { useState } from "react";
import { Drawer } from "../components";
import { positive, stamp, type Change, type GrokAccount, type GrokLogin, type Inventory } from "../grok-build";

export type Editor = { kind: "bind"; login: GrokLogin } | { kind: "rpm" | "status"; account: GrokAccount };

export function GrokBuildActions({ editor, inventory, busy, paused, close, submit, error }: {
  editor: Editor;
  inventory: Inventory;
  busy: boolean;
  paused: boolean;
  close: () => void;
  submit: (change: Change) => Promise<void>;
  error?: string;
}) {
  const account = editor.kind !== "bind" ? editor.account : null;
  const login = editor.kind === "bind" ? editor.login : null;
  const [rpm, setRpm] = useState(String(account?.rpm_limit ?? inventory.default_rpm));
  const [name, setName] = useState("");
  const [label, setLabel] = useState("");
  const [concurrency, setConcurrency] = useState("");
  const rate = positive(rpm);
  const slots = positive(concurrency, 1024);
  const id = name.trim();
  const enable = account?.status !== "active";
  const title = login ? "加入账号池" : editor.kind === "rpm" ? "调整 RPM 上限" : enable ? "启用账号" : "停用账号";
  const duplicate = login?.email && inventory.accounts.find(a => a.email?.toLowerCase() === login.email?.toLowerCase());
  const missingName = Boolean(login && !id);
  const invalid = paused ? "无法核对最新账号信息，操作已暂停。请关闭窗口并刷新列表。"
    : login && !inventory.logins.some(l => l.id === login.id && l.account === null && l.status === "active")
    ? "此登录已不可用，请关闭窗口并重新选择。"
    : account && !inventory.accounts.some(a => a.name === account.name && a.updated_at === account.updated_at)
      ? "账号已更新，请关闭窗口后重新打开。"
      : login && id && !/^[A-Za-z0-9_-]{1,64}$/.test(id) ? "账号名应为 1 到 64 位字母、数字、连字符或下划线。"
      : login && inventory.accounts.some(a => a.name === id) ? "此账号名已存在。"
      : editor.kind !== "status" && !rate ? "请输入有效的正整数 RPM。"
      : login && concurrency && !slots ? "并发上限可留空，或填 1 到 1024 的整数。" : "";
  const blocked = busy || missingName || Boolean(invalid) || (editor.kind === "rpm" && rate === account?.rpm_limit);
  const save = () => {
    if (blocked) return;
    if (editor.kind === "bind" && rate) {
      void submit({ ...editor, settings: { name: id, label: label.trim() || null, request_rpm_limit: rate, request_max_concurrency: slots } });
    } else if (editor.kind === "rpm" && rate) {
      void submit({ kind: "rpm", account: editor.account, rpm: rate });
    } else if (editor.kind === "status") {
      void submit({ kind: "status", account: editor.account, status: enable ? "active" : "disabled" });
    }
  };
  return <Drawer open title={title} description="Grok Build" onClose={() => { if (!busy) close(); }}
    footer={<>
      <button type="button" disabled={busy} onClick={close}>取消</button>
      <button type="submit" form="grok-policy" className="primary" disabled={blocked}>
        <Check size={15} />{busy ? "保存并核对中…" : editor.kind === "rpm" ? "保存上限" : "确认" + title}
      </button>
    </>}>
    <form id="grok-policy" className="gb-editor" onSubmit={event => { event.preventDefault(); save(); }}>
      <div className="gb-identity"><ShieldCheck size={20} /><div>
        <strong>{account?.name || login?.email || "Grok OAuth"}</strong>
        <small>{login ? "登录 " + login.id.slice(0, 8) + " · " + stamp(login.created_at) : account?.email || account?.label || "已绑定账号"}</small>
      </div></div>
      {login && <>
        <label className="console-form-field">账号名<input autoFocus autoComplete="off" maxLength={64}
          placeholder="例如 grok-work" value={name} onChange={e => setName(e.target.value)} required />
          <small>创建后用于路由标识，请为每份登录取不同的名字。</small></label>
        <label className="console-form-field">显示备注（选填）<input autoComplete="off" maxLength={100} placeholder="例如 研发团队"
          value={label} onChange={e => setLabel(e.target.value)} /></label>
        {duplicate && <p className="gb-caution"><TriangleAlert size={15} />此邮箱已绑定 {duplicate.name}。若只想更新凭据，请在登录管理中替换原登录。</p>}
      </>}
      {editor.kind !== "status" && <label className="console-form-field">每分钟请求上限（RPM）
        <input inputMode="numeric" autoFocus={!login} autoComplete="off" maxLength={16}
          value={rpm} onChange={e => setRpm(e.target.value)} required />
        <small>按滚动 60 秒计算。每次发往模型的请求和重试都占一次，降低上限会保留窗口内已用次数。</small>
      </label>}
      {login && <>
        <label className="console-form-field">并发上限（选填）<input inputMode="numeric" autoComplete="off" maxLength={4}
          placeholder="不单独限制" value={concurrency} onChange={e => setConcurrency(e.target.value)} /></label>
        <p>保存后启用账号并继承默认代理。不会复制已有账号的 Key 或分组绑定。</p>
      </>}
      {editor.kind === "status" && <p>{enable
        ? "该账号将重新参与符合现有路由规则的请求。请先确认登录有效且额度可用。"
        : "停止向这个账号分配新请求。保留现有登录、路由和限额设置，已发起的请求可继续执行。"}</p>}
      {error && <p className="gb-failure" role="alert">{error}</p>}
      {invalid && <p className="gb-caution" role="alert">{invalid}</p>}
    </form>
  </Drawer>;
}
