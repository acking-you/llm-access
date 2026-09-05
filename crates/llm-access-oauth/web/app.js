"use strict";
const $ = (id) => document.getElementById(id);
const state = { sessions: [], errors: [], failedProviders: new Set(), consoleUrl: "", login: null, poll: null, loading: false, lastSync: null, syncFailed: false };
const names = { codex: "Codex", cursor: "Cursor", grok: "Grok" };
const availabilityNames = { available: "可用", unavailable: "不可用", disabled: "已停用", unknown: "待确认" };
const availabilityReasons = {
  account_active: "llm-access 账号当前可用", account_disabled: "llm-access 已停用此账号", account_unavailable: "llm-access 标记账号不可用",
  credentials_rejected: "llm-access 确认凭据失效", credentials_missing: "缺少登录凭据", credentials_expired: "凭据已过期且未启用刷新",
  account_refresh_error: "llm-access 记录了刷新异常", account_check_error: "llm-access 最近检测失败", account_state_unknown: "llm-access 尚未提供已知状态",
  account_missing: "未读取到绑定账号", refresh_pending: "凭据已过期，等待刷新结果", signed_out: "OAuth 已登出",
  oauth_check_succeeded: "最近一次 OAuth 检测成功", oauth_check_error: "最近一次 OAuth 检测失败", not_checked: "尚无可用性检测结果",
  oauth_quota_limited: "提供商额度接口受限，当前可用性待确认", oauth_transport_error: "OAuth 检测连接失败，当前可用性待确认",
  sync_failed: "状态同步失败，当前可用性待确认", state_missing: "管理接口尚未提供可用性状态",
};
function availability(session) {
  if (state.syncFailed || state.failedProviders.has(session.provider)) return { state: "unknown", reason: "sync_failed" };
  const value = session.metadata.availability;
  return value && Object.hasOwn(availabilityNames, value.state) ? value : { state: "unknown", reason: "state_missing" };
}
function node(tag, attrs = {}, ...children) {
  const result = document.createElement(tag);
  for (const [key, value] of Object.entries(attrs)) {
    if (key.startsWith("on")) result.addEventListener(key.slice(2), value);
    else if (key === "className") result.className = value;
    else if (key in result) result[key] = value;
    else result.setAttribute(key, value);
  }
  for (const child of children.flat()) if (child != null) result.append(child instanceof Node ? child : document.createTextNode(String(child)));
  return result;
}
async function api(path, options = {}) {
  const response = await fetch(path, { ...options, headers: { "content-type": "application/json", "x-oauth-ui": "1", ...options.headers } });
  const body = await response.json();
  if (!response.ok) throw new Error(body.error || `请求失败 (${response.status})`);
  return body;
}
const post = (path, body = {}) => api(path, { method: "POST", body: JSON.stringify(body) });
function notice(message, kind = "") { $("notice").replaceChildren(...(message ? [node("div", { className: `notice ${kind}` }, message)] : [])); }
function date(value) { if (!value) return "尚未读取"; return new Date(value).toLocaleString("zh-CN", { hour12: false }); }
function shortId(value) { return value ? `${value.slice(0, 8)}…${value.slice(-6)}` : ""; }
function title(session) { return session.metadata.email || session.metadata.subject || "身份信息待读取"; }
function quotaLine(label, remaining, reset) {
  const known = typeof remaining === "number" && Number.isFinite(remaining);
  return node("div", {}, node("div", { className: "quota-line" }, label, node("strong", {}, known ? `${remaining.toFixed(1)}% 剩余` : "未知")),
    known ? node("progress", { max: 100, value: Math.min(100, Math.max(0, remaining)) }) : null,
    reset ? node("div", { className: "muted" }, `重置 ${date(reset * 1000)}`) : null);
}
function quota(session) {
  const m = session.metadata, q = m.quota || {}, bucket = q.buckets?.find((b) => b.is_primary) || q.buckets?.[0];
  const content = node("div", {}, node("div", { className: "plan" }, m.plan || q.plan?.name || q.identity?.subscription_tier || "订阅待读取"));
  if (session.provider === "codex") {
    content.append(quotaLine("短周期", bucket?.primary?.remaining_percent ?? q.primary_remaining_percent, bucket?.primary?.resets_at),
      quotaLine("长周期", bucket?.secondary?.remaining_percent ?? q.secondary_remaining_percent, bucket?.secondary?.resets_at));
    if (q.reset_credits_available != null) content.append(node("div", { className: "muted" }, `重置次数 ${q.reset_credits_available}`));
  } else {
    const used = session.provider === "grok" ? q.usage?.credit_usage_percent : q.usage?.total_percent_used;
    content.append(quotaLine("账期额度", typeof used === "number" ? 100 - used : null));
    if (q.usage?.prepaid_balance_cents != null) content.append(node("div", { className: "muted" }, `预付余额 $${(q.usage.prepaid_balance_cents / 100).toFixed(2)}`));
    if (q.usage?.total_cost_cents != null) content.append(node("div", { className: "muted" }, `账期用量 $${(q.usage.total_cost_cents / 100).toFixed(2)}`));
  }
  content.append(node("div", { className: "muted" }, `更新 ${date(session.checked_at_ms)}`));
  if (session.last_error) content.append(node("div", { className: "muted" }, "额度读取失败，保留上次结果"));
  if (session.status === "active") content.append(node("button", { className: "link-button", onclick: (event) => observe(session, event.currentTarget) }, "读取最新额度"));
  return content;
}
function accountLink(session, previous = false) {
  const account = previous ? session.last_account_name : session.binding?.account_name;
  const url = new URL(`/console/${session.provider === "codex" ? "codex" : "cursor"}/accounts`, state.consoleUrl);
  url.searchParams.set("account", account);
  return node("a", { className: "account-link", href: url.href, target: "_blank", rel: "noreferrer" }, previous ? `原账号：${account}` : account);
}
function render() {
  const all = state.sessions;
  $("stats").replaceChildren(...[["已加载", all.length], ["可用", all.filter((s) => availability(s).state === "available").length], ["当前不可用", all.filter((s) => ["unavailable", "disabled"].includes(availability(s).state)).length], ["未绑定", all.filter((s) => !s.binding && s.status === "active").length], ["已登出", all.filter((s) => s.status === "signed_out").length]].map(([label, count]) => node("div", { className: "stat" }, node("strong", {}, count), node("span", {}, label))));
  $("sync-state").textContent = state.syncFailed || state.failedProviders.size ? `${state.syncFailed ? "状态同步失败" : "部分网关同步失败"} · 上次完整同步 ${date(state.lastSync)}` : state.lastSync ? `已同步 llm-access：${date(state.lastSync)} · 每 15 秒自动更新` : "正在读取 llm-access 状态…";
  const search = $("search").value.trim().toLowerCase(), filter = $("binding").value;
  const rows = all.filter((s) => (!$("provider").value || s.provider === $("provider").value)
    && (!$("availability").value || availability(s).state === $("availability").value)
    && (!filter || (filter === "bound" ? !!s.binding : filter === "signed_out" ? s.status === "signed_out" : !s.binding && s.status === "active"))
    && [s.id, s.metadata.email, s.metadata.subject, s.binding?.account_name, s.last_account_name].filter(Boolean).join(" ").toLowerCase().includes(search));
  $("sessions").replaceChildren(...rows.map((session) => {
    const m = session.metadata, off = session.status === "signed_out", missing = !m.has_access_token, usable = availability(session);
    const expired = m.expires_at_ms != null && m.expires_at_ms <= Date.now();
    const label = off ? "已登出" : missing ? "凭据缺失" : expired ? "访问凭据已过期" : "已登录";
    const binding = session.binding ? node("div", {}, accountLink(session), node("div", { className: "muted" }, `账号状态：${m.account_status || "未知"}`))
      : node("div", {}, node("span", { className: "status off" }, "未绑定账号"), session.last_account_name ? accountLink(session, true) : node("div", { className: "muted" }, "可替换同提供商账号的 OAuth"));
    const status = node("div", {}, node("span", { className: `status ${usable.state === "unavailable" ? "bad" : usable.state === "disabled" ? "off" : usable.state === "unknown" ? "warn" : ""}`, "data-availability": usable.state }, availabilityNames[usable.state]),
      node("div", { className: "muted" }, availabilityReasons[usable.reason] || "查看账号详情了解当前状态"),
      usable.updated_at_ms ? node("div", { className: "muted" }, `状态更新 ${date(usable.updated_at_ms)}`) : null,
      node("div", { className: "muted" }, `登录状态：${label}`),
      node("div", { className: "muted" }, off ? (session.binding ? "账号记录保留" : "登录记录保留") : `到期 ${m.expires_at_ms ? date(m.expires_at_ms) : "未提供"}`),
      node("div", { className: "muted" }, off ? ({ revoked: "上游已确认撤销", local_only: "管理凭据已清除", failed: "上游撤销失败", pending: "上游撤销待确认" }[session.revocation] || "") : (m.has_refresh_token ? "含刷新凭据" : "无刷新凭据")));
    const actions = node("div", { className: "actions" });
    if (session.binding || (!off && !missing)) actions.append(node("button", { onclick: () => replaceDialog(session) }, "替换 OAuth"));
    if (!off) actions.append(node("button", { className: "link-button", onclick: () => logoutDialog(session) }, "登出"));
    return node("tr", {}, node("td", {}, node("div", { className: "provider-tag" }, names[session.provider]), node("div", { className: "identity" }, title(session)),
      node("div", { className: "mono", title: session.id }, `OAuth ${session.id}`)), node("td", {}, quota(session)), node("td", {}, binding), node("td", {}, status), node("td", {}, actions));
  }));
  $("empty").hidden = rows.length > 0;
  $("empty").textContent = state.loading ? "正在读取 OAuth 信息…" : state.errors.length ? "部分管理接口不可用，请查看上方连接信息。" : all.length ? "没有匹配的 OAuth。" : "暂无 OAuth。登录后将显示为未绑定账号。";
}
async function load() {
  if (state.loading) return;
  state.loading = true; $("reload").disabled = true; render();
  try {
    const recovering = state.syncFailed || state.errors.length > 0;
    const response = await api("/api/sessions");
    state.failedProviders = new Set(response.errors.flatMap((error) => error.providers));
    state.sessions = [...response.sessions, ...state.sessions.filter((session) => state.failedProviders.has(session.provider))];
    state.errors = response.errors; state.consoleUrl = response.console_url; state.syncFailed = false;
    if (!state.errors.length) state.lastSync = Date.now();
    if (state.errors.length) notice(state.errors.map((e) => `${e.provider}：${e.error}`).join("；"), "error");
    else if (recovering) notice("");
  } catch (error) { state.syncFailed = true; notice(error.message, "error"); }
  finally { state.loading = false; $("reload").disabled = false; render(); }
}
async function observe(session, button) {
  button.disabled = true; button.textContent = "正在读取…";
  try {
    const response = await post(`/api/sessions/${session.id}/refresh`, { provider: session.provider });
    if (response.error) notice("上游额度读取失败，已保留上次成功结果。", "error");
    await load();
  } catch (error) { notice(error.message, "error"); button.disabled = false; button.textContent = "读取最新额度"; }
}
function showDialog(...children) { $("dialog-content").replaceChildren(...children); if (!$("dialog").open) $("dialog").showModal(); }
function closeDialog() { $("dialog").close(); clearTimeout(state.poll); }
function dialogError(error) { const target = $("dialog-content").querySelector(".dialog-error"); if (target) target.textContent = error.message || error; }
function logoutDialog(session) {
  const submit = node("button", { className: "danger", onclick: async () => {
    submit.disabled = true;
    try {
      const result = await post(`/api/sessions/${session.id}/logout`, { provider: session.provider });
      closeDialog(); const message = session.binding ? "OAuth 已登出，账号已停用并保留。" : "OAuth 已登出，登录记录保留。"; notice(message + (result.revocation === "failed" ? "上游未确认撤销。" : "") + (result.revocation_recorded === false ? "撤销结果暂未保存，请刷新核对。" : ""), result.revocation === "failed" || result.revocation_recorded === false ? "error" : "success"); await load();
    } catch (error) { dialogError(error); submit.disabled = false; }
  } }, "确认登出");
  showDialog(node("h2", {}, "登出 OAuth"), node("p", {}, `${names[session.provider]} · ${title(session)}`),
    node("div", { className: "binding-summary" }, session.binding ? `将清除登录凭据并停用账号「${session.binding.account_name}」。账号、分组和路由配置保留，重新替换 OAuth 后可恢复。` : "将清除这份未绑定的登录凭据，保留 OAuth ID 和登出记录。"),
    node("p", {}, session.provider === "grok" ? "Grok Build 的登出流程仅清除管理凭据。" : "同时向提供商请求撤销这份登录。"),
    node("div", { className: "dialog-error", role: "alert" }), node("div", { className: "dialog-actions" }, node("button", { onclick: closeDialog }, "取消"), submit));
}
function replaceDialog(session) {
  const replacingBound = !!session.binding;
  const options = state.sessions.filter((s) => s.provider === session.provider && s.id !== session.id
    && (replacingBound ? !s.binding && s.status === "active" && s.metadata.has_access_token : !!s.binding));
  const select = node("select", { "aria-label": replacingBound ? "选择新 OAuth" : "选择目标账号" }, node("option", { value: "" }, "请选择"), ...options.map((s) => node("option", { value: s.id }, `${replacingBound ? title(s) : s.binding.account_name} · ${shortId(s.id)}`)));
  const detail = node("div", { className: "binding-summary" }, "请选择要关联的账号与新 OAuth。");
  select.addEventListener("change", () => {
    const other = state.sessions.find((s) => s.id === select.value); if (!other) return;
    const old = replacingBound ? session : other, next = replacingBound ? other : session;
    detail.replaceChildren(node("p", {}, `账号：${old.binding.account_name}`), node("p", {}, `原 OAuth：${title(old)} · ${shortId(old.id)}`), node("p", {}, `新 OAuth：${title(next)} · ${shortId(next.id)}`));
  });
  const submit = node("button", { className: "primary", disabled: !options.length, onclick: async () => {
    if (!select.value) { dialogError("请选择目标。"); return; }
    submit.disabled = true; const other = state.sessions.find((s) => s.id === select.value), old = replacingBound ? session : other, next = replacingBound ? other : session;
    try { await post(`/api/sessions/${old.id}/replace`, { provider: session.provider, new_oauth_id: next.id }); closeDialog(); notice("替换完成。原 OAuth 已变为未绑定，账号策略保持原样。", "success"); await load(); }
    catch (error) { dialogError(error); submit.disabled = false; }
  } }, "确认替换");
  showDialog(node("h2", {}, "替换账号 OAuth"), node("p", {}, "账号名称、分组与限额策略保留。每份 OAuth 同时只能绑定一个账号。"),
    node("div", { className: "fields" }, node("label", {}, replacingBound ? "选择已登录、未绑定的新 OAuth" : "选择要替换的 llm-access 账号", select)), detail,
    !options.length ? node("p", {}, replacingBound ? "尚无同提供商的未绑定 OAuth，请先登录新的 OAuth。" : "尚无同提供商的 llm-access 账号。请先在账号控制台中配置账号。") : null,
    node("div", { className: "dialog-error", role: "alert" }), node("div", { className: "dialog-actions" }, node("button", { onclick: closeDialog }, "取消"), submit));
}
function newLoginDialog() {
  const provider = node("select", {}, ...Object.entries(names).map(([value, label]) => node("option", { value }, label)));
  const submit = node("button", { className: "primary", onclick: async () => {
    submit.disabled = true; submit.textContent = "准备登录…";
    try { const flow = await post("/api/login", { provider: provider.value }); state.login = flow; sessionStorage.setItem("oauth_login_id", flow.id); showLogin(flow); }
    catch (error) { dialogError(error); submit.disabled = false; submit.textContent = "开始登录"; }
  } }, "开始登录");
  showDialog(node("h2", {}, "登录新的 OAuth"), node("p", {}, "登录完成后独立保存为未绑定状态。你可以随后将它用于替换账号 OAuth。"),
    node("div", { className: "fields" }, node("label", {}, "提供商", provider)), node("div", { className: "dialog-error", role: "alert" }),
    node("div", { className: "dialog-actions" }, node("button", { onclick: closeDialog }, "取消"), submit));
}
function showLogin(flow) {
  $("dialog").dataset.phase = flow.phase;
  clearTimeout(state.poll);
  const status = node("p", {}, flow.phase === "save_failed" ? "登录已完成，等待保存。" : flow.phase === "saving" ? "正在保存登录…" : "请在提供商页面完成登录，然后回到此窗口。"), children = [node("h2", {}, `登录 ${names[flow.provider]}`), status];
  children.push(node("a", { className: "primary auth-link", href: flow.prompt.url, target: "_blank", rel: "noreferrer" }, "打开提供商登录页面"));
  children.push(node("p", {}, flow.prompt.user_code ? "在任意设备打开链接，输入以下登录码完成授权。此程序会自动接收结果。" : "在任意设备打开这份一次性链接完成授权。配对信息包含在链接中，此程序会自动接收结果。"));
  if (flow.prompt.user_code) children.push(node("div", { className: "device-code" }, flow.prompt.user_code));
  children.push(node("div", { className: "dialog-error", role: "alert" }, flow.error || ""));
  const cancel = node("button", { disabled: flow.phase === "saving", onclick: async () => {
    try { await api(`/api/login/${flow.id}`, { method: "DELETE" }); sessionStorage.removeItem("oauth_login_id"); state.login = null; closeDialog(); } catch (error) { dialogError(error); }
  } }, flow.phase === "save_failed" ? "放弃未保存的登录" : "取消登录");
  const actions = [cancel];
  if (flow.phase === "save_failed") actions.push(node("button", { className: "primary", onclick: async (event) => { const button = event.currentTarget; button.disabled = true; try { const next = await post(`/api/login/${flow.id}/save`); await updateLogin(next); } catch (error) { dialogError(error); button.disabled = false; } } }, "重试保存"));
  children.push(node("div", { className: "dialog-actions" }, actions)); showDialog(...children);
  if (["pending", "saving"].includes(flow.phase)) state.poll = setTimeout(() => pollLogin(flow.id), 1000);
}
async function updateLogin(flow) {
  state.login = flow;
  if (flow.phase === "saved") {
    sessionStorage.removeItem("oauth_login_id"); state.login = null; closeDialog(); notice("登录已保存，当前未绑定账号。", "success"); await load();
    const session = state.sessions.find((s) => s.id === flow.id); if (session) { await post(`/api/sessions/${session.id}/refresh`, { provider: session.provider }).catch(() => {}); await load(); }
  } else if (flow.phase === "error") { sessionStorage.removeItem("oauth_login_id"); showLogin(flow); }
  else if (!$("dialog").open || flow.phase !== $("dialog").dataset.phase) { $("dialog").dataset.phase = flow.phase; showLogin(flow); }
  else state.poll = setTimeout(() => pollLogin(flow.id), 1000);
}
async function pollLogin(id) { try { await updateLogin(await api(`/api/login/${id}`)); } catch (error) { dialogError(error); } }
$("dialog").addEventListener("cancel", (event) => { if (state.login) event.preventDefault(); });
$("new-login").addEventListener("click", newLoginDialog);
$("reload").addEventListener("click", () => { notice(""); load(); });
for (const name of ["search", "provider", "binding", "availability"]) $(name).addEventListener(name === "search" ? "input" : "change", render);
function syncWhenVisible() { if (!document.hidden && !$("dialog").open) void load(); }
setInterval(syncWhenVisible, 15_000);
document.addEventListener("visibilitychange", () => { if (!document.hidden) syncWhenVisible(); });
$("search").value = new URLSearchParams(location.search).get("account") || "";
(async () => {
  try {
    const params = new URLSearchParams(location.hash.slice(1)), key = params.get("key");
    if (key) { history.replaceState(null, "", location.pathname + location.search); await post("/api/session", { key }); }
    await load(); const id = sessionStorage.getItem("oauth_login_id"); if (id) await updateLogin(await api(`/api/login/${id}`));
  } catch (error) { notice(error.message, "error"); }
})();
