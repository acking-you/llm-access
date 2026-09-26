"use strict";
const $ = (id) => document.getElementById(id);
const state = { sessions: [], errors: [], failedProviders: new Set(), consoleUrl: "", login: null, loginStarting: false, poll: null, loading: false, lastSync: null, syncFailed: false };
const names = { codex: "Codex", cursor: "Cursor", grok: "Grok Build", grok_bot: "Grok Bot", antigravity: "Antigravity (Google)" };
const availabilityNames = { available: "可用", unavailable: "不可用", disabled: "已停用", unknown: "待确认" };
const availabilityReasons = {
  account_active: "llm-access 账号当前可用", account_disabled: "llm-access 已停用此账号", account_unavailable: "llm-access 标记账号不可用",
  credentials_rejected: "llm-access 确认凭据失效", credentials_missing: "缺少登录凭据", credentials_expired: "凭据已过期且未启用刷新",
  account_refresh_error: "llm-access 记录了刷新异常", account_check_error: "llm-access 最近检测失败", account_state_unknown: "llm-access 尚未提供已知状态",
  account_missing: "未读取到绑定账号", refresh_pending: "凭据已过期，等待刷新结果", signed_out: "OAuth 已登出",
  oauth_check_succeeded: "最近一次 OAuth 检测成功", oauth_check_error: "最近一次 OAuth 检测失败", not_checked: "尚无可用性检测结果",
  oauth_quota_limited: "提供商额度接口受限，当前可用性待确认", oauth_transport_error: "OAuth 检测连接失败，当前可用性待确认",
  sync_failed: "状态同步失败，当前可用性待确认", state_missing: "管理接口尚未提供可用性状态",
  inference_credentials_missing: "OAuth 已登录，尚未绑定 Bot 推理续期凭据",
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
  if (!response.ok) {
    const error = new Error(body.error || `请求失败 (${response.status})`);
    error.status = response.status;
    throw error;
  }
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
    if (session.provider === "grok_bot") {
      const usage = q.usage || {};
      if (usage.uses_pooled_enterprise_allowance === true) content.append(node("div", {}, "企业共享额度"));
      else if (usage.has_non_zero_included_limit === false) content.append(node("div", {}, "无套餐内额度"));
      else content.append(quotaLine("周套餐内额度", typeof used === "number" ? Math.max(0, Math.min(100, 100 - used)) : null));
      content.append(node("div", { className: "muted" }, usage.has_available_usage === true ? "上游额度标志：可用" : usage.has_available_usage === false ? "上游额度标志：不可用" : "可用额度待刷新"));
      if (usage.has_available_usage === true && used >= 100) content.append(node("div", { className: "muted" }, "套餐内已用尽，实际推理仍可能受限"));
      content.append(node("div", { className: "muted" }, `按需付费：${usage.on_demand_enabled === true ? "已启用" : usage.on_demand_enabled === false ? "未启用" : "未知"}`));
    } else content.append(quotaLine("账期额度", typeof used === "number" ? 100 - used : null));
    if (q.usage?.period_end) content.append(node("div", {className: "muted"}, `重置 ${new Date(q.usage.period_end).toLocaleString("zh-CN", {hour12: false})}`));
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
  const section = session.provider === "codex" ? "codex" : session.provider === "antigravity" ? "antigravity" : "cursor";
  const url = new URL(`/console/${section}/accounts`, state.consoleUrl);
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
      session.provider === "grok_bot" ? node("div", { className: "muted" }, m.has_inference_renewal_credential ? "Legacy Box credential: saved (optional)" : "Agent API uses OAuth; no Box credential required") : null,
      node("div", { className: "muted" }, off ? (session.binding ? "账号记录保留" : "登录记录保留") : `到期 ${m.expires_at_ms ? date(m.expires_at_ms) : "未提供"}`),
      node("div", { className: "muted" }, off ? ({ revoked: "上游已确认撤销", local_only: "管理凭据已清除", failed: "上游撤销失败", pending: "上游撤销待确认" }[session.revocation] || "") : (m.has_refresh_token ? "含刷新凭据" : "无刷新凭据")));
    const actions = node("div", { className: "actions" });
    if (session.provider === "antigravity" && !session.binding && !off && !missing) actions.append(node("button", { onclick: () => createManagedAccountDialog(session) }, "创建账号"));
    if (session.provider === "grok_bot" && !off && !missing) actions.append(node("button", { onclick: () => inferenceCredentialDialog(session) }, "Legacy Box credential"));
    if (session.binding || (!off && !missing)) actions.append(node("button", { onclick: () => replaceDialog(session) }, "替换 OAuth"));
    if (!off) actions.append(node("button", { className: "link-button", onclick: () => logoutDialog(session) }, "登出"));
    return node("tr", {}, node("td", {}, node("div", { className: "provider-tag" }, names[session.provider]), node("div", { className: "identity" }, title(session)),
      node("div", { className: "mono", title: session.id }, `OAuth ${session.id}`),
      session.provider === "grok_bot" ? node("div", { className: "muted" }, "Cursor 登录 · Grok/X 权益可关联") : null,
      session.provider === "grok_bot" && m.subject ? node("div", { className: "mono", title: m.subject }, `上游身份 ${m.subject}`) : null), node("td", {}, quota(session)), node("td", {}, binding), node("td", {}, status), node("td", {}, actions));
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
function showDialog(...children) {
  $("dialog-content").replaceChildren(...children);
  const heading = $("dialog-content").querySelector("h2");
  if (heading) { heading.id = "dialog-title"; $("dialog").setAttribute("aria-labelledby", heading.id); }
  if (!$("dialog").open) $("dialog").showModal();
}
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
function inferenceCredentialDialog(session) {
  const input = node("input", { type: "password", autocomplete: "off", "aria-label": "Bot 推理续期凭据" });
  const submit = node("button", { className: "primary", onclick: async () => {
    if (!input.value.trim()) { dialogError("请输入此账号的官方 Bot 云端推理续期凭据。"); return; }
    submit.disabled = true;
    try {
      await post(`/api/sessions/${session.id}/inference-credential`, { provider: session.provider, renewal_credential: input.value });
      input.value = ""; closeDialog(); notice("Bot 推理身份已验证并绑定，OAuth ID 保留。", "success"); await load();
    } catch (error) { dialogError(error); submit.disabled = false; }
  } }, "验证并绑定");
  showDialog(node("h2", {}, "绑定 Grok Bot 推理身份"),
    node("p", {}, "高级配置：使用此账号官方 Bot 云端电脑签发的推理续期凭据。普通 Cursor/Grok 登录 Token 不能代替；服务会验证上游身份一致后保存，并自动续期短期推理 Token。"),
    node("p", {}, "绑定不会增加额度或启用按需付费。官方云端电脑重建或凭据撤销后，需要重新绑定。"),
    node("label", {}, "推理续期凭据", input), node("div", { className: "dialog-error", role: "alert" }),
    node("div", { className: "dialog-actions" }, node("button", { onclick: closeDialog }, "取消"), submit));
}
function newLoginDialog() {
  const provider = node("select", { "aria-label": "登录提供商" }, ...Object.entries(names).map(([value, label]) => node("option", { value }, label)));
  const method = node("select", { "aria-label": "授权方式" }, node("option", {value: "authorization_code"}, "授权码（可远程粘贴回调）"), node("option", {value: "remote"}, "设备码"));
  const methodField = node("label", {hidden: true}, "授权方式", method);
  const hint = node("p", {className: "muted"});
  const description = node("p");
  const requestedProvider = new URLSearchParams(location.search).get("provider");
  if (requestedProvider && Object.hasOwn(names, requestedProvider)) provider.value = requestedProvider;
  provider.onchange = () => {
    methodField.hidden = provider.value !== "grok";
    description.textContent = provider.value === "antigravity" ? "登录完成后会自动创建 Antigravity 账号并加入路由，可直接调用模型。" : "登录完成后独立保存为未绑定状态。你可以随后将它用于替换账号 OAuth。";
    if (provider.value === "antigravity") {
      method.value = "authorization_code";
      hint.textContent = "Google OAuth 授权：点击登录链接，在浏览器完成授权后会自动回调并保存账号，无需复制地址或配置 OAuth。";
    } else {
      hint.textContent = provider.value === "grok_bot" ? "使用 Cursor 账号在浏览器授权；已绑定 Grok 订阅的账号也从此登录。无需本机回调，完成后自动获取登录结果。" : provider.value === "grok" ? "授权码模式：浏览器完成授权后，复制地址栏中的完整 localhost 回调地址，即使页面无法打开，也可粘贴回来。" : "在浏览器完成授权后自动获取登录结果。";
    }
  };
  provider.onchange();
  const cancel = node("button", { onclick: closeDialog }, "取消");
  const submit = node("button", { className: "primary", onclick: async () => {
    state.loginStarting = true; submit.disabled = true; cancel.disabled = true; provider.disabled = true;
    submit.replaceChildren(node("span", { className: "login-spinner", "aria-hidden": "true" }), "准备登录…"); dialogError("");
    try {
      const flow = await post("/api/login", { provider: provider.value, method: (provider.value === "grok" || provider.value === "antigravity") ? method.value : "remote" });
      sessionStorage.setItem("oauth_login_id", flow.id); await updateLogin(flow);
    } catch (error) { dialogError(error); submit.disabled = false; cancel.disabled = false; provider.disabled = false; submit.textContent = "开始登录"; }
    finally { state.loginStarting = false; }
  } }, "开始登录");
  showDialog(node("h2", {}, "登录新的 OAuth"), description,
    node("div", { className: "fields" }, node("label", {}, "提供商", provider), methodField), hint, node("div", { className: "dialog-error", role: "alert" }),
    node("div", { className: "dialog-actions" }, cancel, submit));
}
function loginCopyButton(field, label, feedback) {
  let reset;
  const button = node("button", { onclick: async () => {
    clearTimeout(reset); button.disabled = true; button.textContent = `复制${label}`;
    try {
      await navigator.clipboard.writeText(field.value);
      button.textContent = "已复制"; feedback.textContent = `${label}已复制。`;
    } catch {
      field.focus(); field.select(); feedback.textContent = `无法自动复制，已选中${label}，请手动复制。`;
    } finally {
      button.disabled = false; reset = setTimeout(() => { button.textContent = `复制${label}`; }, 2000);
    }
  } }, `复制${label}`);
  return button;
}
function createManagedAccountDialog(session) {
  const name = node("input", { value: `antigravity-${session.id}`, "aria-label": "账号名", autocomplete: "off" });
  const submit = node("button", { className: "primary", onclick: async () => {
    submit.disabled = true;
    try { await post(`/api/sessions/${session.id}/managed-account`, {provider: "antigravity", account_name: name.value}); await load(); closeDialog(); }
    catch (error) { dialogError(error); submit.disabled = false; }
  } }, "保存账号");
  showDialog(node("h2", {}, "使用已保存的 OAuth 创建账号"), node("p", {}, "无需再次登录。账号将使用并发 4、每分钟 60 次请求和继承代理；保存后可在账号页调整。"), name,
    node("div", { className: "dialog-error", role: "alert" }), node("div", { className: "dialog-actions" }, node("button", {onclick: closeDialog}, "取消"), submit));
}
function waitingForLogin(flow) { return ["pending", "ready", "saving"].includes(flow.phase); }
function scheduleLoginPoll(flow, delay = 1000) {
  clearTimeout(state.poll);
  if (waitingForLogin(flow)) state.poll = setTimeout(() => pollLogin(flow.id), delay);
}
function showLogin(flow) {
  $("dialog").dataset.phase = flow.phase; $("dialog").dataset.loginId = flow.id;
  clearTimeout(state.poll);
  const saved = flow.phase === "saved", failed = ["error", "save_failed"].includes(flow.phase);
  const messages = {
    pending: ["等待你完成登录", "请保持此窗口打开。在其他浏览器完成授权后，这里会自动更新。"],
    ready: ["授权已完成", "正在保存这份 OAuth，请稍候…"],
    saving: ["授权已完成", "正在保存这份 OAuth，请稍候…"],
    saved: ["登录成功", flow.provider === "antigravity" ? "Antigravity OAuth 已保存并自动导入账号，现在可以直接调用模型。" : `${names[flow.provider]} OAuth 已保存，当前未绑定账号。`],
    save_failed: ["授权已完成，尚未保存", "请重试保存，无需再次登录提供商。"],
    error: ["登录未完成", "本次登录已结束，请关闭后重新发起登录。"],
  };
  const [heading, description] = messages[flow.phase] || messages.error;
  const children = [node("h2", {}, saved ? "登录成功" : `登录 ${names[flow.provider]}`)];
  if (flow.prompt.accepts_callback && flow.phase === "pending") {
    const input = node("textarea", {placeholder: "粘贴完整回调 URL 或授权码", "aria-label": "授权回调", autocomplete: "off"});
    const button = node("button", {className: "primary", onclick: async () => {
      button.disabled = true;
      try { await post(`/api/login/${flow.id}/callback`, {callback: input.value}); input.value = ""; button.textContent = "已提交，正在兑换…"; }
      catch (error) { dialogError(error); button.disabled = false; }
    }}, "提交授权码");
    children.push(node("p", {}, "在其他设备完成授权后，将地址栏回调 URL 粘贴到这里。"), input, button);
  }

  if (flow.phase === "pending") {
    children.push(node("p", {}, flow.prompt.user_code ? "复制链接到任意浏览器或其他设备，输入登录码完成授权；也可以直接打开登录页面。" : flow.prompt.accepts_callback ? "打开下方链接完成授权，然后将浏览器地址栏中的完整回调地址粘贴回来。" : "点击下方链接在浏览器完成授权，授权结果会自动取得并保存。"));
    const feedback = node("p", { className: "copy-feedback", role: "status", "aria-live": "polite" });
    const url = node("textarea", { id: "login-url", className: "login-url", rows: 3, readOnly: true, spellcheck: false, value: flow.prompt.url, onfocus: (event) => event.currentTarget.select() });
    children.push(node("div", { className: "login-field" }, node("label", { htmlFor: "login-url" }, "登录链接"), url,
      node("div", { className: "login-field-actions" }, loginCopyButton(url, "链接", feedback),
        node("a", { className: "auth-link", href: flow.prompt.url, target: "_blank", rel: "noreferrer" }, "打开登录页面 ↗"))));
    if (flow.prompt.user_code) {
      const code = node("input", { id: "login-code", className: "login-code", type: "text", readOnly: true, spellcheck: false, value: flow.prompt.user_code, onfocus: (event) => event.currentTarget.select() });
      children.push(node("div", { className: "login-field" }, node("label", { htmlFor: "login-code" }, "登录码"),
        node("div", { className: "login-field-actions" }, code, loginCopyButton(code, "登录码", feedback))));
    }
    children.push(feedback);
  }
  children.push(node("div", { className: `login-status${saved ? " success" : failed ? " failed" : ""}`, role: "status", "aria-live": "polite" },
    node("span", { className: waitingForLogin(flow) ? "login-spinner" : "login-symbol", "aria-hidden": "true" }, saved ? "✓" : failed ? "!" : ""),
    node("div", {}, node("strong", {}, heading), node("p", {}, description))));
  if (flow.phase === "pending" && flow.expires_at_ms) children.push(node("p", { className: "login-expiry" }, `有效期至 ${date(flow.expires_at_ms)}`));
  if (saved) {
    children.push(node("p", {}, flow.provider === "antigravity" ? "账号已自动导入并启用路由；可以在 Antigravity 账号页面调整并发、RPM 和代理。" : "现在可以在列表中选择这份 OAuth，用于替换已有账号的登录。"),
      node("div", { className: "mono" }, `OAuth ${flow.id}`),
      node("div", { className: "dialog-actions" }, node("button", { onclick: closeDialog }, "完成"),
        node("button", { className: "primary", onclick: () => {
          $("search").value = flow.id;
          for (const id of ["provider", "binding", "availability"]) $(id).value = "";
          render(); closeDialog();
        } }, "查看此 OAuth")));
    showDialog(...children); return;
  }
  children.push(node("div", { className: "dialog-error", role: "alert" }, flow.error || ""));
  const cancel = node("button", { disabled: ["ready", "saving"].includes(flow.phase), onclick: async () => {
    cancel.disabled = true; clearTimeout(state.poll);
    if (flow.phase === "error") {
      sessionStorage.removeItem("oauth_login_id"); state.login = null; closeDialog();
      await api(`/api/login/${flow.id}`, { method: "DELETE" }).catch(() => {}); return;
    }
    try {
      await api(`/api/login/${flow.id}`, { method: "DELETE" });
      if (state.login?.id !== flow.id) return;
      sessionStorage.removeItem("oauth_login_id"); state.login = null; closeDialog();
    } catch (error) { if (state.login?.id === flow.id) { dialogError(error); cancel.disabled = false; scheduleLoginPoll(state.login); } }
  } }, flow.phase === "save_failed" ? "放弃未保存的登录" : flow.phase === "error" ? "关闭" : "取消登录");
  const actions = [cancel];
  if (flow.phase === "save_failed") actions.push(node("button", { className: "primary", onclick: async () => {
    await updateLogin({ ...flow, phase: "saving", error: null });
    try { const next = await post(`/api/login/${flow.id}/save`); if (state.login?.id === flow.id) await updateLogin(next); }
    catch { if (state.login?.id === flow.id) dialogError("暂时无法确认保存结果，正在自动查询。请保持此窗口打开。"); }
  } }, "重试保存"));
  children.push(node("div", { className: "dialog-actions" }, actions)); showDialog(...children);
  scheduleLoginPoll(flow);
}
async function updateLogin(flow) {
  state.login = flow;
  if (flow.phase === "saved") {
    sessionStorage.removeItem("oauth_login_id"); state.login = null; showLogin(flow); notice(flow.provider === "antigravity" ? "Antigravity 登录成功，账号已自动导入并启用路由。" : `${names[flow.provider]} 登录成功，OAuth 已保存为未绑定账号。`, "success"); await load();
    const session = state.sessions.find((s) => s.id === flow.id); if (session) { await post(`/api/sessions/${session.id}/refresh`, { provider: session.provider }).catch(() => {}); await load(); }
  } else if (flow.phase === "error") { sessionStorage.removeItem("oauth_login_id"); showLogin(flow); }
  else if (!$("dialog").open || flow.phase !== $("dialog").dataset.phase || flow.id !== $("dialog").dataset.loginId) showLogin(flow);
  else { dialogError(flow.error || ""); scheduleLoginPoll(flow); }
}
async function pollLogin(id) {
  try {
    const flow = await api(`/api/login/${id}`);
    if (state.login?.id === id) await updateLogin(flow);
  } catch (error) {
    if (state.login?.id !== id) return;
    if (error.status && error.status < 500 && error.status !== 429) await updateLogin({ ...state.login, phase: "error", error: error.message });
    else { dialogError("暂时无法读取登录结果，正在自动重试。请保持此窗口打开。"); scheduleLoginPoll(state.login, 3000); }
  }
}
$("dialog").addEventListener("cancel", (event) => { if (state.login || state.loginStarting) event.preventDefault(); });
$("new-login").addEventListener("click", newLoginDialog);
$("reload").addEventListener("click", () => { notice(""); load(); });
for (const name of ["search", "provider", "binding", "availability"]) $(name).addEventListener(name === "search" ? "input" : "change", render);
function syncWhenVisible() { if (!document.hidden && !$("dialog").open) void load(); }
setInterval(syncWhenVisible, 15_000);
document.addEventListener("visibilitychange", () => { if (!document.hidden) syncWhenVisible(); });
$("search").value = new URLSearchParams(location.search).get("account") || "";
(async () => {
  try {
    const params = new URLSearchParams(location.hash.slice(1)), key = params.get("key"), ticket = params.get("ticket");
    if (ticket || key) {
      history.replaceState(null, "", location.pathname + location.search);
      if (ticket) {
        const provider = params.get("provider");
        await post("/api/console-session", { ticket, ...(provider ? { provider } : {}) });
      }
      else await post("/api/session", { key });
    }
    await load();
    const id = sessionStorage.getItem("oauth_login_id");
    if (id) await updateLogin(await api(`/api/login/${id}`));
    else if (new URLSearchParams(location.search).get("action") === "login") newLoginDialog();
  } catch (error) { notice(error.message, "error"); }
})();
