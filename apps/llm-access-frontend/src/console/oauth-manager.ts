import { gatewayApi, type InventoryProvider } from "./gateway-api";
import type { JsonObject } from "./model";

/** Open the isolated OAuth manager after obtaining a short-lived gateway grant. */
export async function openOAuthManagerWindow(provider: InventoryProvider | "grok", account?: string, autoLogin = false): Promise<void> {
  const popup = window.open("about:blank", "_blank");
  if (!popup) throw new Error("请允许此页面打开新窗口，然后重试。");
  popup.opener = null;
  popup.document.title = "正在打开 OAuth 管理";
  popup.document.body.textContent = "正在打开 OAuth 管理…";
  try {
    const target = new URL(import.meta.env.VITE_LLM_OAUTH_URL || "http://127.0.0.1:19194");
    const loopback = ["127.0.0.1", "[::1]", "localhost"].includes(target.hostname);
    if (target.username || target.password || (target.protocol !== "https:" && !(loopback && target.protocol === "http:"))) {
      throw new Error("请使用 HTTPS 或本机 OAuth 管理地址。");
    }
    const gateway = provider === "grok" ? "cursor" : provider;
    target.searchParams.set("provider", provider);
    if (autoLogin) target.searchParams.set("action", "login");
    if (account) target.searchParams.set("account", account);
    const grant = await gatewayApi.request<JsonObject>(`/admin/${gateway}-gateway/oauth/browser-session`, {
      method: "POST", body: JSON.stringify({ audience: target.origin }),
    }, { trackRoute: false });
    if (typeof grant.ticket !== "string" || !grant.ticket) throw new Error("无法取得 OAuth 管理入口，请重试。");
    const hash = new URLSearchParams({ ticket: grant.ticket, provider });
    if (autoLogin) hash.set("action", "login");
    target.hash = hash.toString();
    if (!popup.closed) popup.location.replace(target.href);
  } catch (error) {
    popup.close();
    throw error;
  }
}
