import type { JsonObject, JsonValue } from "./model";
import { queryString } from "./model";
import { fetchWithLifecycle, PROXY_CHECK_TIMEOUT_MS } from "../request-lifecycle";

const ADMIN_TOKEN_KEY = "llm-access-console-admin-token";
// A Kiro sync may try several accounts, each bounded server-side at 30 seconds.
const MODEL_CATALOG_SYNC_TIMEOUT_MS = 130_000;

function configuredBase(): string {
  const raw = import.meta.env.VITE_LLM_ACCESS_ADMIN_BASE as string | undefined;
  return raw?.trim().replace(/\/+$/, "") ?? "";
}

function requestUrl(path: string): string {
  return `${configuredBase()}${path}`;
}

function adminToken(): string {
  return window.sessionStorage.getItem(ADMIN_TOKEN_KEY)?.trim() ?? "";
}

function isProxyCheckPath(path: string): boolean {
  return path.includes("/proxy-configs/") && path.includes("/check/");
}

function includesCursorAccountRefresh(path: string, init?: RequestInit): boolean {
  return (path.startsWith("/admin/cursor-gateway/accounts") || path.startsWith("/admin/antigravity-gateway/accounts")) && (
    path.includes("/rate-limit-reset-credits") || init?.method === "POST" || init?.method === "PATCH"
  );
}

async function request<T extends JsonValue>(
  path: string,
  init?: RequestInit,
  options?: { trackRoute?: boolean; timeoutMs?: number },
): Promise<T> {
  const token = adminToken();
  const response = await fetchWithLifecycle(requestUrl(path), {
    ...init,
    credentials: "same-origin",
    headers: {
      ...(init?.body ? { "content-type": "application/json" } : {}),
      ...(token ? { "x-admin-token": token } : {}),
      ...(init?.headers ?? {}),
    },
  }, {
    ...options,
    // Grok may acquire a browser clearance before the billing read, renew once
    // after a challenge, and refresh allowance after a redemption.
    timeoutMs: options?.timeoutMs ?? (isProxyCheckPath(path) ? PROXY_CHECK_TIMEOUT_MS
      : includesCursorAccountRefresh(path, init) ? 300_000 : undefined),
  });
  if (!response.ok) {
    const body = await response.text();
    let message = body.trim();
    try {
      const parsed = JSON.parse(body) as { error?: string; message?: string };
      message = parsed.error ?? parsed.message ?? message;
    } catch {
      // Keep the plain-text upstream error.
    }
    throw new Error(message || `${response.status} ${response.statusText}`);
  }
  if (response.status === 204) return {} as T;
  return (await response.json()) as T;
}

function json(method: string, body?: JsonValue): RequestInit {
  return {
    method,
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  };
}

export interface UsageQuery {
  provider?: "codex" | "kiro" | "cursor" | "antigravity" | "";
  limit?: number;
  offset?: number;
  key_id?: string;
  model?: string;
  account_name?: string;
  endpoint?: string;
  status_code?: string;
  status_kind?: string;
  source?: string;
  start_ms?: number;
  end_ms?: number;
}

export type InventoryProvider = "codex" | "kiro" | "cursor" | "antigravity";

export function providerAdminRoot(provider: InventoryProvider): string {
  if (provider === "codex") return "llm";
  return provider;
}

export const gatewayApi = {
  request,
  setAdminToken(token: string) {
    const normalized = token.trim();
    if (normalized) window.sessionStorage.setItem(ADMIN_TOKEN_KEY, normalized);
    else window.sessionStorage.removeItem(ADMIN_TOKEN_KEY);
  },
  getAdminToken: () => adminToken(),
  health: () => request<JsonObject>("/healthz", undefined, { trackRoute: false }),
  turnState: () => request<JsonObject>("/admin/llm-gateway/turn-state"),
  config: () => request<JsonObject>("/admin/llm-gateway/config"),
  updateConfig: (body: JsonObject) =>
    request<JsonObject>("/admin/llm-gateway/config", json("POST", body)),
  keys: (provider: InventoryProvider, query = "") => {
    const params = new URLSearchParams(query);
    params.set("provider_type", provider);
    return request<JsonObject>(`/admin/${providerAdminRoot(provider)}-gateway/keys?${params}`);
  },
  accounts: (provider: InventoryProvider, query = "") =>
    request<JsonObject>(`/admin/${providerAdminRoot(provider)}-gateway/accounts${query}`),
  accountUsage: (provider: InventoryProvider, accountName: string) =>
    request<JsonObject>(
      `/admin/${providerAdminRoot(provider)}-gateway/accounts/${encodeURIComponent(accountName)}/usage-rollup`,
    ),
  modelPrices: () => request<JsonObject>("/admin/llm-access/model-prices"),
  accountStatuses: (query = "") =>
    request<JsonObject>(`/admin/kiro-gateway/accounts/statuses${query}`),
  groups: (provider: InventoryProvider, query = "") =>
    request<JsonObject>(`/admin/${providerAdminRoot(provider)}-gateway/account-groups${query}`),
  groupOptions: (provider: InventoryProvider) =>
    request<JsonValue>(`/admin/${providerAdminRoot(provider)}-gateway/account-group-options`),
  proxyConfigs: () => request<JsonObject>("/admin/llm-gateway/proxy-configs"),
  proxyBindings: () => request<JsonObject>("/admin/llm-gateway/proxy-bindings"),
  models: () => request<JsonObject>("/admin/kiro-gateway/models"),
  codexModelCatalog: () => request<JsonObject>("/admin/llm-gateway/model-catalog"),
  syncCodexModelCatalog: (accountName = "") =>
    request<JsonObject>(
      `/admin/llm-gateway/model-catalog/sync${queryString({ account_name: accountName.trim() })}`,
      json("POST"),
      { timeoutMs: MODEL_CATALOG_SYNC_TIMEOUT_MS },
    ),
  kiroModelCatalog: () => request<JsonObject>("/admin/kiro-gateway/model-catalog"),
  syncKiroModelCatalog: (accountName = "") =>
    request<JsonObject>(
      `/admin/kiro-gateway/model-catalog/sync${queryString({ account_name: accountName.trim() })}`,
      json("POST"),
      { timeoutMs: MODEL_CATALOG_SYNC_TIMEOUT_MS },
    ),
  model: (modelId: string) =>
    request<JsonObject>(`/admin/kiro-gateway/models/${encodeURIComponent(modelId)}`),
  upstreams: () => request<JsonObject>("/admin/kiro-gateway/anthropic-upstreams"),
  cacheStats: () => request<JsonObject>("/admin/kiro-gateway/cache-stats"),
  dispatchCache: () => request<JsonObject>("/admin/llm-gateway/dispatch-cache"),
  usage: (query: UsageQuery) => {
    return request<JsonObject>(
      `/admin/llm-gateway/usage${queryString({
        limit: query.limit ?? 50,
        offset: query.offset ?? 0,
        key_id: query.key_id,
        model: query.model,
        account_name: query.account_name,
        endpoint: query.endpoint,
        status_code: query.status_code,
        status_kind: query.status_kind,
        source: query.source,
        start_ms: query.start_ms,
        end_ms: query.end_ms,
        provider_type: query.provider || undefined,
      })}`,
    );
  },
  usageDetail: (_provider: "codex" | "kiro" | "cursor" | "antigravity" | "" | undefined, id: string) =>
    request<JsonObject>(`/admin/llm-gateway/usage/${encodeURIComponent(id)}`),
  moderationSessionsByReviewId: (reviewId: string) =>
    request<JsonObject>(`/admin/llm-gateway/moderation/banned-sessions${queryString({ q: reviewId, status: "all", limit: 5 })}`),
  usageFilters: (provider: UsageQuery["provider"] = "") =>
    request<JsonObject>(`/admin/llm-gateway/usage/filter-options${queryString({ provider_type: provider || undefined })}`),
  metrics: (providerType: string, source: string, window: string) =>
    request<JsonObject>(
      `/admin/llm-gateway/usage/metrics${queryString({
        provider_type: providerType === "all" ? undefined : providerType,
        source,
        window,
        top_limit: 10,
      })}`,
    ),
  proxyTraffic: (args: {
    providerType: string;
    source: string;
    startMs: number;
    endMs: number;
    bucketMs: number;
    proxyConfigId?: string;
  }) =>
    request<JsonObject>(
      `/admin/llm-gateway/usage/proxy-traffic${queryString({
        provider_type: args.providerType === "all" ? undefined : args.providerType,
        source: args.source,
        start_ms: args.startMs,
        end_ms: args.endMs,
        bucket_ms: args.bucketMs,
        proxy_config_id: args.proxyConfigId,
      })}`,
    ),
  journalStatus: () => request<JsonObject>("/admin/llm-access/usage-journal/status"),
  journalPreview: (limit = 50, offset = 0) =>
    request<JsonObject>(`/admin/llm-access/usage-journal/preview${queryString({ limit, offset })}`),
  tokenRequests: (query = "") =>
    request<JsonObject>(`/admin/llm-gateway/token-requests${query}`),
  contributionRequests: (query = "") =>
    request<JsonObject>(`/admin/llm-gateway/account-contribution-requests${query}`),
  sponsorRequests: (query = "") =>
    request<JsonObject>(`/admin/llm-gateway/sponsor-requests${query}`),
  mutate: (path: string, method: "POST" | "PATCH" | "DELETE", body?: JsonValue) =>
    request<JsonObject>(path, json(method, body)),
};
