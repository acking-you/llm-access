import type { JsonObject, JsonValue } from "./model";
import { queryString } from "./model";
import { fetchWithLifecycle, PROXY_CHECK_TIMEOUT_MS } from "../request-lifecycle";

const ADMIN_TOKEN_KEY = "llm-access-console-admin-token";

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
    timeoutMs: options?.timeoutMs ?? (isProxyCheckPath(path) ? PROXY_CHECK_TIMEOUT_MS : undefined),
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
  provider: "codex" | "kiro" | "cursor";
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

export const gatewayApi = {
  request,
  setAdminToken(token: string) {
    const normalized = token.trim();
    if (normalized) window.sessionStorage.setItem(ADMIN_TOKEN_KEY, normalized);
    else window.sessionStorage.removeItem(ADMIN_TOKEN_KEY);
  },
  getAdminToken: () => adminToken(),
  health: () => request<JsonObject>("/healthz", undefined, { trackRoute: false }),
  config: () => request<JsonObject>("/admin/llm-gateway/config"),
  updateConfig: (body: JsonObject) =>
    request<JsonObject>("/admin/llm-gateway/config", json("POST", body)),
  keys: (provider: "codex" | "kiro", query = "") =>
    request<JsonObject>(`/admin/${provider === "codex" ? "llm" : "kiro"}-gateway/keys${query}`),
  accounts: (provider: "codex" | "kiro", query = "") =>
    request<JsonObject>(`/admin/${provider === "codex" ? "llm" : "kiro"}-gateway/accounts${query}`),
  accountUsage: (provider: "codex" | "kiro", accountName: string) =>
    request<JsonObject>(
      `/admin/${provider === "codex" ? "llm" : "kiro"}-gateway/accounts/${encodeURIComponent(accountName)}/usage-rollup`,
    ),
  modelPrices: () => request<JsonObject>("/admin/llm-access/model-prices"),
  accountStatuses: (query = "") =>
    request<JsonObject>(`/admin/kiro-gateway/accounts/statuses${query}`),
  groups: (provider: "codex" | "kiro", query = "") =>
    request<JsonObject>(`/admin/${provider === "codex" ? "llm" : "kiro"}-gateway/account-groups${query}`),
  groupOptions: (provider: "codex" | "kiro") =>
    request<JsonValue>(`/admin/${provider === "codex" ? "llm" : "kiro"}-gateway/account-group-options`),
  proxyConfigs: () => request<JsonObject>("/admin/llm-gateway/proxy-configs"),
  proxyBindings: () => request<JsonObject>("/admin/llm-gateway/proxy-bindings"),
  models: () => request<JsonObject>("/admin/kiro-gateway/models"),
  model: (modelId: string) =>
    request<JsonObject>(`/admin/kiro-gateway/models/${encodeURIComponent(modelId)}`),
  upstreams: () => request<JsonObject>("/admin/kiro-gateway/anthropic-upstreams"),
  cacheStats: () => request<JsonObject>("/admin/kiro-gateway/cache-stats"),
  dispatchCache: () => request<JsonObject>("/admin/llm-gateway/dispatch-cache"),
  usage: (query: UsageQuery) => {
    const root = query.provider === "codex" ? "llm" : "kiro";
    return request<JsonObject>(
      `/admin/${root}-gateway/usage${queryString({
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
      })}`,
    );
  },
  usageDetail: (provider: "codex" | "kiro" | "cursor", id: string) => {
    const root = provider === "codex" ? "llm" : provider === "kiro" ? "kiro" : "cursor";
    return request<JsonObject>(`/admin/${root}-gateway/usage/${encodeURIComponent(id)}`);
  },
  cursorStatus: () => request<JsonObject>("/admin/cursor-gateway/status"),
  cursorAccounts: () => request<JsonObject>("/admin/cursor-gateway/accounts"),
  cursorUsage: () => request<JsonObject>("/admin/cursor-gateway/usage"),
  usageFilters: () => request<JsonObject>("/admin/llm-gateway/usage/filter-options"),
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
