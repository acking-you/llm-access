import type { JsonObject, JsonValue } from "./model";
import { isObject, queryString } from "./model";
import { fetchAndReadWithLifecycle, fetchWithLifecycle, PROXY_CHECK_TIMEOUT_MS } from "../request-lifecycle";

import type { PoolView, ReviewSample, SampleResponse, ReviewPoolPolicy } from "./review-pool";
import type { SecurityBrief, SecurityQuery } from "./kiro-security";
import type { AccessPage, CheckPage } from "./claude-access";
import type { CreditDay, CreditOverview } from "./kiro-credits";
import type { ChatInput, ChatKey, ChatModels, ChatUpdate } from "./chat-stream";

export type Reviewer = {
  review_pool?: ReviewPoolPolicy;
  id: string;
  name: string;
  review_opencode_key_id: string | null;
};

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

async function request<T extends JsonValue>(
  path: string,
  init?: RequestInit,
  options?: { trackRoute?: boolean; timeoutMs?: number; readBody?: boolean },
): Promise<T> {
  const token = adminToken();
  const config: RequestInit = {
    ...init,
    credentials: "same-origin",
    headers: {
      ...(init?.body ? { "content-type": "application/json" } : {}),
      ...(token ? { "x-admin-token": token } : {}),
      ...(init?.headers ?? {}),
    },
  };
  const lifecycle = {
    trackRoute: options?.trackRoute,
    timeoutMs: options?.timeoutMs ?? (isProxyCheckPath(path) ? PROXY_CHECK_TIMEOUT_MS : undefined),
  };
  if (options?.readBody) {
    return fetchAndReadWithLifecycle(requestUrl(path), config, lifecycle, decodeResponse<T>);
  }
  return decodeResponse<T>(await fetchWithLifecycle(requestUrl(path), config, lifecycle));
}

async function decodeResponse<T extends JsonValue>(response: Response): Promise<T> {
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

export type ArchiveScan = { completed: number; segments: number };

function nextArchiveSlice(signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    signal?.throwIfAborted();
    const abort = () => {
      clearTimeout(timer);
      reject(signal?.reason);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", abort);
      resolve();
    }, 250);
    signal?.addEventListener("abort", abort, { once: true });
  });
}

// Only a progress envelope advances this loop. Every read has a separate
// lifecycle and releases the shared query slot before the next slice.
async function usagePage(url: string, signal?: AbortSignal, progress?: (scan: ArchiveScan) => void) {
  const deadline = Date.now() + 5 * 60_000;
  let furthest = 0;
  let stalled = 0;
  for (let attempt = 0; attempt < 160 && Date.now() < deadline; attempt++) {
    signal?.throwIfAborted();
    const page = await request<JsonObject>(url, { signal }, { readBody: true });
    signal?.throwIfAborted();
    if (!("archive_scan" in page)) return page;
    const scan = page.archive_scan;
    if (!isObject(scan) || "events" in page || "total" in page ||
        typeof scan.completed !== "number" || !Number.isSafeInteger(scan.completed) ||
        typeof scan.segments !== "number" || !Number.isSafeInteger(scan.segments) ||
        scan.completed < 1 || scan.completed >= scan.segments) {
      throw new Error("无法确认归档进度，请重新查询。");
    }
    stalled = scan.completed > furthest ? 0 : stalled + 1;
    if (stalled >= 4) break;
    furthest = Math.max(furthest, scan.completed);
    progress?.({ completed: scan.completed, segments: scan.segments });
    await nextArchiveSlice(signal);
  }
  throw new Error("归档统计尚未完成，请缩小时间范围或重新查询。");
}

export interface UsageQuery {
  review_routes?: boolean;
  harness?: string;
  harness_signature?: string;
  provider?: "kiro" | "cursor" | "opencode" | "";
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

export const inventoryProviders = ["kiro", "cursor", "opencode"] as const;
export type InventoryProvider = (typeof inventoryProviders)[number];

export function isInventoryProvider(value: unknown): value is InventoryProvider {
  return inventoryProviders.some((provider) => value === provider);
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
  creditOverview: (signal: AbortSignal) => request<CreditOverview>(
    "/admin/kiro-gateway/credit-overview", { signal }, { readBody: true }),
  creditDay: (day: number, signal: AbortSignal) => request<CreditDay>(
    "/admin/llm-gateway/usage/kiro-credits?days_ago=" + day, { signal }, { readBody: true, timeoutMs: 60_000 }),
  chatKeys: (signal: AbortSignal) => request<ChatKey[]>(
    "/admin/kiro-gateway/chat/keys", { signal }, { readBody: true }),
  chatModels: (key_id: string, signal: AbortSignal) => request<ChatModels>(
    "/admin/kiro-gateway/chat/models", { ...json("POST", { key_id }), signal }, { readBody: true }),
  chatTurn: (turn: ChatInput, signal: AbortSignal, receive: (update: ChatUpdate) => void) => {
    const token = adminToken();
    return fetchAndReadWithLifecycle(requestUrl("/admin/kiro-gateway/chat/turn"), {
      ...json("POST", turn), signal, credentials: "same-origin", cache: "no-store", redirect: "error",
      headers: { "content-type": "application/json", accept: "text/event-stream",
        ...(token ? { "x-admin-token": token } : {}) },
    }, { timeoutMs: 600_000 }, async response => {
      const { readChat } = await import("./chat-stream");
      await readChat(response, receive);
    });
  },
  kiroRefusals: (signal: AbortSignal) => request<import("./kiro-refusals").RefusalPage>(
    "/admin/kiro-gateway/refusals", { signal }),
  kiroSecurityBrief: (query: SecurityQuery, signal: AbortSignal, limit = 12) => request<SecurityBrief>(
    "/admin/kiro-gateway/security-brief" + queryString({ ...query, limit }), { signal }),
  kiroAccountEmails: (offset: number, signal: AbortSignal) => request<import("./claude-access").EmailPage>(
    "/admin/kiro-gateway/accounts?limit=200&offset=" + offset, { signal }, { readBody: true }),
  claudeAccess: (offset: number, signal: AbortSignal) => request<AccessPage>(
    "/admin/kiro-gateway/claude-access?limit=200&offset=" + offset, { signal }),
  checkClaudeAccess: (accounts: string[], signal: AbortSignal) => request<CheckPage>(
    "/admin/kiro-gateway/claude-access/refresh", { ...json("POST", { accounts, force: true }), signal }, { timeoutMs: 40_000 }),
  config: (signal?: AbortSignal) => request<JsonObject>("/admin/llm-gateway/config", { signal }),
  reviewPool: (signal: AbortSignal, offset?: number) => request<PoolView>(
    "/admin/llm-gateway/review-pool" + (offset === undefined ? "" : "/refresh?offset=" + offset),
    { signal, method: offset === undefined ? "GET" : "POST" }, { timeoutMs: 45_000 }),
  saveReviewPool: (view: PoolView, enabled: boolean, models: string[]) =>
    request<{ reviewer_id: string; policy: ReviewPoolPolicy | null }>("/admin/llm-gateway/review-pool",
      json("POST", { reviewer_id: view.reviewer_id, enabled, expected: view.enabled ? view.policy : null, policy: { models } })),
  reviewSample: (kind: ReviewSample) => request<SampleResponse>("/admin/llm-gateway/review-pool/sample", json("POST", kind), { timeoutMs: 40_000 }),
  reviewKeys: (
    signal: AbortSignal,
    options: { provider?: "kiro" | "opencode"; id?: string; q?: string; offset?: number } = {},
  ) => request<{
    selected: Reviewer | null;
    choices: Reviewer[];
    next_offset: number | null;
  }>(`/admin/llm-gateway/review-keys${queryString(options)}`, { signal }),
  updateConfig: (body: JsonObject) =>
    request<JsonObject>("/admin/llm-gateway/config", json("POST", body)),
  keys: (provider: InventoryProvider, query = "", signal?: AbortSignal) => {
    const params = new URLSearchParams(query);
    params.set("provider_type", provider);
    return request<JsonObject>(`/admin/${provider}-gateway/keys?${params}`, { signal });
  },
  accounts: (provider: InventoryProvider, query = "") =>
    request<JsonObject>(`/admin/${provider}-gateway/accounts${query}`),
  accountUsage: (provider: InventoryProvider, accountName: string) =>
    request<JsonObject>(
      `/admin/${provider}-gateway/accounts/${encodeURIComponent(accountName)}/usage-rollup`,
    ),
  modelPrices: (signal?: AbortSignal) => request<JsonObject>("/admin/llm-access/model-prices", { signal }),
  accountStatuses: (query = "") =>
    request<JsonObject>(`/admin/kiro-gateway/accounts/statuses${query}`),
  groups: (provider: InventoryProvider, query = "") =>
    request<JsonObject>(`/admin/${provider}-gateway/account-groups${query}`),
  groupOptions: (provider: InventoryProvider) =>
    request<JsonValue>(`/admin/${provider}-gateway/account-group-options`),
  proxyConfigs: (signal?: AbortSignal) => request<JsonObject>("/admin/llm-gateway/proxy-configs", { signal }),
  proxyBindings: (signal?: AbortSignal) => request<JsonObject>("/admin/llm-gateway/proxy-bindings", { signal }),
  models: () => request<JsonObject>("/admin/kiro-gateway/models"),
  kiroModelCatalog: (signal?: AbortSignal) => request<JsonObject>("/admin/kiro-gateway/model-catalog", { signal }),
  syncKiroModelCatalog: (accountName = "") =>
    request<JsonObject>(
      `/admin/kiro-gateway/model-catalog/sync${queryString({ account_name: accountName.trim() })}`,
      json("POST"),
      { timeoutMs: MODEL_CATALOG_SYNC_TIMEOUT_MS },
    ),
  model: (modelId: string) =>
    request<JsonObject>(`/admin/kiro-gateway/models/${encodeURIComponent(modelId)}`),
  upstreams: () => request<JsonObject>("/admin/kiro-gateway/anthropic-upstreams"),
  cacheStats: (signal?: AbortSignal) => request<JsonObject>("/admin/kiro-gateway/cache-stats", { signal }),
  dispatchCache: () => request<JsonObject>("/admin/llm-gateway/dispatch-cache"),
  usage: (query: UsageQuery, signal?: AbortSignal, progress?: (scan: ArchiveScan) => void) => {
    return usagePage(
      `/admin/llm-gateway/usage${queryString({
        progressive: (query.source === "archive" || query.source === "all") && !!(query.review_routes || query.harness),
        limit: query.limit ?? 50,
        offset: query.offset ?? 0,
        review_routes: query.review_routes,
        harness: query.harness,
        harness_signature: query.harness_signature,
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
      signal,
      progress,
    );
  },
  liveUsage: ({ provider, ...query }: UsageQuery, limit: number, since: string, signal: AbortSignal) =>
    request<JsonObject>(`/admin/llm-gateway/usage${queryString({
      ...query, provider_type: provider || undefined, view: "live", since: since || undefined, limit, offset: 0,
    })}`, { signal }, { readBody: true, timeoutMs: 8000 }),
  usageDetail: (id: string, signal?: AbortSignal) =>
    request<JsonObject>(`/admin/llm-gateway/usage/${encodeURIComponent(id)}?view=inspect`,
      { signal }, { readBody: true }),
  usageFullDetail: (id: string, signal: AbortSignal) =>
    request<JsonObject>(`/admin/llm-gateway/usage/${encodeURIComponent(id)}`,
      { signal }, { readBody: true, timeoutMs: 240_000 }),
  moderationSessionsByReviewId: (reviewId: string) =>
    request<JsonObject>(`/admin/llm-gateway/moderation/banned-sessions${queryString({ q: reviewId, status: "all", limit: 5 })}`),
  usageFilters: (query: Pick<UsageQuery, "provider" | "source" | "harness" | "harness_signature" | "start_ms" | "end_ms">, signal: AbortSignal) =>
    request<JsonObject>(`/admin/llm-gateway/usage/filter-options${queryString({
      provider_type: query.provider, source: query.source,
      harness: query.harness, harness_signature: query.harness_signature,
      start_ms: query.start_ms, end_ms: query.end_ms,
    })}`, { signal }),
  metrics: (providerType: string, source: string, window: string, signal?: AbortSignal) =>
    request<JsonObject>(
      `/admin/llm-gateway/usage/metrics${queryString({
        provider_type: providerType === "all" ? undefined : providerType,
        source,
        window,
        top_limit: 10,
      })}`,
      { signal },
    ),
  proxyTraffic: (args: {
    providerType: string;
    source: string;
    startMs: number;
    endMs: number;
    bucketMs: number;
    proxyConfigId?: string;
  }, signal?: AbortSignal) =>
    request<JsonObject>(
      `/admin/llm-gateway/usage/proxy-traffic${queryString({
        provider_type: args.providerType === "all" ? undefined : args.providerType,
        source: args.source,
        start_ms: args.startMs,
        end_ms: args.endMs,
        bucket_ms: args.bucketMs,
        proxy_config_id: args.proxyConfigId,
      })}`,
      { signal },
    ),
  journalStatus: (signal?: AbortSignal) => request<JsonObject>("/admin/llm-access/usage-journal/status", { signal }),
  journalPreview: (limit = 50, offset = 0, signal?: AbortSignal) =>
    request<JsonObject>(`/admin/llm-access/usage-journal/preview${queryString({ limit, offset })}`, { signal }),
  tokenRequests: (query = "", signal?: AbortSignal) =>
    request<JsonObject>(`/admin/llm-gateway/token-requests${query}`, { signal }),
  sponsorRequests: (query = "", signal?: AbortSignal) =>
    request<JsonObject>(`/admin/llm-gateway/sponsor-requests${query}`, { signal }),
  mutate: (path: string, method: "POST" | "PATCH" | "DELETE", body?: JsonValue) =>
    request<JsonObject>(path, json(method, body)),
};
