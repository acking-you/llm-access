import type {
  ExtractResponse,
  KeywordCandidate,
  LoopSettingsPatch,
  ModelProbeInput,
  ModelProfile,
  ModelProfileInput,
  ModerationAllowlistKeywordsPage,
  ModerationCategoriesResponse,
  ModerationKeywordsPage,
  ReviewedSessionsPage,
  ReviewItem,
  ReviewItemSummary,
  ReviewLoopState,
  ReviewEvent,
  ReviewPrompt,
  RunDetail,
  RunRequest,
  ReviewRun,
  SessionGroupsPage,
} from "./types";
import { fetchWithLifecycle } from "./request-lifecycle";

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetchWithLifecycle(path, {
    ...init,
    headers: {
      "content-type": "application/json",
      ...(init?.headers ?? {}),
    },
  });
  if (!response.ok) {
    const body = await response.text();
    let message = body.trim();
    try {
      const parsed = JSON.parse(body) as { error?: string; message?: string };
      message = parsed.error ?? parsed.message ?? message;
    } catch {
      // Keep plain-text upstream errors.
    }
    throw new Error(message || `${response.status} ${response.statusText}`);
  }
  return (await response.json()) as T;
}

export const api = {
  profiles: () => request<ModelProfile[]>("/api/ai-review/model-profiles"),
  createProfile: (input: ModelProfileInput) =>
    request<ModelProfile>("/api/ai-review/model-profiles", {
      method: "POST",
      body: JSON.stringify(input),
    }),
  patchProfile: (id: number, input: Partial<ModelProfileInput>) =>
    request<ModelProfile>(`/api/ai-review/model-profiles/${id}`, {
      method: "PATCH",
      body: JSON.stringify(input),
    }),
  deleteProfile: (id: number) =>
    request<{ deleted: boolean; profile: ModelProfile }>(
      `/api/ai-review/model-profiles/${id}`,
      {
        method: "DELETE",
        body: "{}",
      },
    ),
  probeModels: (input: ModelProbeInput) =>
    request<string[]>("/api/ai-review/model-profiles/probe-models", {
      method: "POST",
      body: JSON.stringify(input),
    }),
  testProfile: (id: number) =>
    request<{ ok: boolean; latency_ms: number; models: string[] }>(
      `/api/ai-review/model-profiles/${id}/test`,
      { method: "POST", body: "{}" },
    ),
  providerModels: (id: number) =>
    request<string[]>(`/api/ai-review/model-profiles/${id}/models`),
  loop: (signal?: AbortSignal) => request<ReviewLoopState>("/api/ai-review/loop", { signal }),
  patchLoop: (input: LoopSettingsPatch) =>
    request<ReviewLoopState>("/api/ai-review/loop", {
      method: "PATCH",
      body: JSON.stringify(input),
    }),
  startLoop: (input: LoopSettingsPatch) =>
    request<ReviewLoopState>("/api/ai-review/loop/start", {
      method: "POST",
      body: JSON.stringify(input),
    }),
  stopLoop: () =>
    request<ReviewLoopState>("/api/ai-review/loop/stop", {
      method: "POST",
      body: "{}",
    }),
  runLoopOnce: () =>
    request<{ run: ReviewRun | null }>("/api/ai-review/loop/run-once", {
      method: "POST",
      body: "{}",
    }),
  runs: () => request<ReviewRun[]>("/api/ai-review/runs?limit=50"),
  startRun: (input: RunRequest) =>
    request<ReviewRun>("/api/ai-review/runs", {
      method: "POST",
      body: JSON.stringify(input),
    }),
  runDetail: (id: string) => request<RunDetail>(`/api/ai-review/runs/${id}`),
  runItems: (id: string) =>
    request<ReviewItemSummary[]>(`/api/ai-review/runs/${id}/items`),
  cancelRun: (id: string) =>
    request<{ cancelled: boolean }>(`/api/ai-review/runs/${id}/cancel`, {
      method: "POST",
      body: "{}",
    }),
  events: (id: string, afterId = 0) =>
    request<ReviewEvent[]>(`/api/ai-review/runs/${id}/events?after_id=${afterId}`),
  item: (id: string) => request<ReviewItem>(`/api/ai-review/items/${id}`),
  rollbackItem: (id: string) =>
    request<ReviewItem>(`/api/ai-review/items/${id}/rollback`, {
      method: "POST",
      body: "{}",
    }),
  importKeywords: (id: string, candidates: KeywordCandidate[]) =>
    request<ReviewItem>(`/api/ai-review/items/${id}/import-keywords`, {
      method: "POST",
      body: JSON.stringify({ candidates }),
    }),
  bannedSessions: (params: {
    status?: string;
    search?: string;
    reviewed?: "all" | "ai" | "human" | "reviewed" | "none";
    group?: string;
    order?: "asc" | "desc";
    limit?: number;
    offset?: number;
  }, signal?: AbortSignal) => {
    const q = new URLSearchParams();
    q.set("status", params.status ?? "banned");
    q.set("reviewed", params.reviewed ?? "all");
    q.set("order", params.order ?? "desc");
    q.set("limit", String(params.limit ?? 100));
    q.set("offset", String(params.offset ?? 0));
    if (params.search) q.set("search", params.search);
    if (params.group) q.set("group", params.group);
    return request<ReviewedSessionsPage>(`/api/ai-review/banned-sessions?${q.toString()}`, { signal });
  },
  sessionGroups: (params: {
    status?: string;
    search?: string;
    reviewed?: "all" | "ai" | "human" | "reviewed" | "none";
    order?: "asc" | "desc";
    limit?: number;
    offset?: number;
  }) => {
    const q = new URLSearchParams();
    q.set("status", params.status ?? "banned");
    q.set("reviewed", params.reviewed ?? "all");
    q.set("order", params.order ?? "desc");
    q.set("limit", String(params.limit ?? 50));
    q.set("offset", String(params.offset ?? 0));
    if (params.search) q.set("search", params.search);
    return request<SessionGroupsPage>(`/api/ai-review/session-groups?${q.toString()}`);
  },
  reviewContentGroup: (groupKey: string, banned: boolean, note?: string) =>
    request<{ updated: number; banned: boolean }>(
      `/api/ai-review/session-groups/${encodeURIComponent(groupKey)}/review`,
      { method: "POST", body: JSON.stringify({ banned, note }) },
    ),
  packet: (id: number) =>
    request<unknown>(`/api/ai-review/banned-sessions/${id}/packet`),
  reviewSession: (id: number, banned: boolean, note?: string) =>
    request<{ reviewed: boolean; banned: boolean }>(
      `/api/ai-review/moderation/sessions/${id}/review`,
      { method: "POST", body: JSON.stringify({ banned, note }) },
    ),
  sessionReview: (id: number) =>
    request<ReviewItem | null>(`/api/ai-review/moderation/sessions/${id}/review`),
  sessionReviewSummary: (id: number) =>
    request<ReviewItemSummary | null>(
      `/api/ai-review/moderation/sessions/${id}/review-summary`,
    ),
  prompts: () => request<ReviewPrompt[]>("/api/ai-review/prompts"),
  patchPrompt: (slot: string, content: string) =>
    request<ReviewPrompt>(`/api/ai-review/prompts/${encodeURIComponent(slot)}`, {
      method: "PATCH",
      body: JSON.stringify({ content }),
    }),
  moderationKeywords: (limit: number, offset: number, q: string, signal?: AbortSignal) =>
    request<ModerationKeywordsPage>(
      `/api/ai-review/moderation/keywords?limit=${limit}&offset=${offset}&q=${encodeURIComponent(q)}`,
      { signal },
    ),
  importKeywords2: (body: { content: string; format: string; note?: string; categories: string[] }) =>
    request<{ inserted: number; duplicates: number; parsed: number }>(
      "/api/ai-review/moderation/keywords",
      { method: "POST", body: JSON.stringify(body) },
    ),
  deleteKeyword: (id: number) =>
    request<{ deleted: boolean }>(`/api/ai-review/moderation/keywords/${id}`, { method: "DELETE" }),
  moderationAllowlist: (limit: number, offset: number, q: string, signal?: AbortSignal) =>
    request<ModerationAllowlistKeywordsPage>(
      `/api/ai-review/moderation/allowlist?limit=${limit}&offset=${offset}&q=${encodeURIComponent(q)}`,
      { signal },
    ),
  importAllowlist: (body: { content: string; format: string; note?: string }) =>
    request<{ inserted: number; duplicates: number; parsed: number }>(
      "/api/ai-review/moderation/allowlist",
      { method: "POST", body: JSON.stringify(body) },
    ),
  deleteAllowlistKeyword: (id: number) =>
    request<{ deleted: boolean }>(`/api/ai-review/moderation/allowlist/${id}`, {
      method: "DELETE",
    }),
  moderationCategories: (signal?: AbortSignal) =>
    request<ModerationCategoriesResponse>("/api/ai-review/moderation/categories", { signal }),
  addCategories: (
    categories: { code: string; label: string; description?: string; severity?: string }[],
  ) =>
    request<unknown>("/api/ai-review/moderation/categories", {
      method: "POST",
      body: JSON.stringify({ categories }),
    }),
  deleteCategory: (code: string) =>
    request<{ deleted: boolean }>(`/api/ai-review/moderation/categories/${encodeURIComponent(code)}`, {
      method: "DELETE",
    }),
  extractKeywords: (body: { text?: string; banned_session_id?: number; model_profile_id?: number }) =>
    request<ExtractResponse>("/api/ai-review/moderation/extract-keywords", {
      method: "POST",
      body: JSON.stringify(body),
    }),
};
