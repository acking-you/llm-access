export type ModelProvider = "openai-compatible" | "anthropic";

export interface ModelProfile {
  id: number;
  name: string;
  provider: ModelProvider;
  base_url: string;
  model: string;
  api_key_env: string;
  has_api_key: boolean;
  temperature: number | null;
  max_tokens: number | null;
  timeout_ms: number;
  is_default: boolean;
  disabled: boolean;
  last_test_status: string | null;
  last_test_latency_ms: number | null;
  last_test_error: string | null;
  last_tested_at_ms: number | null;
  created_at_ms: number;
  updated_at_ms: number;
}

export type ModelProfileInput = Pick<
  ModelProfile,
  | "name"
  | "provider"
  | "base_url"
  | "model"
  | "api_key_env"
  | "temperature"
  | "max_tokens"
  | "timeout_ms"
  | "is_default"
  | "disabled"
> & {
  api_key?: string | null;
};

export interface ModelProbeInput {
  model_profile_id?: number | null;
  provider: ModelProvider;
  base_url: string;
  api_key_env: string;
  api_key?: string | null;
}

export interface RunRequest {
  model_profile_id: number | null;
  status: string;
  search: string;
  limit: number;
  dry_run: boolean;
  rerun_reviewed: boolean;
}

export interface LoopSettingsPatch {
  enabled?: boolean;
  interval_seconds?: number;
  batch_limit?: number;
  active_profile_id?: number | null;
}

export interface ReviewLoopState {
  id: number;
  enabled: boolean;
  interval_seconds: number;
  batch_limit: number;
  active_profile_id: number | null;
  current_run_id: string | null;
  last_run_id: string | null;
  last_tick_at_ms: number | null;
  next_tick_at_ms: number | null;
  last_error: string | null;
  created_at_ms: number;
  updated_at_ms: number;
}

export interface ReviewRun {
  id: string;
  status: string;
  model_profile_id: number | null;
  model_profile_snapshot: unknown;
  filter_status: string;
  filter_search: string;
  limit_rows: number;
  dry_run: boolean;
  rerun_reviewed: boolean;
  total_sessions: number;
  reviewed_sessions: number;
  unbanned_sessions: number;
  kept_banned_sessions: number;
  keywords_inserted: number;
  failure_count: number;
  error: string | null;
  started_at_ms: number | null;
  completed_at_ms: number | null;
  created_at_ms: number;
  updated_at_ms: number;
}

export interface ReviewItemBase {
  id: string;
  run_id: string;
  banned_session_id: number;
  hit_key: string;
  session_key: string;
  session_id: string;
  matched_keyword: string;
  review_fingerprint: string;
  item_status: string;
  decision: string | null;
  confidence: number | null;
  parsed_response: unknown;
  suggested_keywords: unknown;
  inserted_keywords: unknown;
  action_status: string | null;
  action_summary: string | null;
  error: string | null;
  rollback_status: string | null;
  rollback_note: string | null;
  rolled_back_at_ms: number | null;
  created_at_ms: number;
  updated_at_ms: number;
}

export interface ReviewItemSummary extends ReviewItemBase {
  matched_categories: string[];
  matched_context: string;
  packet_mode: string;
  truncation_reason: string | null;
  original_review_text_chars: number | null;
  kept_review_text_chars: number | null;
  omitted_preview_items: string[];
}

export interface ReviewItem extends ReviewItemBase {
  review_packet: unknown;
  prompt: string;
  raw_response: string;
}

export interface RunDetail {
  run: ReviewRun;
  items: ReviewItem[];
}

export interface ReviewEvent {
  id: number;
  run_id: string;
  item_id: string | null;
  event_type: string;
  level: string;
  message: string;
  payload: unknown;
  created_at_ms: number;
}

export interface ModerationBannedSession {
  id: number;
  hit_key: string;
  session_key: string;
  provider: string;
  key_id: string;
  key_name: string;
  session_id: string;
  matched_keyword: string;
  matched_categories: string[];
  matched_context: string;
  endpoint: string;
  model: string;
  status: string;
  review_note: string | null;
  banned_at_ms: number;
}

export interface ModerationBannedSessionsPage {
  sessions: ModerationBannedSession[];
  total: number;
  limit: number;
  offset: number;
  has_more: boolean;
}

export interface KeywordCandidate {
  keyword: string;
  categories: string[];
  rationale: string;
  confidence: number;
}

export interface ReviewPrompt {
  id: number;
  slot: string;
  name: string;
  description: string;
  content: string;
  updated_by: string;
  created_at_ms: number;
  updated_at_ms: number;
}

export interface ModerationKeyword {
  id: number;
  keyword: string;
  categories: string[];
  note: string | null;
  source: string;
  created_at_ms: number;
}

export interface ModerationAllowlistKeyword {
  id: number;
  keyword: string;
  note: string | null;
  source: string;
  created_at_ms: number;
}

export interface ModerationCategory {
  code: string;
  label: string;
  description: string;
  severity: string;
  created_at_ms: number;
}

export interface ModerationGateStats {
  loaded: boolean;
  keyword_count: number;
  allowlist_keyword_count: number;
  banned_session_count: number;
  suppressed_hit_count: number;
  blocked_requests_total: number;
  persist_failures_total?: number;
  loaded_at_ms?: number | null;
}

export interface ModerationKeywordsPage {
  keywords: ModerationKeyword[];
  total: number;
  limit: number;
  offset: number;
  has_more: boolean;
  stats: ModerationGateStats;
}

export interface ModerationAllowlistKeywordsPage {
  allowlist_keywords: ModerationAllowlistKeyword[];
  total: number;
  limit: number;
  offset: number;
  has_more: boolean;
  stats: ModerationGateStats;
}

export interface ModerationCategoriesResponse {
  categories: ModerationCategory[];
}

// (ModerationKeywordsPage is defined above.)

export interface ExtractedKeyword {
  keyword: string;
  categories: string[];
  severity: string;
  rationale: string;
}

export interface ExtractResponse {
  candidates: ExtractedKeyword[];
  model: string;
  raw_response: string;
}

export interface ReviewedSession {
  id: number;
  hit_key: string;
  session_key: string;
  provider: string;
  key_name: string;
  session_id: string;
  matched_keyword: string;
  matched_categories: string[];
  content_group_key: string;
  status: string;
  banned_at_ms: number;
  reviewed_at_ms: number | null;
  review_note: string | null;
  human_reviewed: boolean;
  review_decision: string | null;
  review_status: string | null;
  review_rolled_back: boolean;
}

export interface ReviewedSessionsPage {
  sessions: ReviewedSession[];
  total: number;
  limit: number;
  offset: number;
  has_more: boolean;
}

/** A cluster of banned sessions sharing identical normalized dialogue. */
export interface SessionGroup {
  group_key: string;
  content_group_key: string;
  representative_id: number;
  member_count: number;
  banned_count: number;
  latest_banned_at_ms: number;
  earliest_banned_at_ms: number;
  matched_keyword: string;
  matched_categories: string[];
  session_id: string;
  provider: string;
  ai_reviewed: boolean;
  human_reviewed: boolean;
  ai_decision: string | null;
}

export interface SessionGroupsPage {
  groups: SessionGroup[];
  total: number;
  limit: number;
  offset: number;
  has_more: boolean;
}
