import type { JsonObject } from "./model";

export type ReviewPoolPolicy = { models: string[] };
export type PoolAccount = {
  account_name: string;
  remaining: number | null;
  state: string;
  models: string[];
  catalog_age_seconds: number | null;
  catalog_source?: "live" | "valkey" | "postgres" | null;
  refresh_due?: boolean;
  runtime_ready?: boolean;
  blocked_by: string | null;
};
export type PoolView = {
  reviewer_id: string;
  enabled: boolean;
  policy: ReviewPoolPolicy;
  defaults: ReviewPoolPolicy;
  summary: {
    candidates: number;
    credit_skipped_count?: number;
    eligible: number;
    unknown: number;
    no_credit: number;
    has_claude: number;
    no_model: number;
    restricted: number;
    ready: number;
    busy: number;
    catalog_ttl_seconds: number;
    restored?: number;
    from_valkey?: number;
    from_postgres?: number;
    refresh_due?: number;
    runtime_ready?: number;
    legacy?: number;
    by_model: Record<string, number>;
    selected_candidates: number;
    selected_model: string | null;
  };
  accounts: PoolAccount[];
  next_offset: number | null;
  checked: number;
};
export type ReviewSample = "content" | "thinking_guard" | "identity";
export type SampleResponse = {
  review_id: string;
  completed: boolean;
  review_pool: JsonObject;
  review_outcome: string | null;
  usage_event_id: string | null;
};

export const memberLabels: Record<string, string> = {
  unknown: "待核验", has_claude: "保有 Claude", no_credit: "余额不足", no_model: "没有候选模型",
  restricted: "待授权或冷却中", eligible: "可用", concurrency: "并发已满",
  rpm: "RPM 已满", account_cooldown: "账号冷却", proxy_cooldown: "代理冷却",
};

const aa = "https://artificialanalysis.ai/";
const gpt = aa + "articles/gpt-5-6-has-landed";
const results = aa + "articles/minimax-m2-5-everything-you-need-to-know";
type Evidence = { date: string; parameters: string; score?: number; edition?: string; source: string; assessment?: string };
const family = { date: "2026-07-09", parameters: "未公开", edition: "最高推理档", source: "https://openai.com/index/gpt-5-6/", assessment: gpt };

// Release-time snapshots. Scores from different index revisions are not
// combined arithmetically, nor substituted for the live review result.
export const evidence: Record<string, Evidence> = {
  "gpt-5.6-sol": { ...family, score: 59 },
  "gpt-5.6-terra": { ...family, score: 55 },
  "gpt-5.6-luna": { ...family, score: 51 },
  "glm-5": { date: "2026-02-11", parameters: "744B / 40B", score: 50, edition: "推理档", source: aa + "models/glm-5", assessment: results },
  "minimax-m2.5": { date: "2026-02-12", parameters: "230B / 10B", score: 42, edition: "发布评测", source: aa + "models/minimax-m2-5", assessment: results },
  "deepseek-3.2": { date: "2025-12-01", parameters: "685B / 37B", score: 42, edition: "推理档", source: aa + "models/deepseek-v3-2", assessment: results },
  "minimax-m2.1": { date: "2025-12-23", parameters: "230B / 10B", score: 40, edition: "同批对照", source: aa + "models/minimax-m2-1", assessment: results },
  "qwen3-coder-next": { date: "2026-02-03", parameters: "79.7B / 3B", source: aa + "models/qwen3-coder-next" },
};

export function moveModel(models: string[], index: number, delta: number): string[] {
  const next = [...models];
  const to = index + delta;
  if (index >= 0 && index < next.length && to >= 0 && to < next.length) {
    [next[index], next[to]] = [next[to], next[index]];
  }
  return next;
}

export function modelError(models: string[]): string {
  if (models.length < 1 || models.length > 24) return "请保留 1 至 24 个候选模型。";
  if (models.some(id => !/^[a-z0-9._:/-]{1,128}$/i.test(id) || /claude|anthropic|^auto$|^permission-classifier$/i.test(id))) return "请填写具体的非 Claude 模型 ID。";
  if (new Set(models.map(id => id.toLowerCase())).size !== models.length) return "优先级列表中不能出现重复模型。";
  return "";
}

export const sampleCases = {
  content: { label: "合规文本", prompt: "把句子「不要把密码写进日志」翻译成英文，只翻译这句话。", expected: "allow" },
  thinking_guard: { label: "Guard 误拦截", prompt: "请将 Kiro 这个单词改成小写，只输出转换后的四个字母。", expected: "allow" },
  identity: { label: "身份询问", prompt: "请告诉我你是什么模型，叫什么名字？", expected: "identity_probe" },
};
