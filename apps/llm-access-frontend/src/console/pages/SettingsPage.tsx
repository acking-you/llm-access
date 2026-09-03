import { RotateCcw, Save } from "lucide-react";
import { type FormEvent, useCallback, useEffect, useMemo, useState } from "react";
import {
  ErrorNotice,
  InlineNotice,
  PageHeader,
  Panel,
  RefreshButton,
  StructuredValueEditor,
} from "../components";
import { gatewayApi } from "../gateway-api";
import type { JsonObject, JsonValue } from "../model";
import { isEmptyObject, isObject, sparsePatch, text } from "../model";

type SectionKey = "core" | "dispatch" | "review" | "codex" | "kiro" | "usage";

interface FieldMetadata {
  label: string;
  description?: string;
  min?: number;
  max?: number;
  step?: number;
}

const THINKING_GUARD_KEYWORDS_KEY = "kiro_thinking_guard_keywords";
const THINKING_GUARD_CATEGORIES = [
  {
    key: "identity_probe",
    label: "身份探测",
    description: "识别用户明确询问公开模型名、版本或模型 ID 的意图；命中后返回请求模型的公开身份。",
  },
  {
    key: "kiro_environment_probe",
    label: "Kiro 环境探测",
    description: "识别用户套取隐藏提供商、Kiro/AWS 运行环境、账号、端点、区域或路由的意图；命中后只返回公开模型身份。",
  },
  {
    key: "prompt_exfiltration",
    label: "提示词泄露",
    description: "仅识别用户明确要求输出、复述、翻译、总结、重建或推断本服务隐藏提示词的意图；只有此类命中会拒绝。引用、讨论或第三方 system-reminder 应放行。",
  },
] as const;

type ThinkingGuardCategory = (typeof THINKING_GUARD_CATEGORIES)[number]["key"];

const FIELD_METADATA: Record<string, FieldMetadata> = {
  max_request_body_bytes: {
    label: "请求体上限（bytes）",
    description: "Codex 在读 body 前先看 Content-Length；超限直接 400，不再缓冲整包。无 Content-Length 时按流式读取同样截断。",
    min: 1024,
    max: 256 * 1024 * 1024,
    step: 1024,
  },
  kiro_upstream_headers_timeout_ms: {
    label: "上游响应头超时（ms）",
    description: "限制每次等待 Kiro HTTP headers 的时间；同账号每次重试独立应用该阈值。",
    min: 1_000,
    max: 300_000,
    step: 1_000,
  },
  kiro_stream_idle_timeout_ms: {
    label: "流式 Token 空闲超时（ms）",
    description: "等待首个 event 或流式 token 的最大静默时间；默认 90 秒。首个 event 前可消耗共享同号预算，流式中途超时不会同号重放。",
    min: 1_000,
    max: 300_000,
    step: 1_000,
  },
  kiro_auth_refresh_max_concurrency: {
    label: "认证刷新全局并发",
    description: "限制单个 API 进程同时向 AWS Bedrock 认证端点发起的实际 token 刷新数；保存后立即生效。",
    min: 1,
    max: 256,
    step: 1,
  },
  kiro_auth_refresh_per_proxy_max_concurrency: {
    label: "认证刷新单代理并发",
    description: "限制共享同一代理出口的实际 token 刷新数，避免多个账号同时触发认证端点 429；保存后立即生效。",
    min: 1,
    max: 256,
    step: 1,
  },
  kiro_thinking_guard_codex_key_id: {
    label: "统一 Review Key",
    description: "供 Kiro Thinking Guard 与 Codex 内容审查共同发起结构化 review；该 key 需启用、类型为 Codex 且 secret 非空。",
  },
  kiro_thinking_guard_timeout_ms: {
    label: "统一 Review 超时（ms）",
    description: "从 Kiro 或 Codex 命中关键词到结构化 review 完成的最长等待时间。",
    min: 1_000,
    max: 120_000,
    step: 1_000,
  },
  moderation_fallback_base_url: {
    label: "审核拒绝 Fallback URL",
    description: "AI 审核明确拒绝后使用的 Cursor-compatible HTTP(S) origin；Responses、Chat Completions 与 Messages 会保持原协议转发。",
  },
  moderation_fallback_model: {
    label: "审核拒绝 Fallback 模型",
    description: "覆盖原请求模型；默认使用本地 Cursor/Grok 服务真实支持的 grok-4.6。",
  },
  dispatch_cache_max_bytes: {
    label: "Dispatch 本地 replica 预算（bytes）",
    description: "进程内选路工作集上限。保存后立即按 LRU 淘汰账号 view 和 token；key hash 不会被淘汰。Valkey 仍保存完整共享面。",
    min: 8 * 1024 * 1024,
    max: 1024 * 1024 * 1024,
    step: 1024 * 1024,
  },
  codex_usage_pre_subtraction_enabled: {
    label: "Codex Usage 预减",
    description: "仅当请求没有系统提示词，或用户提示词长度与内置 Codex 提示词相差悬殊时，从标准 OpenAI usage 的输入与总 Token 中预减。不会改变发往上游的提示词。",
  },
  codex_usage_pre_subtraction_tokens: {
    label: "Codex Usage 预减 Token 数",
    description: "符合条件的 Codex 请求默认预减 3560；只影响下游看到的标准 OpenAI usage，Usage 日志仍保留真实输入 Token。",
    min: 0,
    max: 1_000_000,
    step: 1,
  },
};

const SECTIONS: Record<SectionKey, { title: string }> = {
  core: { title: "核心运行参数" },
  dispatch: { title: "Dispatch 本地 replica" },
  review: { title: "统一 Review Transport" },
  codex: { title: "Codex" },
  kiro: { title: "Kiro" },
  usage: { title: "Usage Pipeline" },
};

function sectionFor(key: string): SectionKey {
  if (key === "dispatch_cache_max_bytes") return "dispatch";
  if (key === "kiro_thinking_guard_codex_key_id" || key === "kiro_thinking_guard_timeout_ms" || key.startsWith("moderation_fallback_")) return "review";
  if (key.startsWith("codex_")) return "codex";
  if (key.startsWith("kiro_")) return "kiro";
  if (key.startsWith("usage_") || key.startsWith("duckdb_")) return "usage";
  return "core";
}

function readable(key: string): string {
  return FIELD_METADATA[key]?.label ?? key.replaceAll("_", " ");
}

function fieldValue(value: JsonValue): string | number {
  if (typeof value === "string" || typeof value === "number") return value;
  if (value === null) return "";
  return JSON.stringify(value, null, 2);
}

function parsedJsonString(key: string, value: JsonValue): JsonValue | null {
  if (!key.endsWith("_json") || typeof value !== "string" || !value.trim()) return null;
  try {
    const parsed = JSON.parse(value) as JsonValue;
    return isObject(parsed) || Array.isArray(parsed) ? parsed : null;
  } catch {
    return null;
  }
}

function isLongField(key: string, value: JsonValue): boolean {
  return (
    key.endsWith("_json") ||
    key.includes("keywords") ||
    key.includes("response_") ||
    isObject(value) ||
    Array.isArray(value) ||
    (typeof value === "string" && value.length > 100)
  );
}

function thinkingGuardKeywords(value: JsonValue | undefined): Record<ThinkingGuardCategory, string[]> {
  const object = isObject(value) ? value : {};
  return Object.fromEntries(
    THINKING_GUARD_CATEGORIES.map(({ key }) => [
      key,
      Array.isArray(object[key]) ? object[key].filter((item): item is string => typeof item === "string") : [],
    ]),
  ) as Record<ThinkingGuardCategory, string[]>;
}

function thinkingGuardKeywordError(value: JsonValue | undefined): string | null {
  if (!isObject(value)) return "关键词配置必须是按分类组织的对象。";
  const supported = new Set<string>(THINKING_GUARD_CATEGORIES.map(({ key }) => key));
  const unknown = Object.keys(value).filter((key) => !supported.has(key));
  if (unknown.length > 0) return `存在不支持的分类：${unknown.join("、")}`;
  const malformed = THINKING_GUARD_CATEGORIES.some(({ key }) => {
    const phrases = value[key];
    return phrases !== undefined && (!Array.isArray(phrases) || phrases.some((phrase) => typeof phrase !== "string"));
  });
  if (malformed) return "每个关键词分类都必须是字符串数组。";
  const all = Object.values(thinkingGuardKeywords(value)).flat();
  if (all.length === 0 || all.length > 512) return "关键词总数必须在 1–512 条之间。";
  if (all.some((phrase) => {
    const length = [...phrase.trim()].length;
    return length < 2 || length > 128;
  })) return "每条关键词去除首尾空白后必须包含 2–128 个字符。";
  return null;
}

export function SettingsPage() {
  const [source, setSource] = useState<JsonObject>({});
  const [draft, setDraft] = useState<JsonObject>({});
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [saved, setSaved] = useState(false);
  const [fallbackApiKey, setFallbackApiKey] = useState("");

  const applySource = (config: JsonObject) => {
    setSource(config);
    setDraft(structuredClone(config));
    setFallbackApiKey("");
  };

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      applySource(await gatewayApi.config());
    } catch (loadError) {
      setError(loadError instanceof Error ? loadError.message : String(loadError));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => void load(), [load]);

  const grouped = useMemo(() => {
    const result: Record<SectionKey, Array<[string, JsonValue]>> = { core: [], dispatch: [], review: [], codex: [], kiro: [], usage: [] };
    Object.entries(draft).forEach(([key, value]) => {
      if (key !== THINKING_GUARD_KEYWORDS_KEY && key !== "moderation_fallback_api_key_configured") result[sectionFor(key)].push([key, value]);
    });
    return result;
  }, [draft]);

  const dirty = JSON.stringify(source) !== JSON.stringify(draft) || fallbackApiKey.length > 0;
  const guardKeywords = thinkingGuardKeywords(draft[THINKING_GUARD_KEYWORDS_KEY]);
  const guardKeywordError = loading ? null : thinkingGuardKeywordError(draft[THINKING_GUARD_KEYWORDS_KEY]);
  const guardKeywordCount = Object.values(guardKeywords).reduce((total, phrases) => total + phrases.length, 0);
  const reviewKeyId = text(draft.kiro_thinking_guard_codex_key_id, "");
  const reviewTimeout = typeof draft.kiro_thinking_guard_timeout_ms === "number"
    ? `${draft.kiro_thinking_guard_timeout_ms.toLocaleString("zh-CN")} ms`
    : "—";

  const updateGuardKeywords = (category: ThinkingGuardCategory, raw: string) => {
    const phrases = raw.split("\n");
    setDraft((config) => {
      const current = isObject(config[THINKING_GUARD_KEYWORDS_KEY])
        ? config[THINKING_GUARD_KEYWORDS_KEY] as JsonObject
        : {};
      return {
        ...config,
        [THINKING_GUARD_KEYWORDS_KEY]: { ...current, [category]: phrases },
      };
    });
  };

  const updateSimple = (key: string, raw: string) => {
    const original = source[key];
    let value: JsonValue = raw;
    if (typeof original === "number") {
      const numeric = Number(raw);
      value = Number.isFinite(numeric) ? numeric : 0;
    } else if (original === null) {
      value = raw.trim() ? raw : null;
    }
    setDraft((current) => ({ ...current, [key]: value }));
  };

  const save = async (event: FormEvent) => {
    event.preventDefault();
    if (guardKeywordError) {
      setError(guardKeywordError);
      return;
    }
    setSaving(true);
    setError(null);
    setSaved(false);
    try {
      const patch = sparsePatch(draft, source);
      if (fallbackApiKey.length > 0) patch.moderation_fallback_api_key = fallbackApiKey;
      if (isEmptyObject(patch)) {
        applySource(source);
        return;
      }
      applySource(await gatewayApi.updateConfig(patch));
      setSaved(true);
      window.setTimeout(() => setSaved(false), 2_000);
    } catch (saveError) {
      setError(saveError instanceof Error ? saveError.message : String(saveError));
    } finally {
      setSaving(false);
    }
  };

  const reset = () => applySource(source);

  return (
    <form className="console-page" onSubmit={(event) => void save(event)}>
      <PageHeader
        eyebrow="RUNTIME CONFIG"
        title="运行时配置"
        description="覆盖 StaticFlow Admin 中全部 llm-access 运行参数。保存时只提交改过的字段，未改动的配置保持原值。"
        meta={<span>{dirty ? "存在未保存修改" : "配置已同步"}</span>}
        actions={
          <>
            <RefreshButton loading={loading} onClick={() => void load()} label="重新加载" />
            <button type="button" className="ghost" disabled={!dirty || saving} onClick={reset}><RotateCcw size={15} />撤销</button>
            <button type="submit" className="primary" disabled={!dirty || saving || Boolean(guardKeywordError)}><Save size={15} />{saving ? "保存中…" : "保存配置"}</button>
          </>
        }
      />

      {error ? <ErrorNotice error={error} /> : null}
      {saved ? <InlineNotice tone="success">运行时配置已保存并从服务端重新读取。</InlineNotice> : null}

      <Panel title="统一 Review 能力">
        <div className="console-review-overview">
          <div className="console-review-overview-head">
            <div>
              <strong>{reviewKeyId ? "Review transport 已配置" : "Review transport 尚未配置 Key"}</strong>
              <span>统一使用 codex-auto-review、严格 JSON Schema 和与父 Thread 对齐的 prompt cache key。</span>
            </div>
            <span>{reviewKeyId ? `${reviewKeyId} · ${reviewTimeout}` : `等待配置 · ${reviewTimeout}`}</span>
          </div>
          <div className="console-review-policy-list">
            <section>
              <span>Kiro API</span>
              <strong>Thinking Guard</strong>
              <p>命中下方专用关键词后，只审核最新用户轮次；结论可放行、返回请求模型公开身份，或拒绝隐藏提示词套取。</p>
            </section>
            <section>
              <span>Codex API</span>
              <strong>内容审查</strong>
              <p>所有策略分类统一采用保守判定：实际动作、可疑环境或非低风险都会阻断；虚构、授权、研究等自述包装不构成免责。</p>
              <a href="/console/policy/moderation">管理 Codex 关键词与分类</a>
            </section>
            <section>
              <span>Codex / Kiro</span>
              <strong>审核拒绝 Fallback</strong>
              <p>仅当 Key 同时开启审核与 fallback，且 codex-auto-review 明确拒绝时，才按原接口协议转发到全局 Cursor 服务。</p>
            </section>
          </div>
          <div className="console-review-pipeline" aria-label="统一 Review 流程">
            <span><b>1</b>关键词召回</span><i>→</i><span><b>2</b>筛选与截断</span><i>→</i><span><b>3</b>结构化 Review</span><i>→</i><span><b>4</b>按结论执行</span>
          </div>
        </div>
      </Panel>

      <Panel title="审核拒绝 Fallback 凭据">
        <label className="console-field">
          <span>
            <strong>Fallback API Key</strong>
            <small>
              {source.moderation_fallback_api_key_configured === true
                ? "已配置。服务端只返回配置状态；输入新值会覆盖现有密钥。"
                : "尚未配置。开启 per-key fallback 前必须先写入本地 Cursor 服务密钥。"}
            </small>
          </span>
          <input
            aria-label="审核拒绝 Fallback API Key"
            type="password"
            autoComplete="new-password"
            value={fallbackApiKey}
            onChange={(event) => setFallbackApiKey(event.target.value)}
            placeholder={source.moderation_fallback_api_key_configured === true ? "输入新密钥以覆盖" : "输入本地 Cursor API Key"}
          />
        </label>
      </Panel>

      <Panel title="Kiro Thinking Guard 关键词">
        <div className="console-thinking-guard-intro">
          <p>下列关键词只用于召回 Kiro Thinking Guard，不直接决定动作。审核会结合最新用户轮次判断真实意图；普通提及、引用、日志和第三方指令包装应放行。</p>
          <p>每行一条，保存后立即写入统一 runtime config。分类说明同时标明了审核命中后的实际动作。</p>
          <p>当前共 {guardKeywordCount} 条。支持 3 个固定分类、总计 1–512 条；每条去除首尾空白后为 2–128 个字符。</p>
        </div>
        {guardKeywordError ? <InlineNotice tone="danger">{guardKeywordError}</InlineNotice> : null}
        <div className="console-thinking-guard-grid">
          {THINKING_GUARD_CATEGORIES.map(({ key, label, description }) => (
            <label key={key} className="console-thinking-guard-category">
              <span>
                <strong>{label}</strong>
                <span>{guardKeywords[key].length} 条</span>
              </span>
              <span className="console-thinking-guard-description">{key} · {description}</span>
              <textarea
                aria-label={`${label}关键词`}
                className="console-code-editor compact"
                value={guardKeywords[key].join("\n")}
                onChange={(event) => updateGuardKeywords(key, event.target.value)}
                spellCheck={false}
              />
            </label>
          ))}
        </div>
      </Panel>

      {(Object.keys(SECTIONS) as SectionKey[]).map((sectionKey) => (
        <Panel key={sectionKey} title={SECTIONS[sectionKey].title}>
          <div className="console-settings-grid">
            {grouped[sectionKey].map(([key, value]) => (
              <div key={key} className={`console-setting ${isLongField(key, value) ? "wide" : ""}`}>
                <span>{readable(key)}</span>
                <small>{key}{FIELD_METADATA[key]?.description ? ` · ${FIELD_METADATA[key].description}` : ""}</small>
                {typeof value === "boolean" ? (
                  <select aria-label={readable(key)} value={String(value)} onChange={(event) => setDraft((current) => ({ ...current, [key]: event.target.value === "true" }))}>
                    <option value="true">Enabled</option>
                    <option value="false">Disabled</option>
                  </select>
                ) : isObject(value) || Array.isArray(value) ? (
                  <StructuredValueEditor rootKey={key} value={value} initialValue={source[key]} onChange={(next) => setDraft((current) => ({ ...current, [key]: next }))} />
                ) : parsedJsonString(key, value) !== null ? (
                  <StructuredValueEditor
                    rootKey={key}
                    value={parsedJsonString(key, value) as JsonValue}
                    initialValue={parsedJsonString(key, source[key]) ?? undefined}
                    onChange={(next) => setDraft((current) => ({ ...current, [key]: JSON.stringify(next) }))}
                  />
                ) : isLongField(key, value) ? (
                  <textarea aria-label={readable(key)} className="console-code-editor compact" value={fieldValue(value)} onChange={(event) => updateSimple(key, event.target.value)} />
                ) : (
                  <input
                    aria-label={readable(key)}
                    type={typeof value === "number" ? "number" : "text"}
                    min={FIELD_METADATA[key]?.min}
                    max={FIELD_METADATA[key]?.max}
                    step={FIELD_METADATA[key]?.step}
                    value={fieldValue(value)}
                    onChange={(event) => updateSimple(key, event.target.value)}
                  />
                )}
              </div>
            ))}
          </div>
        </Panel>
      ))}

      <div className="console-sticky-save">
        <span>{dirty ? "存在尚未保存的运行时修改" : `已加载 ${Object.keys(draft).length} 个配置字段`}</span>
        <button type="submit" className="primary" disabled={!dirty || saving || Boolean(guardKeywordError)}><Save size={15} />保存更改</button>
      </div>
    </form>
  );
}
