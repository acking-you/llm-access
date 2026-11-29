import { CodexFallbackEditor, defaultCodexFallback } from "./key-fallback";
import { Plus, Save, Search, Trash2 } from "lucide-react";
import { type FormEvent, useEffect, useMemo, useState } from "react";
import {
  CopyValue,
  ErrorNotice,
  InlineNotice,
  Pill,
  ProgressBar,
  StructuredValueEditor,
} from "./components";
import { gatewayApi, type InventoryProvider } from "./gateway-api";
import type { JsonObject, JsonValue } from "./model";
import { asArray, asObject, boolValue, compactNumber, formatTime, isEmptyObject, isObject, numberValue, sparsePatch, text } from "./model";

interface KeyEditorProps {
  provider: InventoryProvider;
  keyItem: JsonObject;
  accounts: JsonObject[];
  groups: JsonObject[];
  models: JsonObject[];
  upstreams: JsonObject[];
  accountSummary: JsonObject;
  onUpdated: (keyItem: JsonObject) => void;
  onReload: () => Promise<void>;
}

interface KeyDraft {
  name: string;
  status: string;
  publicVisible: boolean;
  quota: string;
  routeStrategy: string;
  accountGroupId: string;
  fixedAccountName: string;
  autoAccountNames: string[];
  preferredPoolStrategy: string;
  anthropicPoolMode: string;
  requestMax: string;
  requestMin: string;
  modelNameMap: JsonObject;
  modelGroupPreferences: JsonObject;
  modelChannelPreferences: JsonObject;
  moderationEnabled: boolean;
  moderationFallbackEnabled: boolean;
  codexFallback: JsonObject;
  reasoningEffort: string;
  reasoningMode: string;
  cursorCachePercent: string;
  codexFastMode: string;
  codexStripEncryptedContent: boolean;
  codexResponsesLiteEnabled: boolean;
  codexFullRequestLoggingEnabled: boolean;
  codexAccountRpmExempt: boolean;
  codexStrictSessionRejectionEnabled: boolean;
  codexImageGenerationEnabled: boolean;
  codexImageStandaloneGenerationEnabled: boolean;
  codexImageDirectGenerationEnabled: boolean;
  kiroRequestValidationEnabled: boolean;
  kiroCacheEstimationEnabled: boolean;
  kiroZeroCacheDebugEnabled: boolean;
  kiroFullRequestLoggingEnabled: boolean;
  kiroPolicyFallbackEnabled: boolean;
  kiroPolicyFallbackModel: string;
  kiroRemoteMediaResolutionEnabled: boolean;
  kiroLatencyRoutingEnabled: boolean;
  kiroThinkingGuardEnabled: boolean;
  kiroContextCompactionEnabled: boolean;
  kiroImagePruningEnabled: boolean;
  kiroClaudeAutoApproveEnabled: boolean;
  kiroLowLoadRoutingEnabled: boolean;
  cachePolicyOverrideEnabled: boolean;
  cachePolicy: JsonObject;
  billableMultiplierOverrideEnabled: boolean;
  billableMultipliers: JsonObject;
}

function optionalNumber(value: JsonValue | undefined): string {
  return typeof value === "number" ? String(value) : "";
}

function jsonObject(value: JsonValue | undefined): JsonObject {
  if (isObject(value)) return structuredClone(value);
  if (typeof value !== "string" || !value.trim()) return {};
  try {
    return asObject(JSON.parse(value) as JsonValue);
  } catch {
    return {};
  }
}

function draftFromKey(keyItem: JsonObject, provider: InventoryProvider): KeyDraft {
  const usesGlobalPolicy = boolValue(keyItem.uses_global_kiro_cache_policy, keyItem.kiro_cache_policy_override_json === null);
  const usesGlobalMultipliers = boolValue(keyItem.uses_global_kiro_billable_model_multipliers, keyItem.kiro_billable_model_multipliers_override_json === null);
  return {
    name: text(keyItem.name, ""),
    status: text(keyItem.status, "active"),
    publicVisible: boolValue(keyItem.public_visible),
    quota: String(numberValue(keyItem.quota_billable_limit)),
    routeStrategy: text(keyItem.route_strategy, "auto"),
    accountGroupId: text(keyItem.account_group_id, ""),
    fixedAccountName: text(keyItem.fixed_account_name, ""),
    autoAccountNames: asArray(keyItem.auto_account_names).map((value) => text(value, "")).filter(Boolean),
    preferredPoolStrategy: text(keyItem.preferred_pool_strategy, "balanced"),
    anthropicPoolMode: text(keyItem.kiro_anthropic_upstream_pool_mode, "disabled"),
    requestMax: optionalNumber(keyItem.request_max_concurrency),
    requestMin: optionalNumber(keyItem.request_min_start_interval_ms),
    modelNameMap: asObject(keyItem.model_name_map),
    modelGroupPreferences: asObject(keyItem.kiro_model_group_preferences),
    modelChannelPreferences: asObject(keyItem.kiro_model_channel_preferences),
    moderationEnabled: boolValue(keyItem.moderation_enabled),
    moderationFallbackEnabled: boolValue(keyItem.moderation_fallback_enabled),
    reasoningEffort: text(keyItem.reasoning_effort, provider === "kiro" ? "high" : "medium"),
    reasoningMode: text(keyItem.reasoning_mode, "default"),
    cursorCachePercent: String(numberValue(keyItem.cursor_cache_hit_rate_bps, 8000) / 100),
    codexFallback: isObject(keyItem.codex_fallback) ? structuredClone(keyItem.codex_fallback) : defaultCodexFallback(),
    codexFastMode: text(keyItem.codex_fast_mode, "force_off"),
    codexStripEncryptedContent: boolValue(keyItem.codex_strip_encrypted_content),
    codexResponsesLiteEnabled: boolValue(keyItem.codex_responses_lite_enabled),
    codexFullRequestLoggingEnabled: boolValue(keyItem.codex_full_request_logging_enabled),
    codexAccountRpmExempt: boolValue(keyItem.codex_account_rpm_exempt),
    codexStrictSessionRejectionEnabled: boolValue(keyItem.codex_strict_session_rejection_enabled),
    codexImageGenerationEnabled: boolValue(keyItem.codex_image_generation_enabled),
    codexImageStandaloneGenerationEnabled: boolValue(keyItem.codex_image_standalone_generation_enabled),
    codexImageDirectGenerationEnabled: boolValue(keyItem.codex_image_direct_generation_enabled),
    kiroRequestValidationEnabled: boolValue(keyItem.kiro_request_validation_enabled),
    kiroCacheEstimationEnabled: boolValue(keyItem.kiro_cache_estimation_enabled),
    kiroZeroCacheDebugEnabled: boolValue(keyItem.kiro_zero_cache_debug_enabled),
    kiroFullRequestLoggingEnabled: boolValue(keyItem.kiro_full_request_logging_enabled),
    kiroPolicyFallbackEnabled: boolValue(keyItem.kiro_policy_fallback_enabled),
    kiroPolicyFallbackModel: text(keyItem.kiro_policy_fallback_model, "claude-sonnet-4-6"),
    kiroRemoteMediaResolutionEnabled: boolValue(keyItem.kiro_remote_media_resolution_enabled),
    kiroLatencyRoutingEnabled: boolValue(keyItem.kiro_latency_routing_enabled, true),
    kiroThinkingGuardEnabled: boolValue(keyItem.kiro_thinking_guard_enabled),
    kiroContextCompactionEnabled: boolValue(keyItem.kiro_context_compaction_enabled),
    kiroImagePruningEnabled: boolValue(keyItem.kiro_image_pruning_enabled),
    kiroClaudeAutoApproveEnabled: boolValue(keyItem.kiro_claude_auto_approve_enabled),
    kiroLowLoadRoutingEnabled: boolValue(keyItem.kiro_low_load_routing_enabled, true),
    cachePolicyOverrideEnabled: !usesGlobalPolicy,
    cachePolicy: jsonObject(keyItem.effective_kiro_cache_policy_json ?? keyItem.kiro_cache_policy_override_json),
    billableMultiplierOverrideEnabled: !usesGlobalMultipliers,
    billableMultipliers: jsonObject(keyItem.effective_kiro_billable_model_multipliers_json ?? keyItem.kiro_billable_model_multipliers_override_json),
  };
}

function keyMutationBody(provider: InventoryProvider, draft: KeyDraft): JsonObject {
  const quotaLimit = parseOptionalInteger(draft.quota, "Billable 额度");
  if (quotaLimit === null) throw new Error("Billable 额度不能为空。");
  const requestMax = provider !== "kiro" ? parseOptionalInteger(draft.requestMax, "最大并发") : null;
  const requestMin = provider !== "kiro" ? parseOptionalInteger(draft.requestMin, "最小起步间隔") : null;
  const cursorCachePercent = Number(draft.cursorCachePercent || "80");
  if (!Number.isFinite(cursorCachePercent) || cursorCachePercent < 0 || cursorCachePercent > 100) throw new Error("托管账号缓存估算比例应在 0–100% 之间。");
  return {
    ...(provider === "cursor" || provider === "codex" || provider === "antigravity" ? { cursor_cache_hit_rate_bps: Math.round(cursorCachePercent * 100) } : {}),
    reasoning_effort: draft.reasoningEffort,
    reasoning_mode: draft.reasoningMode,
    name: draft.name.trim(),
    status: draft.status,
    quota_billable_limit: quotaLimit,
    route_strategy: draft.routeStrategy,
    account_group_id: draft.accountGroupId || null,
    fixed_account_name: draft.fixedAccountName || null,
    auto_account_names: draft.autoAccountNames,
    moderation_enabled: draft.moderationEnabled,
    ...(provider !== "cursor" && provider !== "antigravity" && provider !== "opencode" ? {
      moderation_fallback_enabled: draft.moderationFallbackEnabled,
    } : {}),
    ...(provider === "codex" ? {
      public_visible: draft.publicVisible,
      codex_fallback: draft.codexFallback,
      request_max_concurrency: requestMax,
      request_min_start_interval_ms: requestMin,
      request_max_concurrency_unlimited: requestMax === null,
      request_min_start_interval_ms_unlimited: requestMin === null,
      codex_fast_mode: draft.codexFastMode,
      codex_account_rpm_exempt: draft.codexAccountRpmExempt,
      codex_strip_encrypted_content: draft.codexStripEncryptedContent,
      codex_responses_lite_enabled: draft.codexResponsesLiteEnabled,
      codex_full_request_logging_enabled: draft.codexFullRequestLoggingEnabled,
      codex_strict_session_rejection_enabled: draft.codexStrictSessionRejectionEnabled,
      codex_image_generation_enabled: draft.codexImageGenerationEnabled,
      codex_image_standalone_generation_enabled: draft.codexImageStandaloneGenerationEnabled,
      codex_image_direct_generation_enabled: draft.codexImageDirectGenerationEnabled,
    } : provider === "kiro" ? {
      codex_fallback: draft.codexFallback,
      preferred_pool_strategy: draft.preferredPoolStrategy,
      kiro_request_validation_enabled: draft.kiroRequestValidationEnabled,
      kiro_cache_estimation_enabled: draft.kiroCacheEstimationEnabled,
      kiro_zero_cache_debug_enabled: draft.kiroZeroCacheDebugEnabled,
      kiro_full_request_logging_enabled: draft.kiroFullRequestLoggingEnabled,
      kiro_policy_fallback_enabled: draft.kiroPolicyFallbackEnabled,
      kiro_policy_fallback_model: draft.kiroPolicyFallbackModel || null,
      kiro_remote_media_resolution_enabled: draft.kiroRemoteMediaResolutionEnabled,
      kiro_latency_routing_enabled: draft.kiroLatencyRoutingEnabled,
      kiro_thinking_guard_enabled: draft.kiroThinkingGuardEnabled,
      kiro_context_compaction_enabled: draft.kiroContextCompactionEnabled,
      kiro_image_pruning_enabled: draft.kiroImagePruningEnabled,
      kiro_claude_auto_approve_enabled: draft.kiroClaudeAutoApproveEnabled,
      kiro_low_load_routing_enabled: draft.kiroLowLoadRoutingEnabled,
      kiro_anthropic_upstream_pool_mode: draft.anthropicPoolMode,
      kiro_model_group_preferences: draft.modelGroupPreferences,
      kiro_model_channel_preferences: draft.modelChannelPreferences,
      kiro_cache_policy_override_json: draft.cachePolicyOverrideEnabled ? JSON.stringify(draft.cachePolicy) : null,
      kiro_billable_model_multipliers_override_json: draft.billableMultiplierOverrideEnabled ? JSON.stringify(draft.billableMultipliers) : null,
      model_name_map: draft.modelNameMap,
    } : {
      request_max_concurrency: requestMax,
      request_min_start_interval_ms: requestMin,
      request_max_concurrency_unlimited: requestMax === null,
      request_min_start_interval_ms_unlimited: requestMin === null,
      codex_full_request_logging_enabled: draft.codexFullRequestLoggingEnabled,
    }),
  };
}

function parseOptionalInteger(value: string, label: string): number | null {
  if (!value.trim()) return null;
  const numeric = Number(value);
  if (!Number.isSafeInteger(numeric) || numeric < 0) throw new Error(`${label}必须是非负整数。`);
  return numeric;
}

function ToggleField(props: { checked: boolean; label: string; description: string; onChange: (checked: boolean) => void }) {
  return (
    <label className="console-key-toggle">
      <input type="checkbox" checked={props.checked} onChange={(event) => props.onChange(event.target.checked)} />
      <span><b>{props.label}</b><small>{props.description}</small></span>
    </label>
  );
}

function MappingEditor(props: {
  title: string;
  description: string;
  value: JsonObject;
  keyOptions?: Array<{ value: string; label: string }>;
  valueOptions?: Array<{ value: string; label: string }>;
  numericValues?: boolean;
  onChange: (value: JsonObject) => void;
}) {
  const [rows, setRows] = useState<Array<[string, string]>>(() => Object.entries(props.value).map(([key, value]) => [key, text(value, "")]));

  useEffect(() => {
    setRows(Object.entries(props.value).map(([key, value]) => [key, text(value, "")]));
  }, [props.value]);

  const commit = (nextRows: Array<[string, string]>) => {
    const next: JsonObject = {};
    nextRows.forEach(([key, value]) => {
      if (!key.trim() || !value.trim()) return;
      if (props.numericValues) {
        const numeric = Number(value);
        if (Number.isFinite(numeric)) next[key.trim()] = numeric;
      } else {
        next[key.trim()] = value.trim();
      }
    });
    props.onChange(next);
  };
  const update = (index: number, side: "key" | "value", nextValue: string) => {
    const nextRows = rows.map(([key, value]) => [key, value] as [string, string]);
    const current = nextRows[index] ?? ["", ""];
    nextRows[index] = side === "key" ? [nextValue, current[1]] : [current[0], nextValue];
    setRows(nextRows);
    if (nextRows[index][0].trim() && nextRows[index][1].trim()) commit(nextRows);
  };
  const remove = (index: number) => {
    const nextRows = rows.filter((_, rowIndex) => rowIndex !== index);
    setRows(nextRows);
    commit(nextRows);
  };
  return (
    <div className="console-mapping-editor">
      <div className="console-section-head"><div><h4>{props.title}</h4><p>{props.description}</p></div><button type="button" className="ghost" disabled={rows.some(([key, value]) => !key.trim() || !value.trim())} onClick={() => setRows((current) => [...current, ["", ""]])}><Plus size={14} />添加</button></div>
      {rows.length === 0 ? <div className="console-compact-empty">当前没有覆盖项，使用默认映射。</div> : null}
      {rows.map(([source, target], index) => (
        <div className="console-mapping-row" key={`${source}-${index}`}>
          {props.keyOptions ? (
            <select aria-label={`${props.title}来源`} value={source} onChange={(event) => update(index, "key", event.target.value)}><option value="">选择模型</option>{props.keyOptions.map((option) => <option key={option.value} value={option.value}>{option.label}</option>)}</select>
          ) : <input aria-label={`${props.title}来源`} value={source} placeholder="来源模型" onChange={(event) => update(index, "key", event.target.value)} />}
          <span>→</span>
          {props.valueOptions ? (
            <select aria-label={`${props.title}目标`} value={text(target, "")} onChange={(event) => update(index, "value", event.target.value)}><option value="">选择目标</option>{props.valueOptions.map((option) => <option key={option.value} value={option.value}>{option.label}</option>)}</select>
          ) : <input type={props.numericValues ? "number" : "text"} min={props.numericValues ? "0" : undefined} step={props.numericValues ? "0.0001" : undefined} aria-label={`${props.title}目标`} value={text(target, "")} placeholder={props.numericValues ? "倍率，如 1.25" : "目标模型"} onChange={(event) => update(index, "value", event.target.value)} />}
          <button type="button" className="icon-btn ghost row-danger" aria-label="删除映射" onClick={() => remove(index)}><Trash2 size={14} /></button>
        </div>
      ))}
    </div>
  );
}

function AccountPicker(props: { accounts: JsonObject[]; value: string[]; onChange: (value: string[]) => void }) {
  const [search, setSearch] = useState("");
  const selected = new Set(props.value);
  const filtered = props.accounts.filter((account) => `${text(account.name, "")} ${text(account.email, "")}`.toLowerCase().includes(search.trim().toLowerCase()));
  return (
    <div className="console-account-picker">
      <div className="console-account-picker-head">
        <label><Search size={14} /><input value={search} placeholder="搜索账号或 Email" onChange={(event) => setSearch(event.target.value)} /></label>
        <span>{props.value.length === 0 ? "未指定时使用全部启用账号" : `已指定 ${props.value.length} 个账号`}</span>
        {props.value.length > 0 ? <button type="button" className="ghost" onClick={() => props.onChange([])}>恢复全部账号</button> : null}
      </div>
      <div className="console-account-picker-list">
        {filtered.map((account) => {
          const name = text(account.name, "");
          const disabled = boolValue(account.disabled) || text(account.status, "active") !== "active";
          return (
            <label key={name} className={disabled ? "disabled" : ""}>
              <input type="checkbox" checked={selected.has(name)} onChange={(event) => props.onChange(event.target.checked ? [...props.value, name] : props.value.filter((value) => value !== name))} />
              <span><b>{name}</b><small>{text(account.email, text(account.subscription_title, "—"))}</small></span>
              <Pill tone={disabled ? "danger" : "success"}>{disabled ? "停用" : "启用"}</Pill>
            </label>
          );
        })}
      </div>
    </div>
  );
}

export function keyCandidateAvailability(keyItem: JsonObject, accounts: JsonObject[], groups: JsonObject[]): { enabled: number; disabled: number } {
  const summary = asObject(keyItem.kiro_candidate_credit_summary);
  if (typeof summary.enabled_candidate_count === "number" && typeof summary.disabled_candidate_count === "number") {
    return {
      enabled: numberValue(summary.enabled_candidate_count),
      disabled: numberValue(summary.disabled_candidate_count),
    };
  }
  const accountByName = new Map(accounts.map((account) => [text(account.name, ""), account]));
  let names: string[] = [];
  const groupId = text(keyItem.account_group_id, "");
  if (groupId) {
    const group = groups.find((candidate) => text(candidate.id, "") === groupId);
    names = asArray(group?.account_names).map((value) => text(value, "")).filter(Boolean);
  } else if (text(keyItem.route_strategy, "auto") === "fixed") {
    const fixed = text(keyItem.fixed_account_name, "");
    if (fixed) names = [fixed];
  } else {
    names = asArray(keyItem.auto_account_names).map((value) => text(value, "")).filter(Boolean);
    if (names.length === 0) names = accounts.map((account) => text(account.name, "")).filter(Boolean);
  }
  const candidates = [...new Set(names)].map((name) => accountByName.get(name)).filter(isObject);
  const enabled = candidates.filter((account) => !boolValue(account.disabled)).length;
  return { enabled, disabled: Math.max(0, candidates.length - enabled) };
}

function CandidateHealth(props: { keyItem: JsonObject; accounts: JsonObject[]; groups: JsonObject[]; accountSummary: JsonObject }) {
  const summary = asObject(props.keyItem.kiro_candidate_credit_summary);
  const candidateCount = numberValue(summary.candidate_count);
  const availability = keyCandidateAvailability(props.keyItem, props.accounts, props.groups);
  const enabledCount = availability.enabled;
  const disabledCount = availability.disabled;
  const preferredCount = numberValue(summary.preferred_pool_candidate_count);
  const loadedCount = numberValue(summary.loaded_balance_count);
  const missingCount = numberValue(summary.missing_balance_count);
  return (
    <section className="console-key-candidate-health">
      <div><span>候选账号</span><strong>{compactNumber(candidateCount)}</strong><small>路由范围内</small></div>
      <div className="success"><span>实际启用</span><strong>{compactNumber(enabledCount)}</strong><small>账号配置已启用</small></div>
      <div className={disabledCount > 0 ? "warning" : ""}><span>非启用候选</span><strong>{compactNumber(disabledCount)}</strong><small>停用或不可用</small></div>
      <div><span>优先池命中</span><strong>{compactNumber(preferredCount)}</strong><small>当前池策略</small></div>
      <div className={missingCount > 0 ? "warning" : "success"}><span>余额已加载</span><strong>{compactNumber(loadedCount)} / {compactNumber(candidateCount)}</strong><small>{missingCount > 0 ? `${missingCount} 个缺失` : "全部已加载"}</small></div>
      <div><span>候选总 Credits</span><strong>{numberValue(summary.total_remaining).toFixed(2)}</strong><small>/ {numberValue(summary.total_limit).toFixed(2)}</small></div>
      <div className="inventory"><span>全池启用</span><strong>{compactNumber(props.accountSummary.active_count)}</strong><small>非启用 {compactNumber(props.accountSummary.disabled_count)} · 其中不可用 {compactNumber(props.accountSummary.unavailable_count)}</small></div>
    </section>
  );
}

export function KeyEditor(props: KeyEditorProps) {
  const [current, setCurrent] = useState(props.keyItem);
  const [draft, setDraft] = useState(() => draftFromKey(props.keyItem, props.provider));
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [success, setSuccess] = useState<string | null>(null);

  useEffect(() => {
    setCurrent(props.keyItem);
    setDraft(draftFromKey(props.keyItem, props.provider));
  }, [props.keyItem, props.provider]);

  const modelOptions = useMemo(() => props.models.map((model) => ({ value: text(model.model_id, text(model.id, "")), label: `${text(model.display_name, text(model.model_id, text(model.id, "")))} · ${text(model.model_id, text(model.id, ""))}` })).filter((option) => option.value), [props.models]);
  const groupOptions = useMemo(() => props.groups.map((group) => ({ value: text(group.id, ""), label: `${text(group.name)} · ${compactNumber(numberValue(group.account_count, asArray(group.account_names).length))} 个账号` })).filter((option) => option.value), [props.groups]);
  const channelOptions = useMemo(() => props.upstreams.map((channel) => ({ value: text(channel.name, ""), label: `${text(channel.name)} · ${text(channel.status)}` })).filter((option) => option.value), [props.upstreams]);
  const update = (patch: Partial<KeyDraft>) => setDraft((value) => ({ ...value, ...patch }));
  const used = Math.max(0, numberValue(current.quota_billable_limit) - numberValue(current.remaining_billable));
  const quota = numberValue(current.quota_billable_limit);
  const usagePercent = quota > 0 ? (used / quota) * 100 : 0;

  const save = async (event: FormEvent) => {
    event.preventDefault();
    setError(null);
    setSuccess(null);
    try {
      const baseline = keyMutationBody(props.provider, draftFromKey(current, props.provider));
      const next = keyMutationBody(props.provider, draft);
      const body = sparsePatch(next, baseline);
      if (isEmptyObject(body)) {
        setSuccess("没有修改任何字段，未向服务端提交。");
        return;
      }
      setSaving(true);
      const root = props.provider === "codex" ? "llm" : props.provider;
      const result = await gatewayApi.mutate(`/admin/${root}-gateway/keys/${encodeURIComponent(text(current.id))}`, "PATCH", body);
      setCurrent(result);
      setDraft(draftFromKey(result, props.provider));
      props.onUpdated(result);
      setSuccess("Key 配置已保存，服务端返回值已经重新载入。");
      await props.onReload();
    } catch (saveError) {
      setError(saveError instanceof Error ? saveError.message : String(saveError));
    } finally {
      setSaving(false);
    }
  };

  return (
    <form className="console-key-editor" onSubmit={(event) => void save(event)}>
      <section className="console-key-summary">
        <div className="console-key-summary-main">
          <div><Pill tone={draft.status === "active" ? "success" : "danger"}>{draft.status}</Pill><span className="mono">{text(current.id)}</span></div>
          <CopyValue value={current.secret} label="完整 Key" />
        </div>
        <div className="console-key-usage">
          <span><b>额度使用</b><strong>{compactNumber(used)} / {compactNumber(quota)}</strong></span>
          <ProgressBar value={usagePercent} tone={usagePercent > 90 ? "danger" : usagePercent > 75 ? "warning" : "info"} />
          <div><span>Input <b>{compactNumber(current.usage_input_uncached_tokens)}</b></span><span>Cached <b>{compactNumber(current.usage_input_cached_tokens)}</b></span><span>Output <b>{compactNumber(current.usage_output_tokens)}</b></span><span>Credits <b>{numberValue(current.usage_credit_total).toFixed(4)}</b></span><span>最后使用 <b>{formatTime(current.last_used_at)}</b></span></div>
        </div>
      </section>

      {props.provider === "kiro" ? <CandidateHealth keyItem={current} accounts={props.accounts} groups={props.groups} accountSummary={props.accountSummary} /> : null}

      <section className="console-key-section">
        <div className="console-section-head"><div><h3>基础配置</h3><p>{props.provider === "kiro" ? "Key 名称、状态和 Billable 额度。" : "Key 名称、状态、额度和并发限制。"}</p></div></div>
        <div className="console-form-grid account-config">
          <label className="console-form-field"><span>名称</span><input value={draft.name} required onChange={(event) => update({ name: event.target.value })} /></label>
          <label className="console-form-field"><span>状态</span><select value={draft.status} onChange={(event) => update({ status: event.target.value })}><option value="active">Active</option><option value="disabled">Disabled</option></select></label>
          <label className="console-form-field"><span>Billable 额度</span><input type="number" min="0" required value={draft.quota} onChange={(event) => update({ quota: event.target.value })} /></label>
          <ToggleField checked={draft.reasoningMode === "cap" && draft.reasoningEffort === "medium"} label="限制为 medium 及以下" description="保留 low 和关闭思考，将更高等级降到 medium。关闭后恢复默认策略。" onChange={checked => update({ reasoningMode: checked ? "cap" : "default", reasoningEffort: checked || props.provider !== "kiro" ? "medium" : "high" })} />
          <label className="console-form-field"><span>思考策略</span><select value={draft.reasoningMode} onChange={event => update({ reasoningMode: event.target.value })}><option value="default">仅作默认值（推荐）</option><option value="passthrough">跟随客户端</option><option value="force">强制覆盖</option><option value="cap">限制上限（保留更低等级）</option></select><small>{draft.reasoningMode === "cap" ? (props.provider === "kiro" ? "缺少思考设置时从 high 起算，再应用上限。固定预算也受上限约束。" : "缺少思考设置时使用下方等级。更高等级及固定预算受上限约束。") : draft.reasoningMode === "force" ? "覆盖客户端等级、预算和关闭思考的设置。" : draft.reasoningMode === "passthrough" ? "使用客户端选择与模型默认行为。" : (props.provider === "kiro" ? "显式等级优先，其次是模型名中的等级。缺少思考设置时使用下方等级。" : "客户端指定的等级、预算和关闭思考优先。缺少设置时使用下方等级。")}</small></label>
          <label className="console-form-field"><span>{draft.reasoningMode === "cap" ? "思考等级上限" : draft.reasoningMode === "default" ? "默认思考等级" : "思考等级"}</span><select disabled={draft.reasoningMode === "passthrough"} value={draft.reasoningEffort} onChange={event => update({ reasoningEffort: event.target.value })}>{["low", "medium", "high", "xhigh", "max"].map(effort => <option key={effort} value={effort}>{effort}</option>)}</select><small>等级支持范围取决于上游模型。</small></label>
          {props.provider !== "kiro" ? <><label className="console-form-field"><span>最大并发</span><input type="number" min="0" value={draft.requestMax} placeholder="不限制" onChange={(event) => update({ requestMax: event.target.value })} /><small>留空表示不限制。</small></label><label className="console-form-field"><span>最小起步间隔（ms）</span><input type="number" min="0" value={draft.requestMin} placeholder="不限制" onChange={(event) => update({ requestMin: event.target.value })} /><small>留空表示不额外限制。</small></label>{props.provider === "codex" ? <ToggleField checked={draft.publicVisible} label="公开可见" description={draft.publicVisible ? "当前会出现在公开 Key 列表。" : "仅管理控制台可见。"} onChange={(publicVisible) => update({ publicVisible })} /> : null}</> : null}
        </div>
      </section>

      <section className="console-key-section">
        <div className="console-section-head"><div><h3>路由与账号范围</h3><p>{props.provider === "codex" ? "先在此范围内选择可用 Codex 账号，池内都不可用后才进入独立模型链。" : "直接选择账号组、固定账号或自动路由账号。"}</p></div></div>
        <div className="console-form-grid account-config">
          <label className="console-form-field"><span>路由策略</span><select value={draft.routeStrategy} onChange={(event) => update({ routeStrategy: event.target.value })}><option value="auto">自动路由</option><option value="fixed">固定账号</option></select></label>
          <label className="console-form-field"><span>账号组</span><select value={draft.accountGroupId} onChange={(event) => update({ accountGroupId: event.target.value })}><option value="">不绑定账号组</option>{groupOptions.map((option) => <option key={option.value} value={option.value}>{option.label}</option>)}</select></label>
          {draft.routeStrategy === "fixed" && !draft.accountGroupId ? <label className="console-form-field"><span>固定账号</span><select value={draft.fixedAccountName} onChange={(event) => update({ fixedAccountName: event.target.value })}><option value="">选择账号</option>{props.accounts.map((account) => <option key={text(account.name)} value={text(account.name)} disabled={boolValue(account.disabled)}>{text(account.name)}{boolValue(account.disabled) ? " · 已停用" : ""}</option>)}</select></label> : null}
          {props.provider === "kiro" ? <ToggleField checked={draft.kiroLowLoadRoutingEnabled} label="低负载优先（默认开启）" description="会话和缓存亲和性优先；无亲和性时，依次选择并发更少、最近 60 秒请求量更低、最久未使用的合格账号。关闭后使用原有账号池调度。" onChange={(kiroLowLoadRoutingEnabled) => update({ kiroLowLoadRoutingEnabled })} /> : null}
          {props.provider === "kiro" && draft.routeStrategy !== "fixed" ? <label className="console-form-field"><span>首选账号池策略</span><select value={draft.preferredPoolStrategy} onChange={(event) => update({ preferredPoolStrategy: event.target.value })}><option value="balanced">Balanced · 均衡</option><option value="credit_first">Credit First · 余额优先</option></select></label> : null}
          {props.provider === "kiro" ? <label className="console-form-field"><span>Anthropic 直连</span><select value={draft.anthropicPoolMode} onChange={(event) => update({ anthropicPoolMode: event.target.value })}><option value="disabled">关闭</option><option value="preferred_before_kiro">Anthropic 优先，失败回落 Kiro</option><option value="kiro_before_anthropic">Kiro 优先，不支持时直连</option><option value="only">仅 Anthropic 直连</option></select></label> : null}
        </div>
        {draft.routeStrategy === "auto" && !draft.accountGroupId ? <AccountPicker accounts={props.accounts} value={draft.autoAccountNames} onChange={(autoAccountNames) => update({ autoAccountNames })} /> : null}
      </section>

      {props.provider !== "cursor" && props.provider !== "antigravity" && props.provider !== "opencode" ? <section className="console-key-section">
        <div className="console-section-head"><div><h3>模型映射与偏好</h3><p>每条规则独立编辑，目标模型、账号组和直连通道均可从现有资源选择。</p></div></div>
        <div className="console-key-mapping-stack">
          <MappingEditor title="模型名称映射" description="将客户端模型名映射到实际模型。" value={draft.modelNameMap} valueOptions={modelOptions} onChange={(modelNameMap) => update({ modelNameMap })} />
          {props.provider === "kiro" ? <MappingEditor title="模型账号组偏好" description="指定模型优先使用的账号组。" value={draft.modelGroupPreferences} keyOptions={modelOptions} valueOptions={groupOptions} onChange={(modelGroupPreferences) => update({ modelGroupPreferences })} /> : null}
          {props.provider === "kiro" ? <MappingEditor title="模型直连通道偏好" description="指定模型优先使用的 Anthropic 通道。" value={draft.modelChannelPreferences} keyOptions={modelOptions} valueOptions={channelOptions} onChange={(modelChannelPreferences) => update({ modelChannelPreferences })} /> : null}
        </div>
      </section> : null}

      {props.provider === "cursor" || props.provider === "codex" || props.provider === "antigravity" ? <section className="console-key-section">
        <div className="console-section-head"><div><h3>托管账号 Usage 估算</h3><p>只补充 Cursor / Antigravity 未报告的缓存计数；上游已报告的数值（包括 0）优先。</p></div></div>
        <label className="console-form-field"><span>缓存估算比例（%）</span><input type="number" min="0" max="100" step="0.01" value={draft.cursorCachePercent} onChange={event => update({ cursorCachePercent: event.target.value })} /><small>默认 80%。上游缺少缓存字段时使用本地估算，并在 Usage 中标明来源。</small></label>
      </section> : null}

      <section className="console-key-section">
        <div className="console-section-head"><div><h3>审核设置</h3><p>单独控制当前 Key 的请求审核，保存后生效。</p></div></div>
        <div className="console-key-toggle-grid">
          <ToggleField
            checked={draft.moderationEnabled}
            label={props.provider === "codex" ? "AI Review 审核" : "审核拦截"}
            description={props.provider === "codex" ? "对命中审核规则的请求进行 AI 复核。关闭后跳过请求内容审核；已有会话封禁需单独解除。" : "对该 Key 启用正式审核策略。"}
            onChange={(moderationEnabled) => update({ moderationEnabled })}
          />
          {props.provider !== "cursor" && props.provider !== "antigravity" && props.provider !== "opencode" ? (
            <ToggleField
              checked={draft.moderationFallbackEnabled}
              label="审核拒绝后按顺序回退"
              description="AI 审核明确拒绝后，按全局 Fallback 配置依次尝试服务与模型；关闭审核时不生效。"
              onChange={(moderationFallbackEnabled) => update({ moderationFallbackEnabled })}
            />
          ) : null}
        </div>
      </section>

      {props.provider === "codex" || props.provider === "kiro" ? <CodexFallbackEditor provider={props.provider} value={draft.codexFallback} guardEnabled={draft.kiroThinkingGuardEnabled} guardSavedEnabled={boolValue(current.kiro_thinking_guard_enabled)} onChange={codexFallback => update({ codexFallback })} /> : null}

      <section className="console-key-section">
        <div className="console-section-head"><div><h3>功能与诊断开关</h3><p>配置当前 Key 的其他功能与诊断选项。</p></div></div>
        <div className="console-key-toggle-grid">
          {(props.provider === "cursor" || props.provider === "antigravity") ? <ToggleField checked={draft.codexFullRequestLoggingEnabled} label="完整请求与响应日志" description="在 Usage 详情保留 Messages / Responses 的完整客户端请求、可用的上游 JSON 和最终响应。" onChange={(codexFullRequestLoggingEnabled) => update({ codexFullRequestLoggingEnabled })} /> : null}
          {props.provider === "codex" ? <><ToggleField checked={draft.codexAccountRpmExempt} label="账号 RPM 豁免" description="此 Key 的 Codex 请求不占用账号 RPM，也不因本地 RPM 已满被拒绝。并发、会话容量和上游限流仍生效，Usage 正常记录。" onChange={(codexAccountRpmExempt) => update({ codexAccountRpmExempt })} /><fieldset className="console-key-fast-mode"><legend>Codex Fast 策略</legend><div className="console-key-fast-options">{[["force_off", "强制关闭"], ["force_on", "强制开启"], ["passthrough", "不做任何拦截"]].map(([value, label]) => <label key={value}><input type="radio" name="codex-fast-mode" value={value} checked={draft.codexFastMode === value} onChange={() => update({ codexFastMode: value })} />{label}</label>)}</div><small>默认强制关闭；强制开启自动发送 priority，不做拦截则跟随请求。仍受账号 Fast 开关限制。</small></fieldset><ToggleField checked={draft.codexStripEncryptedContent} label="移除请求密文" description="移除发往 Codex 和 Fallback 的 encrypted_content 与加密压缩历史，保留可读文本和工具调用。默认关闭；开启后无法使用密文中独有的上下文。" onChange={(codexStripEncryptedContent) => update({ codexStripEncryptedContent })} /><ToggleField checked={draft.codexResponsesLiteEnabled} label="Responses Lite" description="启用轻量 Responses 转换。" onChange={(codexResponsesLiteEnabled) => update({ codexResponsesLiteEnabled })} /><ToggleField checked={draft.codexFullRequestLoggingEnabled} label="完整请求日志" description="在 Usage 详情保留完整请求数据。" onChange={(codexFullRequestLoggingEnabled) => update({ codexFullRequestLoggingEnabled })} /><ToggleField checked={draft.codexStrictSessionRejectionEnabled} label="严格会话拒绝" description="会话账号不可用时不自动漂移。" onChange={(codexStrictSessionRejectionEnabled) => update({ codexStrictSessionRejectionEnabled })} /><ToggleField checked={draft.codexImageGenerationEnabled} label="Codex 生图" description="允许该 Key 使用图像生成。" onChange={(codexImageGenerationEnabled) => update({ codexImageGenerationEnabled })} /><ToggleField checked={draft.codexImageStandaloneGenerationEnabled} label="Standalone 生图" description="允许独立图像生成入口。" onChange={(codexImageStandaloneGenerationEnabled) => update({ codexImageStandaloneGenerationEnabled })} /><ToggleField checked={draft.codexImageDirectGenerationEnabled} label="Direct 生图" description="允许直连图像生成路径。" onChange={(codexImageDirectGenerationEnabled) => update({ codexImageDirectGenerationEnabled })} /></> : null}
          {props.provider === "kiro" ? <><ToggleField checked={draft.kiroRequestValidationEnabled} label="请求合法性校验" description="转发前检查 Anthropic 消息结构。" onChange={(kiroRequestValidationEnabled) => update({ kiroRequestValidationEnabled })} /><ToggleField checked={draft.kiroCacheEstimationEnabled} label="Cache Token 估算" description="返回并记录缓存 Token 估算。" onChange={(kiroCacheEstimationEnabled) => update({ kiroCacheEstimationEnabled })} /><ToggleField checked={draft.kiroZeroCacheDebugEnabled} label="0 Cache 诊断" description="0-cache 请求保留完整诊断数据。" onChange={(kiroZeroCacheDebugEnabled) => update({ kiroZeroCacheDebugEnabled })} /><ToggleField checked={draft.kiroFullRequestLoggingEnabled} label="完整请求日志" description="每次请求保留完整上下游数据。" onChange={(kiroFullRequestLoggingEnabled) => update({ kiroFullRequestLoggingEnabled })} /><ToggleField checked={draft.kiroRemoteMediaResolutionEnabled} label="URL 媒体代拉" description="服务端解析远程图片和文档。" onChange={(kiroRemoteMediaResolutionEnabled) => update({ kiroRemoteMediaResolutionEnabled })} /><ToggleField checked={draft.kiroLatencyRoutingEnabled} label="首字延迟路由" description="以近期首字延迟参与账号排序。" onChange={(kiroLatencyRoutingEnabled) => update({ kiroLatencyRoutingEnabled })} /><ToggleField checked={draft.kiroImagePruningEnabled} label="自动裁剪旧图片" description="默认关闭。开启后，整段对话最多保留最近 10 张图片；必要时继续移除较旧图片以满足请求体积限制。保留文字、工具调用和结果关系，后续 fallback 使用同一份裁剪结果。纯文字或其他附件过大时仍会报错。" onChange={(kiroImagePruningEnabled) => update({ kiroImagePruningEnabled })} /><ToggleField checked={draft.kiroContextCompactionEnabled} label="自动预算压缩" description="仅用于原生 Kiro 请求；超预算时优先缩短旧工具输出，不调用模型生成摘要。保留用户文本和未完成调用；无法缩减时仍返回可触发客户端压缩的错误。Usage 会记录裁剪过程。" onChange={(kiroContextCompactionEnabled) => update({ kiroContextCompactionEnabled })} /><ToggleField checked={draft.kiroClaudeAutoApproveEnabled} label="Claude Code 工具判定直接允许" description="默认关闭。开启后，原生 Kiro 对 Claude Code 的工具判定直接返回允许，不请求判定模型；Auto mode 和其他权限模式的同类判定均生效，危险操作也不经过该判定。网关内容审核仍按 Key 配置执行。" onChange={(kiroClaudeAutoApproveEnabled) => update({ kiroClaudeAutoApproveEnabled })} /><ToggleField checked={draft.kiroThinkingGuardEnabled} label="Thinking Guard" description="启用最新用户轮次思考审查。" onChange={(kiroThinkingGuardEnabled) => update({ kiroThinkingGuardEnabled })} /></> : null}
        </div>
        {props.provider === "kiro" ? <div className="console-key-fallback"><ToggleField checked={draft.kiroPolicyFallbackEnabled} label="Policy 拒绝模型重试" description="模型级拒绝且未输出内容时重试一次。" onChange={(kiroPolicyFallbackEnabled) => update({ kiroPolicyFallbackEnabled })} /><label className="console-form-field"><span>Fallback 模型</span><select disabled={!draft.kiroPolicyFallbackEnabled} value={draft.kiroPolicyFallbackModel} onChange={(event) => update({ kiroPolicyFallbackModel: event.target.value })}>{modelOptions.map((option) => <option key={option.value} value={option.value}>{option.label}</option>)}</select></label></div> : null}
      </section>

      {props.provider === "kiro" ? (
        <section className="console-key-section">
          <div className="console-section-head"><div><h3>缓存策略与计费倍率</h3><p>继承全局配置或用结构化字段覆盖，不需要填写 JSON。</p></div></div>
          <div className="console-key-policy-block">
            <ToggleField checked={draft.cachePolicyOverrideEnabled} label="覆盖全局缓存策略" description={draft.cachePolicyOverrideEnabled ? "当前保存 Key 级独立策略。" : "当前继承全局缓存策略。"} onChange={(cachePolicyOverrideEnabled) => update({ cachePolicyOverrideEnabled })} />
            {draft.cachePolicyOverrideEnabled ? <StructuredValueEditor value={draft.cachePolicy} onChange={(value) => update({ cachePolicy: asObject(value) })} /> : <InlineNotice tone="info">当前 Key 使用全局缓存策略。</InlineNotice>}
          </div>
          <div className="console-key-policy-block">
            <ToggleField checked={draft.billableMultiplierOverrideEnabled} label="覆盖全局计费倍率" description={draft.billableMultiplierOverrideEnabled ? "当前保存 Key 级模型倍率。" : "当前继承全局模型倍率。"} onChange={(billableMultiplierOverrideEnabled) => update({ billableMultiplierOverrideEnabled })} />
            {draft.billableMultiplierOverrideEnabled ? <MappingEditor title="模型计费倍率" description="按模型配置独立倍率；倍率必须是非负数字。" value={draft.billableMultipliers} numericValues onChange={(billableMultipliers) => update({ billableMultipliers })} /> : <InlineNotice tone="info">当前 Key 使用全局计费倍率。</InlineNotice>}
          </div>
        </section>
      ) : null}

      {error ? <ErrorNotice error={error} /> : null}
      {success ? <InlineNotice tone="success">{success}</InlineNotice> : null}
      {draft.status !== "active" ? <InlineNotice tone="warning">该 Key 当前为停用状态，保存配置不会自动启用。</InlineNotice> : null}
      <div className="console-key-savebar"><span>{saving ? "正在写入 llm-access 控制面…" : "保存后会重新读取候选账号与有效策略。"}</span><button type="submit" className="primary" disabled={saving}><Save size={15} />{saving ? "保存中…" : "保存全部配置"}</button></div>
    </form>
  );
}
