import { Check, CheckCheck, Copy, Eye, EyeOff, RotateCcw, Save, Search, X } from "lucide-react";
import { type FormEvent, useCallback, useEffect, useMemo, useState } from "react";
import { ConfirmDialog, ErrorNotice, StructuredValueEditor } from "../components";
import { gatewayApi } from "../gateway-api";
import { ModerationFallbackTargets } from "../ModerationFallbackTargets";
import type { JsonObject, JsonValue } from "../model";
import { isObject, text } from "../model";
import {
  editableEntries, FALLBACK_SECRET, fieldError, fieldMetadata, KEYWORD_CATEGORIES,
  KEYWORDS_KEY, keywordLists, matchesSearch, sectionFor, SECTIONS, settingsPatch,
  type KeywordCategory, type SectionKey,
} from "../runtime-settings";
import "./runtime-settings.css";

function structuredJson(key: string, value: JsonValue | undefined): JsonValue | null {
  if (!key.endsWith("_json") || typeof value !== "string") return null;
  try { const parsed = JSON.parse(value) as JsonValue; return isObject(parsed) || Array.isArray(parsed) ? parsed : null; }
  catch { return null; }
}

export function SettingsPage() {
  const [source, setSource] = useState<JsonObject>({});
  const [draft, setDraft] = useState<JsonObject>({});
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState("");
  const [section, setSection] = useState<SectionKey>("review");
  const [query, setQuery] = useState("");
  const [onlyChanged, setOnlyChanged] = useState(false);
  const [secretVisible, setSecretVisible] = useState(true);
  const [keywordsOpen, setKeywordsOpen] = useState(false);
  const [templatesOpen, setTemplatesOpen] = useState(false);
  const [confirmation, setConfirmation] = useState<"reload" | "reset" | "clear-secret" | null>(null);
  const [loadedAt, setLoadedAt] = useState<Date | null>(null);

  const applySource = useCallback((config: JsonObject) => {
    setSource(config);
    setDraft(structuredClone(config));
    setLoadedAt(new Date());
  }, []);
  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    setNotice("");
    try { applySource(await gatewayApi.config()); }
    catch (failure) { setError(failure instanceof Error ? failure.message : String(failure)); }
    finally { setLoading(false); }
  }, [applySource]);
  useEffect(() => { void load(); }, [load]);

  const patch = useMemo(() => settingsPatch(source, draft), [source, draft]);
  const changedKeys = Object.keys(patch);
  const dirty = changedKeys.length > 0;
  const errors = Object.fromEntries(changedKeys.flatMap(key => {
    const message = fieldError(key, patch[key], source[key]);
    return message ? [[key, message]] : [];
  }));
  const invalidKeys = Object.keys(errors);
  const entries = editableEntries(draft);
  const searching = Boolean(query.trim()) || onlyChanged;
  const visibleEntries = entries.filter(([key]) => (searching || sectionFor(key) === section)
    && matchesSearch(key, query) && (!onlyChanged || key in patch));
  const visibleSections = SECTIONS.filter(item => visibleEntries.some(([key]) => sectionFor(key) === item.id));
  const busy = loading || saving;
  const canSave = dirty && !busy && invalidKeys.length === 0;
  const guardKeywords = keywordLists(draft[KEYWORDS_KEY]);
  const guardCount = Object.values(guardKeywords).flat().filter(phrase => phrase.trim()).length;

  useEffect(() => {
    if (!dirty) return;
    const warn = (event: BeforeUnloadEvent) => { event.preventDefault(); event.returnValue = ""; };
    window.addEventListener("beforeunload", warn);
    return () => window.removeEventListener("beforeunload", warn);
  }, [dirty]);

  const update = (key: string, value: JsonValue) => {
    setDraft(current => ({ ...current, [key]: value }));
    setNotice("");
  };
  const updateSimple = (key: string, raw: string) => {
    if (typeof source[key] === "number") {
      // Keep empty/invalid input editable; never silently save it as zero.
      update(key, raw.trim() && Number.isFinite(Number(raw)) ? Number(raw) : raw);
    } else { update(key, source[key] === null && !raw.trim() ? null : raw); }
  };
  const updateKeywords = (category: KeywordCategory, raw: string) => {
    const current = isObject(draft[KEYWORDS_KEY]) ? draft[KEYWORDS_KEY] : {};
    update(KEYWORDS_KEY, { ...current, [category]: raw.split("\n") });
  };
  const persist = async () => {
    if (!canSave) return;
    setSaving(true);
    setError(null);
    setNotice("");
    try {
      applySource(await gatewayApi.updateConfig(patch));
      setNotice(`已保存 ${changedKeys.length} 项修改。`);
      setOnlyChanged(false);
    } catch (failure) { setError(failure instanceof Error ? failure.message : String(failure)); }
    finally { setSaving(false); }
  };
  const save = (event: FormEvent) => {
    event.preventDefault();
    if (!canSave) return;
    if (FALLBACK_SECRET in patch && !text(patch[FALLBACK_SECRET], "").trim() && text(source[FALLBACK_SECRET], "").trim()) {
      setConfirmation("clear-secret");
    } else { void persist(); }
  };
  const copySecret = async () => {
    try { await navigator.clipboard.writeText(text(draft[FALLBACK_SECRET], "")); setNotice("API Key 已复制。"); }
    catch { setError("浏览器无法访问剪贴板，请选中 API Key 手动复制。"); }
  };
  const showField = (key: string) => {
    setQuery(""); setOnlyChanged(false); setSection(sectionFor(key));
    if (key === KEYWORDS_KEY) setKeywordsOpen(true);
    requestAnimationFrame(() => document.getElementById(`runtime-${key}`)?.scrollIntoView({ block: "center" }));
  };

  const fallbackOrder = ["moderation_fallback_base_url", "moderation_fallback_model", FALLBACK_SECRET, "moderation_fallback_additional_targets"];
  const renderField = ([key, value]: [string, JsonValue]) => {
    const metadata = fieldMetadata(key);
    const id = `runtime-${key}`;
    const structured = isObject(value) || Array.isArray(value) ? value : structuredJson(key, value);
    const long = key.endsWith("_json") || key.includes("_response_") || structured !== null || key === KEYWORDS_KEY || key === FALLBACK_SECRET;
    const displayValue = typeof value === "string" || typeof value === "number" ? value : value === null ? "" : JSON.stringify(value, null, 2);
    return <div key={key} className={`runtime-field${long ? " runtime-field-wide" : ""}${key in patch ? " is-changed" : ""}${errors[key] ? " is-invalid" : ""}`}>
      <div className="runtime-field-heading">
        <label htmlFor={id}>{metadata.label}</label>
        {key in patch ? <span className="runtime-changed">已修改</span> : null}
      </div>
      <code className="runtime-field-key">{key}</code>
      {metadata.description ? <p id={`${id}-hint`} className="runtime-field-hint">{metadata.description}</p> : null}
      {key === "moderation_fallback_additional_targets" ? <div id={id}><ModerationFallbackTargets value={value} onChange={value => update(key, value)} /></div> : key === KEYWORDS_KEY ? <div id={id}>
        <button className="ghost runtime-keyword-toggle" type="button" aria-expanded={keywordsOpen || Boolean(query.trim()) || Boolean(errors[key])} onClick={() => setKeywordsOpen(current => !current)}>
          {keywordsOpen ? "收起关键词" : "编辑关键词"}<span>{guardCount} 条 · 3 个分类</span>
        </button>
        {keywordsOpen || query.trim() || errors[key] ? <div className="runtime-keywords">
          {KEYWORD_CATEGORIES.map(category => <label key={category.key}>
            <strong>{category.label}</strong><span>{category.description}</span>
            <textarea aria-label={`${category.label}关键词`} value={guardKeywords[category.key].join("\n")} onChange={event => updateKeywords(category.key, event.target.value)} spellCheck={false} rows={7} />
          </label>)}
          <p className="runtime-field-hint">每行一条，保存时自动去除空行与首尾空格。共 1–512 条，每条 2–128 个字符。</p>
        </div> : null}
      </div> : key === FALLBACK_SECRET ? <div className="runtime-secret">
        <input id={id} aria-label={metadata.label} type={secretVisible ? "text" : "password"} autoComplete="off" spellCheck={false} value={displayValue} onChange={event => update(key, event.target.value)} placeholder="尚未配置，输入目标服务的 API Key" aria-describedby={`${id}-hint`} />
        <button type="button" className="ghost" aria-label={secretVisible ? "隐藏 API Key" : "显示 API Key"} title={secretVisible ? "隐藏 API Key" : "显示 API Key"} onClick={() => setSecretVisible(current => !current)}>{secretVisible ? <EyeOff size={16} /> : <Eye size={16} />}</button>
        <button type="button" className="ghost" aria-label="复制 API Key" title="复制 API Key" disabled={!text(value, "")} onClick={() => void copySecret()}><Copy size={16} /></button>
      </div> : typeof value === "boolean" ? <button id={id} type="button" role="switch" aria-checked={value} aria-label={metadata.label} className={`runtime-switch${value ? " is-on" : ""}`} onClick={() => update(key, !value)}>
        <span className="runtime-switch-track"><span /></span><span>{value ? "已启用" : "已关闭"}</span>
      </button> : structured !== null ? <div id={id}><StructuredValueEditor rootKey={key} value={structured} initialValue={structuredJson(key, source[key]) ?? source[key]} onChange={next => update(key, key.endsWith("_json") && typeof source[key] === "string" ? JSON.stringify(next) : next)} /></div>
        : long ? <textarea id={id} aria-label={metadata.label} aria-invalid={Boolean(errors[key])} className="runtime-textarea" value={displayValue} onChange={event => updateSimple(key, event.target.value)} rows={4} spellCheck={false} />
          : <input id={id} aria-label={metadata.label} aria-invalid={Boolean(errors[key])} aria-describedby={metadata.description ? `${id}-hint` : undefined} type={typeof source[key] === "number" ? "number" : "text"} min={metadata.min} max={metadata.max} step={1} value={displayValue} onChange={event => updateSimple(key, event.target.value)} />}
      {errors[key] ? <span className="runtime-field-error" role="alert">{errors[key]}</span> : null}
    </div>;
  };

  return <form className="console-page runtime-settings" onSubmit={save} noValidate>
    <header className="runtime-heading"><div><span className="runtime-eyebrow">System · Runtime</span><h1>运行时配置</h1><p>按用途管理配置，只保存修改项。</p></div><div><span>{loadedAt ? `最近读取 ${loadedAt.toLocaleTimeString("zh-CN", { hour12: false })}` : "尚未读取配置"}</span><button type="button" className="ghost" disabled={busy} onClick={() => dirty ? setConfirmation("reload") : void load()}><RotateCcw size={15} className={loading ? "spin" : ""} />重新加载</button></div></header>
    {error ? <ErrorNotice error={error} /> : null}
    <div className="runtime-toolbar">
      <div className="runtime-search"><Search size={17} /><input aria-label="搜索运行时配置" placeholder="搜索名称或配置键，例如 API Key、缓存、timeout" value={query} onChange={event => setQuery(event.target.value)} />{query ? <button type="button" className="ghost" aria-label="清除搜索" onClick={() => setQuery("")}><X size={15} /></button> : null}</div>
      <label className="runtime-dirty-filter"><input type="checkbox" checked={onlyChanged} onChange={event => setOnlyChanged(event.target.checked)} />只看已修改<span>{changedKeys.length}</span></label>
    </div>
    <div className="runtime-workspace" aria-busy={loading}>
      <nav className="runtime-nav" aria-label="配置分组">
        {SECTIONS.map(item => <button key={item.id} type="button" aria-current={!searching && section === item.id ? "page" : undefined} onClick={() => { setSection(item.id); setQuery(""); setOnlyChanged(false); }}>
          <span>{item.title}</span><span className={changedKeys.some(key => sectionFor(key) === item.id) ? "has-changes" : ""}>{entries.filter(([key]) => sectionFor(key) === item.id).length}</span>
        </button>)}
        <p>{entries.length} 个配置项<br />分组切换不会丢失修改</p>
      </nav>
      <div className="runtime-content">
        {loading && !loadedAt ? <div className="runtime-empty" role="status">正在读取运行配置…</div> : null}
        {!loading && !visibleEntries.length ? <div className="runtime-empty"><Search size={22} /><strong>{onlyChanged && !dirty ? "没有未保存的修改" : "没有匹配的配置"}</strong><span>尝试其他名称，或使用英文配置键搜索。</span><button type="button" className="ghost" onClick={() => { setQuery(""); setOnlyChanged(false); }}>清除筛选</button></div> : null}
        <fieldset disabled={busy} className="runtime-editor">
          {visibleSections.map(item => {
            const fields = visibleEntries.filter(([key]) => sectionFor(key) === item.id);
            const fallbackFields = fields.filter(([key]) => key.startsWith("moderation_fallback_"));
            const templates = fields.filter(([key]) => key.startsWith("kiro_thinking_guard_") && key.includes("_response_"));
            const otherFields = fields.filter(([key]) => !key.startsWith("moderation_fallback_") && !templates.some(([template]) => template === key));
            if (item.id === "review") {
              const order = ["kiro_thinking_guard_codex_key_id", "kiro_thinking_guard_timeout_ms", KEYWORDS_KEY];
              otherFields.sort(([a], [b]) => order.indexOf(a) - order.indexOf(b));
            }
            return <section className="runtime-section" key={item.id} aria-label={item.title}>
              <header><div><h2>{item.title}</h2><p>{item.description}</p></div><span>{fields.length} 项</span></header>
              {fallbackFields.length ? <div className="runtime-subsection"><div className="runtime-subsection-title"><h3>审核拒绝后转发</h3><span>{text(draft[FALLBACK_SECRET], "") ? "密钥已配置" : "尚未配置密钥"}</span></div><p className="runtime-section-note">仅在原 Key 同时开启审核和 Fallback、且审核明确拒绝时生效。此密钥用于转发，不用于执行审核。</p><div className="runtime-fields">{fallbackFields.sort(([a], [b]) => fallbackOrder.indexOf(a) - fallbackOrder.indexOf(b)).map(renderField)}</div></div> : null}
              {otherFields.length ? <div className="runtime-subsection">{item.id === "review" ? <div className="runtime-subsection-title"><h3>审核与响应策略</h3><a href="/console/policy/moderation">Codex 关键词管理 ↗</a></div> : null}<div className="runtime-fields">{otherFields.map(renderField)}</div></div> : null}
              {templates.length ? <div className="runtime-subsection"><button type="button" className="ghost runtime-template-toggle" aria-expanded={templatesOpen || searching} onClick={() => setTemplatesOpen(current => !current)}>{templatesOpen || searching ? "收起响应模板" : "编辑响应模板"}<span>{templates.length} 项 · 身份与拒绝文案</span></button>{templatesOpen || searching ? <div className="runtime-fields runtime-template-fields">{templates.map(renderField)}</div> : null}</div> : null}
            </section>;
          })}
        </fieldset>
      </div>
    </div>
    <div className={`runtime-savebar${dirty ? " is-dirty" : ""}`}>
      <div className="runtime-save-status" role="status" aria-live="polite">
        {dirty ? <span className="runtime-status-dot" /> : <CheckCheck size={17} />}
        <div><strong>{loading ? "正在读取配置…" : !loadedAt ? "配置尚未加载" : dirty ? `${changedKeys.length} 项未保存` : notice || "所有修改已保存"}</strong><small>{invalidKeys.length ? `${invalidKeys.length} 项需要修正` : dirty ? "仅提交修改项，不覆盖其他配置" : "按分组编辑，保存后生效"}</small></div>
      </div>
      {invalidKeys.length ? <button className="ghost" type="button" onClick={() => showField(invalidKeys[0])}>定位错误</button> : null}
      <button type="button" className="ghost" disabled={!dirty || busy} onClick={() => setConfirmation("reset")}><RotateCcw size={15} />撤销修改</button>
      <button type="submit" className="primary" disabled={!canSave}><Save size={15} />{saving ? "保存中…" : "保存配置"}</button>
    </div>
    {notice && dirty ? <p className="runtime-notice" role="status"><Check size={14} />{notice}</p> : null}
    <ConfirmDialog open={confirmation !== null} title={confirmation === "clear-secret" ? "清除 Fallback API Key？" : "放弃未保存的修改？"}
      description={confirmation === "clear-secret" ? "保存空值会清除首个回退目标的密钥，该目标将无法认证；后续目标仍会依次尝试。其他修改也会一并保存。" : `当前有 ${changedKeys.length} 项修改，${confirmation === "reload" ? "重新加载" : "撤销"}后将丢弃这些修改。`}
      confirmLabel={confirmation === "clear-secret" ? "清除并保存" : "放弃修改"} onClose={() => setConfirmation(null)} onConfirm={() => {
        const action = confirmation; setConfirmation(null);
        if (action === "clear-secret") void persist();
        else if (action === "reload") void load();
        else { applySource(source); setNotice("已撤销修改。"); setError(null); }
      }} />
  </form>;
}
