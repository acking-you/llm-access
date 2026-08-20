import { RotateCcw, Save } from "lucide-react";
import { type FormEvent, useCallback, useEffect, useMemo, useState } from "react";
import {
  ErrorNotice,
  InlineNotice,
  PageHeader,
  Panel,
  Pill,
  RefreshButton,
  StructuredValueEditor,
} from "../components";
import { gatewayApi } from "../gateway-api";
import type { JsonObject, JsonValue } from "../model";
import { isEmptyObject, isObject, sparsePatch, text } from "../model";

type SectionKey = "core" | "codex" | "kiro" | "usage";

interface FieldMetadata {
  label: string;
  description?: string;
  min?: number;
  max?: number;
  step?: number;
}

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
    description: "仅限制等待 Kiro HTTP headers；headers 到达后的流式输出不受影响。",
    min: 1_000,
    max: 300_000,
    step: 1_000,
  },
};

const SECTIONS: Record<SectionKey, { title: string }> = {
  core: { title: "核心运行参数" },
  codex: { title: "Codex" },
  kiro: { title: "Kiro" },
  usage: { title: "Usage Pipeline" },
};

function sectionFor(key: string): SectionKey {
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

export function SettingsPage() {
  const [source, setSource] = useState<JsonObject>({});
  const [draft, setDraft] = useState<JsonObject>({});
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [saved, setSaved] = useState(false);

  const applySource = (config: JsonObject) => {
    setSource(config);
    setDraft(structuredClone(config));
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
    const result: Record<SectionKey, Array<[string, JsonValue]>> = { core: [], codex: [], kiro: [], usage: [] };
    Object.entries(draft).forEach(([key, value]) => result[sectionFor(key)].push([key, value]));
    return result;
  }, [draft]);

  const dirty = JSON.stringify(source) !== JSON.stringify(draft);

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
    setSaving(true);
    setError(null);
    setSaved(false);
    try {
      const patch = sparsePatch(draft, source);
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
        meta={<Pill tone={dirty ? "warning" : "success"}>{dirty ? "unsaved changes" : "in sync"}</Pill>}
        actions={
          <>
            <RefreshButton loading={loading} onClick={() => void load()} label="重新加载" />
            <button type="button" className="ghost" disabled={!dirty || saving} onClick={reset}><RotateCcw size={15} />撤销</button>
            <button type="submit" className="primary" disabled={!dirty || saving}><Save size={15} />{saving ? "保存中…" : "保存配置"}</button>
          </>
        }
      />

      {error ? <ErrorNotice error={error} /> : null}
      {saved ? <InlineNotice tone="success">运行时配置已保存并从服务端重新读取。</InlineNotice> : null}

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
        <button type="submit" className="primary" disabled={!dirty || saving}><Save size={15} />保存更改</button>
      </div>
    </form>
  );
}
