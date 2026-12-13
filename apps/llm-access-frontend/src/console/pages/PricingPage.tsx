import { useConsoleLoad } from "../use-console-load";
import "./editorial-pages.css";
import { Pencil, Plus, Save, Trash2 } from "lucide-react";
import { type FormEvent, useCallback, useState } from "react";
import {
  ConfirmDialog,
  ErrorNotice,
  InlineNotice,
  PageHeader,
  Panel,
  Pill,
  RefreshButton,
} from "../components";
import { gatewayApi, isInventoryProvider, type InventoryProvider } from "../gateway-api";
import type { JsonObject } from "../model";
import { listAt, numberValue, text } from "../model";

interface PriceDraft {
  provider: InventoryProvider;
  model: string;
  input: string;
  cachedInput: string;
  cacheWriteInput: string;
  output: string;
}

const EMPTY_DRAFT: PriceDraft = {
  provider: "kiro",
  model: "",
  input: "",
  cachedInput: "",
  cacheWriteInput: "",
  output: "",
};

function priceText(value: unknown): string {
  const numeric = numberValue(value, Number.NaN);
  return Number.isFinite(numeric) ? numeric.toFixed(6).replace(/0+$/, "").replace(/\.$/, "") : "—";
}

function parseRate(value: string, label: string): number {
  const rate = Number(value);
  if (!Number.isFinite(rate) || rate < 0) throw new Error(`${label}必须是不小于 0 的数字。`);
  return rate;
}

export function PricingPage() {
  const [rows, setRows] = useState<JsonObject[]>([]);
  const [catalog, setCatalog] = useState<Array<{ provider: PriceDraft["provider"]; model: string }>>([]);
  const [coverageLoading, setCoverageLoading] = useState(false);
  const [coverageChecked, setCoverageChecked] = useState(false);
  const [draft, setDraft] = useState<PriceDraft>(EMPTY_DRAFT);
  const [editingKey, setEditingKey] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);
  const [deleteRow, setDeleteRow] = useState<JsonObject | null>(null);
  const [success, setSuccess] = useState<string | null>(null);

  const applyPrices = useCallback((data: JsonObject) => {
    setRows(listAt(data, "prices").filter(row => isInventoryProvider(row.provider_type)));
  }, []);
  const { load, loading, error, setError } = useConsoleLoad(gatewayApi.modelPrices, applyPrices);

  const checkCoverage = async () => {
    setCoverageLoading(true);
    setError(null);
    try {
      const entries: Array<{ provider: PriceDraft["provider"]; model: string }> = [];
      {
        let offset = 0;
        for (;;) {
          const page = await gatewayApi.accounts("cursor", `?limit=100&offset=${offset}`);
          const accounts = listAt(page, "accounts");
          for (const account of accounts) for (const model of listAt(account.upstream_snapshot, "models")) {
            entries.push({ provider: "cursor", model: text(model.model_id, "") });
          }
          if (!page.has_more || accounts.length === 0) break;
          offset += accounts.length;
        }
      }
      for (const model of listAt(await gatewayApi.models(), "models")) entries.push({ provider: "kiro", model: text(model.target_model_id, text(model.model_id, "")) });
      setCatalog([...new Map(entries.filter((entry) => entry.model).map((entry) => [`${entry.provider}:${entry.model}`, entry])).values()]);
      setCoverageChecked(true);
    } catch (error) {
      setError(error instanceof Error ? error.message : String(error));
    } finally {
      setCoverageLoading(false);
    }
  };
  const missingPrices = catalog.filter((entry) => !rows.some((row) => row.provider_type === entry.provider && row.model === entry.model));

  const edit = (row: JsonObject) => {
    setEditingKey(`${text(row.provider_type)}:${text(row.model)}`);
    setDraft({
      provider: row.provider_type as InventoryProvider,
      model: text(row.model, ""),
      input: priceText(row.input_price_per_million_usd),
      cachedInput: priceText(row.cached_input_price_per_million_usd),
      cacheWriteInput: priceText(row.cache_write_input_price_per_million_usd),
      output: priceText(row.output_price_per_million_usd),
    });
    setSuccess(null);
  };

  const save = async (event: FormEvent) => {
    event.preventDefault();
    const model = draft.model.trim();
    if (!model) {
      setError("模型 ID 不能为空。");
      return;
    }
    setSaving(true);
    setError(null);
    setSuccess(null);
    try {
      await gatewayApi.mutate("/admin/llm-access/model-prices", "POST", {
        provider_type: draft.provider,
        model,
        input_price_per_million_usd: parseRate(draft.input, "非缓存输入价格"),
        cached_input_price_per_million_usd: parseRate(draft.cachedInput, "缓存输入价格"),
        cache_write_input_price_per_million_usd: parseRate(draft.cacheWriteInput, "缓存写入价格"),
        output_price_per_million_usd: parseRate(draft.output, "输出价格"),
      });
      setSuccess(`${draft.provider} / ${model} 的价格已保存。`);
      setEditingKey(null);
      setDraft(EMPTY_DRAFT);
      await load();
    } catch (saveError) {
      setError(saveError instanceof Error ? saveError.message : String(saveError));
    } finally {
      setSaving(false);
    }
  };

  const remove = async () => {
    if (!deleteRow) return;
    setSaving(true);
    setError(null);
    try {
      await gatewayApi.mutate(
        `/admin/llm-access/model-prices/${encodeURIComponent(text(deleteRow.provider_type))}/${encodeURIComponent(text(deleteRow.model))}`,
        "DELETE",
      );
      if (`${text(deleteRow.provider_type)}:${text(deleteRow.model)}` === editingKey) {
        setEditingKey(null);
        setDraft(EMPTY_DRAFT);
      }
      setDeleteRow(null);
      await load();
    } catch (deleteError) {
      setError(deleteError instanceof Error ? deleteError.message : String(deleteError));
    } finally {
      setSaving(false);
    }
  };

  return (
    <div className="console-page">
      <PageHeader
        eyebrow="TOKEN PRICING"
        title="模型价格"
        description="按 Provider 和精确模型 ID 配置每百万 Token 的美元价格；账号成本使用当前配置实时折算。"
        meta={<><Pill tone="info">USD / 1M tokens</Pill><span>{rows.length} models</span></>}
        actions={<><RefreshButton loading={coverageLoading} onClick={() => void checkCoverage()} label="检查缺价模型" /><RefreshButton loading={loading} onClick={() => void load()} label="重新加载" /></>}
      />

      {error ? <ErrorNotice error={error} onRetry={() => void load()} /> : null}
      {success ? <InlineNotice tone="success">{success}</InlineNotice> : null}

      {coverageChecked ? <Panel title={`当前账号目录中 ${missingPrices.length} 项未定价`}>
        <p className="muted">检查 Cursor 与 Grok Build 的账号快照以及 Kiro 实际路由目标。自动选模按实际返回的模型计价；内部模型需要自定义价格，图像模型需要区分文本与图像输出单价。</p>
        {missingPrices.length === 0 ? <InlineNotice tone="success">当前目录全部已配置价格。</InlineNotice> : <div className="console-table-wrap"><table className="console-table"><thead><tr><th>Provider</th><th>模型</th><th>状态</th><th className="console-action-col">操作</th></tr></thead><tbody>{missingPrices.map((entry) => <tr key={`${entry.provider}:${entry.model}`}><td>{entry.provider}</td><td className="mono">{entry.model}</td><td><Pill tone="warning">待定价</Pill></td><td className="console-row-actions"><button type="button" className="ghost" onClick={() => { setEditingKey(null); setDraft({ ...EMPTY_DRAFT, provider: entry.provider, model: entry.model }); }}>配置价格</button></td></tr>)}</tbody></table></div>}
      </Panel> : null}

      <Panel title={editingKey ? `编辑 ${draft.model}` : "新增模型价格"}>
        <form className="console-pricing-form" onSubmit={(event) => void save(event)}>
          <label className="console-form-field"><span>Provider</span><select disabled={editingKey !== null} value={draft.provider} onChange={(event) => setDraft({ ...draft, provider: event.target.value as InventoryProvider })}><option value="kiro">Kiro</option><option value="cursor">Cursor / Grok Build</option><option value="opencode">OpenCode</option></select></label>
          <label className="console-form-field"><span>模型 ID</span><input required disabled={editingKey !== null} value={draft.model} placeholder="gpt-5.6-sol" onChange={(event) => setDraft({ ...draft, model: event.target.value })} /></label>
          <label className="console-form-field"><span>非缓存输入 $/1M</span><input type="number" min="0" max="1000000" step="0.000001" required value={draft.input} onChange={(event) => setDraft({ ...draft, input: event.target.value })} /></label>
          <label className="console-form-field"><span>缓存读取 $/1M</span><input type="number" min="0" max="1000000" step="0.000001" required value={draft.cachedInput} onChange={(event) => setDraft({ ...draft, cachedInput: event.target.value })} /></label>
          <label className="console-form-field"><span>缓存写入 $/1M</span><input type="number" min="0" max="1000000" step="0.000001" required value={draft.cacheWriteInput} onChange={(event) => setDraft({ ...draft, cacheWriteInput: event.target.value })} /></label>
          <label className="console-form-field"><span>输出 $/1M</span><input type="number" min="0" max="1000000" step="0.000001" required value={draft.output} onChange={(event) => setDraft({ ...draft, output: event.target.value })} /></label>
          <div className="console-pricing-actions">
            {editingKey ? <button type="button" className="ghost" onClick={() => { setEditingKey(null); setDraft(EMPTY_DRAFT); }}><Plus size={15} />新建</button> : null}
            <button type="submit" className="primary" disabled={saving}><Save size={15} />{saving ? "保存中…" : "保存价格"}</button>
          </div>
        </form>
      </Panel>

      <Panel flush>
        <div className="console-table-wrap">
          <table className="console-table console-pricing-table">
            <thead><tr><th>Provider</th><th>模型</th><th className="num">输入 $/1M</th><th className="num">缓存读取 $/1M</th><th className="num">缓存写入 $/1M</th><th className="num">输出 $/1M</th><th>来源</th><th className="console-action-col">操作</th></tr></thead>
            <tbody>
              {rows.map((row) => (
                <tr key={`${text(row.provider_type)}:${text(row.model)}`}>
                  <td><Pill tone={"neutral"}>{text(row.provider_type)}</Pill></td>
                  <td className="strong mono">{text(row.model)}</td>
                  <td className="num tabular">${priceText(row.input_price_per_million_usd)}</td>
                  <td className="num tabular">${priceText(row.cached_input_price_per_million_usd)}</td>
                  <td className="num tabular">${priceText(row.cache_write_input_price_per_million_usd)}</td>
                  <td className="num tabular">${priceText(row.output_price_per_million_usd)}</td>
                  <td>{row.is_default === true ? <Pill tone="neutral">default</Pill> : <Pill tone="success">custom</Pill>}</td>
                  <td className="console-row-actions"><button type="button" className="icon-btn ghost" title="编辑" onClick={() => edit(row)}><Pencil size={15} /></button><button type="button" className="icon-btn ghost row-danger" title="删除" disabled={saving} onClick={() => setDeleteRow(row)}><Trash2 size={15} /></button></td>
                </tr>
              ))}
              {!loading && rows.length === 0 ? <tr><td colSpan={8}>尚未配置模型价格。</td></tr> : null}
            </tbody>
          </table>
        </div>
      </Panel>

      <ConfirmDialog
        open={deleteRow !== null}
        title={`删除 ${text(deleteRow?.provider_type)} / ${text(deleteRow?.model)} 的价格？`}
        description="删除后，使用该模型的账号成本会显示为未完整定价，直到重新配置价格。"
        pending={saving}
        onClose={() => setDeleteRow(null)}
        onConfirm={() => void remove()}
      />
    </div>
  );
}
