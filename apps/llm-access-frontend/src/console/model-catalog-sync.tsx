import { CloudDownload } from "lucide-react";
import { useCallback, useEffect, useState } from "react";
import { type Column, DataTable, ErrorNotice, InlineNotice, Panel, Pill, RefreshButton } from "./components";
import { gatewayApi } from "./gateway-api";
import { asObject, compactNumber, formatTime, listAt, text, type JsonObject, type JsonValue } from "./model";

export type ModelCatalogProvider = "codex" | "kiro";

const PROVIDERS: Record<ModelCatalogProvider, {
  load: () => Promise<JsonObject>;
  sync: (accountName: string) => Promise<JsonObject>;
  source: string;
}> = {
  codex: {
    load: gatewayApi.codexModelCatalog,
    sync: gatewayApi.syncCodexModelCatalog,
    source: "Codex /models（当前 client_version、originator 与 User-Agent）",
  },
  kiro: {
    load: gatewayApi.kiroModelCatalog,
    sync: gatewayApi.syncKiroModelCatalog,
    source: "Kiro List-Available-Models（当前 IDE 控制面请求头）",
  },
};

function strings(value: JsonValue | undefined): string[] {
  return Array.isArray(value) ? value.filter((item): item is string => typeof item === "string") : [];
}

function modelList(values: string[]): string {
  return values.length ? values.join("、") : "无";
}

const codexColumns: Column[] = [
  { key: "slug", label: "Model", className: "strong", render: (row) => <span className="mono">{text(row.slug)}</span> },
  { key: "display_name", label: "显示名" },
  { key: "visibility", label: "可见性" },
  { key: "minimal_client_version", label: "最低客户端", render: (row) => <span className="mono small">{text(row.minimal_client_version)}</span> },
  { key: "use_responses_lite", label: "Responses Lite", render: (row) => <Pill tone={row.use_responses_lite ? "info" : "neutral"}>{row.use_responses_lite ? "lite" : "standard"}</Pill> },
  { key: "origin", label: "来源", render: (row) => <Pill tone={row.origin === "upstream" ? "success" : "neutral"}>{row.origin === "upstream" ? "上游同步" : "内置"}</Pill> },
];

function kiroColumns(defaultModelId: string): Column[] {
  return [
    { key: "model_id", label: "Model", className: "strong", render: (row) => <><span className="mono">{text(row.model_id)}</span>{row.model_id === defaultModelId ? <> <Pill tone="info">default</Pill></> : null}</> },
    { key: "model_name", label: "显示名" },
    { key: "model_provider", label: "Provider" },
    { key: "rate_multiplier", label: "计费倍率", className: "num", render: (row) => row.rate_multiplier == null ? "—" : `${text(row.rate_multiplier)} × ${text(row.rate_unit, "")}` },
    { key: "max_input_tokens", label: "上下文 / 输出", className: "num", render: (row) => `${row.max_input_tokens == null ? "—" : compactNumber(row.max_input_tokens)} / ${row.max_output_tokens == null ? "—" : compactNumber(row.max_output_tokens)}` },
    {
      key: "covered_by",
      label: "路由",
      render: (row) => {
        const aliases = strings(row.covered_by);
        return aliases.length
          ? <span title={aliases.join("\n")}><Pill tone="neutral">内置覆盖</Pill> <span className="mono small">{aliases[0]}{aliases.length > 1 ? ` +${aliases.length - 1}` : ""}</span></span>
          : <Pill tone="success">独立上游模型</Pill>;
      },
    },
  ];
}

/// Upstream model-catalog sync: shows the last sync, triggers a new one, and
/// lists the resulting catalog.
export function ModelCatalogSyncPanel(props: { provider: ModelCatalogProvider; onSynced?: () => void; collapsible?: boolean }) {
  const provider = PROVIDERS[props.provider];
  const [catalog, setCatalog] = useState<JsonObject>({});
  const [loading, setLoading] = useState(true);
  const [syncing, setSyncing] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [accountName, setAccountName] = useState("");
  const [result, setResult] = useState<JsonObject | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      setCatalog(await provider.load());
    } catch (loadError) {
      setError(loadError instanceof Error ? loadError.message : String(loadError));
    } finally {
      setLoading(false);
    }
  }, [provider]);

  useEffect(() => { void load(); }, [load]);

  const sync = async () => {
    setSyncing(true);
    setError(null);
    setResult(null);
    try {
      const response = await provider.sync(accountName);
      setResult(asObject(response.result));
      setCatalog(asObject(response.catalog));
      props.onSynced?.();
    } catch (syncError) {
      setError(syncError instanceof Error ? syncError.message : String(syncError));
    } finally {
      setSyncing(false);
    }
  };

  const syncInfo = asObject(catalog.sync);
  const models = listAt(catalog, "models");
  const columns = props.provider === "codex" ? codexColumns : kiroColumns(text(catalog.default_model_id, ""));
  const table = (
    <DataTable
      rows={models}
      columns={columns}
      emptyTitle="尚未同步上游目录"
      emptyDescription="点击“从上游同步”获取最新模型目录。"
    />
  );

  return (
    <Panel
      title="上游模型目录"
      meta={syncInfo.synced_at_ms
        ? `上次同步 ${formatTime(syncInfo.synced_at_ms)} · 账号 ${text(syncInfo.account_name)}${syncInfo.client_version ? ` · client ${text(syncInfo.client_version)}` : ""}`
        : "尚未同步，当前使用内置目录"}
      actions={
        <>
          <label className="console-compact-field">
            <span>同步账号（可选）</span>
            <input value={accountName} placeholder="留空自动选择" onChange={(event) => setAccountName(event.target.value)} />
          </label>
          <RefreshButton loading={loading} onClick={() => void load()} />
          <button type="button" className="primary" disabled={syncing} onClick={() => void sync()}>
            <CloudDownload size={15} />{syncing ? "同步中…" : "从上游同步"}
          </button>
        </>
      }
    >
      <p className="small">
        调用 {provider.source} 获取最新目录，合并进持久化目录后立即在本节点生效；只新增或更新模型，不会删除。其他节点在下次启动时加载。
      </p>
      {error ? <ErrorNotice error={error} /> : null}
      {result ? (
        <InlineNotice tone="success">
          已通过 {text(result.account_name)} 获取 {strings(result.fetched_models).length} 个模型；新增：{modelList(strings(result.added))}；更新：{modelList(strings(result.updated))}。
        </InlineNotice>
      ) : null}
      {props.collapsible
        ? <details className="console-catalog-disclosure"><summary>查看上游目录（{models.length} 个模型）</summary>{table}</details>
        : table}
    </Panel>
  );
}
