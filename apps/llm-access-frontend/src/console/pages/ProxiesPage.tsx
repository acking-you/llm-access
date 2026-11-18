import "./editorial-pages.css";
import { Activity, Bot, Cable, Pencil, Plus, RefreshCw, RotateCcw, Trash2 } from "lucide-react";
import { type ReactNode, useCallback, useEffect, useState } from "react";
import {
  type Column,
  ConfirmDialog,
  DataTable,
  Drawer,
  ErrorNotice,
  TypedActionDialog,
  JsonInspector,
  LatencyValue,
  PageHeader,
  Panel,
  Pill,
  RefreshButton,
  StatStrip,
} from "../components";
import { gatewayApi } from "../gateway-api";
import type { JsonObject, JsonValue } from "../model";
import { compactNumber, formatBytes, isEmptyObject, listAt, numberValue, pathValue, statusTone, text } from "../model";

interface ActionDialog {
  title: string;
  description: string;
  path: string;
  method: "POST" | "PATCH" | "DELETE";
  template: JsonValue;
}

const COLUMNS: Column[] = [
  { key: "name", label: "名称", className: "strong" },
  { key: "status", label: "状态", render: (row) => <Pill tone={statusTone(row.status)}>{text(row.status)}</Pill> },
  { key: "proxy_url", label: "Proxy URL", render: (row) => <span className="mono small">{text(row.proxy_url)}</span> },
  { key: "effective_source", label: "来源", render: (row) => <Pill tone="info">{text(row.effective_source)}</Pill> },
  { key: "codex", label: "Codex check", render: (row) => <span className="console-inline-metric">{text(pathValue(row, "latest_codex_check.status_code"))}<LatencyValue value={pathValue(row, "latest_codex_check.latency_ms")} kind="total" /></span> },
  { key: "kiro", label: "Kiro check", render: (row) => <span className="console-inline-metric">{text(pathValue(row, "latest_kiro_check.status_code"))}<LatencyValue value={pathValue(row, "latest_kiro_check.latency_ms")} kind="total" /></span> },
  { key: "cursor", label: "Cursor check", render: (row) => <span className="console-inline-metric">{text(pathValue(row, "latest_cursor_check.status_code"))}<LatencyValue value={pathValue(row, "latest_cursor_check.latency_ms")} kind="total" /></span> },
  { key: "opencode", label: "OpenCode check", render: (row) => <span className="console-inline-metric">{text(pathValue(row, "latest_opencode_check.status_code"))}<LatencyValue value={pathValue(row, "latest_opencode_check.latency_ms")} kind="total" /></span> },
  { key: "traffic", label: "流量", className: "num", render: (row) => pathValue(row, "traffic_snapshot.totals.total_bytes") === undefined ? "not calculated" : formatBytes(pathValue(row, "traffic_snapshot.totals.total_bytes")) },
];

export function ProxiesPage() {
  const [snapshot, setSnapshot] = useState<JsonObject>({});
  const [bindings, setBindings] = useState<JsonObject>({});
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [selected, setSelected] = useState<JsonObject | null>(null);
  const [dialog, setDialog] = useState<ActionDialog | null>(null);
  const [dialogError, setDialogError] = useState<string | null>(null);
  const [pending, setPending] = useState(false);
  const [deleteRow, setDeleteRow] = useState<JsonObject | null>(null);
  const [mutationResult, setMutationResult] = useState<JsonValue | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [nextSnapshot, nextBindings] = await Promise.all([gatewayApi.proxyConfigs(), gatewayApi.proxyBindings()]);
      setSnapshot(nextSnapshot);
      setBindings(nextBindings);
    } catch (loadError) {
      setError(loadError instanceof Error ? loadError.message : String(loadError));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => void load(), [load]);

  const rows = listAt(snapshot, "proxy_configs");
  const bindingRows = listAt(bindings, "bindings");
  const active = rows.filter((row) => row.status === "active").length;
  const traffic = rows.reduce((total, row) => total + numberValue(pathValue(row, "traffic_snapshot.totals.total_bytes")), 0);
  const canEdit = pathValue(snapshot, "proxy_config_scope.can_edit_slot_metadata") === true;
  const mutationPath = (row: JsonObject) => `/admin/llm-gateway/proxy-configs/${encodeURIComponent(text(row.id))}`;

  const execute = async (body: JsonValue) => {
    if (!dialog) return;
    if (dialog.method === "PATCH" && isEmptyObject(body)) {
      setDialogError("没有修改任何字段，未向服务端提交。");
      return;
    }
    setPending(true);
    setDialogError(null);
    try {
      const result = await gatewayApi.mutate(dialog.path, dialog.method, body);
      setDialog(null);
      setSelected(null);
      setMutationResult(result);
      await load();
    } catch (mutationError) {
      setDialogError(mutationError instanceof Error ? mutationError.message : String(mutationError));
    } finally {
      setPending(false);
    }
  };

  const remove = async () => {
    if (!deleteRow) return;
    setPending(true);
    try {
      await gatewayApi.mutate(mutationPath(deleteRow), "DELETE");
      setDeleteRow(null);
      await load();
    } catch (deleteError) {
      setError(deleteError instanceof Error ? deleteError.message : String(deleteError));
    } finally {
      setPending(false);
    }
  };

  const actions = (row: JsonObject): ReactNode => (
    <>
      <button type="button" className="icon-btn ghost" title="连通性检查" aria-label="连通性检查" onClick={() => setDialog({ title: `检查 ${text(row.name)}`, description: "connectivity 只验证代理目标；full_chain 会继续验证 Provider 链路。", path: `${mutationPath(row)}/check/codex`, method: "POST", template: { mode: "connectivity" } })}><Activity size={15} /></button>
      <button type="button" className="icon-btn ghost" title="Kiro 连通性检查" aria-label="Kiro 连通性检查" onClick={() => setDialog({ title: `检查 ${text(row.name)} / Kiro`, description: "connectivity 只验证代理目标；full_chain 会继续验证 Provider 链路。", path: `${mutationPath(row)}/check/kiro`, method: "POST", template: { mode: "connectivity" } })}><Bot size={15} /></button>
      <button type="button" className="icon-btn ghost" title="Cursor/Grok 连通性检查" aria-label="Cursor/Grok 连通性检查" onClick={() => setDialog({ title: `检查 ${text(row.name)} / Cursor`, description: "Cursor/Grok 账号复用该共享代理槽位；当前检查只验证代理连通性。", path: `${mutationPath(row)}/check/cursor`, method: "POST", template: { mode: "connectivity" } })}><Cable size={15} /></button>
      <button type="button" className="icon-btn ghost" title="OpenCode 连通性检查" aria-label="OpenCode 连通性检查" onClick={() => setDialog({ title: `检查 ${text(row.name)} / OpenCode`, description: "验证代理是否可以连接 OpenCode；不使用账号凭据。", path: `${mutationPath(row)}/check/opencode`, method: "POST", template: { mode: "connectivity" } })}><Activity size={15} /></button>
      <button type="button" className="icon-btn ghost" title="刷新流量" aria-label="刷新流量" onClick={() => setDialog({ title: `刷新 ${text(row.name)} 流量`, description: "从日志分段重算该代理的保留窗口流量快照。", path: `${mutationPath(row)}/traffic-refresh`, method: "POST", template: {} })}><RefreshCw size={15} /></button>
      <button type="button" className="icon-btn ghost" title="编辑" aria-label="编辑" onClick={() => setDialog({ title: `编辑 ${text(row.name)}`, description: "只提交改过的字段。密码留空表示不修改。", path: mutationPath(row), method: "PATCH", template: { name: row.name ?? "", proxy_url: row.proxy_url ?? "", proxy_username: row.proxy_username ?? null, proxy_password: row.proxy_password ?? null, status: row.status ?? "active" } })}><Pencil size={15} /></button>
      <button type="button" className="icon-btn ghost row-danger" title="删除" aria-label="删除" disabled={!canEdit} onClick={() => setDeleteRow(row)}><Trash2 size={15} /></button>
    </>
  );

  return (
    <div className="console-page">
      <PageHeader
        eyebrow="NETWORK EGRESS"
        title="代理与 Provider 绑定"
        description="管理可复用代理槽位、Provider 绑定、节点覆盖、连通性证据和实际传输流量。"
        meta={<><Pill tone={canEdit ? "success" : "warning"}>{canEdit ? "core editable" : "edge override only"}</Pill><span>node: {text(pathValue(snapshot, "proxy_config_scope.node_id"))}</span></>}
        actions={<><RefreshButton loading={loading} onClick={() => void load()} /><button type="button" className="ghost" disabled={!canEdit} onClick={() => setDialog({ title: "迁移旧 Kiro 代理", description: "将运行时配置中的旧 Kiro 代理迁移为共享代理槽位；服务端会返回迁移与跳过统计。", path: "/admin/llm-gateway/proxy-configs/import-legacy-kiro", method: "POST", template: {} })}><RotateCcw size={15} />迁移旧配置</button><button type="button" className="primary" disabled={!canEdit} onClick={() => setDialog({ title: "创建代理", description: "SOCKS5 建议明确使用 socks5h:// 让 DNS 也经代理解析。", path: "/admin/llm-gateway/proxy-configs", method: "POST", template: { name: "", proxy_url: "socks5h://", proxy_username: null, proxy_password: null } })}><Plus size={15} />创建代理</button></>}
      />

      {error ? <ErrorNotice error={error} onRetry={() => void load()} /> : null}

      <StatStrip loading={loading} items={[
        { label: "代理槽位", value: compactNumber(rows.length), hint: `${active} active`, tone: "info" },
        { label: "Provider 绑定", value: compactNumber(bindingRows.length), hint: "各 Provider 的默认出口" },
        { label: "窗口流量", value: formatBytes(traffic), hint: "all configured proxies" },
        { label: "编辑范围", value: canEdit ? "Core" : "Edge", hint: canEdit ? "metadata + overrides" : "node overrides", tone: canEdit ? "success" : "warning" },
      ]} />

      <Panel title="Provider 绑定">
        <div className="console-binding-grid">
          {bindingRows.map((binding) => (
            <div key={text(binding.provider_type)}>
              <span className="console-binding-icon"><Cable size={17} /></span>
              <span><strong>{text(binding.provider_type)}</strong><small>{text(binding.effective_proxy_config_name, text(binding.effective_source))}</small></span>
              <button type="button" className="ghost" onClick={() => setDialog({ title: `绑定 ${text(binding.provider_type)}`, description: "proxy_config_id 为空会恢复 Provider 默认解析。", path: `/admin/llm-gateway/proxy-bindings/${encodeURIComponent(text(binding.provider_type))}`, method: "POST", template: { proxy_config_id: binding.bound_proxy_config_id ?? null } })}>调整</button>
            </div>
          ))}
        </div>
      </Panel>

      <Panel flush>
        <DataTable rows={rows} columns={COLUMNS} onSelect={setSelected} rowActions={actions} emptyTitle="尚未创建代理槽位" emptyDescription="核心节点可以创建第一个代理配置。" />
      </Panel>

      <Drawer open={selected !== null} title={text(selected?.name, "Proxy detail")} description="检查证据、流量快照与节点覆盖。" onClose={() => setSelected(null)} wide>
        {selected ? <div className="console-detail-stack"><div className="console-inline-actions"><button type="button" className="ghost" onClick={() => { const row = selected; setSelected(null); setDialog({ title: `重置 ${text(row.name)} 节点覆盖`, description: "删除当前节点的代理覆盖，恢复核心槽位值。", path: `${mutationPath(row)}/override`, method: "DELETE", template: {} }); }}><RotateCcw size={15} />重置覆盖</button></div><JsonInspector value={selected} /></div> : null}
      </Drawer>

      <Drawer open={mutationResult !== null} title="代理操作完成" description="连通性、流量刷新或配置写入的服务端结果。" onClose={() => setMutationResult(null)} wide>
        {mutationResult ? <JsonInspector value={mutationResult} /> : null}
      </Drawer>

      <TypedActionDialog open={dialog !== null} title={dialog?.title ?? "代理操作"} description={dialog?.description ?? ""} initialValue={dialog?.template} pending={pending} error={dialogError} fieldOptions={{ proxy_config_id: [{ value: "", label: "不绑定 / 恢复默认" }, ...rows.map((row) => ({ value: text(row.id), label: `${text(row.name)} · ${text(row.proxy_url)}` }))] }} sparse={dialog?.method === "PATCH"} onClose={() => setDialog(null)} onSubmit={(value) => void execute(value)} />
      <ConfirmDialog open={deleteRow !== null} title={`删除 ${text(deleteRow?.name)}？`} description="仍被 Provider 或账号引用的代理会被服务端拒绝删除。" pending={pending} onClose={() => setDeleteRow(null)} onConfirm={() => void remove()} />
    </div>
  );
}
