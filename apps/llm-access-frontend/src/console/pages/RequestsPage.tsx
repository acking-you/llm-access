import { useConsoleLoad } from "../use-console-load";
import { CheckCircle2, CircleX, Trash2 } from "lucide-react";
import { useCallback, useState } from "react";
import {
  type Column,
  ConfirmDialog,
  DataTable,
  Drawer,
  ErrorNotice,
  TypedActionDialog,
  JsonInspector,
  InlineNotice,
  PageHeader,
  Pager,
  Panel,
  Pill,
  RefreshButton,
  StatStrip,
  StatusCell,
  Toolbar,
} from "../components";
import { gatewayApi } from "../gateway-api";
import type { JsonObject, JsonValue } from "../model";
import { compactNumber, formatTime, isObject, listAt, numberValue, text } from "../model";
import "./monitor.css";

type Queue = "tokens" | "sponsors";

interface QueueConfig {
  label: string;
  statuses: Record<string, string>;
  fetch: (query: string, signal: AbortSignal) => Promise<JsonObject>;
  columns: Column[];
}

const baseColumns: Column[] = [
  { key: "created_at", label: "提交时间", render: (row) => <span className="mono small">{formatTime(row.created_at)}</span> },
  { key: "requester_email", label: "联系邮箱", className: "strong" },
  { key: "status", label: "状态", render: (row) => <StatusCell value={row.status} /> },
  { key: "ip_region", label: "地区", render: (row) => text(row.ip_region) },
];

const QUEUES: Record<Queue, QueueConfig> = {
  tokens: {
    label: "密钥申请",
    statuses: { pending: "待处理", issued: "已签发", rejected: "已拒绝", all: "全部" },
    fetch: gatewayApi.tokenRequests,
    columns: [
      ...baseColumns,
      { key: "requested_quota_billable_limit", label: "申请额度", className: "num", render: (row) => compactNumber(row.requested_quota_billable_limit) },
      { key: "request_reason", label: "申请原因", render: (row) => <span className="truncate-cell" title={text(row.request_reason)}>{text(row.request_reason)}</span> },
    ],
  },
  sponsors: {
    label: "赞助申请",
    statuses: { all: "全部", submitted: "已提交", payment_email_sent: "已发送付款邮件", approved: "已批准" },
    fetch: gatewayApi.sponsorRequests,
    columns: [
      ...baseColumns,
      { key: "display_name", label: "展示名", render: (row) => text(row.display_name) },
      { key: "github_id", label: "GitHub", render: (row) => text(row.github_id) },
      { key: "sponsor_message", label: "留言", render: (row) => <span className="truncate-cell" title={text(row.sponsor_message)}>{text(row.sponsor_message)}</span> },
    ],
  },
};

interface ActionDialog {
  title: string;
  description: string;
  path: string;
  template: JsonValue;
}

function isActionable(queue: Queue, row: JsonObject) {
  return queue === "tokens"
    ? row.status === "pending" && !row.issued_key_id
    : row.status === "submitted" || row.status === "payment_email_sent";
}

const PAGE_SIZE = 50;

export function RequestsPage() {
  const [queue, setQueue] = useState<Queue>("tokens");
  const [status, setStatus] = useState("pending");
  const [snapshot, setSnapshot] = useState<JsonObject>({});
  const [offset, setOffset] = useState(0);
  const [selected, setSelected] = useState<JsonObject | null>(null);
  const [dialog, setDialog] = useState<ActionDialog | null>(null);
  const [dialogError, setDialogError] = useState<string | null>(null);
  const [pending, setPending] = useState(false);
  const [actionResult, setActionResult] = useState<JsonValue | null>(null);
  const [deleteRow, setDeleteRow] = useState<JsonObject | null>(null);

  const config = QUEUES[queue];
  const fetchQueue = useCallback((signal: AbortSignal) => {
    const query = new URLSearchParams({ limit: String(PAGE_SIZE), offset: String(offset) });
    if (status !== "all") query.set("status", status);
    return config.fetch(`?${query.toString()}`, signal);
  }, [config, offset, status]);
  const { load, loading, error, setError } = useConsoleLoad(fetchQueue, setSnapshot);

  const rows = loading ? [] : listAt(snapshot, "requests");
  const total = loading ? 0 : numberValue(snapshot.total);

  const openAction = (row: JsonObject, action: "approve" | "reject") => {
    setDialogError(null);
    const id = encodeURIComponent(text(row.request_id));
    if (queue === "tokens") {
      setDialog({
        title: action === "approve" ? "批准并签发 Key" : "拒绝 Key 申请",
        description: action === "approve" ? "通过后将签发 Kiro Key 并通过邮件发送给申请人。" : "拒绝原因会进入审核记录。",
        path: `/admin/llm-gateway/token-requests/${id}/${action === "approve" ? "approve-and-issue" : "reject"}`,
        template: { admin_note: "" },
      });
      return;
    }
    setDialog({
      title: "批准赞助展示",
      description: "批准后赞助信息会进入公开展示状态。",
      path: `/admin/llm-gateway/sponsor-requests/${id}/approve`,
      template: { admin_note: "" },
    });
  };

  const runAction = async (body: JsonValue) => {
    if (!dialog) return;
    setPending(true);
    setDialogError(null);
    try {
      const result = await gatewayApi.mutate(dialog.path, "POST", body);
      setDialog(null);
      setSelected(null);
      setActionResult(result);
      await load();
    } catch (actionError) {
      setDialogError(actionError instanceof Error ? actionError.message : String(actionError));
      // A notification can fail after the key has already been issued.
      await load();
    } finally {
      setPending(false);
    }
  };

  const removeSponsor = async () => {
    if (!deleteRow) return;
    setPending(true);
    try {
      await gatewayApi.mutate(`/admin/llm-gateway/sponsor-requests/${encodeURIComponent(text(deleteRow.request_id))}`, "DELETE");
      setDeleteRow(null);
      await load();
    } catch (deleteError) {
      setError(deleteError instanceof Error ? deleteError.message : String(deleteError));
    } finally {
      setPending(false);
    }
  };

  const rowActions = (row: JsonObject) => {
    const waiting = isActionable(queue, row);
    return (
      <>
        {waiting && <button type="button" className="icon-btn ghost" title="批准" aria-label="批准" disabled={pending} onClick={() => openAction(row, "approve")}><CheckCircle2 size={15} /></button>}
        {queue === "tokens" && waiting && <button type="button" className="icon-btn danger" title="拒绝" aria-label="拒绝" disabled={pending} onClick={() => openAction(row, "reject")}><CircleX size={15} /></button>}
        {queue === "sponsors" && <button type="button" className="icon-btn danger" title="删除" aria-label="删除" disabled={pending} onClick={() => setDeleteRow(row)}><Trash2 size={15} /></button>}
      </>
    );
  };

  return (
    <div className="console-page console-requests-page">
      <PageHeader
        eyebrow="REVIEW QUEUES"
        title="密钥申请与赞助审核"
        description="集中处理 Kiro 密钥申请与赞助展示，详情保留完整的管理端字段。"
        meta={<Pill tone="warning">人工审核</Pill>}
        actions={<RefreshButton loading={loading} onClick={() => void load()} />}
      />

      <StatStrip loading={loading} items={[
        { label: "当前队列", value: config.label, hint: config.statuses[status], tone: "info" },
        { label: "匹配申请", value: compactNumber(total), hint: `本页 ${rows.length} 项`, tone: total > 0 ? "warning" : "success" },
        { label: "本页可审核", value: rows.filter(row => isActionable(queue, row)).length, hint: "当前页", tone: "neutral" },
      ]} />

      <Panel flush>
        <Toolbar>
          <div className="console-segments" role="tablist">
            {(Object.keys(QUEUES) as Queue[]).map((key) => (
              <button key={key} type="button" role="tab" aria-selected={queue === key} className={queue === key ? "active" : ""} onClick={() => { if (key === queue) return;
                  setQueue(key);
                  setStatus(key === "tokens" ? "pending" : "all");
                  setOffset(0);
                  setSelected(null);
                  setSnapshot({});
                  setDialogError(null); }}>
                {QUEUES[key].label}
              </button>
            ))}
          </div>
          <label className="console-compact-field">
            <span>状态</span>
            <select value={status} onChange={event => {
              setStatus(event.target.value);
              setOffset(0);
              setSelected(null);
              setSnapshot({});
            }}>
              {Object.entries(config.statuses).map(([value, label]) => <option key={value} value={value}>{label}</option>)}
            </select>
          </label>
        </Toolbar>
        {error ? <ErrorNotice error={error} onRetry={() => void load()} /> : null}
        <DataTable rows={rows} columns={config.columns} onSelect={setSelected} rowActions={rowActions} emptyTitle={loading ? "正在加载申请…" : "当前队列为空"} emptyDescription={loading ? "" : "切换状态筛选查看已处理的记录。"} />
        <Pager offset={offset} limit={PAGE_SIZE} total={total} onChange={setOffset} />
      </Panel>

      <Drawer open={selected !== null} title={text(selected?.request_id, "申请详情")} description="当前申请的完整管理端记录。" onClose={() => setSelected(null)} wide>
        {selected ? <JsonInspector value={selected} /> : null}
      </Drawer>

      <TypedActionDialog open={dialog !== null} title={dialog?.title ?? "审核操作"} description={dialog?.description ?? ""} initialValue={dialog?.template} pending={pending} error={dialogError} destructive={dialog?.title.includes("拒绝")} onClose={() => setDialog(null)} onSubmit={(value) => void runAction(value)} />

      <Drawer open={actionResult !== null} title="审核操作已完成" description="已更新申请状态。" onClose={() => setActionResult(null)} wide>
        {actionResult ? <div className="console-detail-stack">{isObject(actionResult) && actionResult.status === "issued" && <InlineNotice tone="info">Kiro Key 已通过邮件发送给申请人。可通过签发记录核对 Key ID。</InlineNotice>}<JsonInspector value={actionResult} title="完整审核结果" /></div> : null}
      </Drawer>

      <ConfirmDialog open={deleteRow !== null} title="删除赞助申请？" description="此操作会移除申请记录及其公开展示，无法撤销。" pending={pending} onClose={() => setDeleteRow(null)} onConfirm={() => void removeSponsor()} />
    </div>
  );
}
