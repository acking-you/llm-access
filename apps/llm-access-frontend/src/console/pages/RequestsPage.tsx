import { CheckCircle2, CircleX, ScanSearch, Trash2 } from "lucide-react";
import { type ReactNode, useCallback, useEffect, useMemo, useState } from "react";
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
import { compactNumber, formatTime, listAt, numberValue, text } from "../model";
import "./monitor.css";

type Queue = "tokens" | "accounts" | "sponsors";

interface QueueConfig {
  label: string;
  fetch: (query: string) => Promise<JsonObject>;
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
    label: "Key 申请",
    fetch: gatewayApi.tokenRequests,
    columns: [
      ...baseColumns,
      { key: "requested_quota_billable_limit", label: "申请额度", className: "num", render: (row) => compactNumber(row.requested_quota_billable_limit) },
      { key: "request_reason", label: "申请原因", render: (row) => <span className="truncate-cell" title={text(row.request_reason)}>{text(row.request_reason)}</span> },
    ],
  },
  accounts: {
    label: "账号贡献",
    fetch: gatewayApi.contributionRequests,
    columns: [
      ...baseColumns,
      { key: "account_name", label: "账号名", render: (row) => text(row.account_name) },
      { key: "account_id", label: "Account ID", render: (row) => <span className="mono small">{text(row.account_id)}</span> },
      { key: "contributor_message", label: "说明", render: (row) => <span className="truncate-cell" title={text(row.contributor_message)}>{text(row.contributor_message)}</span> },
    ],
  },
  sponsors: {
    label: "赞助申请",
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

const PAGE_SIZE = 50;

export function RequestsPage() {
  const [queue, setQueue] = useState<Queue>("tokens");
  const [status, setStatus] = useState("pending");
  const [snapshot, setSnapshot] = useState<JsonObject>({});
  const [offset, setOffset] = useState(0);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [selected, setSelected] = useState<JsonObject | null>(null);
  const [dialog, setDialog] = useState<ActionDialog | null>(null);
  const [dialogError, setDialogError] = useState<string | null>(null);
  const [pending, setPending] = useState(false);
  const [actionResult, setActionResult] = useState<JsonValue | null>(null);
  const [deleteRow, setDeleteRow] = useState<JsonObject | null>(null);

  const config = QUEUES[queue];
  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const query = new URLSearchParams({ status, limit: String(PAGE_SIZE), offset: String(offset) });
      setSnapshot(await config.fetch(`?${query.toString()}`));
    } catch (loadError) {
      setError(loadError instanceof Error ? loadError.message : String(loadError));
    } finally {
      setLoading(false);
    }
  }, [config, offset, status]);

  useEffect(() => void load(), [load]);

  const rows = listAt(snapshot, "requests");
  const total = numberValue(snapshot.total);

  const openAction = (row: JsonObject, action: "approve" | "reject" | "validate") => {
    const id = encodeURIComponent(text(row.request_id));
    if (queue === "tokens") {
      setDialog({
        title: action === "approve" ? "批准并签发 Key" : "拒绝 Key 申请",
        description: action === "approve" ? "审核通过后服务端会创建正式 Key。" : "拒绝原因会进入审核记录。",
        path: `/admin/llm-gateway/token-requests/${id}/${action === "approve" ? "approve-and-issue" : "reject"}`,
        template: { admin_note: "" },
      });
      return;
    }
    if (queue === "accounts") {
      const suffix = action === "approve" ? "approve-and-issue" : action;
      setDialog({
        title: action === "validate" ? "验证贡献账号" : action === "approve" ? "批准并导入账号" : "拒绝账号贡献",
        description: action === "validate" ? "只执行上游验证，不签发或导入。" : "该动作会写入审核队列和账号控制面。",
        path: `/admin/llm-gateway/account-contribution-requests/${id}/${suffix}`,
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

  const rowActions = useMemo(
    () => (row: JsonObject): ReactNode => (
      <>
        {queue === "accounts" ? (
          <button type="button" className="icon-btn ghost" title="验证" aria-label="验证" onClick={() => openAction(row, "validate")}><ScanSearch size={15} /></button>
        ) : null}
        <button type="button" className="icon-btn ghost" title="批准" aria-label="批准" onClick={() => openAction(row, "approve")}><CheckCircle2 size={15} /></button>
        {queue !== "sponsors" ? (
          <button type="button" className="icon-btn danger" title="拒绝" aria-label="拒绝" onClick={() => openAction(row, "reject")}><CircleX size={15} /></button>
        ) : (
          <button type="button" className="icon-btn danger" title="删除" aria-label="删除" onClick={() => setDeleteRow(row)}><Trash2 size={15} /></button>
        )}
      </>
    ),
    [queue],
  );

  return (
    <div className="console-page console-requests-page">
      <PageHeader
        eyebrow="REVIEW QUEUES"
        title="申请与贡献审核"
        description="集中处理 Key 申请、Codex 账号贡献与赞助展示，详情保留完整的管理端字段。"
        meta={<Pill tone="warning">manual decision</Pill>}
        actions={<RefreshButton loading={loading} onClick={() => void load()} />}
      />

      <StatStrip loading={loading} items={[
        { label: "当前队列", value: config.label, hint: status, tone: "info" },
        { label: "匹配申请", value: compactNumber(total), hint: `${rows.length} loaded`, tone: total > 0 ? "warning" : "success" },
        { label: "等待操作", value: status === "pending" ? compactNumber(total) : "—", hint: "pending filter", tone: status === "pending" && total > 0 ? "warning" : "neutral" },
      ]} />

      <Panel flush>
        <Toolbar>
          <div className="console-segments" role="tablist">
            {(Object.keys(QUEUES) as Queue[]).map((key) => (
              <button key={key} type="button" role="tab" aria-selected={queue === key} className={queue === key ? "active" : ""} onClick={() => { setQueue(key); setOffset(0); setSelected(null); }}>
                {QUEUES[key].label}
              </button>
            ))}
          </div>
          <label className="console-compact-field"><span>状态</span><select value={status} onChange={(event) => { setStatus(event.target.value); setOffset(0); }}><option value="pending">Pending</option><option value="approved">Approved</option><option value="rejected">Rejected</option><option value="all">All</option></select></label>
        </Toolbar>
        {error ? <ErrorNotice error={error} onRetry={() => void load()} /> : null}
        <DataTable rows={rows} columns={config.columns} onSelect={setSelected} rowActions={rowActions} emptyTitle="当前队列为空" emptyDescription="切换状态筛选查看已经处理的记录。" />
        <Pager offset={offset} limit={PAGE_SIZE} total={total} onChange={setOffset} />
      </Panel>

      <Drawer open={selected !== null} title={text(selected?.request_id, "申请详情")} description="当前申请的完整管理端记录。" onClose={() => setSelected(null)} wide>
        {selected ? <JsonInspector value={selected} /> : null}
      </Drawer>

      <TypedActionDialog open={dialog !== null} title={dialog?.title ?? "审核操作"} description={dialog?.description ?? ""} initialValue={dialog?.template} pending={pending} error={dialogError} destructive={dialog?.title.includes("拒绝")} onClose={() => setDialog(null)} onSubmit={(value) => void runAction(value)} />

      <Drawer open={actionResult !== null} title="审核操作已完成" description="签发结果只在当前浏览器内存中展示。" onClose={() => setActionResult(null)} wide>
        {actionResult ? <div className="console-detail-stack"><InlineNotice tone="warning">批准申请返回的完整 Key secret 会直接保留在这里，并可从结果中复制。</InlineNotice><JsonInspector value={actionResult} title="完整审核结果" /></div> : null}
      </Drawer>

      <ConfirmDialog open={deleteRow !== null} title="删除赞助申请？" description="删除后不可从当前队列恢复。" pending={pending} onClose={() => setDeleteRow(null)} onConfirm={() => void removeSponsor()} />
    </div>
  );
}
