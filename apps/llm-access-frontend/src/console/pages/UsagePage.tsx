import { useCallback, useEffect, useMemo, useState } from "react";
import {
  type Column,
  DataTable,
  Drawer,
  ErrorNotice,
  JsonInspector,
  KeyValueGrid,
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
import type { JsonObject } from "../model";
import {
  asArray,
  compactNumber,
  formatBytes,
  formatDuration,
  formatTime,
  listAt,
  numberValue,
  pathValue,
  text,
} from "../model";

interface UsagePageProps {
  provider: "codex" | "kiro";
}

const PAGE_SIZE = 50;

export function UsagePage(props: UsagePageProps) {
  const [snapshot, setSnapshot] = useState<JsonObject>({});
  const [filters, setFilters] = useState<JsonObject>({});
  const [offset, setOffset] = useState(0);
  const [search, setSearch] = useState("");
  const [model, setModel] = useState("");
  const [account, setAccount] = useState("");
  const [statusKind, setStatusKind] = useState("");
  const [source, setSource] = useState("all");
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [detail, setDetail] = useState<JsonObject | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const data = await gatewayApi.usage({
        provider: props.provider,
        limit: PAGE_SIZE,
        offset,
        key_id: search,
        model,
        account_name: account,
        status_kind: statusKind,
        source,
      });
      setSnapshot(data);
      if (props.provider === "codex" && Object.keys(filters).length === 0) {
        gatewayApi.usageFilters().then(setFilters).catch(() => undefined);
      }
    } catch (loadError) {
      setError(loadError instanceof Error ? loadError.message : String(loadError));
    } finally {
      setLoading(false);
    }
  }, [account, filters, model, offset, props.provider, search, source, statusKind]);

  useEffect(() => void load(), [load]);

  const events = listAt(snapshot, "events");
  const total = numberValue(snapshot.total);
  const columns = useMemo<Column[]>(
    () => [
      { key: "created_at", label: "时间", render: (row) => <span className="mono small">{formatTime(row.created_at)}</span> },
      { key: "key_name", label: "Key", className: "strong", render: (row) => <span title={text(row.key_id)}>{text(row.key_name)}</span> },
      { key: "account_name", label: "账号", render: (row) => text(row.account_name) },
      { key: "model", label: "模型", render: (row) => <span className="mono small">{text(row.model)}</span> },
      { key: "status_code", label: "状态", render: (row) => <StatusCell value={numberValue(row.status_code) < 400 ? "ok" : row.status_code} /> },
      { key: "latency_ms", label: "延迟", render: (row) => <span className="tabular">{formatDuration(row.latency_ms)}</span> },
      { key: "first_sse_write_ms", label: "首字", render: (row) => <span className="tabular">{formatDuration(row.first_sse_write_ms)}</span> },
      {
        key: "tokens",
        label: "Token I / C / O",
        render: (row) => (
          <span className="mono small">
            {compactNumber(row.input_uncached_tokens)} / {compactNumber(row.input_cached_tokens)} / {compactNumber(row.output_tokens)}
          </span>
        ),
      },
      { key: "credit_usage", label: props.provider === "kiro" ? "Credits" : "Billable", render: (row) => props.provider === "kiro" ? numberValue(row.credit_usage).toFixed(4) : compactNumber(row.billable_tokens) },
    ],
    [props.provider],
  );

  const openDetail = async (row: JsonObject) => {
    setDetailLoading(true);
    setDetail({});
    try {
      setDetail(await gatewayApi.usageDetail(props.provider, text(row.id, "")));
    } catch (detailError) {
      setError(detailError instanceof Error ? detailError.message : String(detailError));
      setDetail(null);
    } finally {
      setDetailLoading(false);
    }
  };

  const modelOptions = asArray(filters.models);
  const title = props.provider === "codex" ? "Codex 用量明细" : "Kiro 用量明细";

  return (
    <div className="console-page">
      <PageHeader
        eyebrow="USAGE EXPLORER"
        title={title}
        description="从聚合指标下钻到单次请求，查看路由、延迟、流状态、Token、Credits 与已脱敏请求细节。"
        meta={<><Pill tone="info">retention {compactNumber(snapshot.retention_days)} days</Pill><span>点击任意请求查看完整明细。</span></>}
        actions={<RefreshButton loading={loading} onClick={() => void load()} />}
      />

      <StatStrip
        loading={loading}
        items={[
          { label: "匹配请求", value: compactNumber(total), hint: `本页 ${events.length} 条`, tone: "info" },
          { label: "Input", value: compactNumber(pathValue(snapshot, "totals.input_uncached_tokens")), hint: "uncached tokens" },
          { label: "Cached", value: compactNumber(pathValue(snapshot, "totals.input_cached_tokens")), hint: "input cached" },
          { label: "Output", value: compactNumber(pathValue(snapshot, "totals.output_tokens")), hint: "output tokens" },
          { label: props.provider === "kiro" ? "Credits" : "Billable", value: props.provider === "kiro" ? numberValue(pathValue(snapshot, "totals.credit_total")).toFixed(4) : compactNumber(pathValue(snapshot, "totals.billable_tokens")), hint: `${compactNumber(pathValue(snapshot, "totals.credit_missing_events"))} missing`, tone: numberValue(pathValue(snapshot, "totals.credit_missing_events")) > 0 ? "warning" : "neutral" },
        ]}
      />

      <Panel flush>
        <Toolbar search={search} searchPlaceholder="Key ID（精确）" onSearch={(value) => { setSearch(value); setOffset(0); }}>
          <label className="console-compact-field"><span>模型</span><input list={`usage-models-${props.provider}`} value={model} onChange={(event) => { setModel(event.target.value); setOffset(0); }} placeholder="全部" /><datalist id={`usage-models-${props.provider}`}>{modelOptions.map((entry, index) => <option key={index} value={text(entry)} />)}</datalist></label>
          <label className="console-compact-field"><span>账号</span><input value={account} onChange={(event) => { setAccount(event.target.value); setOffset(0); }} placeholder="全部" /></label>
          <label className="console-compact-field"><span>状态</span><select value={statusKind} onChange={(event) => { setStatusKind(event.target.value); setOffset(0); }}><option value="">全部</option><option value="ok">2xx</option><option value="non_ok">非 2xx</option></select></label>
          <label className="console-compact-field"><span>Source</span><select value={source} onChange={(event) => { setSource(event.target.value); setOffset(0); }}><option value="all">全部</option><option value="journal">Journal</option><option value="analytics">Analytics</option></select></label>
        </Toolbar>
        {error ? <ErrorNotice error={error} onRetry={() => void load()} /> : null}
        <DataTable rows={events} columns={columns} onSelect={(row) => void openDetail(row)} emptyTitle="暂无用量记录" emptyDescription="调整来源或筛选条件后重试。" />
        <Pager offset={offset} limit={PAGE_SIZE} total={total} onChange={setOffset} />
      </Panel>

      <Drawer
        open={detail !== null}
        title={detailLoading ? "正在加载请求…" : text(detail?.id, "Usage detail")}
        description={detailLoading ? undefined : `${text(detail?.request_method)} ${text(detail?.request_url)}`}
        onClose={() => setDetail(null)}
        wide
      >
        {detailLoading ? (
          <div className="console-detail-loading">正在从用量分段加载请求详情…</div>
        ) : detail ? (
          <div className="console-detail-stack">
            <KeyValueGrid
              items={[
                { label: "Created", value: formatTime(detail.created_at) },
                { label: "Status", value: <StatusCell value={numberValue(detail.status_code) < 400 ? "ok" : detail.status_code} /> },
                { label: "Key", value: text(detail.key_name) },
                { label: "Account", value: text(detail.account_name) },
                { label: "Model", value: text(detail.model) },
                { label: "Latency", value: formatDuration(detail.latency_ms) },
                { label: "First token", value: formatDuration(detail.first_sse_write_ms) },
                { label: "Routing wait", value: formatDuration(detail.routing_wait_ms) },
                { label: "Stream bytes", value: formatBytes(detail.bytes_streamed) },
                { label: "Final event", value: text(detail.final_event_type) },
                { label: "Failovers", value: compactNumber(detail.quota_failover_count) },
                { label: "Client", value: `${text(detail.client_ip)} · ${text(detail.ip_region)}` },
              ]}
            />
            <JsonInspector value={detail} />
          </div>
        ) : null}
      </Drawer>
    </div>
  );
}
