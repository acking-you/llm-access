import { useCallback, useEffect, useState } from "react";
import {
  type Column,
  DataTable,
  ErrorNotice,
  JsonInspector,
  KeyValueGrid,
  LatencyValue,
  PageHeader,
  Panel,
  Pill,
  ProgressBar,
  RefreshButton,
  StatStrip,
} from "../components";
import { gatewayApi } from "../gateway-api";
import type { JsonObject } from "../model";
import {
  asObject,
  compactNumber,
  formatBytes,
  formatDuration,
  formatTime,
  listAt,
  numberValue,
  pathValue,
  statusTone,
  text,
} from "../model";
import "./monitor.css";

const EVENT_COLUMNS: Column[] = [
  { key: "created_at_ms", label: "时间", render: (row) => <span className="mono small">{formatTime(row.created_at_ms)}</span> },
  { key: "provider_type", label: "Provider", render: (row) => <Pill tone="info">{text(row.provider_type)}</Pill> },
  { key: "key_name", label: "Key", className: "strong" },
  { key: "model", label: "Model", render: (row) => <span className="mono small">{text(row.model)}</span> },
  { key: "status_code", label: "状态", render: (row) => <Pill tone={numberValue(row.status_code) < 400 ? "success" : "danger"}>{text(row.status_code)}</Pill> },
  { key: "latency_ms", label: "延迟", className: "num", render: (row) => <LatencyValue value={row.latency_ms} kind="total" /> },
  { key: "billable_tokens", label: "Billable", className: "num", render: (row) => compactNumber(row.billable_tokens) },
  { key: "bytes_streamed", label: "流量", className: "num", render: (row) => formatBytes(row.bytes_streamed) },
];

export function JournalPage() {
  const [status, setStatus] = useState<JsonObject>({});
  const [preview, setPreview] = useState<JsonObject>({});
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [selected, setSelected] = useState<JsonObject | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [nextStatus, nextPreview] = await Promise.all([
        gatewayApi.journalStatus(),
        gatewayApi.journalPreview(50, 0),
      ]);
      setStatus(nextStatus);
      setPreview(nextPreview);
    } catch (loadError) {
      setError(loadError instanceof Error ? loadError.message : String(loadError));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => void load(), [load]);

  const worker = asObject(status.worker);
  const progress = numberValue(worker.progress_percent);
  const memoryCurrent = numberValue(pathValue(worker, "process_memory.cgroup_current_bytes"));
  const memoryMax = numberValue(pathValue(worker, "process_memory.cgroup_max_bytes"));
  const memoryPercent = memoryMax > 0 ? (memoryCurrent / memoryMax) * 100 : 0;
  const events = listAt(preview, "preview.events");
  const fileGroups = [
    ["Active", listAt(status, "active_files")],
    ["Sealed", listAt(status, "sealed_files")],
    ["Consuming", listAt(status, "consuming_files")],
    ["Bad", listAt(status, "bad_files")],
  ] as const;

  return (
    <div className="console-page console-journal-page">
      <PageHeader
        eyebrow="USAGE PIPELINE"
        title="Usage Journal"
        description="观察热日志写入、Usage Worker 消费、进程内存、文件状态与当前分段中的原始事件。"
        meta={<><Pill tone={statusTone(worker.state)}>{text(worker.state, "unknown")}</Pill><span className="mono">{text(pathValue(status, "cluster.node_id"))} · {text(pathValue(status, "cluster.runtime_role"))}</span></>}
        actions={<RefreshButton loading={loading} onClick={() => void load()} />}
      />

      {error ? <ErrorNotice error={error} onRetry={() => void load()} /> : null}

      <StatStrip
        loading={loading}
        items={[
          { label: "Worker progress", value: `${progress.toFixed(1)}%`, hint: `${compactNumber(worker.processed_events)} events`, tone: progress >= 99 ? "success" : "info" },
          { label: "Import rate", value: `${numberValue(worker.import_rate_events_per_second).toFixed(1)}/s`, hint: "events per second" },
          { label: "Sealed backlog", value: formatBytes(status.sealed_bytes), hint: `${compactNumber(status.sealed_file_count)} files`, tone: numberValue(status.sealed_file_count) > 8 ? "warning" : "neutral" },
          { label: "Active file", value: formatBytes(status.active_file_bytes), hint: `sequence ${compactNumber(status.active_file_sequence)}` },
          { label: "Dropped", value: compactNumber(status.dropped_unconsumed_files_total), hint: `${compactNumber(status.write_failures_total)} write failures`, tone: numberValue(status.dropped_unconsumed_files_total) > 0 ? "danger" : "success" },
        ]}
      />

      <div className="console-dashboard-grid">
        <Panel title="消费进度">
          <div className="console-progress-stack">
            <div>
              <div className="console-progress-label"><span>Import progress</span><strong>{progress.toFixed(1)}%</strong></div>
              <ProgressBar value={progress} tone={progress >= 99 ? "success" : "info"} />
            </div>
            <div>
              <div className="console-progress-label"><span>Cgroup memory</span><strong>{memoryPercent.toFixed(1)}%</strong></div>
              <ProgressBar value={memoryPercent} tone={memoryPercent > 85 ? "danger" : memoryPercent > 70 ? "warning" : "info"} />
            </div>
          </div>
          <KeyValueGrid items={[
            { label: "Processed blocks", value: compactNumber(worker.processed_blocks) },
            { label: "Total blocks", value: compactNumber(worker.total_blocks) },
            { label: "RSS", value: formatBytes(pathValue(worker, "process_memory.rss_bytes")) },
            { label: "Cgroup current", value: formatBytes(memoryCurrent) },
          ]} />
        </Panel>
        <Panel title="当前预览文件" meta={text(pathValue(preview, "preview.path"), "尚无可预览文件") }>
          <KeyValueGrid items={[
            { label: "Sequence", value: compactNumber(pathValue(preview, "preview.file_sequence")) },
            { label: "Total events", value: compactNumber(pathValue(preview, "preview.total_events")) },
            { label: "Complete blocks", value: compactNumber(pathValue(preview, "preview.complete_blocks")) },
            { label: "Bytes scanned", value: formatBytes(pathValue(preview, "preview.bytes_scanned")) },
          ]} />
        </Panel>
      </div>

      <Panel title="文件状态" flush>
        <div className="console-file-groups">
          {fileGroups.map(([label, files]) => (
            <div key={label}>
              <div className="console-file-group-head"><span>{label}</span><Pill tone={label === "Bad" && files.length > 0 ? "danger" : "neutral"}>{files.length}</Pill></div>
              {files.slice(0, 6).map((file, index) => (
                <div className="console-file-row" key={`${text(file.path)}-${index}`}>
                  <span className="mono small" title={text(file.path)}>{text(file.file_name)}</span>
                  <small>{formatBytes(file.bytes)} · {formatDuration(file.age_ms)} old</small>
                </div>
              ))}
              {files.length === 0 ? <span className="console-file-empty">none</span> : null}
            </div>
          ))}
        </div>
      </Panel>

      <Panel title="当前事件" flush>
        <DataTable rows={events} columns={EVENT_COLUMNS} onSelect={setSelected} emptyTitle="当前文件没有完整事件" emptyDescription="写入块完成后会出现在这里。" />
      </Panel>

      <JsonInspector value={selected ?? {}} title={selected ? "选中事件完整数据" : "选择一条事件查看原始数据"} />
    </div>
  );
}
