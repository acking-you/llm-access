import {
  AlertTriangle,
  ArrowDownRight,
  ArrowUpRight,
  Check,
  ChevronLeft,
  ChevronRight,
  CircleAlert,
  Copy,
  LoaderCircle,
  RefreshCw,
  Search,
  SlidersHorizontal,
  X,
} from "lucide-react";
import {
  type FormEvent,
  type KeyboardEvent as ReactKeyboardEvent,
  type PointerEvent as ReactPointerEvent,
  type ReactNode,
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
} from "react";
import type { JsonObject, JsonValue, Tone } from "./model";
import { compactNumber, pathValue, redact, stableId, statusTone, text } from "./model";

export interface PageHeaderProps {
  eyebrow: string;
  title: string;
  description: string;
  actions?: ReactNode;
  meta?: ReactNode;
}

export function PageHeader(props: PageHeaderProps) {
  return (
    <header className="console-page-head">
      <div className="console-page-title">
        <span className="console-eyebrow">{props.eyebrow}</span>
        <h1>{props.title}</h1>
        <p>{props.description}</p>
        {props.meta ? <div className="console-page-meta">{props.meta}</div> : null}
      </div>
      {props.actions ? <div className="console-page-actions">{props.actions}</div> : null}
    </header>
  );
}

export function RefreshButton(props: { loading?: boolean; onClick: () => void; label?: string }) {
  return (
    <button type="button" className="ghost" onClick={props.onClick} disabled={props.loading}>
      <RefreshCw size={15} className={props.loading ? "spin" : undefined} />
      {props.label ?? "刷新"}
    </button>
  );
}

export function Pill(props: { children: ReactNode; tone?: Tone }) {
  return <span className={`console-pill ${props.tone ?? "neutral"}`}>{props.children}</span>;
}

export interface StatItem {
  label: string;
  value: ReactNode;
  hint?: string;
  tone?: Tone;
  delta?: number;
}

export function StatStrip(props: { items: StatItem[]; loading?: boolean }) {
  return (
    <section className="console-stat-strip" aria-busy={props.loading}>
      {props.items.map((item) => (
        <div className="console-stat" key={item.label}>
          <div className="console-stat-label">{item.label}</div>
          <div className={`console-stat-value ${item.tone ?? ""}`}>
            {props.loading ? <span className="console-skeleton wide" /> : item.value}
          </div>
          <div className="console-stat-hint">
            {item.delta !== undefined ? (
              <span className={item.delta >= 0 ? "delta-up" : "delta-down"}>
                {item.delta >= 0 ? <ArrowUpRight size={12} /> : <ArrowDownRight size={12} />}
                {Math.abs(item.delta).toFixed(1)}%
              </span>
            ) : null}
            {item.hint}
          </div>
        </div>
      ))}
    </section>
  );
}

export function Panel(props: {
  title?: string;
  description?: string;
  actions?: ReactNode;
  children: ReactNode;
  className?: string;
  flush?: boolean;
}) {
  return (
    <section className={`console-panel ${props.flush ? "flush" : ""} ${props.className ?? ""}`}>
      {props.title || props.actions ? (
        <div className="console-panel-head">
          <div>
            {props.title ? <h2>{props.title}</h2> : null}
            {props.description ? <p>{props.description}</p> : null}
          </div>
          {props.actions ? <div className="console-panel-actions">{props.actions}</div> : null}
        </div>
      ) : null}
      <div className={props.flush ? "console-panel-body flush" : "console-panel-body"}>
        {props.children}
      </div>
    </section>
  );
}

export function ErrorNotice(props: { error: string; onRetry?: () => void }) {
  return (
    <div className="console-notice danger" role="alert">
      <CircleAlert size={17} />
      <span>{props.error}</span>
      {props.onRetry ? (
        <button type="button" className="ghost" onClick={props.onRetry}>
          重试
        </button>
      ) : null}
    </div>
  );
}

export function InlineNotice(props: { children: ReactNode; tone?: Tone }) {
  return (
    <div className={`console-notice ${props.tone ?? "info"}`}>
      {props.tone === "danger" || props.tone === "warning" ? (
        <AlertTriangle size={16} />
      ) : (
        <Check size={16} />
      )}
      <span>{props.children}</span>
    </div>
  );
}

export function LoadingBlock(props: { label?: string; rows?: number }) {
  return (
    <div className="console-loading" aria-label={props.label ?? "正在加载"}>
      {Array.from({ length: props.rows ?? 4 }, (_, index) => (
        <span key={index} className="console-skeleton" />
      ))}
    </div>
  );
}

export function EmptyState(props: { title: string; description: string; action?: ReactNode }) {
  return (
    <div className="console-empty">
      <SlidersHorizontal size={22} />
      <strong>{props.title}</strong>
      <span>{props.description}</span>
      {props.action}
    </div>
  );
}

export function Toolbar(props: {
  search?: string;
  searchPlaceholder?: string;
  onSearch?: (value: string) => void;
  children?: ReactNode;
}) {
  return (
    <div className="console-toolbar">
      {props.onSearch ? (
        <label className="console-search">
          <Search size={15} />
          <input
            value={props.search ?? ""}
            placeholder={props.searchPlaceholder ?? "搜索"}
            aria-label={props.searchPlaceholder ?? "搜索"}
            onChange={(event) => props.onSearch?.(event.target.value)}
          />
        </label>
      ) : null}
      <div className="console-toolbar-fields">{props.children}</div>
    </div>
  );
}

export interface Column {
  key: string;
  label: string;
  render?: (row: JsonObject) => ReactNode;
  className?: string;
}

export function DataTable(props: {
  rows: JsonObject[];
  columns: Column[];
  onSelect?: (row: JsonObject) => void;
  rowActions?: (row: JsonObject) => ReactNode;
  emptyTitle?: string;
  emptyDescription?: string;
}) {
  if (props.rows.length === 0) {
    return (
      <EmptyState
        title={props.emptyTitle ?? "暂无数据"}
        description={props.emptyDescription ?? "当前筛选条件下没有记录。"}
      />
    );
  }
  return (
    <div className="console-table-wrap">
      <table className="console-table">
        <thead>
          <tr>
            {props.columns.map((column) => (
              <th key={column.key} className={column.className}>
                {column.label}
              </th>
            ))}
            {props.rowActions ? <th className="console-action-col">操作</th> : null}
          </tr>
        </thead>
        <tbody>
          {props.rows.map((row, index) => (
            <tr
              key={stableId(row, index)}
              className={props.onSelect ? "clickable" : undefined}
              tabIndex={props.onSelect ? 0 : undefined}
              onClick={() => props.onSelect?.(row)}
              onKeyDown={(event) => {
                if (event.currentTarget !== event.target) return;
                if ((event.key === "Enter" || event.key === " ") && props.onSelect) {
                  event.preventDefault();
                  props.onSelect(row);
                }
              }}
            >
              {props.columns.map((column) => (
                <td key={column.key} className={column.className} data-label={column.label}>
                  {column.render ? column.render(row) : text(pathValue(row, column.key))}
                </td>
              ))}
              {props.rowActions ? (
                <td
                  className="console-row-actions"
                  data-label="操作"
                  onClick={(event) => event.stopPropagation()}
                >
                  {props.rowActions(row)}
                </td>
              ) : null}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export function Pager(props: {
  offset: number;
  limit: number;
  total: number;
  onChange: (offset: number) => void;
}) {
  const page = Math.floor(props.offset / props.limit) + 1;
  const pages = Math.max(1, Math.ceil(props.total / props.limit));
  return (
    <div className="console-pager">
      <span>
        第 {page} / {pages} 页 · {compactNumber(props.total)} 条
      </span>
      <div>
        <button
          type="button"
          className="icon-btn ghost"
          aria-label="上一页"
          disabled={props.offset === 0}
          onClick={() => props.onChange(Math.max(0, props.offset - props.limit))}
        >
          <ChevronLeft size={16} />
        </button>
        <button
          type="button"
          className="icon-btn ghost"
          aria-label="下一页"
          disabled={props.offset + props.limit >= props.total}
          onClick={() => props.onChange(props.offset + props.limit)}
        >
          <ChevronRight size={16} />
        </button>
      </div>
    </div>
  );
}

export function Drawer(props: {
  open: boolean;
  title: string;
  description?: string;
  onClose: () => void;
  children: ReactNode;
  footer?: ReactNode;
  wide?: boolean;
}) {
  useEffect(() => {
    if (!props.open) return;
    const close = (event: KeyboardEvent) => {
      if (event.key === "Escape") props.onClose();
    };
    window.addEventListener("keydown", close);
    return () => window.removeEventListener("keydown", close);
  }, [props.open, props.onClose]);

  if (!props.open) return null;
  return (
    <div className="console-overlay" role="presentation" onMouseDown={props.onClose}>
      <aside
        className={`console-drawer ${props.wide ? "wide" : ""}`}
        role="dialog"
        aria-modal="true"
        aria-label={props.title}
        onMouseDown={(event) => event.stopPropagation()}
      >
        <div className="console-drawer-head">
          <div>
            <h2>{props.title}</h2>
            {props.description ? <p>{props.description}</p> : null}
          </div>
          <button type="button" className="icon-btn ghost" aria-label="关闭" onClick={props.onClose}>
            <X size={17} />
          </button>
        </div>
        <div className="console-drawer-body">{props.children}</div>
        {props.footer ? <div className="console-drawer-foot">{props.footer}</div> : null}
      </aside>
    </div>
  );
}

export function JsonInspector(props: { value: JsonValue; title?: string; redactSensitive?: boolean }) {
  const [copied, setCopied] = useState(false);
  const safe = useMemo(
    () => JSON.stringify(props.redactSensitive === false ? props.value : redact(props.value), null, 2),
    [props.redactSensitive, props.value],
  );
  return (
    <div className="console-json">
      <div className="console-json-head">
        <span>{props.title ?? "原始数据（敏感字段已隐藏）"}</span>
        <button
          type="button"
          className="icon-btn ghost"
          aria-label="复制 JSON"
          onClick={() => {
            void navigator.clipboard.writeText(safe).then(() => {
              setCopied(true);
              window.setTimeout(() => setCopied(false), 1_200);
            });
          }}
        >
          {copied ? <Check size={15} /> : <Copy size={15} />}
        </button>
      </div>
      <pre>{safe}</pre>
    </div>
  );
}

export function KeyValueGrid(props: {
  items: Array<{ label: string; value: ReactNode; tone?: Tone }>;
}) {
  return (
    <dl className="console-kv-grid">
      {props.items.map((item) => (
        <div key={item.label}>
          <dt>{item.label}</dt>
          <dd className={item.tone ?? ""}>{item.value}</dd>
        </div>
      ))}
    </dl>
  );
}

export function JsonActionDialog(props: {
  open: boolean;
  title: string;
  description: string;
  initialValue?: JsonValue;
  submitLabel?: string;
  destructive?: boolean;
  pending?: boolean;
  error?: string | null;
  onClose: () => void;
  onSubmit: (value: JsonValue) => void;
}) {
  const id = useId();
  const [raw, setRaw] = useState("{}");
  const [parseError, setParseError] = useState<string | null>(null);

  useEffect(() => {
    if (!props.open) return;
    setRaw(JSON.stringify(props.initialValue ?? {}, null, 2));
    setParseError(null);
  }, [props.open, props.initialValue]);

  const submit = (event: FormEvent) => {
    event.preventDefault();
    try {
      props.onSubmit(JSON.parse(raw) as JsonValue);
      setParseError(null);
    } catch (error) {
      setParseError(error instanceof Error ? error.message : String(error));
    }
  };

  return (
    <Drawer
      open={props.open}
      title={props.title}
      description={props.description}
      onClose={props.onClose}
      wide
      footer={
        <>
          <button type="button" className="ghost" onClick={props.onClose} disabled={props.pending}>
            取消
          </button>
          <button
            type="submit"
            form={id}
            className={props.destructive ? "danger" : "primary"}
            disabled={props.pending}
          >
            {props.pending ? <LoaderCircle size={15} className="spin" /> : null}
            {props.submitLabel ?? "执行"}
          </button>
        </>
      }
    >
      <form id={id} onSubmit={submit}>
        <label className="console-field">
          <span>JSON 请求体</span>
          <textarea className="console-code-editor" value={raw} onChange={(event) => setRaw(event.target.value)} />
        </label>
        {parseError || props.error ? <ErrorNotice error={parseError ?? props.error ?? ""} /> : null}
      </form>
    </Drawer>
  );
}

export function ConfirmDialog(props: {
  open: boolean;
  title: string;
  description: string;
  pending?: boolean;
  onClose: () => void;
  onConfirm: () => void;
}) {
  if (!props.open) return null;
  return (
    <div className="console-overlay center" role="presentation" onMouseDown={props.onClose}>
      <div className="console-confirm" role="alertdialog" aria-modal="true" onMouseDown={(event) => event.stopPropagation()}>
        <div className="console-confirm-icon">
          <AlertTriangle size={20} />
        </div>
        <h2>{props.title}</h2>
        <p>{props.description}</p>
        <div className="console-confirm-actions">
          <button type="button" className="ghost" onClick={props.onClose} disabled={props.pending}>
            取消
          </button>
          <button type="button" className="danger" onClick={props.onConfirm} disabled={props.pending}>
            {props.pending ? <LoaderCircle size={15} className="spin" /> : null}
            确认删除
          </button>
        </div>
      </div>
    </div>
  );
}

export function ProgressBar(props: { value: number; tone?: Tone; label?: string }) {
  const value = Math.max(0, Math.min(100, props.value));
  return (
    <div className="console-progress-wrap">
      <div className="console-progress" aria-label={props.label} aria-valuenow={value} role="progressbar">
        <span className={props.tone ?? "info"} style={{ width: `${value}%` }} />
      </div>
      {props.label ? <span>{props.label}</span> : null}
    </div>
  );
}

export interface LineSeries {
  key: string;
  label: string;
  color: string;
  values: number[];
}

function chartX(index: number, count: number, width: number): number {
  return count === 1 ? width / 2 : (index / (count - 1)) * width;
}

function chartY(value: number, max: number, height: number): number {
  const inset = 8;
  return height - inset - (Math.max(0, value) / Math.max(max, 1)) * (height - inset * 2);
}

function linePath(values: number[], max: number, width: number, height: number): string {
  if (values.length === 0) return "";
  return values
    .map((value, index) => {
      const x = chartX(index, values.length, width);
      const y = chartY(value, max, height);
      return `${index === 0 ? "M" : "L"}${x.toFixed(2)},${y.toFixed(2)}`;
    })
    .join(" ");
}

export function LineChart(props: {
  series: LineSeries[];
  labels?: string[];
  valueFormatter?: (value: number) => string;
  height?: number;
  emptyLabel?: string;
  ariaLabel?: string;
}) {
  const width = 760;
  const height = props.height ?? 220;
  const stageRef = useRef<HTMLDivElement>(null);
  const [activeIndex, setActiveIndex] = useState<number | null>(null);
  const [hiddenKeys, setHiddenKeys] = useState<Set<string>>(() => new Set());
  const pointCount = Math.max(props.labels?.length ?? 0, ...props.series.map((series) => series.values.length));
  const visibleSeries = props.series.filter((series) => !hiddenKeys.has(series.key));
  const max = Math.max(0, ...visibleSeries.flatMap((series) => series.values));
  const formatValue = props.valueFormatter ?? compactNumber;

  useEffect(() => {
    setActiveIndex((current) => current === null || current < pointCount ? current : Math.max(0, pointCount - 1));
  }, [pointCount]);

  if (!props.series.some((series) => series.values.length > 0)) {
    return <EmptyState title="暂无趋势" description={props.emptyLabel ?? "这个时间范围内没有采样点。"} />;
  }

  const labelAt = (index: number) => props.labels?.[index] ?? `采样点 ${index + 1}`;
  const selectPointerIndex = (event: ReactPointerEvent<HTMLDivElement>) => {
    const bounds = event.currentTarget.getBoundingClientRect();
    const ratio = Math.max(0, Math.min(1, (event.clientX - bounds.left) / Math.max(bounds.width, 1)));
    setActiveIndex(Math.round(ratio * Math.max(0, pointCount - 1)));
  };
  const handleKeyDown = (event: ReactKeyboardEvent<HTMLDivElement>) => {
    if (!["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
    event.preventDefault();
    setActiveIndex((current) => {
      if (event.key === "Home") return 0;
      if (event.key === "End") return pointCount - 1;
      const fallback = current ?? pointCount - 1;
      return Math.max(0, Math.min(pointCount - 1, fallback + (event.key === "ArrowLeft" ? -1 : 1)));
    });
  };
  const toggleSeries = (key: string) => {
    setHiddenKeys((current) => {
      const next = new Set(current);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      return next;
    });
  };
  const activeX = activeIndex === null ? null : chartX(activeIndex, pointCount, width);
  const activePercent = activeIndex === null || pointCount <= 1 ? 50 : (activeIndex / (pointCount - 1)) * 100;
  const activeSummary = activeIndex === null
    ? "使用鼠标、触控或左右方向键查看每个时间点。"
    : `${labelAt(activeIndex)}，${visibleSeries.map((series) => `${series.label} ${formatValue(series.values[activeIndex] ?? 0)}`).join("，")}`;

  return (
    <div className="console-chart">
      <div className="console-chart-legend">
        {props.series.map((series) => (
          <button
            type="button"
            key={series.key}
            aria-pressed={!hiddenKeys.has(series.key)}
            className={hiddenKeys.has(series.key) ? "muted" : undefined}
            onClick={() => toggleSeries(series.key)}
            title={`${hiddenKeys.has(series.key) ? "显示" : "隐藏"}${series.label}`}
          >
            <i style={{ background: series.color }} />
            {series.label}
          </button>
        ))}
        <span className="console-chart-legend-hint">点击图例筛选</span>
      </div>
      <div
        ref={stageRef}
        className="console-chart-stage"
        role="group"
        tabIndex={0}
        aria-label={`${props.ariaLabel ?? "趋势图"}。${activeSummary}`}
        onFocus={() => setActiveIndex((current) => current ?? pointCount - 1)}
        onBlur={() => setActiveIndex(null)}
        onKeyDown={handleKeyDown}
        onPointerDown={selectPointerIndex}
        onPointerMove={selectPointerIndex}
        onPointerLeave={(event) => {
          if (event.pointerType !== "touch" && stageRef.current !== document.activeElement) setActiveIndex(null);
        }}
      >
        <svg viewBox={`0 0 ${width} ${height}`} preserveAspectRatio="none" aria-hidden="true">
          {[0.25, 0.5, 0.75, 1].map((ratio) => (
            <line key={ratio} x1="0" x2={width} y1={height * ratio} y2={height * ratio} className="grid" />
          ))}
          {visibleSeries.map((series) => (
            <path
              key={series.key}
              d={linePath(series.values, max, width, height)}
              fill="none"
              stroke={series.color}
              strokeWidth="2.5"
              vectorEffect="non-scaling-stroke"
            />
          ))}
          {activeIndex !== null && activeX !== null ? (
            <g className="console-chart-focus">
              <line x1={activeX} x2={activeX} y1="0" y2={height} />
              {visibleSeries.map((series) => (
                <circle
                  key={series.key}
                  cx={activeX}
                  cy={chartY(series.values[activeIndex] ?? 0, max, height)}
                  r="4"
                  style={{ stroke: series.color }}
                  vectorEffect="non-scaling-stroke"
                />
              ))}
            </g>
          ) : null}
        </svg>
        {activeIndex !== null ? (
          <div
            className="console-chart-tooltip"
            style={{ left: `clamp(76px, ${activePercent}%, calc(100% - 76px))` }}
          >
            <strong>{labelAt(activeIndex)}</strong>
            {visibleSeries.map((series) => (
              <span key={series.key}>
                <i style={{ background: series.color }} />
                <em>{series.label}</em>
                <b>{formatValue(series.values[activeIndex] ?? 0)}</b>
              </span>
            ))}
            {visibleSeries.length === 0 ? <small>从上方图例恢复数据线</small> : null}
          </div>
        ) : null}
      </div>
      {props.labels && props.labels.length > 1 ? (
        <div className="console-chart-axis" aria-hidden="true">
          <span>{props.labels[0]}</span>
          <span>{props.labels[props.labels.length - 1]}</span>
        </div>
      ) : null}
    </div>
  );
}

export function StatusCell(props: { value: unknown }) {
  return <Pill tone={statusTone(props.value)}>{text(props.value)}</Pill>;
}
